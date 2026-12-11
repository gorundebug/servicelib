package cron

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorundebug/servicelib/runtime"
)

type scheduleRequestState struct{ cancel context.CancelFunc }

type scheduleLifecycleProbe struct {
	begin   func(context.Context, StreamContext[string, string, error]) (context.Context, scheduleRequestState, error)
	consume func(context.Context, StreamContext[string, string, error], scheduleRequestState, runtime.ScheduleTrigger) error
	end     func(context.Context, StreamContext[string, string, error], error, scheduleRequestState)
}

func (p scheduleLifecycleProbe) BeginRequest(ctx context.Context, sc StreamContext[string, string, error]) (context.Context, scheduleRequestState, error) {
	return p.begin(ctx, sc)
}
func (p scheduleLifecycleProbe) ConsumeMessage(ctx context.Context, sc StreamContext[string, string, error], state scheduleRequestState, trigger runtime.ScheduleTrigger) error {
	return p.consume(ctx, sc, state, trigger)
}
func (p scheduleLifecycleProbe) EndRequest(ctx context.Context, sc StreamContext[string, string, error], err error, state scheduleRequestState) {
	p.end(ctx, sc, err, state)
}

func TestScheduleLifecycleOwnsContextUntilActualResult(t *testing.T) {
	parent := runtime.WithStreamId(t.Context(), "lifecycle-result")
	emitted := make(chan context.Context, 1)
	var ends atomic.Int32
	var emits atomic.Int32
	consumer := endpointConsumer[scheduleRequestState, string, string, error]{
		DataSourceEndpointConsumer: newTestScheduleBase(t),
		hasResult:                  true,
		pending:                    make(map[string]chan struct{}),
		out: runtime.CollectFunc[string](func(ctx context.Context, value string) {
			emits.Add(1)
			emitted <- ctx
		}),
	}
	consumer.function = scheduleLifecycleProbe{
		begin: func(ctx context.Context, sc StreamContext[string, string, error]) (context.Context, scheduleRequestState, error) {
			if sc.Stream == nil || sc.Logger == nil || sc.Stream.GetConfig().GetProperty("requestBudgetMs") != 1000 {
				t.Error("schedule handler lacks actual stream/configuration/logger")
			}
			work, cancel := context.WithTimeout(ctx, time.Minute)
			return work, scheduleRequestState{
				cancel: cancel,
			}, nil
		},
		consume: func(ctx context.Context, sc StreamContext[string, string, error], _ scheduleRequestState, trigger runtime.ScheduleTrigger) error {
			sc.Collect(ctx, trigger.ScheduleID)
			return nil
		},
		end: func(ctx context.Context, sc StreamContext[string, string, error], err error, state scheduleRequestState) {
			ends.Add(1)
			if err != nil || ctx.Err() != nil {
				t.Error("successful call cancelled before EndRequest", err)
			}
			// Late emission during teardown must not reopen an ended activation.
			sc.Collect(ctx, "late")
			state.cancel()
		},
	}
	completed := make(chan error, 1)
	go func() {
		completed <- consumer.onTrigger(parent, runtime.ScheduleTrigger{
			ScheduleID: "actual-input",
		})
	}()
	var work context.Context
	select {
	case work = <-emitted:
	case <-time.After(5 * time.Second):
		t.Fatal("schedule did not emit")
	}
	if work.Err() != nil || ends.Load() != 0 {
		t.Fatal("submission prematurely ended the invocation", work.Err())
	}
	select {
	case err := <-completed:
		t.Fatal("returned before correlated result", err)
	default:
	}
	consumer.consumeResult(work, "actual-result")
	select {
	case err := <-completed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("correlated result did not complete invocation")
	}
	if ends.Load() != 1 || emits.Load() != 1 || !errors.Is(work.Err(), context.Canceled) || parent.Err() != nil {
		t.Fatal("request cleanup/lifetime/late emission incorrect", ends.Load(), emits.Load(), work.Err())
	}
}

func TestScheduleLifecycleFailureAndCancellationCleanup(t *testing.T) {
	for _, mode := range []string{"begin-error", "consume-error", "cancelled", "expired"} {
		t.Run(mode, func(t *testing.T) {
			cause := errors.New("actual handler cause")
			consumes, ends := 0, 0
			parent := runtime.WithStreamId(t.Context(), "lifecycle-"+mode)
			var work context.Context
			consumer := endpointConsumer[scheduleRequestState, string, string, error]{
				DataSourceEndpointConsumer: newTestScheduleBase(t),
				hasResult:                  true,
				pending:                    make(map[string]chan struct{}),
				out:                        runtime.CollectFunc[string](func(context.Context, string) { t.Fatal("failure emitted business input") }),
			}
			consumer.function = scheduleLifecycleProbe{
				begin: func(ctx context.Context, _ StreamContext[string, string, error]) (context.Context, scheduleRequestState, error) {
					if mode == "begin-error" {
						return ctx, scheduleRequestState{}, cause
					}
					var cancel context.CancelFunc
					if mode == "expired" {
						work, cancel = context.WithDeadline(ctx, time.Unix(1, 0))
					} else {
						work, cancel = context.WithCancel(ctx)
					}
					return work, scheduleRequestState{
						cancel: cancel,
					}, nil
				},
				consume: func(_ context.Context, _ StreamContext[string, string, error], state scheduleRequestState, _ runtime.ScheduleTrigger) error {
					consumes++
					if mode == "consume-error" {
						return cause
					}
					state.cancel()
					return nil
				},
				end: func(_ context.Context, _ StreamContext[string, string, error], err error, state scheduleRequestState) {
					ends++
					if err == nil {
						t.Error("failure was reported as success")
					}
					state.cancel()
				},
			}
			err := consumer.onTrigger(parent, runtime.ScheduleTrigger{})
			want := cause
			if mode == "cancelled" {
				want = context.Canceled
			}
			if mode == "expired" {
				want = context.DeadlineExceeded
			}
			if !errors.Is(err, want) {
				t.Fatal("original outcome lost", err, want)
			}
			if mode == "begin-error" {
				if consumes != 0 || ends != 0 {
					t.Fatal("rejected begin entered request lifecycle")
				}
			} else if ends != 1 || work.Err() == nil {
				t.Fatal("request resources not released exactly once", ends, work.Err())
			}
			if len(consumer.pending) != 0 || parent.Err() != nil {
				t.Fatal("pending state leaked or parent cancelled")
			}
		})
	}
}
