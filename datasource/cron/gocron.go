/*
 * Copyright (c) 2026 Sergey Alexeev
 * Email: sergeyalexeev@yahoo.com
 *
 *  Licensed under the MIT License. See the [LICENSE](https://opensource.org/licenses/MIT) file for details.
 */

package cron

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/go-co-op/gocron/v2"
	robfigcron "github.com/robfig/cron/v3"

	"github.com/gorundebug/servicelib/api"
	"github.com/gorundebug/servicelib/runtime"
	"github.com/gorundebug/servicelib/runtime/config"
	"github.com/gorundebug/servicelib/runtime/environment/log"
)

// StreamContext is the same source context used by other input endpoints.
type StreamContext[T, R, E any] = runtime.StreamContext[T, R, E]

type inputEndpoint interface {
	runtime.InputEndpoint
	register(context.Context, gocron.Scheduler, *cronRun) error
}

type dataSource struct {
	*runtime.InputDataSource
	mu  sync.Mutex
	run *cronRun
}

type endpoint[HandlerState, T, R, E any] struct {
	*runtime.DataSourceEndpoint
	consumer *endpointConsumer[HandlerState, T, R, E]
	job      gocron.Job
	tracker  *portableCron
}

type endpointConsumer[HandlerState, T, R, E any] struct {
	*runtime.DataSourceEndpointConsumer[T, R, E]
	function  runtime.ScheduleEndpointFunction[HandlerState, T, R, E]
	out       runtime.Collect[T]
	hasResult bool
	mu        sync.Mutex
	pending   map[string]chan struct{}
}

type resultConsumer[R any] struct {
	consume func(context.Context, R)
}

func (consumer *resultConsumer[R]) Consume(ctx context.Context, value R) {
	consumer.consume(ctx, value)
}

func (ec *endpointConsumer[HandlerState, T, R, E]) GetID() int { return ec.Endpoint().GetID() }

func (ec *endpointConsumer[HandlerState, T, R, E]) endpoint() runtime.InputEndpoint {
	if ec.DataSourceEndpointConsumer == nil {
		return nil
	}
	return ec.Endpoint()
}

func (ec *endpointConsumer[HandlerState, T, R, E]) endpointName() string {
	if endpoint := ec.endpoint(); endpoint != nil {
		return endpoint.GetName()
	}
	return "cron"
}

func (ec *endpointConsumer[HandlerState, T, R, E]) FunctionImplementation() interface{} {
	return ec.function
}

func (ec *endpointConsumer[HandlerState, T, R, E]) onTrigger(
	ctx context.Context,
	trigger runtime.ScheduleTrigger,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !ec.hasResult {
		return ec.invoke(ctx, trigger, ec.context(ec.out, nil), nil, nil)
	}
	streamID, ok := runtime.StreamIdFromContext(ctx)
	if !ok || streamID.GetID() == "" {
		return fmt.Errorf("cron endpoint %q activation has no stream id", ec.endpointName())
	}
	done := make(chan struct{}, 1)
	id := streamID.GetID()
	ec.mu.Lock()
	if _, exists := ec.pending[id]; exists {
		ec.mu.Unlock()
		return fmt.Errorf("cron endpoint %q already has an active execution %q", ec.endpointName(), id)
	}
	ec.pending[id] = done
	ec.mu.Unlock()
	if endpoint := ec.endpoint(); endpoint != nil {
		endpoint.OnPendingAdd(ctx, id)
	}
	defer func() {
		ec.mu.Lock()
		delete(ec.pending, id)
		ec.mu.Unlock()
		if endpoint := ec.endpoint(); endpoint != nil {
			endpoint.OnPendingRemove(ctx, id)
		}
	}()

	wait := newResultWait()
	defer wait.close()
	out := runtime.CollectFunc[T](func(emitted context.Context, value T) {
		if wait.observe(emitted) {
			ec.out.Out(emitted, value)
		}
	})
	return ec.invoke(ctx, trigger, ec.context(out, wait), wait, done)
}

func (ec *endpointConsumer[HandlerState, T, R, E]) context(out runtime.Collect[T], wait *resultWait) StreamContext[T, R, E] {
	stream := ec.Stream()
	errors := runtime.CollectFunc[E](func(ctx context.Context, value E) {
		if wait == nil || wait.observe(ctx) {
			stream.GetErrorStream().Consume(ctx, value)
		}
	})
	return runtime.MakeStreamContext[T, R, E](stream, stream.GetResultStream(), out, errors)
}

func (ec *endpointConsumer[HandlerState, T, R, E]) invoke(ctx context.Context, trigger runtime.ScheduleTrigger, sc StreamContext[T, R, E], wait *resultWait, done <-chan struct{}) (err error) {
	work, state, err := ec.function.BeginRequest(ctx, sc)
	if err != nil {
		// Like other input handlers, a rejected BeginRequest owns cleanup of
		// resources it acquired before returning its error.
		return err
	}
	defer func() {
		if wait != nil {
			wait.close()
		}
		ec.function.EndRequest(work, sc, err, state)
	}()
	if err = work.Err(); err != nil {
		return err
	}
	if err = ec.function.ConsumeMessage(work, sc, state, trigger); err != nil {
		return err
	}
	if wait != nil {
		return wait.await(work, done)
	}
	return nil
}

func (ec *endpointConsumer[HandlerState, T, R, E]) consumeResult(ctx context.Context, _ R) {
	streamID, ok := runtime.StreamIdFromContext(ctx)
	if !ok || streamID.GetID() == "" {
		if endpoint := ec.endpoint(); endpoint != nil {
			endpoint.OnMissingStreamID(ctx)
		}
		return
	}
	id := streamID.GetID()
	ec.mu.Lock()
	done := ec.pending[id]
	ec.mu.Unlock()
	if done == nil {
		if endpoint := ec.endpoint(); endpoint != nil {
			endpoint.OnLateResult(ctx, id)
		}
		return
	}
	select {
	case done <- struct{}{}:
	default:
		if endpoint := ec.endpoint(); endpoint != nil {
			endpoint.OnDuplicateMessageID(ctx, id, id)
		}
	}
}

func (ep *endpoint[HandlerState, T, R, E]) register(ctx context.Context, scheduler gocron.Scheduler, run *cronRun) error {
	cfg, ok := ep.GetConfig().(*config.CronEndpointConfig)
	if !ok {
		return fmt.Errorf("invalid config type for cron endpoint %q", ep.GetName())
	}
	if !cfg.Enabled {
		return nil
	}
	location, err := time.LoadLocation(strings.TrimSpace(cfg.Timezone))
	if err != nil {
		return fmt.Errorf("load timezone for cron endpoint %q: %w", ep.GetName(), err)
	}
	tracker := &portableCron{location: location}
	ep.tracker = tracker
	definition := gocron.CronJob(strings.TrimSpace(cfg.Schedule), false)
	options := []gocron.JobOption{
		gocron.WithName(ep.GetName()),
		gocron.WithCronImplementation(tracker),
	}
	if cfg.OverlapPolicy == api.ScheduleOverlapPolicySkip {
		options = append(options, gocron.WithSingletonMode(gocron.LimitModeReschedule))
	}
	ep.job, err = scheduler.NewJob(definition, cronOccurrenceTask(ctx, func(owner context.Context) { run.invoke(owner, ep.fire) }), options...)
	if err != nil {
		return fmt.Errorf("register cron endpoint %q: %w", ep.GetName(), err)
	}
	return nil
}

func cronExpression(expression, timezone string) string {
	return "CRON_TZ=" + strings.TrimSpace(timezone) + " " + strings.TrimSpace(expression)
}

func (ep *endpoint[HandlerState, T, R, E]) fire(ctx context.Context) {
	firedAt := time.Now().UTC()
	if ep.tracker == nil {
		return
	}
	scheduledAt, count := ep.tracker.consumeDue()
	if count == 0 || (count > 1 && ep.GetConfig().(*config.CronEndpointConfig).MissedRunPolicy == api.ScheduleMissedRunPolicySkip) {
		return
	}
	ctx = runtime.WithStreamId(ctx, runtime.NewStreamID())
	if environment := ep.GetRuntimeEnvironment(); environment.Tracing() != nil {
		ctx = runtime.ApplyDataSourceEndpointTracing(ctx, environment, ep.GetID())
	}
	start := ep.OnRequestStart(ctx)
	err := ep.consumer.onTrigger(ctx, runtime.NewScheduleTrigger(
		ep.GetID(), ep.GetName(), scheduledAt, firedAt, runtime.ScheduleBackendLocal,
	))
	ep.OnRequestEnd(ctx, start, err)
}

// portableCron lets gocron retain ownership of scheduling, overlap control,
// and lifecycle while exposing the exact logical occurrence that caused a
// callback. gocron deliberately records wall-clock execution time as LastRun;
// that value cannot be used for a stable trigger identity. The Cron interface
// is the library-supported extension point for retaining its calculated
// occurrence without reimplementing a scheduler.
type portableCron struct {
	mu           sync.Mutex
	location     *time.Location
	schedule     robfigcron.Schedule
	lastReturned time.Time
	lastAdvanced time.Time
	dueLatest    time.Time
	dueCount     int
}

func (c *portableCron) IsValid(crontab string, _ *time.Location, now time.Time) error {
	var schedule robfigcron.Schedule
	if interval, recognized, err := runtime.ParseLocalScheduleInterval(crontab); recognized {
		if err != nil {
			return err
		}
		if c.location != time.UTC {
			return fmt.Errorf("local interval requires timezone UTC")
		}
		schedule = localInterval{anchor: now.UTC().Truncate(time.Millisecond), interval: interval}
	} else {
		var err error
		schedule, err = robfigcron.ParseStandard(cronExpression(crontab, c.location.String()))
		if err != nil {
			return err
		}
	}
	if schedule.Next(now).IsZero() {
		return fmt.Errorf("cron expression has no next occurrence")
	}
	c.mu.Lock()
	c.schedule = schedule
	c.lastReturned = time.Time{}
	c.lastAdvanced = time.Time{}
	c.dueLatest = time.Time{}
	c.dueCount = 0
	c.mu.Unlock()
	return nil
}

func (c *portableCron) Next(lastRun time.Time) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.schedule == nil {
		return time.Time{}
	}
	if !c.lastReturned.IsZero() && lastRun.Equal(c.lastReturned) && !lastRun.Equal(c.lastAdvanced) {
		c.dueLatest = c.lastReturned.UTC()
		c.dueCount++
		c.lastAdvanced = lastRun
	}
	next := c.schedule.Next(lastRun)
	for !next.IsZero() && !portableScheduledTime(next, c.location) {
		next = c.schedule.Next(next)
	}
	c.lastReturned = next
	return next
}

func (c *portableCron) consumeDue() (time.Time, int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.dueCount == 0 {
		return time.Time{}, 0
	}
	latest := c.dueLatest
	count := c.dueCount
	c.dueLatest = time.Time{}
	c.dueCount = 0
	return latest, count
}

// localInterval calculates logical slots; gocron still owns timers, overlap,
// dispatch and shutdown. Restarting a service creates a new local anchor.
type localInterval struct {
	anchor   time.Time
	interval time.Duration
}

func (s localInterval) Next(last time.Time) time.Time {
	if last.Before(s.anchor) {
		return s.anchor.Add(s.interval)
	}
	return s.anchor.Add((last.Sub(s.anchor)/s.interval + 1) * s.interval)
}

// portableScheduledTime rejects the second instant of an ambiguous local wall
// time. gocron/robfig already skips nonexistent spring-forward wall times, so
// this small adapter establishes the shared "skip gap, first fold once"
// contract without parsing or calculating cron expressions itself.
func portableScheduledTime(value time.Time, location *time.Location) bool {
	local := value.In(location)
	_, beforeOffset := value.Add(-24 * time.Hour).In(location).Zone()
	_, afterOffset := value.Add(24 * time.Hour).In(location).Zone()
	if beforeOffset <= afterOffset {
		return true
	}
	earlier := value.Add(-time.Duration(beforeOffset-afterOffset) * time.Second).In(location)
	return local.Year() != earlier.Year() ||
		local.Month() != earlier.Month() ||
		local.Day() != earlier.Day() ||
		local.Hour() != earlier.Hour() ||
		local.Minute() != earlier.Minute() ||
		local.Second() != earlier.Second()
}

func (ds *dataSource) Start(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("cron source start context is nil")
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	ds.mu.Lock()
	defer ds.mu.Unlock()
	if ds.run != nil {
		if ds.run.stopDone != nil {
			return fmt.Errorf("cron data source %q is stopping", ds.GetName())
		}
		return nil
	}
	scheduler, err := gocron.NewScheduler()
	if err != nil {
		return fmt.Errorf("create cron scheduler %q: %w", ds.GetName(), err)
	}
	run := &cronRun{scheduler: scheduler, accepting: true}
	endpoints := ds.GetEndpoints()
	for index := 0; index < endpoints.Len(); index++ {
		if err := endpoints.At(index).(inputEndpoint).register(ctx, scheduler, run); err != nil {
			if shutdownErr := scheduler.Shutdown(); shutdownErr != nil {
				return errors.Join(err, fmt.Errorf("shutdown cron scheduler after registration failure: %w", shutdownErr))
			}
			return err
		}
	}
	scheduler.Start()
	ds.run = run
	return nil
}

func (ds *dataSource) Stop(ctx context.Context) {
	ds.mu.Lock()
	run := ds.run
	if run == nil {
		ds.mu.Unlock()
		return
	}
	if run.stopDone == nil {
		run.mu.Lock()
		run.accepting = false
		run.mu.Unlock()
		run.stopDone = make(chan struct{})
		go func() {
			if err := run.scheduler.Shutdown(); err != nil {
				ds.GetEnvironment().Log().Warn(ctx, "cron scheduler shutdown failed", log.Err(err))
			}
			// The scheduler may time out before its callbacks finish. Keep
			// ownership until all work admitted by this run has really drained.
			run.active.Wait()
			ds.mu.Lock()
			if ds.run == run {
				ds.run = nil
			}
			close(run.stopDone)
			ds.mu.Unlock()
		}()
	}
	done := run.stopDone
	ds.mu.Unlock()
	select {
	case <-done:
		return
	default:
	}
	select {
	case <-done:
	case <-ctx.Done():
		select {
		case <-done:
		default:
			ds.OnStopTimeout(ctx)
		}
	}
}

// cronRun owns one scheduler generation and all callbacks it has admitted.
// Admission closes before Wait so no new Add can race with a completed drain.
type cronRun struct {
	scheduler gocron.Scheduler
	mu        sync.Mutex
	accepting bool
	active    sync.WaitGroup
	stopDone  chan struct{}
}

func (run *cronRun) invoke(ctx context.Context, fire func(context.Context)) {
	run.mu.Lock()
	if !run.accepting {
		run.mu.Unlock()
		return
	}
	run.active.Add(1)
	run.mu.Unlock()
	defer run.active.Done()
	fire(ctx)
}

func getOrCreateDataSource(id int, environment runtime.RuntimeEnvironment) (runtime.DataSource, error) {
	if existing := environment.GetDataSource(id); existing != nil {
		if existing.GetConfig().GetType() != api.DataConnectorTypeCron {
			return nil, fmt.Errorf("data source id=%d is not a Cron connector", id)
		}
		return existing, nil
	}
	connectorConfig := environment.RuntimeConfig().GetDataConnectorByID(id)
	if connectorConfig == nil {
		return nil, fmt.Errorf("config for cron data source with id=%d not found", id)
	}
	if _, ok := connectorConfig.(*config.CronDataConnectorConfig); !ok {
		return nil, fmt.Errorf("invalid config type for cron data source %q", connectorConfig.GetName())
	}
	base, err := runtime.MakeInputDataSource(connectorConfig, environment)
	if err != nil {
		return nil, err
	}
	ds := &dataSource{InputDataSource: base}
	environment.AddDataSource(ds)
	return ds, nil
}

// MakeGocronEndpointConsumer binds one scheduled endpoint function to the
// existing typed input stream.
func MakeGocronEndpointConsumer[HandlerState, T, R, E any](
	stream runtime.TypedInputStream[T, R, E],
	function runtime.ScheduleEndpointFunction[HandlerState, T, R, E],
) (runtime.Consumer[T], error) {
	if function == nil {
		return nil, fmt.Errorf("cron endpoint function is nil for stream %q", stream.GetName())
	}
	environment := stream.GetRuntimeEnvironment()
	endpointConfig := environment.RuntimeConfig().GetEndpointConfigByID(stream.GetEndpointId())
	cfg, ok := endpointConfig.(*config.CronEndpointConfig)
	if !ok {
		return nil, fmt.Errorf("invalid config type for cron endpoint id=%d", stream.GetEndpointId())
	}
	ds, err := getOrCreateDataSource(cfg.IdDataConnector, environment)
	if err != nil {
		return nil, err
	}
	if ds.GetEndpoint(cfg.ID) != nil {
		return nil, fmt.Errorf("cron endpoint %q already exists", cfg.Name)
	}
	baseEndpoint, err := runtime.MakeDataSourceEndpoint(ds, cfg.ID, environment)
	if err != nil {
		return nil, err
	}
	consumer := &endpointConsumer[HandlerState, T, R, E]{
		DataSourceEndpointConsumer: runtime.MakeDataSourceEndpointConsumer[T, R, E](baseEndpoint, stream),
		function:                   function,
		hasResult:                  stream.GetResultStream() != nil,
		pending:                    make(map[string]chan struct{}),
	}
	consumer.out = runtime.CollectFunc[T](consumer.Consume)
	if consumer.hasResult {
		stream.SetResultConsumer(&resultConsumer[R]{consume: consumer.consumeResult})
	}
	ep := &endpoint[HandlerState, T, R, E]{DataSourceEndpoint: baseEndpoint, consumer: consumer}
	ds.AddEndpoint(ep)
	environment.RegisterEndpointConsumer(consumer)
	return consumer, nil
}

// Bind the service owner, not gocron's executor context. Scheduler shutdown
// closes admission and drains accepted work without cancelling its owner.
// Owner cancellation and deadlines still propagate to every occurrence.
func cronOccurrenceTask(ctx context.Context, run func(context.Context)) gocron.Task {
	return gocron.NewTask(func() { run(ctx) })
}
