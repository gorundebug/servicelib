package redisstreams

import (
	"context"
	"testing"

	"github.com/gorundebug/servicelib/runtime"
	"github.com/gorundebug/servicelib/runtime/config"
)

// Messages published by one upstream request can carry the same stream ID and
// are processed one after another. A result of an ended request must not reach
// the next one.
func TestLateResultDoesNotReachNextRequestWithSameStreamID(t *testing.T) {
	cfg, err := config.NewRuntimeConfig(fixtureConfig{
		dc: &config.RedisStreamsDataConnectorConfig{
			ID:   1,
			Name: "broker",
		},
		endpoints: []config.EndpointConfig{
			&config.RedisStreamsEndpointConfig{
				ID:              2,
				Name:            "input",
				IdDataConnector: 1,
				Enabled:         true,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	stream := &inputStream{
		env: &fixtureEnv{
			cfg: cfg,
		},
		hasResult: true,
	}
	var expired context.Context
	var received []int
	h := &handler{}
	c, err := MakeRedisStreamsEndpointConsumer[struct{}, int, int, error](stream, h)
	if err != nil {
		t.Fatal(err)
	}
	stream.emit = func(ctx context.Context, value int) { stream.result.Consume(ctx, value) }
	process := c.(*consumer[struct{}, int, int, error]).process

	ctx, cancel := context.WithCancel(runtime.WithStreamId(t.Context(), "shared"))
	defer cancel()
	h.consume = func(ctx context.Context, _ StreamContext[int, int, error], _ ConsumerMessage, _ ResultContext[struct{}, int, int, error]) error {
		expired = ctx
		cancel()
		return nil
	}
	process(ctx, ConsumerMessage{})

	h.consume = func(ctx context.Context, sc StreamContext[int, int, error], _ ConsumerMessage, r ResultContext[struct{}, int, int, error]) error {
		r.SetResultCallback("id", func(_ context.Context, _ StreamContext[int, int, error], _ struct{}, value int) bool {
			received = append(received, value)
			r.Done()
			return true
		})
		sc.Collect(expired, 1)
		sc.Collect(ctx, 2)
		return nil
	}
	second, stop := context.WithCancel(runtime.WithStreamId(t.Context(), "shared"))
	defer stop()
	process(second, ConsumerMessage{})

	if len(received) != 1 || received[0] != 2 {
		t.Fatalf("second request received %v, want only its own result 2", received)
	}
}
