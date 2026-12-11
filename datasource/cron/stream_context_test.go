package cron

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/gorundebug/servicelib/operators"
	"github.com/gorundebug/servicelib/runtime"
	"github.com/gorundebug/servicelib/runtime/config"
	"github.com/gorundebug/servicelib/runtime/environment/log"
	"github.com/gorundebug/servicelib/runtime/environment/metrics"
	"github.com/gorundebug/servicelib/runtime/environment/tracing"
	"github.com/gorundebug/servicelib/runtime/serde"
)

type scheduleContextConfig struct {
	config.Config
	input config.InputStreamConfig
}

func (*scheduleContextConfig) GetServices() []*config.ServiceConfig {
	return []*config.ServiceConfig{{
		ID:   1,
		Name: "schedule-context-test",
	}}
}
func (c *scheduleContextConfig) GetStreams() []config.StreamConfig {
	return []config.StreamConfig{&c.input}
}
func (*scheduleContextConfig) GetDataConnectors() []config.DataConnectorConfig { return nil }
func (*scheduleContextConfig) GetEndpoints() []config.EndpointConfig           { return nil }
func (*scheduleContextConfig) GetPools() []*config.PoolConfig                  { return nil }
func (*scheduleContextConfig) GetLinks() []*config.LinkConfig                  { return nil }
func (*scheduleContextConfig) GetModules() []*config.ModuleConfig              { return nil }
func (*scheduleContextConfig) GetTypes() []*config.TypeConfig                  { return nil }

type scheduleContextEnvironment struct{ runtime.ServiceApp }

func (*scheduleContextEnvironment) Metrics() metrics.Metrics {
	return (metrics.NoopMetricsEngine{}).Metrics()
}
func (*scheduleContextEnvironment) Tracing() tracing.Tracing { return nil }
func (*scheduleContextEnvironment) Log() log.Logger          { return log.NoopLogger{} }
func (*scheduleContextEnvironment) GetSerde(reflect.Type) (serde.Serializer, error) {
	return nil, errors.New("schedule unit fixture uses local values, not serialization")
}

// Real isolated input/configuration metadata, not a nil stream/environment.
// Tests may independently control result arrival to exercise native correlation.
func newTestScheduleBase(t *testing.T) *runtime.DataSourceEndpointConsumer[string, string, error] {
	t.Helper()
	cfg := &scheduleContextConfig{
		input: config.InputStreamConfig{
			ID:         1,
			Name:       "Scheduled Work",
			Pipeline:   "schedule-context-test",
			IdService:  1,
			Properties: map[string]interface{}{"requestBudgetMs": 1000},
		},
	}
	rc, err := config.NewRuntimeConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	env := &scheduleContextEnvironment{}
	if err := env.InitIsolatedGraphRuntime(rc, env, 1); err != nil {
		t.Fatal(err)
	}
	stream, err := operators.MakeInputStream[string, string, error](&cfg.input, env)
	if err != nil {
		t.Fatal(err)
	}
	return runtime.MakeDataSourceEndpointConsumer[string, string, error](nil, stream)
}

// Test adapter convenience only: callbacks still implement the complete public
// endpoint contract; no compatibility adapter exists in the SDK implementation.
func (f cancellationScheduleFunction) BeginRequest(ctx context.Context, _ StreamContext[string, string, error]) (context.Context, struct{}, error) {
	return ctx, struct{}{}, nil
}
func (f cancellationScheduleFunction) ConsumeMessage(ctx context.Context, sc StreamContext[string, string, error], _ struct{}, trigger runtime.ScheduleTrigger) error {
	f(ctx, trigger, runtime.CollectFunc[string](sc.Collect))
	return nil
}
func (f cancellationScheduleFunction) EndRequest(context.Context, StreamContext[string, string, error], error, struct{}) {
}

func (*scheduleFunctionProbe) BeginRequest(ctx context.Context, _ StreamContext[string, string, error]) (context.Context, struct{}, error) {
	return ctx, struct{}{}, nil
}
func (*scheduleFunctionProbe) EndRequest(context.Context, StreamContext[string, string, error], error, struct{}) {
}
