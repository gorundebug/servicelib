package runtime

import (
	"context"
	"fmt"
	"strconv"

	"github.com/gorundebug/servicelib/runtime/config"
	"github.com/gorundebug/servicelib/runtime/environment"
	"github.com/gorundebug/servicelib/runtime/environment/log"
	"github.com/gorundebug/servicelib/runtime/environment/metrics"
)

type configListenerOwner struct {
	kind, name        string
	id                int
	initialGeneration uint64
}

type makerEnvironment struct {
	environment.ServiceEnvironment
	runtime ServiceExecutionRuntime
	owner   configListenerOwner
	caller  substreamCaller
}

func (env *makerEnvironment) RegisterConfigListener(listener environment.ConfigListener) {
	env.runtime.registerConfigListener(env.owner, listener)
}

// StreamMakerEnvironment binds listener identity to the concrete config passed
// to this maker. It does not expose runtime configuration to business code.
func StreamMakerEnvironment(env RuntimeEnvironment, cfg config.StreamConfig) environment.ServiceEnvironment {
	return &makerEnvironment{env, env.GetRuntime(), configListenerOwner{"stream", cfg.GetName(), cfg.GetID(), env.RuntimeConfig().Generation()}, substreamCaller{cfg.GetID(), cfg.GetName()}}
}

// EndpointMakerEnvironment binds listeners to the endpoint and SubStream calls
// to the stream that this maker serves: several streams can share an endpoint.
func EndpointMakerEnvironment(env RuntimeEnvironment, stream config.StreamConfig, cfg config.EndpointConfig) environment.ServiceEnvironment {
	return &makerEnvironment{env, env.GetRuntime(), configListenerOwner{"endpoint", cfg.GetName(), cfg.GetID(), env.RuntimeConfig().Generation()}, substreamCaller{stream.GetID(), stream.GetName()}}
}

type configListenerRegistration struct {
	owner                        configListenerOwner
	index                        int
	callback                     environment.ConfigListener
	success, failure, panicCount metrics.Int64Counter
	applyPanic                   metrics.Int64Counter
	observed, applied            metrics.Int64Gauge
	metricErrors                 []error
}

func (app *ServiceApp) registerConfigListener(owner configListenerOwner, listener environment.ConfigListener) {
	if listener == nil {
		panic("nil config listener")
	}
	app.configListenersMu.Lock()
	defer app.configListenersMu.Unlock()
	if app.configListenersClosed {
		panic("config listener registered after service stop")
	}
	entry := &configListenerRegistration{owner: owner, callback: listener}
	for _, existing := range app.configListeners {
		if existing.owner.kind == owner.kind && existing.owner.id == owner.id {
			entry.index++
		}
	}
	if m := app.Metrics(); m != nil {
		service := ""
		if snapshot := app.config.Load(); snapshot != nil {
			if cfg := snapshot.GetServiceConfigByID(app.id); cfg != nil {
				service = cfg.Name
			}
		}
		scope := m.Scope("service", metrics.Labels{"service": service, "node_kind": owner.kind, "node": owner.name, "node_id": strconv.Itoa(owner.id), "listener": strconv.Itoa(entry.index)})
		var err error
		entry.success, err = scope.Counter("config_listener_updates_total", "Configuration listener update outcomes", metrics.Labels{"phase": "apply", "event": "success"})
		entry.metricError(err)
		entry.failure, err = scope.Counter("config_listener_updates_total", "Configuration listener update outcomes", metrics.Labels{"phase": "verify", "event": "error"})
		entry.metricError(err)
		entry.panicCount, err = scope.Counter("config_listener_updates_total", "Configuration listener update outcomes", metrics.Labels{"phase": "verify", "event": "panic"})
		entry.metricError(err)
		entry.applyPanic, err = scope.Counter("config_listener_updates_total", "Configuration listener update outcomes", metrics.Labels{"phase": "apply", "event": "panic"})
		entry.metricError(err)
		entry.observed, err = scope.Gauge("config_listener_observed_generation", "Latest configuration generation delivered to this listener", nil)
		entry.metricError(err)
		entry.applied, err = scope.Gauge("config_listener_applied_generation", "Last configuration generation accepted by this listener", nil)
		entry.metricError(err)
		if entry.observed != nil {
			entry.observed.Set(int64(owner.initialGeneration))
		}
		if entry.applied != nil {
			entry.applied.Set(int64(owner.initialGeneration))
		}
	}
	app.configListeners = append(app.configListeners, entry)
}

func (entry *configListenerRegistration) metricError(err error) {
	if err != nil {
		entry.metricErrors = append(entry.metricErrors, err)
	}
}

func (entry *configListenerRegistration) verify(ctx context.Context, cfg *config.RuntimeConfig, logger log.Logger) bool {
	fields := []log.Field{log.Str("node_kind", entry.owner.kind), log.Str("node", entry.owner.name), log.Int("node_id", entry.owner.id), log.Int("listener", entry.index), log.Int64("generation", int64(cfg.Generation()))}
	for _, err := range entry.metricErrors {
		logger.Error(ctx, "config listener metric registration failed", append(fields, log.Err(err))...)
	}
	entry.metricErrors = nil
	if entry.observed != nil {
		entry.observed.Set(int64(cfg.Generation()))
	}
	var failure error
	panicked := false
	func() {
		defer func() {
			if value := recover(); value != nil {
				panicked = true
				failure = fmt.Errorf("config listener panicked: %v", value)
			}
		}()
		failure = entry.callback.VerifyConfig(cfg)
	}()
	if failure != nil {
		counter := entry.failure
		if panicked {
			counter = entry.panicCount
		}
		if counter != nil {
			counter.Inc(ctx)
		}
		logger.Error(ctx, "config listener rejected snapshot", append(fields, log.Err(failure))...)
		return false
	}
	return true
}

func (entry *configListenerRegistration) apply(ctx context.Context, cfg *config.RuntimeConfig, logger log.Logger) {
	defer func() {
		if failure := recover(); failure != nil {
			if entry.applyPanic != nil {
				entry.applyPanic.Inc(ctx)
			}
			logger.Error(ctx, "ApplyConfig violated its infallible contract", log.Str("node_kind", entry.owner.kind), log.Str("node", entry.owner.name), log.Int("node_id", entry.owner.id), log.Int("listener", entry.index), log.Int64("generation", int64(cfg.Generation())), log.Err(fmt.Errorf("%v", failure)))
			panic(failure)
		}
	}()
	entry.callback.ApplyConfig(cfg)
}

// recordApplied runs only after every participant has completed ApplyConfig.
// Telemetry is deliberately outside the pointer-swap commit pass.
func (entry *configListenerRegistration) recordApplied(ctx context.Context, cfg *config.RuntimeConfig) {
	if entry.applied != nil {
		entry.applied.Set(int64(cfg.Generation()))
	}
	if entry.success != nil {
		entry.success.Inc(ctx)
	}
}
