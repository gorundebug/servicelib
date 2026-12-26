/*
 * Copyright (c) 2024 Sergey Alexeev
 * Email: sergeyalexeev@yahoo.com
 *
 *  Licensed under the MIT License. See the [LICENSE](https://opensource.org/licenses/MIT) file for details.
 */

package environment

import (
	"context"
	"time"

	"github.com/gorundebug/servicelib/runtime/config"
	"github.com/gorundebug/servicelib/runtime/environment/log"
	"github.com/gorundebug/servicelib/runtime/environment/metrics"
	"github.com/gorundebug/servicelib/runtime/environment/tracing"
)

// DelayPool is the interface for a delay task scheduler.
// Implement it in ServiceDependencies.DelayPool to replace the default goroutine-per-task pool.
type DelayPool interface {
	Start(ctx context.Context) error
	Stop(ctx context.Context)
	Delay(ctx context.Context, deadline time.Duration, fn func()) error
}

type ServiceDependencies interface {
	MetricsEngine(ctx context.Context, cfg *config.ServiceConfig, env ServiceEnvironment) (metrics.MetricsEngine, error)
	TracingEngine(ctx context.Context, cfg *config.ServiceConfig, env ServiceEnvironment) (tracing.TracingEngine, error)
	LogsEngine(ctx context.Context, cfg *config.ServiceConfig, env ServiceEnvironment) (log.LogsEngine, error)
	// DelayPool returns a custom delay pool, or nil to use the default goroutine-per-task pool.
	DelayPool(ctx context.Context, cfg *config.ServiceConfig, env ServiceEnvironment) (DelayPool, error)
}

type Lifecycle interface {
	Start(ctx context.Context) error
	Stop(ctx context.Context)
}

// ConfigListener is a synchronous two-phase configuration participant.
// VerifyConfig purely validates without retaining preparation.
// ApplyConfig repeats deterministic parsing and safely publishes node state.
// See RegisterConfigListener for guarantees and developer responsibilities.
// See docs/config-listener-contract.md for the mandatory cross-SDK contract.
type ConfigListener interface {
	VerifyConfig(*config.RuntimeConfig) error
	ApplyConfig(cfg *config.RuntimeConfig)
}

// ConfigListenerFuncs adapts callbacks to the two-phase contract.
type ConfigListenerFuncs struct {
	Verify func(*config.RuntimeConfig) error
	Apply  func(*config.RuntimeConfig)
}

func (f ConfigListenerFuncs) VerifyConfig(cfg *config.RuntimeConfig) error { return f.Verify(cfg) }
func (f ConfigListenerFuncs) ApplyConfig(cfg *config.RuntimeConfig)        { f.Apply(cfg) }

// ServiceEnvironment is the business-facing environment. Makers receive their
// initial typed configuration directly; listeners observe subsequent reloads.
// SubStreamEntry identifies a callable SubStream. The accessors of a generated
// service return values that implement it.
type SubStreamEntry interface {
	GetConfig() config.StreamConfig
}

type ServiceEnvironment interface {
	// Register a synchronous service-lifetime listener; no initial replay.
	// VerifyConfig is pure: validate without active-state mutation, external resource
	// creation or retained preparation. All listeners verify before any apply;
	// any verification error/panic rejects the candidate without application.
	// ApplyConfig receives the same immutable candidate and may repeat deterministic
	// parsing. It has no error return and must not fail. The developer owns atomic
	// publication within the node and resource lifetimes. No cleanup/rollback hooks
	// or request-wide generation consistency are provided. Never silently ignore an
	// unexpected apply failure; it is a programming contract violation.
	// See docs/config-listener-contract.md.
	// Example (parseSettings is pure and reads only cfg):
	//   env.RegisterConfigListener(ConfigListenerFuncs{
	//     Verify: func(cfg *config.RuntimeConfig) error { _, err := parseSettings(cfg); return err },
	//     Apply: func(cfg *config.RuntimeConfig) {
	//       settings, err := parseSettings(cfg)
	//       if err != nil { panic(err) } // contract violation; never silently return
	//       state.Store(settings) // atomic.Pointer; readers Load once per operation
	//     },
	//   })
	RegisterConfigListener(listener ConfigListener)
	// RegisterSubStreamCall declares that the function built by this maker calls
	// a SubStream. Use the environment that the maker received: it knows the
	// calling stream. Pass the value returned by the service accessor, next to
	// the place that puts it into the Dependencies of the function.
	// The graph is validated when it is complete; a mistake stops the startup.
	RegisterSubStreamCall(entry SubStreamEntry)
	ServiceName() string
	Metrics() metrics.Metrics
	Tracing() tracing.Tracing
	Log() log.Logger
	ServiceDependencies() ServiceDependencies
}
