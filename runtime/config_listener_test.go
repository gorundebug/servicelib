package runtime

import (
	"errors"
	"github.com/gorundebug/servicelib/runtime/config"
	"github.com/gorundebug/servicelib/runtime/environment"
	"github.com/gorundebug/servicelib/runtime/environment/log"
	"github.com/gorundebug/servicelib/runtime/environment/metrics"
	"github.com/gorundebug/servicelib/runtime/testmetrics"
	"slices"
	"testing"
)

func TestConfigListenerBarrier(t *testing.T) {
	for _, panicVerify := range []bool{false, true} {
		t.Run(map[bool]string{false: "error", true: "panic"}[panicVerify], func(t *testing.T) {
			app := &ServiceApp{log: log.NoopLogger{}}
			app.environment = app
			initial, next := &config.RuntimeConfig{}, &config.RuntimeConfig{}
			app.config.Store(initial)
			reject := true
			var calls []string
			for _, name := range []string{"first", "second"} {
				app.RegisterConfigListener(environment.ConfigListenerFuncs{
					Verify: func(cfg *config.RuntimeConfig) error {
						calls = append(calls, "verify:"+name)
						if cfg != next || app.RuntimeConfig() != initial {
							t.Fatal("verify must see old active state and candidate")
						}
						if name == "first" && reject {
							if panicVerify {
								panic("invalid")
							}
							return errors.New("invalid")
						}
						return nil
					},
					Apply: func(cfg *config.RuntimeConfig) {
						if cfg != next || app.RuntimeConfig() != next {
							t.Fatal("apply must receive verified candidate")
						}
						calls = append(calls, "apply:"+name)
					},
				})
			}
			if len(calls) != 0 {
				t.Fatal("initial replay")
			}
			if app.updateConfig(t.Context(), next) || app.RuntimeConfig() != initial {
				t.Fatal("rejected config published")
			}
			if !slices.Equal(calls, []string{"verify:first", "verify:second"}) {
				t.Fatal(calls)
			}
			calls = nil
			reject = false
			if !app.updateConfig(t.Context(), next) {
				t.Fatal("valid candidate rejected")
			}
			if !slices.Equal(calls, []string{"verify:first", "verify:second", "apply:first", "apply:second"}) {
				t.Fatal(calls)
			}
			app.closeConfigListeners()
			if app.updateConfig(t.Context(), initial) {
				t.Fatal("reload after close")
			}
		})
	}
}

func TestConfigListenerApplyPanicPropagates(t *testing.T) {
	app := &ServiceApp{log: log.NoopLogger{}}
	app.environment = app
	app.RegisterConfigListener(environment.ConfigListenerFuncs{Verify: func(*config.RuntimeConfig) error { return nil }, Apply: func(*config.RuntimeConfig) { panic("contract violation") }})
	defer func() {
		if recover() == nil {
			t.Fatal("apply panic swallowed")
		}
	}()
	app.updateConfig(t.Context(), &config.RuntimeConfig{})
}

func TestConfigListenerShutdownWaitsForDelivery(t *testing.T) {
	app := &ServiceApp{log: log.NoopLogger{}}
	app.environment = app
	entered, release, delivered := make(chan struct{}), make(chan struct{}), make(chan struct{})
	app.RegisterConfigListener(environment.ConfigListenerFuncs{Verify: func(*config.RuntimeConfig) error { return nil }, Apply: func(*config.RuntimeConfig) {
		close(entered)
		<-release
		close(delivered)
	}})
	updated := make(chan struct{})
	go func() { app.updateConfig(t.Context(), &config.RuntimeConfig{}); close(updated) }()
	<-entered
	closed := make(chan struct{})
	go func() {
		app.closeConfigListeners()
		select {
		case <-delivered:
		default:
			t.Error("shutdown returned while a listener still owned handler state")
		}
		close(closed)
	}()
	close(release)
	<-updated
	<-closed
}

func TestConfigListenerNodeIdentityAndGenerations(t *testing.T) {
	engine := testmetrics.New()
	app := &ServiceApp{log: log.NoopLogger{}, metrics: engine}
	app.environment = app
	node := &config.MapStreamConfig{ID: 7, Name: "map"}
	makeConfig := func() *config.RuntimeConfig {
		cfg, err := config.NewRuntimeConfig(&accessConfig{stream: node})
		if err != nil {
			t.Fatal(err)
		}
		return cfg
	}
	initial, candidate := makeConfig(), makeConfig()
	app.config.Store(initial)
	reject := true
	StreamMakerEnvironment(app, node).RegisterConfigListener(environment.ConfigListenerFuncs{
		Verify: func(*config.RuntimeConfig) error {
			if reject {
				return errors.New("bad settings")
			}
			return nil
		},
		Apply: func(*config.RuntimeConfig) {},
	})
	labels := metrics.Labels{"service": "", "node_kind": "stream", "node": "map", "node_id": "7", "listener": "0"}
	if app.updateConfig(t.Context(), candidate) {
		t.Fatal("accepted rejection")
	}
	if got := engine.Gauge("service_config_listener_observed_generation", labels).Value(); got != int64(candidate.Generation()) {
		t.Fatal(got)
	}
	if got := engine.Gauge("service_config_listener_applied_generation", labels).Value(); got != int64(initial.Generation()) {
		t.Fatal(got)
	}
	labels["phase"] = "verify"
	labels["event"] = "error"
	if got := engine.Counter("service_config_listener_updates_total", labels).Count(); got != 1 {
		t.Fatal(got)
	}
	delete(labels, "phase")
	delete(labels, "event")
	reject = false
	if !app.updateConfig(t.Context(), candidate) {
		t.Fatal("valid candidate rejected")
	}
	if got := engine.Gauge("service_config_listener_applied_generation", labels).Value(); got != int64(candidate.Generation()) {
		t.Fatal(got)
	}
}
