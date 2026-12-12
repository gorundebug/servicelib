package runtime

import (
	"slices"
	"testing"

	"github.com/gorundebug/servicelib/runtime/config"
	"github.com/gorundebug/servicelib/runtime/environment/log"
)

func TestConfigListenersObserveAcceptedSnapshot(t *testing.T) {
	app := &ServiceApp{log: log.NoopLogger{}}
	app.environment = app
	initial := &config.RuntimeConfig{}
	next := &config.RuntimeConfig{}
	app.config.Store(initial)
	var calls []string
	app.RegisterConfigListener(func(snapshot *config.RuntimeConfig) {
		if snapshot != next || app.RuntimeConfig() != snapshot {
			t.Fatal("listener must observe the newly installed snapshot")
		}
		calls = append(calls, "first")
		app.RegisterConfigListener(func(*config.RuntimeConfig) { calls = append(calls, "late") })
	})
	app.RegisterConfigListener(func(*config.RuntimeConfig) { panic("observer failure") })
	app.RegisterConfigListener(func(*config.RuntimeConfig) { calls = append(calls, "last") })
	if len(calls) != 0 || app.RuntimeConfig() != initial {
		t.Fatal("registration must not replay or replace the initial snapshot")
	}
	app.updateConfig(t.Context(), next)
	if !slices.Equal(calls, []string{"first", "last"}) {
		t.Fatalf("callback failure or registration changed this delivery: %v", calls)
	}
	calls = nil
	app.updateConfig(t.Context(), next)
	if !slices.Equal(calls, []string{"first", "last", "late"}) {
		t.Fatalf("new listener must join the next delivery: %v", calls)
	}
	app.closeConfigListeners()
	calls = nil
	app.updateConfig(t.Context(), next)
	if len(calls) != 0 {
		t.Fatal("listeners invoked after shutdown")
	}
}

func TestConfigListenerShutdownWaitsForDelivery(t *testing.T) {
	app := &ServiceApp{log: log.NoopLogger{}}
	app.environment = app
	entered, release, delivered := make(chan struct{}), make(chan struct{}), make(chan struct{})
	app.RegisterConfigListener(func(*config.RuntimeConfig) {
		close(entered)
		<-release
		close(delivered)
	})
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
