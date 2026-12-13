package runtime

import (
	"reflect"
	"testing"

	"github.com/gorundebug/servicelib/runtime/config"
	"github.com/gorundebug/servicelib/runtime/environment"
	"github.com/gorundebug/servicelib/runtime/environment/log"
)

func TestBusinessInterfacesDoNotExposeRuntimeConfiguration(t *testing.T) {
	for _, check := range []struct {
		typ    reflect.Type
		method string
	}{
		{reflect.TypeFor[Stream](), "GetConfig"},
		{reflect.TypeFor[environment.ServiceEnvironment](), "RuntimeConfig"},
		{reflect.TypeFor[environment.ServiceEnvironment](), "ServiceConfig"},
		{reflect.TypeFor[environment.ServiceEnvironment](), "ServiceContext"},
	} {
		if _, ok := check.typ.MethodByName(check.method); ok {
			t.Fatalf("%s exposes %s", check.typ, check.method)
		}
	}
	if _, ok := reflect.TypeFor[RuntimeStream]().MethodByName("GetConfig"); !ok {
		t.Fatal("runtime stream lost its configuration access")
	}
	if _, ok := reflect.TypeFor[RuntimeEnvironment]().MethodByName("RuntimeConfig"); !ok {
		t.Fatal("runtime environment lost its configuration access")
	}
}

type accessConfig struct {
	testConnectorConfig
	stream *config.MapStreamConfig
}

func (c *accessConfig) GetStreams() []config.StreamConfig { return []config.StreamConfig{c.stream} }

func TestInternalStreamAndPublicListenerObserveReload(t *testing.T) {
	app := &ServiceApp{log: log.NoopLogger{}}
	app.environment = app
	initial := &config.MapStreamConfig{ID: 7, Name: "map"}
	next := &config.MapStreamConfig{ID: 7, Name: "map"}
	build := func(sc *config.MapStreamConfig) *config.RuntimeConfig {
		rc, err := config.NewRuntimeConfig(&accessConfig{stream: sc})
		if err != nil {
			t.Fatal(err)
		}
		return rc
	}
	app.config.Store(build(initial))
	stream := &ServiceStream[int]{id: 7, environment: app}
	var public environment.ServiceEnvironment = app
	calls := 0
	public.RegisterConfigListener(environment.ConfigListenerFuncs{Verify: func(*config.RuntimeConfig) error { return nil }, Apply: func(snapshot *config.RuntimeConfig) {
		calls++
		if snapshot.GetStreamConfigByID(7) != next || stream.GetConfig() != next {
			t.Fatal("listener and runtime must see the same accepted snapshot")
		}
	}})
	if stream.GetConfig() != initial || calls != 0 {
		t.Fatal("initial state changed")
	}
	app.updateConfig(t.Context(), build(next))
	if stream.GetConfig() != next || calls != 1 {
		t.Fatal("reload lost runtime configuration or listener notification")
	}
}
