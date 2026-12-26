package runtime

import (
	"strings"
	"sync"
	"testing"

	"github.com/gorundebug/servicelib/api"
	"github.com/gorundebug/servicelib/runtime/config"
	"github.com/gorundebug/servicelib/runtime/environment"
)

type callStream struct {
	RuntimeStream
	cfg config.StreamConfig
}

func (s callStream) GetConfig() config.StreamConfig { return s.cfg }

type callEntry struct{ cfg config.StreamConfig }

func (e callEntry) GetConfig() config.StreamConfig { return e.cfg }

// callGraph has an input, a decision that is the body of nothing, and two
// entries: search -> searchStep -> search and price -> priceStep -> price.
// recover consumes the error output of searchStep.
type callGraph struct {
	app                                        *ServiceApp
	input                                      *config.InputStreamConfig
	decide, searchStep, priceStep, recoverStep *config.MapStreamConfig
	search, price                              *config.SubStreamConfig
	endpoint                                   *config.HttpEndpointConfig
}

func newCallGraph(t *testing.T) *callGraph {
	t.Helper()
	g := &callGraph{
		app:         &ServiceApp{},
		input:       &config.InputStreamConfig{ID: 1, Name: "Orders", IdEndpoint: 40},
		decide:      &config.MapStreamConfig{ID: 2, Name: "Decide"},
		search:      &config.SubStreamConfig{ID: 3, Name: "Search"},
		searchStep:  &config.MapStreamConfig{ID: 4, Name: "Search Step"},
		price:       &config.SubStreamConfig{ID: 5, Name: "Price"},
		priceStep:   &config.MapStreamConfig{ID: 6, Name: "Price Step"},
		recoverStep: &config.MapStreamConfig{ID: 7, Name: "Recover"},
		endpoint:    &config.HttpEndpointConfig{ID: 40, Name: "Create Order"},
	}
	cfg, err := config.NewRuntimeConfig(&accessConfig{stream: g.decide})
	if err != nil {
		t.Fatal(err)
	}
	g.app.environment = g.app
	g.app.config.Store(cfg)
	g.app.streams = make(map[int]RuntimeStream)
	for _, stream := range []config.StreamConfig{g.input, g.decide, g.search, g.searchStep, g.price, g.priceStep, g.recoverStep} {
		g.app.streams[stream.GetID()] = callStream{cfg: stream}
	}
	for _, link := range [][2]int{{1, 2}, {3, 4}, {4, 3}, {5, 6}, {6, 5}, {-4, 7}} {
		g.app.registerLinkInfo(config.LinkID{From: link[0], To: link[1]}, nil)
	}
	return g
}

func (g *callGraph) call(caller config.StreamConfig, entry config.StreamConfig) {
	StreamMakerEnvironment(g.app, caller).RegisterSubStreamCall(callEntry{entry})
}

func requireCallFailure(t *testing.T, err error, parts ...string) {
	t.Helper()
	if err == nil {
		t.Fatal("expected an error")
	}
	for _, part := range parts {
		if !strings.Contains(err.Error(), part) {
			t.Fatalf("%q does not mention %q", err, part)
		}
	}
}

func TestSubStreamCallsRegisterCallersConcurrently(t *testing.T) {
	g := newCallGraph(t)
	var makers sync.WaitGroup
	makers.Add(3)
	go func() { defer makers.Done(); g.call(g.decide, g.search) }()
	go func() { defer makers.Done(); g.call(g.searchStep, g.price) }()
	go func() {
		defer makers.Done()
		EndpointMakerEnvironment(g.app, g.input, g.endpoint).RegisterSubStreamCall(callEntry{g.search})
	}()
	makers.Wait()
	if err := FinishSubStreamCalls(g.app); err != nil {
		t.Fatal(err)
	}
	endpointID := g.input.IdEndpoint
	streams := []api.Stream{{Id: 1, IdEndpoint: &endpointID}, {Id: 2}, {Id: 4}}
	endpoints := []api.Endpoint{{Id: 40}}
	g.app.addSubStreamCalls(streams, endpoints)
	if streams[0].IdCalls != nil || endpoints[0].IdCalls == nil || (*endpoints[0].IdCalls)[0] != 3 {
		t.Fatal("the call of an endpoint function belongs to its endpoint")
	}
	if (*streams[1].IdCalls)[0] != 3 || (*streams[2].IdCalls)[0] != 5 {
		t.Fatal("the exported graph lost a call")
	}
}

func TestSubStreamCallsRejectMistakes(t *testing.T) {
	tests := map[string]struct {
		register func(*callGraph)
		parts    []string
	}{
		"service environment": {func(g *callGraph) { g.app.RegisterSubStreamCall(callEntry{g.search}) }, []string{"function maker"}},
		"no entry": {func(g *callGraph) {
			var entry environment.SubStreamEntry
			StreamMakerEnvironment(g.app, g.decide).RegisterSubStreamCall(entry)
		}, []string{`"Decide"`, "without a SubStream"}},
		"twice":                   {func(g *callGraph) { g.call(g.decide, g.search); g.call(g.decide, g.search) }, []string{`"Decide"`, `"Search"`, "twice"}},
		"not an entry":            {func(g *callGraph) { g.call(g.decide, g.searchStep) }, []string{`"Search Step"`, "not a SubStream"}},
		"foreign entry":           {func(g *callGraph) { g.call(g.decide, &config.SubStreamConfig{ID: 90, Name: "Other"}) }, []string{`"Other"`, "not a SubStream"}},
		"foreign caller":          {func(g *callGraph) { g.call(&config.MapStreamConfig{ID: 91, Name: "Ghost"}, g.search) }, []string{`"Ghost"`, "not in the graph"}},
		"itself":                  {func(g *callGraph) { g.call(g.searchStep, g.search) }, []string{"cycle: Search -> Search"}},
		"through an error output": {func(g *callGraph) { g.call(g.recoverStep, g.search) }, []string{"cycle: Search -> Search"}},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			g := newCallGraph(t)
			test.register(g)
			requireCallFailure(t, FinishSubStreamCalls(g.app), test.parts...)
		})
	}
	g := newCallGraph(t)
	g.call(g.searchStep, g.price)
	g.call(g.priceStep, g.search)
	requireCallFailure(t, FinishSubStreamCalls(g.app), "cycle: Price -> Search -> Price")
}

func TestSubStreamCallAfterTheGraphIsBuiltPanics(t *testing.T) {
	g := newCallGraph(t)
	if err := FinishSubStreamCalls(g.app); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if recover() == nil {
			t.Fatal("a late registration must not be ignored")
		}
	}()
	g.call(g.decide, g.search)
}
