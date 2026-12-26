package runtime

import (
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/gorundebug/servicelib/api"
	"github.com/gorundebug/servicelib/runtime/config"
	"github.com/gorundebug/servicelib/runtime/environment"
)

// substreamCaller is the stream whose function a maker builds. The generated
// code binds it to the maker environment.
type substreamCaller struct {
	id   int
	name string
}

type substreamCall struct {
	caller, entry substreamCaller
}

// substreamCalls collects the calls declared by the makers of one graph.
// Makers run concurrently.
type substreamCalls struct {
	mu       sync.Mutex
	calls    []substreamCall
	failures []error
	finished bool
}

func (env *makerEnvironment) RegisterSubStreamCall(entry environment.SubStreamEntry) {
	env.runtime.registerSubStreamCall(&env.caller, entry)
}

// RegisterSubStreamCall reports an error when the graph is finished: the
// service environment does not know which stream calls the entry.
func (app *ServiceApp) RegisterSubStreamCall(entry environment.SubStreamEntry) {
	app.registerSubStreamCall(nil, entry)
}

func (app *ServiceApp) registerSubStreamCall(caller *substreamCaller, entry environment.SubStreamEntry) {
	registry := &app.substreamCalls
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.finished {
		panic("SubStream call registered after the graph was built")
	}
	fail := func(err error) { registry.failures = append(registry.failures, err) }
	if caller == nil {
		fail(errors.New("RegisterSubStreamCall needs the environment passed to a function maker: the service environment has no calling stream"))
		return
	}
	var entryConfig config.StreamConfig
	if entry != nil {
		entryConfig = entry.GetConfig()
	}
	if entryConfig == nil {
		fail(fmt.Errorf("stream %q registers a call without a SubStream", caller.name))
		return
	}
	call := substreamCall{caller: *caller, entry: substreamCaller{id: entryConfig.GetID(), name: entryConfig.GetName()}}
	for _, existing := range registry.calls {
		if existing.caller.id == call.caller.id && existing.entry.id == call.entry.id {
			fail(fmt.Errorf("stream %q registers the call of SubStream %q twice", call.caller.name, call.entry.name))
			return
		}
	}
	registry.calls = append(registry.calls, call)
}

// FinishSubStreamCalls closes the registration and validates the calls against
// the complete graph. Generated code calls it once, after all links exist.
func FinishSubStreamCalls(env RuntimeEnvironment) error {
	return env.GetRuntime().finishSubStreamCalls()
}

func (app *ServiceApp) finishSubStreamCalls() error {
	registry := &app.substreamCalls
	registry.mu.Lock()
	defer registry.mu.Unlock()
	registry.finished = true
	failures := append([]error(nil), registry.failures...)
	entries := make(map[int]bool)
	for id, stream := range app.streams {
		entries[id] = stream.GetConfig().GetType() == api.TransformationTypeSubStream
	}
	for _, call := range registry.calls {
		if _, exists := app.streams[call.caller.id]; !exists {
			failures = append(failures, fmt.Errorf("stream %q that calls SubStream %q is not in the graph", call.caller.name, call.entry.name))
		}
		if !entries[call.entry.id] {
			failures = append(failures, fmt.Errorf("stream %q calls %q, which is not a SubStream of this graph", call.caller.name, call.entry.name))
		}
	}
	if len(failures) == 0 {
		if cycle := app.substreamCallCycle(registry.calls); cycle != nil {
			failures = append(failures, fmt.Errorf("SubStream calls form a cycle: %s", strings.Join(cycle, " -> ")))
		}
	}
	if len(failures) != 0 {
		return fmt.Errorf("invalid SubStream calls: %w", errors.Join(failures...))
	}
	return nil
}

// substreamCallCycle follows calls between entries. The body of an entry is
// everything reachable from it before another entry or an Input; the link that
// returns the result to the entry is not a call.
func (app *ServiceApp) substreamCallCycle(calls []substreamCall) []string {
	consumers := make(map[int][]int)
	for _, link := range app.runtimeLinks {
		// The error output of a stream has the negated ID of that stream.
		from := link.From
		if from < 0 {
			from = -from
		}
		consumers[from] = append(consumers[from], link.To)
	}
	callsByStream := make(map[int][]substreamCaller)
	for _, call := range calls {
		callsByStream[call.caller.id] = append(callsByStream[call.caller.id], call.entry)
	}
	called := func(entry int) []substreamCaller {
		var result []substreamCaller
		visited := make(map[int]bool)
		pending := append([]int(nil), consumers[entry]...)
		for len(pending) != 0 {
			id := pending[len(pending)-1]
			pending = pending[:len(pending)-1]
			stream := app.streams[id]
			if visited[id] || stream == nil {
				continue
			}
			visited[id] = true
			if kind := stream.GetConfig().GetType(); kind == api.TransformationTypeSubStream || kind == api.TransformationTypeInput {
				continue
			}
			result = append(result, callsByStream[id]...)
			pending = append(pending, consumers[id]...)
		}
		return result
	}
	done := make(map[int]bool)
	var visit func(substreamCaller, []substreamCaller) []string
	visit = func(entry substreamCaller, active []substreamCaller) []string {
		for index, previous := range active {
			if previous.id == entry.id {
				names := make([]string, 0, len(active)-index+1)
				for _, step := range active[index:] {
					names = append(names, step.name)
				}
				return append(names, entry.name)
			}
		}
		if done[entry.id] {
			return nil
		}
		for _, next := range called(entry.id) {
			if cycle := visit(next, append(active, entry)); cycle != nil {
				return cycle
			}
		}
		done[entry.id] = true
		return nil
	}
	for _, call := range calls {
		if cycle := visit(call.entry, nil); cycle != nil {
			return cycle
		}
	}
	return nil
}

// addSubStreamCalls writes the registered calls into the exported graph. The
// function behind a stream with an endpoint belongs to that endpoint.
func (app *ServiceApp) addSubStreamCalls(streams []api.Stream, endpoints []api.Endpoint) {
	registry := &app.substreamCalls
	registry.mu.Lock()
	defer registry.mu.Unlock()
	add := func(ids **[]int, id int) {
		if *ids == nil {
			*ids = &[]int{}
		}
		for _, existing := range **ids {
			if existing == id {
				return
			}
		}
		**ids = append(**ids, id)
	}
	for _, call := range registry.calls {
		for index := range streams {
			if streams[index].Id != call.caller.id {
				continue
			}
			if streams[index].IdEndpoint == nil {
				add(&streams[index].IdCalls, call.entry.id)
				continue
			}
			for position := range endpoints {
				if endpoints[position].Id == *streams[index].IdEndpoint {
					add(&endpoints[position].IdCalls, call.entry.id)
				}
			}
		}
	}
}
