// Package pendingrequest finds the request that waits for a pipeline result.
package pendingrequest

import (
	"context"
	"fmt"
	"slices"
	"sync"

	"github.com/gorundebug/servicelib/runtime"
	"github.com/gorundebug/servicelib/runtime/environment/log"
)

// Endpoint is the source endpoint which receives the results.
type Endpoint interface {
	GetName() string
	GetRuntimeEnvironment() runtime.RuntimeEnvironment
}

// Requests holds the messages of one source endpoint that wait for a result.
//
// Several messages of one upstream request carry the same stream ID, so the ID
// alone does not identify a request. Bind stores the request itself in the
// context, and a result finds exactly the request it belongs to. A reply which
// comes back through another transport has a new context: it is matched by the
// stream ID, provided that only one request waits with this ID.
type Requests[R any] struct {
	mu       sync.Mutex
	byStream map[string][]*R
}

// Bind registers the request and returns the context its messages must use.
func (p *Requests[R]) Bind(ctx context.Context, streamID string, request *R) context.Context {
	p.mu.Lock()
	if p.byStream == nil {
		p.byStream = make(map[string][]*R)
	}
	p.byStream[streamID] = append(p.byStream[streamID], request)
	p.mu.Unlock()
	return context.WithValue(ctx, p, request)
}

// Remove forgets a finished request. Late results no longer find it.
func (p *Requests[R]) Remove(streamID string, request *R) {
	p.mu.Lock()
	defer p.mu.Unlock()
	requests := p.byStream[streamID]
	if index := slices.Index(requests, request); index >= 0 {
		requests = slices.Delete(requests, index, index+1)
	}
	if len(requests) == 0 {
		delete(p.byStream, streamID)
	} else {
		p.byStream[streamID] = requests
	}
}

// Find returns the waiting request for a result, or nil when there is none.
func (p *Requests[R]) Find(ctx context.Context, endpoint Endpoint) *R {
	bound, isBound := ctx.Value(p).(*R)
	id, ok := runtime.StreamIdFromContext(ctx)
	if !ok {
		return nil
	}
	p.mu.Lock()
	requests := p.byStream[id.GetID()]
	var found *R
	switch {
	case isBound:
		if slices.Contains(requests, bound) {
			found = bound
		}
	case len(requests) == 1:
		found = requests[0]
	}
	waiting := len(requests)
	p.mu.Unlock()
	if !isBound && waiting > 1 {
		endpoint.GetRuntimeEnvironment().Log().Error(ctx, fmt.Sprintf("result cannot be matched: %d requests wait with the same stream ID", waiting),
			log.Str("endpoint", endpoint.GetName()), log.Str("stream_id", id.GetID()))
	}
	return found
}
