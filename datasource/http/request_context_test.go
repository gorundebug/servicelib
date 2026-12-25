package http

import (
	"context"
	nethttp "net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gorundebug/servicelib/runtime"
	"github.com/gorundebug/servicelib/runtime/store"
)

type requestContextEndpoint struct{ runtime.InputEndpoint }

func (*requestContextEndpoint) OnRequestStart(context.Context) time.Time       { return time.Time{} }
func (*requestContextEndpoint) OnRequestEnd(context.Context, time.Time, error) {}
func (*requestContextEndpoint) OnPendingAdd(context.Context, string)           {}
func (*requestContextEndpoint) OnPendingRemove(context.Context, string)        {}
func (*requestContextEndpoint) OnBeginRequestFailed(context.Context, error)    {}

// requestContextHandler calls Done only when complete is set, so otherwise
// nothing but the request context can end the wait.
type requestContextHandler struct {
	EndpointHandler[int, int, int, int, int, error]
	timeout  time.Duration
	complete bool
	consumed chan struct{}
	ended    chan error
	ctx      context.Context
}

func (h *requestContextHandler) BeginRequest(ctx context.Context, _ StreamContext[int, int, error], _ HandlerData) (context.Context, int, error) {
	if h.timeout > 0 {
		ctx, _ = context.WithTimeout(ctx, h.timeout) //nolint:govet // the deadline itself is under test
	}
	h.ctx = ctx
	return ctx, 0, nil
}

func (h *requestContextHandler) ConsumeMessage(_ context.Context, _ StreamContext[int, int, error], _ int, _ HandlerData, result ResultContext[int, int, int, int, int, error]) error {
	if h.complete {
		result.Done()
	}
	close(h.consumed)
	return nil
}

func (h *requestContextHandler) EndRequest(_ context.Context, _ StreamContext[int, int, error], err error, _ int, data HandlerData) {
	if err != nil {
		data.Writer.WriteHeader(nethttp.StatusGatewayTimeout)
	}
	h.ended <- err
}

func startRequestContextServer(t *testing.T, h *requestContextHandler) string {
	t.Helper()
	h.consumed, h.ended = make(chan struct{}), make(chan error, 1)
	consumer := &netHTTPEndpointTypedConsumer[int, int, int, int, int, error]{
		DataSourceEndpointConsumer: runtime.MakeDataSourceEndpointConsumer[int, int, error](&requestContextEndpoint{}, nil),
		handler:                    h,
		hasResult:                  true,
		pending:                    store.MakeRotatingMap[string, *httpResult[int, int, int, int, int, error]](time.Minute),
	}
	server := httptest.NewServer(nethttp.HandlerFunc(consumer.serveHTTP))
	t.Cleanup(server.Close)
	return server.URL
}

func requireEnded(t *testing.T, h *requestContextHandler, wantError bool) {
	t.Helper()
	select {
	case err := <-h.ended:
		if (err != nil) != wantError {
			t.Fatalf("EndRequest received %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("request did not end")
	}
	select {
	case <-h.ctx.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("request context was not cancelled")
	}
}

func TestHTTPDeadlineSetByHandlerEndsRequest(t *testing.T) {
	h := &requestContextHandler{timeout: 100 * time.Millisecond}
	response, err := nethttp.Get(startRequestContextServer(t, h))
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != nethttp.StatusGatewayTimeout {
		t.Fatalf("status %d", response.StatusCode)
	}
	requireEnded(t, h, true)
}

func TestHTTPClientDisconnectEndsRequest(t *testing.T) {
	h := &requestContextHandler{}
	url := startRequestContextServer(t, h)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	request, err := nethttp.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		<-h.consumed
		cancel()
	}()
	if response, err := nethttp.DefaultClient.Do(request); err == nil {
		response.Body.Close()
		t.Fatal("cancelled request succeeded")
	}
	requireEnded(t, h, true)
}

func TestHTTPCompletedRequestCancelsItsContext(t *testing.T) {
	h := &requestContextHandler{complete: true}
	response, err := nethttp.Get(startRequestContextServer(t, h))
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	requireEnded(t, h, false)
}
