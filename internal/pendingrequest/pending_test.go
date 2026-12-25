package pendingrequest

import (
	"context"
	"testing"

	"github.com/gorundebug/servicelib/runtime"
	"github.com/gorundebug/servicelib/runtime/environment/log"
)

type fixture struct{ runtime.RuntimeEnvironment }

func (fixture) Log() log.Logger                                     { return log.NoopLogger{} }
func (fixture) GetName() string                                     { return "input" }
func (f fixture) GetRuntimeEnvironment() runtime.RuntimeEnvironment { return f }

func TestResultsFindTheirOwnRequest(t *testing.T) {
	type request struct{ name string }
	var pending Requests[request]
	upstream := runtime.WithStreamId(t.Context(), "shared")
	first, second := &request{name: "first"}, &request{name: "second"}
	firstCtx := pending.Bind(upstream, "shared", first)

	// A reply from another transport knows only the stream ID.
	if got := pending.Find(upstream, fixture{}); got != first {
		t.Fatalf("external reply found %v", got)
	}
	secondCtx := pending.Bind(upstream, "shared", second)
	if pending.Find(firstCtx, fixture{}) != first || pending.Find(secondCtx, fixture{}) != second {
		t.Fatal("concurrent messages with one stream ID are not separated")
	}
	if got := pending.Find(upstream, fixture{}); got != nil {
		t.Fatalf("ambiguous external reply was given to %v", got)
	}
	pending.Remove("shared", first)
	if pending.Find(firstCtx, fixture{}) != nil {
		t.Fatal("late result reached another request")
	}
	if pending.Find(upstream, fixture{}) != second {
		t.Fatal("remaining request is not found")
	}
	pending.Remove("shared", second)
	if len(pending.byStream) != 0 || pending.Find(context.Background(), fixture{}) != nil {
		t.Fatal("finished requests are retained")
	}
}
