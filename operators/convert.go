package operators

import (
	"context"
	"reflect"

	"github.com/gorundebug/servicelib/runtime"
	"github.com/gorundebug/servicelib/runtime/config"
)

// ConvertStream emits exactly one value using a compile-time typed conversion.
// Generated graph code supplies the native conversion expression.
type ConvertStream[T, R any] struct {
	runtime.ConsumedStream[R]
	convert func(T) R
}

func MakeConvertStream[T, R any](cfg *config.ConvertStreamConfig, source runtime.TypedStream[T], convert func(T) R) (runtime.TypedTransformConsumedStream[T, R], error) {
	env := source.GetRuntimeEnvironment()
	stream := &ConvertStream[T, R]{
		ConsumedStream: runtime.MakeConsumedStream[R](cfg.ID, env, runtime.MakeSerde[R](env)),
		convert:        convert,
	}
	if err := source.SetConsumer(stream); err != nil {
		return nil, err
	}
	env.RegisterStream(stream)
	return stream, nil
}

func (s *ConvertStream[T, R]) FunctionImplementation() interface{}     { return nil }
func (s *ConvertStream[T, R]) GetErrorConsumer() runtime.RuntimeStream { return nil }
func (s *ConvertStream[T, R]) GetValueType() reflect.Type              { return reflect.TypeFor[R]() }
func (s *ConvertStream[T, R]) GetKeyType() reflect.Type                { return nil }
func (s *ConvertStream[T, R]) Stream() runtime.Stream                  { return s }
func (s *ConvertStream[T, R]) SetConsumer(consumer runtime.TypedStreamConsumer[R]) error {
	return s.SetDownstream(consumer, s)
}
func (s *ConvertStream[T, R]) Consume(ctx context.Context, value T) {
	if s.TracingEnabled(ctx) {
		traced, span := s.StartSpan(ctx, "stream.convert")
		ctx = traced
		defer span.End()
	}
	s.Emit(ctx, s.convert(value))
}
