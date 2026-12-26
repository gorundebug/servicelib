/*
 * Copyright (c) 2024 Sergey Alexeev
 * Email: sergeyalexeev@yahoo.com
 *
 *  Licensed under the MIT License. See the [LICENSE](https://opensource.org/licenses/MIT) file for details.
 */

package runtime

import (
	"context"
	"net/http"
	"reflect"
	"time"

	"github.com/gorundebug/servicelib/api"
	"github.com/gorundebug/servicelib/runtime/config"
	"github.com/gorundebug/servicelib/runtime/datastruct"
	"github.com/gorundebug/servicelib/runtime/environment"
	"github.com/gorundebug/servicelib/runtime/environment/log"
	"github.com/gorundebug/servicelib/runtime/environment/metrics"
	"github.com/gorundebug/servicelib/runtime/environment/tracing"
	"github.com/gorundebug/servicelib/runtime/pool"
	"github.com/gorundebug/servicelib/runtime/serde"
	"github.com/gorundebug/servicelib/runtime/store"
)

type RuntimeEnvironment interface {
	environment.ServiceEnvironment

	// RuntimeConfig is reserved for graph infrastructure, not business handlers.
	RuntimeConfig() *config.RuntimeConfig
	ServiceConfig() *config.ServiceConfig

	ServiceInit() error
	Start(context.Context) error
	ReloadConfig()
	Stop(context.Context)
	// Release receives the caller-owned cleanup context, including its deadline.
	Release(context.Context)

	GetRuntime() ServiceExecutionRuntime

	MetricsEngine() metrics.MetricsEngine
	TracingEngine() tracing.TracingEngine
	HasCustomHTTPServer() bool

	GetTaskPool(name string) pool.TaskPool
	GetPriorityTaskPool(name string) pool.PriorityTaskPool
	RunParallel(context.Context, func())

	AddDataSource(dataSource DataSource)
	GetDataSource(id int) DataSource
	AddDataSink(dataSink DataSink)
	GetDataSink(id int) DataSink
	AddManagedDataConnector(connector ManagedDataConnector)
	GetManagedDataConnector(id int) ManagedDataConnector

	Delay(ctx context.Context, duration time.Duration, f func()) error

	GetSerde(valueType reflect.Type) (serde.Serializer, error)
	RegisterHTTPHandler(path string, handler http.Handler)
	RegisterStream(stream RuntimeStream)
	RegisterEndpointConsumer(consumer RuntimeEndpointConsumer)
	RegisterStorage(storage store.Storage)
	CreateKeyValueJoinStorage(storageType api.JoinStorageType, cfg store.JoinStorageConfig, stream Stream) store.Storage
}

// ManagedDataConnector owns shared transport lifecycle when source and sink
// endpoints use the same external connection. It is not a graph call
// semantics and never registers or invokes stream links.
type ManagedDataConnector interface {
	environment.Lifecycle
	DataConnector
	StartAdmission(context.Context) error
	StopAdmission(context.Context)
}

type DelayFunc[T any] func(T) error

type DataConnector interface {
	GetName() string
	GetID() int
}

type Endpoint interface {
	GetName() string
	GetID() int
	GetDataConnector() DataConnector
}

// Stream exposes business-facing identity and observability, not configuration.
// Use the typed maker configuration and ServiceEnvironment config listeners.
type Stream interface {
	GetName() string
	GetPipelineName() string
	GetComponentName() string
	GetTransformationName() string
	GetTypeName() string
	GetID() int
	GetEnvironment() environment.ServiceEnvironment
}

type TypedSerializedStream[T any] interface {
	Stream
	GetSerde() serde.StreamSerde[T]
}

// RuntimeLinkInfo holds the resolved call semantics for a registered stream link.
type RuntimeLinkInfo struct {
	From          int
	To            int
	CallSemantics config.CallSemanticsConfig
}

type RuntimeStream interface {
	GetConfig() config.StreamConfig
	Build() error
	GetRuntimeEnvironment() RuntimeEnvironment
	Stream() Stream
	GetConsumers() []Stream
	FunctionImplementation() interface{}
	GetErrorConsumer() RuntimeStream
	GetValueType() reflect.Type
	GetKeyType() reflect.Type
}

type RuntimeEndpointConsumer interface {
	GetID() int
	FunctionImplementation() interface{}
}

type TypedSerializedRuntimeStream[T any] interface {
	RuntimeStream
	TypedSerializedStream[T]
}

type TypedStream[T any] interface {
	TypedSerializedRuntimeStream[T]
	GetConsumer() TypedStreamConsumer[T]
	SetConsumer(TypedStreamConsumer[T]) error
}

type Consumer[T any] interface {
	Consume(context.Context, T)
}

type SinkCallback[T any] interface {
	Done(context.Context, T, error)
}

type TypedConsumedStream[T any] interface {
	TypedStream[T]
	Consumer[T]
}

type TypedTransformConsumedStream[T, R any] interface {
	TypedStream[R]
	Consumer[T]
}

type TypedProcessConsumedStream[T, R, E any] interface {
	TypedTransformConsumedStream[T, R]
	GetErrorStream() TypedConsumedStream[E]
}

type TypedJoinConsumedStream[K comparable, T1, T2, R any] interface {
	TypedTransformConsumedStream[datastruct.KeyValue[K, T1], R]
	ConsumeRight(context.Context, datastruct.KeyValue[K, T2])
}

type TypedMultiJoinConsumedStream[K comparable, T, R any] interface {
	TypedTransformConsumedStream[datastruct.KeyValue[K, T], R]
	ConsumeRight(context.Context, int, datastruct.KeyValue[K, interface{}])
}

type TypedLinkStream[T any] interface {
	TypedConsumedStream[T]
	SetSource(TypedConsumedStream[T]) error
}

type TypedSplitStream[T any] interface {
	TypedConsumedStream[T]
	AddStream() TypedConsumedStream[T]
}

type WhenStream interface {
	Stream
	ConsumeCase(ctx context.Context, value any)
	SetIndex(index int)
	GetWhenConsumer() Stream
	GetType() reflect.Type
}

type TypedWhenStream[T any] interface {
	TypedConsumedStream[T]
	WhenStream
}

type TypedCaseStream[T any] interface {
	TypedConsumedStream[T]
	AddStream(WhenStream) error
}

type BinaryConsumer interface {
	ConsumeBinary(context.Context, []byte, []byte) error
}

type TypedInputStream[T, R, E any] interface {
	TypedConsumedStream[T]
	GetErrorStream() TypedConsumedStream[E]
	GetEndpointId() int
	SetResultConsumer(resultConsumer Consumer[R])
	GetResultStream() TypedSerializedStream[R]
	SetSource(TypedStream[R]) error
}

type TypedSinkStream[T, E any] interface {
	RuntimeStream
	TypedStreamConsumer[T]
	GetErrorStream() TypedConsumedStream[E]
	SetSinkConsumer(Consumer[T])
	GetEndpointId() int
}

type TypedSinkStreamWithResult[T, R, E any] interface {
	TypedTransformConsumedStream[T, R]
	GetErrorStream() TypedConsumedStream[E]
	ConsumeResult(ctx context.Context, value R)
	SetSinkConsumer(Consumer[T])
	GetEndpointId() int
}

// TypedQueryStream executes endpoint operations independently of Sink.
// Results may be emitted repeatedly, including by the endpoint's EndRequest hook.
type TypedQueryStream[T, R, E any] interface {
	TypedTransformConsumedStream[T, R]
	GetErrorStream() TypedConsumedStream[E]
	ConsumeResult(ctx context.Context, value R)
	SetQueryConsumer(Consumer[T])
	GetEndpointId() int
}

type TypedStreamConsumer[T any] interface {
	Stream
	Consumer[T]
}

type ConsumerFunc[T any] func(context.Context, T)

func (f ConsumerFunc[T]) Consume(ctx context.Context, value T) {
	f(ctx, value)
}

type ErrorType[T any] struct {
	Value T
	Error error
}

// StreamContext bundles the typed stream, result stream, output collector, and
// error collector for datasource endpoint handlers.
type StreamContext[T, R, E any] struct {
	Stream       TypedSerializedStream[T]
	ResultStream TypedSerializedStream[R]
	Logger       log.Logger

	collect      Collect[T]
	errorCollect Collect[E]
}

func (s *StreamContext[T, R, E]) Collect(ctx context.Context, value T) {
	s.collect.Out(ctx, value)
}

func (s *StreamContext[T, R, E]) ErrorCollect(ctx context.Context, value E) {
	s.errorCollect.Out(ctx, value)
}

// MakeStreamContext creates a StreamContext for datasource endpoint handlers.
func MakeStreamContext[T, R, E any](
	stream TypedSerializedStream[T],
	resultStream TypedSerializedStream[R],
	collect Collect[T],
	errorCollect Collect[E],
) StreamContext[T, R, E] {
	return StreamContext[T, R, E]{
		Stream:       stream,
		ResultStream: resultStream,
		Logger:       stream.GetEnvironment().Log(),
		collect:      collect,
		errorCollect: errorCollect,
	}
}

// SinkStreamContext bundles the result stream, output collector, and error collector
// for datasink endpoint handlers. The stream provides serde access for the result type R.
type SinkStreamContext[T, R, E any] struct {
	Stream TypedSerializedStream[R]
	Logger log.Logger

	collect      Collect[R]
	errorCollect Collect[E]
}

func (s *SinkStreamContext[T, R, E]) Collect(ctx context.Context, value R) {
	s.collect.Out(ctx, value)
}

func (s *SinkStreamContext[T, R, E]) ErrorCollect(ctx context.Context, value E) {
	s.errorCollect.Out(ctx, value)
}

func (s *SinkStreamContext[T, R, E]) Log() log.Logger {
	return s.Stream.GetEnvironment().Log()
}

// MakeSinkStreamContext creates a SinkStreamContext for datasink endpoint handlers.
func MakeSinkStreamContext[T, R, E any](
	stream TypedSerializedStream[R],
	collect Collect[R],
	errorCollect Collect[E],
) SinkStreamContext[T, R, E] {
	return SinkStreamContext[T, R, E]{
		Stream:       stream,
		Logger:       stream.GetEnvironment().Log(),
		collect:      collect,
		errorCollect: errorCollect,
	}
}

// SubStreamCollector receives results for one SubStream invocation.
// Out returns true when the caller has enough results, or false to keep waiting.
type SubStreamCollector[R any] interface {
	Out(ctx context.Context, value R) bool
}

// SubStreamCollectorFunc adapts a function to SubStreamCollector.
type SubStreamCollectorFunc[R any] func(context.Context, R) bool

func (f SubStreamCollectorFunc[R]) Out(ctx context.Context, value R) bool {
	return f(ctx, value)
}

// SubStream is a service-local graph callable from business code.
// Returning true from collector completes this call, not the graph's work.
// False keeps receiving results until completion or context cancellation.
// Collector calls are serialized within one invocation. Late results are ignored;
// business errors remain graph values, not automatic Consume errors.
type SubStream[T, R any] interface {
	Consume(ctx context.Context, value T, collector SubStreamCollector[R]) error
}

// SubStreamHandle is a callable SubStream that knows its configuration. The
// accessors of a generated service return it before the graph is built.
// Business functions need only SubStream.
type SubStreamHandle[T, R any] interface {
	SubStream[T, R]
	GetConfig() config.StreamConfig
}

// TypedSubStream adds construction-time graph wiring to the callable interface.
// Source supplies results; the ordinary downstream consumer receives arguments.
type TypedSubStream[T, R any] interface {
	TypedStream[T]
	SubStream[T, R]
	SetSource(TypedStream[R]) error
}

// SubStreamExecution is a scheduler-owned invocation, used by cooperative
// environments instead of native Go synchronization. Deliver serializes
// callbacks and supplies the caller's values with the current execution scope.
// A true callback result completes the invocation. Close rejects late results
// and waits for an active callback; Wait observes completion, cancellation and
// scheduler failures. All methods run in that environment's scheduler.
type SubStreamExecution interface {
	Deliver(ctx context.Context, callback func(context.Context) bool)
	Wait() error
	Close()
}

// SubStreamExecutionEnvironment is an optional runtime adapter, not a business
// handler API. Ordinary Go environments need not implement it.
type SubStreamExecutionEnvironment interface {
	NewSubStreamExecution(ctx context.Context) (SubStreamExecution, error)
}
