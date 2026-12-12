/*
 * Copyright (c) 2024 Sergey Alexeev
 * Email: sergeyalexeev@yahoo.com
 *
 *  Licensed under the MIT License. See the [LICENSE](https://opensource.org/licenses/MIT) file for details.
 */

package kafka

import (
	"context"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/tls"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	kafka "github.com/IBM/sarama"
	"github.com/xdg-go/scram"

	"github.com/gorundebug/servicelib/api"
	"github.com/gorundebug/servicelib/runtime"
	"github.com/gorundebug/servicelib/runtime/config"
	"github.com/gorundebug/servicelib/runtime/environment/log"
	"github.com/gorundebug/servicelib/runtime/environment/tracing"
	saramatelemetry "github.com/gorundebug/servicelib/runtime/telemetry/sarama"
)

type scramClient struct {
	hashGenerator scram.HashGeneratorFcn
	client        *scram.Client
	conversation  *scram.ClientConversation
}

func (c *scramClient) Begin(userName, password, authzID string) error {
	client, err := c.hashGenerator.NewClient(userName, password, authzID)
	if err != nil {
		return err
	}
	c.client = client
	c.conversation = client.NewConversation()
	return nil
}

func (c *scramClient) Step(challenge string) (string, error) {
	return c.conversation.Step(challenge)
}

func (c *scramClient) Done() bool { return c.conversation.Done() }

// Partitioner allows the handler to control which Kafka partition a message lands on.
type Partitioner[T any] interface {
	Partition(value T, numPartitions int32) (int32, error)
}

// EndpointHandler handles Kafka sink calls for a single endpoint.
//
// Pipeline lifecycle (one Kafka message per Consume):
//
//	GetStreamID → BeginRequest → ConsumeMessage → EndRequest
//
// GetStreamID returns the logical stream identifier for the incoming value.
// It is used to correlate related messages.
//
// BeginRequest initialises per-message state. On failure it releases any
// partially acquired resources; ConsumeMessage and EndRequest are not called. Use the returned context to carry per-request values.
//
// ConsumeMessage fills msg.Key and msg.Value, then calls msg.Send(onDelivery) to
// publish asynchronously. The onDelivery callback converts the Kafka delivery
// result (partition, offset, error) into R, which is then pushed back into the
// pipeline. Alternatively, call msg.Skip(r) to push a result without sending.
// Returning a non-nil error passes it to EndRequest.
//
// EndRequest finalises the request. Its error argument is the non-nil error
// returned by ConsumeMessage, or nil on success. EndRequest does not return an error.
type EndpointHandler[HandlerState, T, R any] interface {
	GetStreamID(ctx context.Context, value T) string
	BeginRequest(ctx context.Context, stream runtime.Stream) (context.Context, HandlerState, error)
	ConsumeMessage(ctx context.Context, stream runtime.Stream, handlerState HandlerState, value T, msg *SinkMessage[R]) error
	EndRequest(ctx context.Context, stream runtime.Stream, err error, handlerState HandlerState)
}

// SinkMessage is passed to EndpointHandler.ConsumeMessage.
// The handler sets Key and Value, then calls Send or Skip.
// Topic is read-only.
type SinkMessage[R any] struct {
	Key   []byte
	Value []byte
	// internal
	topic        string
	sendFn       func(key, value []byte, onDelivery func(partition int32, offset int64, err error))
	resultStream runtime.Collect[R]
}

func (m *SinkMessage[R]) Topic() string { return m.topic }

// Send publishes Key/Value to Kafka. onDelivery converts the delivery result to R,
// which is then forwarded to the pipeline result stream asynchronously.
func (m *SinkMessage[R]) Send(ctx context.Context, onDelivery func(partition int32, offset int64, err error) R) {
	m.sendFn(m.Key, m.Value, func(p int32, o int64, err error) {
		m.resultStream.Out(ctx, onDelivery(p, o, err))
	})
}

// SendSync publishes Key/Value to Kafka and blocks until delivery is confirmed.
// Returns partition, offset and delivery error. Use for guaranteed delivery semantics.
// After a successful send, push the result manually via Out.
func (m *SinkMessage[R]) SendSync(ctx context.Context) (int32, int64, error) {
	type result struct {
		partition int32
		offset    int64
		err       error
	}
	done := make(chan result, 1)
	m.sendFn(m.Key, m.Value, func(p int32, o int64, err error) {
		done <- result{p, o, err}
	})
	select {
	case res := <-done:
		return res.partition, res.offset, res.err
	case <-ctx.Done():
		return 0, 0, ctx.Err()
	}
}

// Out pushes result directly into the pipeline result stream.
// Use together with SendSync for guaranteed delivery.
func (m *SinkMessage[R]) Out(ctx context.Context, result R) {
	m.resultStream.Out(ctx, result)
}

// Skip pushes result r directly into the pipeline result stream without sending to Kafka.
func (m *SinkMessage[R]) Skip(ctx context.Context, result R) {
	m.resultStream.Out(ctx, result)
}

type saramaKafkaOutputDataSink interface {
	runtime.DataSink
	SendMessage(ctx context.Context, msg *kafka.ProducerMessage)
}

// messageMetadata is attached to every ProducerMessage sent to Kafka.
type messageMetadata struct {
	onDelivery  func(partition int32, offset int64, err error)
	partitionFn func(msg *kafka.ProducerMessage, numPartitions int32) (int32, error)
}

type kafkaSinkEndpoint interface {
	runtime.SinkEndpoint
	Start(context.Context, kafka.ClusterAdmin) error
	Stop(context.Context)
	SendMessage(ctx context.Context, key []byte, value []byte, metadata *messageMetadata)
}

type kafkaEndpointConsumer interface {
	runtime.OutputEndpointConsumer
	Start(context.Context) error
	Stop(context.Context)
}

type saramaKafkaDataSink struct {
	*runtime.OutputDataSink
	producer    kafka.AsyncProducer
	wg          sync.WaitGroup
	enqueueWG   sync.WaitGroup
	stopEnqueue chan struct{}
	mu          sync.Mutex
	stopped     bool
}

type saramaKafkaEndpoint struct {
	*runtime.DataSinkEndpoint
	topic         string
	tracingEngine tracing.Tracing
	active        atomic.Bool
}

func makeKafkaConfig(cfg *config.KafkaDataConnectorConfig) (*kafka.Config, error) {
	if err := cfg.ValidateSecurity(); err != nil {
		return nil, err
	}
	kafkaConfig := kafka.NewConfig()

	if cfg.Version == "" {
		kafkaConfig.Version = kafka.V2_6_0_0
	} else {
		var err error
		kafkaConfig.Version, err = kafka.ParseKafkaVersion(cfg.Version)
		if err != nil {
			return nil, fmt.Errorf("failed to parse kafka version for data connector %q", cfg.Name)
		}
	}
	if cfg.DialTimeout != 0 {
		kafkaConfig.Net.DialTimeout = time.Duration(cfg.DialTimeout) * time.Millisecond
	}
	if cfg.SecurityProtocol != api.PLAINTEXT {
		if cfg.Username == "" || cfg.Password == "" {
			return nil, fmt.Errorf("Kafka SASL username and password must both be configured for data connector %q", cfg.Name)
		}
		kafkaConfig.Net.SASL.Enable = true
		kafkaConfig.Net.SASL.User = cfg.Username
		kafkaConfig.Net.SASL.Password = cfg.Password
		switch cfg.SaslMechanism {
		case api.SCRAMSHA256:
			kafkaConfig.Net.SASL.Mechanism = kafka.SASLTypeSCRAMSHA256
			kafkaConfig.Net.SASL.SCRAMClientGeneratorFunc = func() kafka.SCRAMClient {
				return &scramClient{hashGenerator: scram.HashGeneratorFcn(sha256.New)}
			}
		case api.SCRAMSHA512:
			kafkaConfig.Net.SASL.Mechanism = kafka.SASLTypeSCRAMSHA512
			kafkaConfig.Net.SASL.SCRAMClientGeneratorFunc = func() kafka.SCRAMClient {
				return &scramClient{hashGenerator: scram.HashGeneratorFcn(sha512.New)}
			}
		default:
			kafkaConfig.Net.SASL.Mechanism = kafka.SASLTypePlaintext
		}
	}
	if cfg.SecurityProtocol == api.SASLSSL {
		kafkaConfig.Net.TLS.Enable = true
		kafkaConfig.Net.TLS.Config = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	return kafkaConfig, nil
}

func (ds *saramaKafkaDataSink) Partition(msg *kafka.ProducerMessage, numPartitions int32) (int32, error) {
	if msg.Metadata == nil {
		return 0, fmt.Errorf("metadata is nil inside ProducerMessage for partition method in data sink %q",
			ds.GetName())
	}
	return msg.Metadata.(*messageMetadata).partitionFn(msg, numPartitions)
}

func (ds *saramaKafkaDataSink) RequiresConsistency() bool {
	return false
}

func (ds *saramaKafkaDataSink) Start(ctx context.Context) error {
	cfg, ok := ds.GetConfig().(*config.KafkaDataConnectorConfig)
	if !ok || cfg.Implementation != api.DataConnectorImplementationIBMsarama {
		return fmt.Errorf("invalid saramaKafkaDataSink configuration")
	}

	endpoints := ds.GetEndpoints()
	enabled := false
	for i := 0; i < endpoints.Len(); i++ {
		endpointCfg, ok := endpoints.At(i).GetConfig().(*config.KafkaEndpointConfig)
		if ok && endpointCfg.Enabled {
			enabled = true
			break
		}
	}
	if !enabled {
		return nil
	}

	if cfg.Brokers == "" {
		return fmt.Errorf("no brokers specified for data connector %q", ds.GetName())
	}
	kafkaConfig, err := makeKafkaConfig(cfg)
	if err != nil {
		return err
	}

	kafkaConfig.Producer.Return.Successes = true
	kafkaConfig.Producer.RequiredAcks = kafka.WaitForLocal
	kafkaConfig.Producer.Partitioner = func(topic string) kafka.Partitioner {
		return ds
	}
	if err := saramatelemetry.Register(
		ds.GetEnvironment().Metrics(), kafkaConfig.MetricRegistry,
		saramatelemetry.RoleProducer, "",
	); err != nil {
		return err
	}

	brokers := strings.Split(cfg.Brokers, ",")

	admin, err := kafka.NewClusterAdmin(brokers, kafkaConfig)
	if err != nil {
		return fmt.Errorf("create kafka admin failed for data connector %q: %v",
			ds.GetName(), err)
	}
	defer func() {
		if err := admin.Close(); err != nil {
			ds.GetEnvironment().Log().Warn(ctx, "close kafka admin failed",
				log.Str("connector", ds.GetName()), log.Err(err))
		}
	}()

	length := endpoints.Len()
	for i := 0; i < length; i++ {
		if err := endpoints.At(i).(kafkaSinkEndpoint).Start(ctx, admin); err != nil {
			return err
		}
	}

	ds.producer, err = kafka.NewAsyncProducer(brokers, kafkaConfig)
	if err != nil {
		return fmt.Errorf("create kafka producer failed for data connector %q: %v",
			ds.GetName(), err)
	}

	ds.wg.Add(1)
	go func() {
		defer ds.wg.Done()
		for msg := range ds.producer.Successes() {
			func() {
				if msg.Metadata == nil {
					ds.GetEnvironment().Log().Error(ctx,
						"metadata is nil inside ProducerMessage for success channel",
						log.Str("connector", ds.GetName()))
					return
				}
				meta := msg.Metadata.(*messageMetadata)
				if meta.onDelivery != nil {
					meta.onDelivery(msg.Partition, msg.Offset, nil)
				}
			}()
		}
	}()

	ds.wg.Add(1)
	go func() {
		defer ds.wg.Done()
		for errMsg := range ds.producer.Errors() {
			func() {
				if errMsg.Msg.Metadata == nil {
					ds.GetEnvironment().Log().Error(ctx,
						"metadata is nil inside ProducerMessage for errors channel",
						log.Str("connector", ds.GetName()))
					return
				}
				meta := errMsg.Msg.Metadata.(*messageMetadata)
				if meta.onDelivery != nil {
					meta.onDelivery(0, 0, errMsg.Err)
				}
			}()
		}
	}()
	return nil
}

func (ds *saramaKafkaDataSink) Stop(ctx context.Context) {
	ds.mu.Lock()
	firstStop := !ds.stopped
	ds.stopped = true
	if firstStop {
		if ds.stopEnqueue == nil {
			ds.stopEnqueue = make(chan struct{})
		}
		close(ds.stopEnqueue)
	}
	ds.mu.Unlock()

	if ds.producer == nil {
		endpoints := ds.GetEndpoints()
		for i := 0; i < endpoints.Len(); i++ {
			endpoints.At(i).(kafkaSinkEndpoint).Stop(ctx)
		}
		return
	}
	if firstStop {
		// No sender may still be evaluating/selecting the producer input when Sarama
		// closes it. Closing admission wakes blocked sends without awaiting broker ACKs.
		ds.enqueueWG.Wait()
		ds.producer.AsyncClose()
	}

	c := make(chan struct{})
	go func() {
		defer close(c)
		ds.wg.Wait()
	}()

	select {
	case <-c:
	case <-ctx.Done():
		ds.OnStopTimeout(ctx)
	}

	endpoints := ds.GetEndpoints()
	length := endpoints.Len()
	for i := 0; i < length; i++ {
		endpoints.At(i).(kafkaSinkEndpoint).Stop(ctx)
	}
}

func (ds *saramaKafkaDataSink) SendMessage(ctx context.Context, msg *kafka.ProducerMessage) {
	fail := func(err error) {
		meta := msg.Metadata.(*messageMetadata)
		if meta.onDelivery != nil {
			meta.onDelivery(0, 0, err)
		}
	}
	if err := ctx.Err(); err != nil {
		fail(err)
		return
	}
	ds.mu.Lock()
	if ds.stopped {
		ds.mu.Unlock()
		fail(errors.New("kafka producer is stopped"))
		return
	}
	if ds.stopEnqueue == nil {
		ds.stopEnqueue = make(chan struct{})
	}
	stopping := ds.stopEnqueue
	ds.enqueueWG.Add(1)
	ds.mu.Unlock()
	var err error
	select {
	case ds.producer.Input() <- msg:
	case <-ctx.Done():
		err = ctx.Err()
	case <-stopping:
		err = errors.New("kafka producer is stopped")
	}
	// Delivery callbacks may execute arbitrary graph code. They must not hold
	// the enqueue barrier needed by Stop before AsyncClose.
	ds.enqueueWG.Done()
	if err != nil {
		fail(err)
	}
}

func (ep *saramaKafkaEndpoint) Start(ctx context.Context, admin kafka.ClusterAdmin) error {
	cfg, ok := ep.GetConfig().(*config.KafkaEndpointConfig)
	if !ok {
		return fmt.Errorf("invalid saramaKafkaDataSink configuration")
	}
	if !cfg.Enabled {
		ep.active.Store(false)
		return nil
	}
	if cfg.Topic == "" {
		return fmt.Errorf("no topic specified for sink endpoint %q", ep.GetName())
	}
	if cfg.CreateTopic {
		numPartitions := 1
		if cfg.Partitions != 0 {
			numPartitions = cfg.Partitions
		}

		replicationFactor := 1
		if cfg.ReplicationFactor != 0 {
			replicationFactor = cfg.ReplicationFactor
		}

		topicDetail := &kafka.TopicDetail{
			NumPartitions:     int32(numPartitions),
			ReplicationFactor: int16(replicationFactor),
		}

		if err := admin.CreateTopic(cfg.Topic, topicDetail, false); err != nil {
			var kafkaErr *kafka.TopicError
			if !errors.As(err, &kafkaErr) || !errors.Is(kafkaErr.Err, kafka.ErrTopicAlreadyExists) {
				return fmt.Errorf("create topic failed for sink endpoint %q: %v",
					ep.GetName(), err)
			}
		}
	}

	if err := ep.StartEndpointConsumers(ctx); err != nil {
		return err
	}
	ep.active.Store(true)
	return nil
}

func (ep *saramaKafkaEndpoint) getDataSink() saramaKafkaOutputDataSink {
	return ep.GetDataSink().(saramaKafkaOutputDataSink)
}

func (ep *saramaKafkaEndpoint) SendMessage(ctx context.Context, key []byte, value []byte, metadata *messageMetadata) {
	var keyEncoder kafka.Encoder
	if len(key) > 0 {
		keyEncoder = kafka.ByteEncoder(key)
	}
	message := &kafka.ProducerMessage{
		Topic:    ep.topic,
		Value:    kafka.ByteEncoder(value),
		Key:      keyEncoder,
		Metadata: metadata,
	}
	if engine := ep.tracingEngine; engine != nil {
		carrier := map[string]string{}
		engine.Inject(ctx, carrier)
		if streamID, ok := runtime.StreamIdFromContext(ctx); ok && streamID.GetID() != "" {
			carrier["x-stream-id"] = streamID.GetID()
		}
		if tracing.SamplingEnabled(ctx) {
			carrier["x-trace"] = "1"
		}
		for _, key := range []string{"x-stream-id", "x-trace", "traceparent", "tracestate", "baggage"} {
			if value := carrier[key]; value != "" {
				message.Headers = append(message.Headers, kafka.RecordHeader{Key: []byte(key), Value: []byte(value)})
			}
		}
	} else if streamID, ok := runtime.StreamIdFromContext(ctx); ok && streamID.GetID() != "" {
		message.Headers = append(message.Headers, kafka.RecordHeader{
			Key: []byte("x-stream-id"), Value: []byte(streamID.GetID()),
		})
	}
	ep.getDataSink().SendMessage(ctx, message)
}

func (ep *saramaKafkaEndpoint) Stop(ctx context.Context) {
	ep.active.Store(false)
	ep.StopEndpointConsumers(ctx)
}

type collector[R any] struct {
	consumer runtime.Consumer[R]
}

func (rs *collector[R]) Out(ctx context.Context, value R) {
	rs.consumer.Consume(ctx, value)
}

// Both sink variants share the producer and request lifecycle. The constructor
// selects the declared result route once, rather than inspecting handler types.
type kafkaSinkStream[T any] interface {
	runtime.RuntimeStream
	runtime.Stream
	GetEndpointId() int
	SetSinkConsumer(runtime.Consumer[T])
}

type saramaKafkaEndpointConsumer[HandlerState, T, R any] struct {
	endpoint       *saramaKafkaEndpoint
	stream         kafkaSinkStream[T]
	result         runtime.Consumer[R]
	handler        EndpointHandler[HandlerState, T, R]
	partitioner    Partitioner[T]
	tracer         tracing.Tracer
	spanAttributes [4]tracing.Attribute
}

func (ec *saramaKafkaEndpointConsumer[HandlerState, T, R]) Endpoint() runtime.SinkEndpoint {
	return ec.endpoint
}

func (ec *saramaKafkaEndpointConsumer[HandlerState, T, R]) Stream() runtime.Stream {
	return ec.stream
}

func (ec *saramaKafkaEndpointConsumer[HandlerState, T, R]) getEndpoint() *saramaKafkaEndpoint {
	return ec.Endpoint().(*saramaKafkaEndpoint)
}

func (ec *saramaKafkaEndpointConsumer[HandlerState, T, R]) Consume(ctx context.Context, item T) {
	if !ec.getEndpoint().active.Load() {
		return
	}
	var span tracing.Span
	if ec.tracer != nil && tracing.SamplingEnabled(ctx) {
		ctx, span = ec.tracer.Start(ctx, "kafka.output", ec.spanAttributes[:]...)
		defer span.End()
	}
	stream := ec.Stream()
	streamID := ec.handler.GetStreamID(ctx, item)
	handlerCtx := runtime.WithStreamId(ctx, streamID)
	if span != nil {
		tracing.SpanAttrs(span, tracing.StringAttr("stream_id", streamID))
	}
	handlerCtx, handlerState, err := ec.handler.BeginRequest(handlerCtx, stream)
	if err != nil {
		if span != nil {
			tracing.SpanError(span, err)
		}
		ec.Endpoint().OnBeginRequestFailed(ctx, err)
		return
	}
	if span != nil {
		span.AddEvent("begin_request")
	}
	startTime := ec.Endpoint().OnRequestStart(handlerCtx)

	ep := ec.getEndpoint()
	rs := &collector[R]{consumer: ec.result}

	msg := &SinkMessage[R]{
		topic:        ep.topic,
		resultStream: rs,
		sendFn: func(keyBytes, valueBytes []byte, onDelivery func(int32, int64, error)) {
			meta := &messageMetadata{
				onDelivery: onDelivery,
				partitionFn: func(pm *kafka.ProducerMessage, numPartitions int32) (int32, error) {
					if ec.partitioner == nil {
						return rand.Int31n(numPartitions), nil
					}
					return ec.partitioner.Partition(item, numPartitions)
				},
			}
			ep.SendMessage(handlerCtx, keyBytes, valueBytes, meta)
		},
	}

	err = ec.handler.ConsumeMessage(handlerCtx, stream, handlerState, item, msg)
	if err != nil {
		if span != nil {
			tracing.SpanError(span, err)
		}
		if span != nil {
			span.AddEvent("consume_message.error", tracing.StringAttr("error", err.Error()))
		}
	} else {
		if span != nil {
			span.AddEvent("consume_message")
		}
	}
	ec.handler.EndRequest(handlerCtx, stream, err, handlerState)
	ec.Endpoint().OnRequestEnd(handlerCtx, startTime, err)
}

func (ec *saramaKafkaEndpointConsumer[HandlerState, T, R]) Start(_ context.Context) error {
	return nil
}

func (ec *saramaKafkaEndpointConsumer[HandlerState, T, R]) Stop(_ context.Context) {}

func getSaramaKafkaDataSink(id int, env runtime.RuntimeEnvironment) (runtime.DataSink, error) {
	dataSink := env.GetDataSink(id)
	if dataSink != nil {
		return dataSink, nil
	}
	cfg := env.RuntimeConfig().GetDataConnectorByID(id)
	if cfg == nil {
		return nil, fmt.Errorf("config for datasink with id=%d not found", id)
	}
	outputDS, err := runtime.MakeOutputDataSink(cfg, env)
	if err != nil {
		return nil, err
	}
	kafkaDataSink := &saramaKafkaDataSink{
		OutputDataSink: outputDS,
	}
	var outputDataSink saramaKafkaOutputDataSink = kafkaDataSink
	env.AddDataSink(outputDataSink)
	return outputDataSink, nil
}

func getSaramaKafkaDataSinkEndpoint(id int, env runtime.RuntimeEnvironment) (*saramaKafkaEndpoint, error) {
	cfg := env.RuntimeConfig().GetEndpointConfigByID(id)
	if cfg == nil {
		return nil, fmt.Errorf("config for endpoint with id=%d not found", id)
	}
	endpointCfg, ok := cfg.(*config.KafkaEndpointConfig)
	if !ok {
		return nil, fmt.Errorf("config for endpoint %q has invalid type", cfg.GetName())
	}
	dataSink, err := getSaramaKafkaDataSink(endpointCfg.IdDataConnector, env)
	if err != nil {
		return nil, err
	}
	endpoint := dataSink.GetEndpoint(id)
	if endpoint != nil {
		ep, ok := endpoint.(*saramaKafkaEndpoint)
		if !ok {
			return nil, fmt.Errorf("endpoint %q is not a Sarama Kafka sink endpoint", endpointCfg.GetName())
		}
		return ep, nil
	}
	sinkEndpoint, err := runtime.MakeDataSinkEndpoint(dataSink, id, env)
	if err != nil {
		return nil, err
	}
	kafkaEndpoint := &saramaKafkaEndpoint{
		DataSinkEndpoint: sinkEndpoint,
		topic:            endpointCfg.Topic,
		tracingEngine:    env.Tracing(),
	}
	dataSink.AddEndpoint(kafkaEndpoint)
	return kafkaEndpoint, nil
}

type SaramaKafkaSinkOption[HandlerState, T, R any] func(*saramaKafkaEndpointConsumer[HandlerState, T, R])

func WithPartitioner[HandlerState, T, R any](partitioner Partitioner[T]) SaramaKafkaSinkOption[HandlerState, T, R] {
	return func(ec *saramaKafkaEndpointConsumer[HandlerState, T, R]) {
		ec.partitioner = partitioner
	}
}

func MakeSaramaKafkaEndpointConsumer[HandlerState, T, R any](
	stream runtime.TypedSinkStream[T, R],
	handler EndpointHandler[HandlerState, T, R],
	opts ...SaramaKafkaSinkOption[HandlerState, T, R],
) (runtime.Consumer[T], error) {
	return makeSaramaKafkaEndpointConsumer(stream, stream.GetErrorStream(), handler, opts...)
}

// MakeSaramaKafkaEndpointConsumerWithResult sends SinkMessage results to the
// ordinary output of SinkWithResult. Error-stream delivery remains explicit via
// the stream's error contract; it is never used as a success continuation.
func MakeSaramaKafkaEndpointConsumerWithResult[HandlerState, T, R, E any](
	stream runtime.TypedSinkStreamWithResult[T, R, E],
	handler EndpointHandler[HandlerState, T, R],
	opts ...SaramaKafkaSinkOption[HandlerState, T, R],
) (runtime.Consumer[T], error) {
	return makeSaramaKafkaEndpointConsumer(stream, runtime.ConsumerFunc[R](stream.ConsumeResult), handler, opts...)
}

func makeSaramaKafkaEndpointConsumer[HandlerState, T, R any](
	stream kafkaSinkStream[T],
	result runtime.Consumer[R],
	handler EndpointHandler[HandlerState, T, R],
	opts ...SaramaKafkaSinkOption[HandlerState, T, R],
) (runtime.Consumer[T], error) {
	if handler == nil {
		return nil, fmt.Errorf("handler is nil for kafka endpoint sink for the stream %q", stream.GetName())
	}
	env := stream.GetRuntimeEnvironment()
	endpoint, err := getSaramaKafkaDataSinkEndpoint(stream.GetEndpointId(), env)
	if err != nil {
		return nil, err
	}
	var tr tracing.Tracer
	if t := env.Tracing(); t != nil {
		tr = t.Tracer(env.ServiceConfig().Name)
	}
	ec := &saramaKafkaEndpointConsumer[HandlerState, T, R]{
		endpoint: endpoint,
		stream:   stream,
		result:   result,
		handler:  handler,
		tracer:   tr,
	}
	if ec.tracer != nil {
		ec.spanAttributes = runtime.MakeEndpointSpanAttributes(ec.Stream(), ec.Endpoint())
	}
	for _, opt := range opts {
		opt(ec)
	}
	stream.SetSinkConsumer(ec)
	endpoint.AddEndpointConsumer(ec)
	env.RegisterEndpointConsumer(ec)
	return ec, nil
}

func (ec *saramaKafkaEndpointConsumer[HandlerState, T, R]) GetID() int {
	return ec.Endpoint().GetID()
}

func (ec *saramaKafkaEndpointConsumer[HandlerState, T, R]) FunctionImplementation() interface{} {
	return ec.handler
}
