# Endpoint request lifecycle

This contract applies to implemented Input/DataSource, Sink/DataSink and Query
endpoints. It does not add transports or capabilities absent from a runtime.
Method spelling and error representation follow the language's public API.

## Begin, processing and End

- A rejected Begin skips Consume/Execute, response hooks, EOF and End. Begin
  releases any partially acquired business resources; the SDK releases its own
  admission, tracing and transport bookkeeping.
- After Begin succeeds, End runs exactly once after admitted processing and
  callbacks using that request's state have finished. Processing errors and
  cooperative cancellation reach End using the endpoint's existing error API.
  Process crashes and Rust panics are not ordinary request errors.
- Preserve the context returned by Begin, its owner cancellation, deadline,
  metadata and correlation. A child operation's deadline is not completion of
  the entire request. Do not replace the owner's context with a detached root.
- Per-request state is independent of the shared handler/function instance.
  Keep state alive through admitted callbacks; late or duplicate results must
  not reuse state already retired by End.

## Sources and result links

An Input without a result link does not wait for a graph result or an explicit
Done. Protocol work, such as reading a streaming RPC to EOF, still applies.
With a result link, use the transport's existing ResultContext/sender/completion
protocol. A Cron run completes on its first correlated result; it is not an
implicit join of every message emitted during the run.

Collectors remain ordinary graph collectors through End. Emitting from End
neither reopens result waiting nor implies downstream completion. Normal graph
cancellation still applies; no special Cron-only emission gate is introduced.

## Stream ID of published messages

A stream ID identifies one request. Kafka, broker and local Sinks pass on the ID
of the context; handlers do not choose it. Kafka and brokers carry it in
`x-stream-id`. Without an ID in the context nothing is sent, and the consuming
Input generates a new one.

One request may publish several messages, so several messages with one ID can be
processed at the same time. Kafka and broker Inputs with a result link bind each
result to its own message through the context. A result with a new context, for
example a reply from another topic, is matched by the stream ID only while exactly
one message waits with it. Otherwise the Input logs an error and drops the result
as late; it does not guess.

## Sinks and transport delivery

End finishes the handler invocation, not the broker acknowledgement. Async
publication and its delivery callback may outlive End under the transport's
existing contract. Such callbacks must own their payload and callback data;
they must not borrow per-request state already released by End.

ACK/NACK, offsets, settlement, retry, Core NATS acceptance, JetStream PubAck and
Temporal replay keep their native meanings. End does not automatically ACK or
replay a publication. HTTP/gRPC retain their own response and EOF rules.

## Queries

Query is a separate stream, not a Sink subclass. A successful Begin permits
Execute to produce zero, one or many results. Query closes operation-owned
cursors and response bodies before End. End may emit application completion
through its ordinary output collector; there is no separate completion output.
A connector-owned database pool or S3 client lives until connector shutdown,
not merely until one query finishes.

## Stop and cancellation

Stop closes admission and drains accepted work within its caller's deadline.
Reaching that deadline does not prove delivery or make active handler state safe
to destroy. Already admitted hooks/callbacks retain ownership through cleanup;
cooperative handlers must observe their context and finish. A subsequent Stop
continues draining retained work rather than silently treating it as finished.
Do not externally abort an SDK-owned task to implement graceful shutdown.
