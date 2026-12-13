# Configuration listener contract

Shared contract for Go, Python, TypeScript, Rust, C++ userver and C++ Coro.

Only VerifyConfig and ApplyConfig are required. No DiscardConfig, ReleaseConfig,
prepared-resource holder or request-wide generation table is introduced.

## Registration contract

Registration lasts for the service lifetime and does not replay the initial
configuration supplied to the maker. Reloads are serialized. For each reload,
the SDK captures the listener list and calls every VerifyConfig before any
ApplyConfig. An error, panic or exception during verification rejects the entire
candidate: no apply is invoked and active configuration remains unchanged.
Registrations during a pass participate in a subsequent reload.

VerifyConfig is a pure check. It does not mutate active state, acquire external
resources or retain prepared state. Temporary parsing values are allowed and
are discarded. Parsing and validation must be deterministic for an immutable
candidate; they must not depend on time, randomness or mutable external state.

ApplyConfig receives the same immutable candidate that passed verification.
It may repeat the same parsing and construct the node's replacement settings.
It has no error return and must not fail, panic or throw. The developer is
responsible for synchronized, consistent publication within the node and for
any resource lifetime or nondeterministic operations in their implementation.
The SDK provides no resource preparation, cleanup or rollback protocol.
A typical implementation parses again and atomically stores one immutable
settings reference; readers load that reference once per coherent operation.

An unexpected parsing failure during apply is a programming contract violation.
Never silently return and let the runtime report success. Report the violation
explicitly; the SDK cannot promise rollback or continued consistency after it.
Fatal runtime failures such as out-of-memory are not verification rejections.

## Scope and observability

The guarantee is rejection before application, not simultaneous publication
across nodes. An in-flight request may observe different generations at different
nodes during the apply pass. No request pinning or processing pause is added.

Verification errors and panics are logged and counted with service and node /
listener identity. Candidate generation is included in logs, not metric labels.
Observed and applied generations are separate. Reload success is recorded only
after all applies finish; apply contract violations must never count as success.
Temporal Workflow configuration remains immutable.
