# Typed configuration properties

Users may add arbitrary YAML keys without declaring them in the DSL. The YAML
shape stays flat alongside typed configuration fields, including nested objects,
arrays, null and unknown keys. Base configuration, overrides, environment bindings
and existing snapshot codecs must preserve those values, including the exact case
of arbitrary keys in nested objects and arrays. Go JSON snapshots retain these
properties alongside typed fields, including integers without float64 rounding.

Every configuration category exposes a typed Properties reader: project/service,
stream, endpoint, connector, link, pool, module and type. Raw map/Any/unknown/JSON
value reads are not part of this business API. Serialization codecs remain codec
boundaries, not the recommended way to read a property.

Accessors cover String, Bool, Int/Uint, signed/unsigned 8/16/32/64-bit integers,
Float32/Float64, Duration, Object and Array using each language's naming style.
Array elements have the same typed operations; nested object reads return another
Properties reader. Keys/Has/IsNull allow explicit inspection without losing nulls.
A missing key is distinct from a present value of the wrong type or null:

- Go: `(value, present, error)`.
- Rust: `Result<Option<T>, PropertyError>`.
- Python: optional value, with `PropertyError` on invalid present values.
- TypeScript: `T | undefined`, with `PropertyError` on invalid present values.
- C++ Coro/userver: `std::optional<T>`, with `PropertyError` on invalid values.

Errors identify the property path and expected type, never include the value
(which can be a secret). Numeric strings are not implicitly converted to numbers;
booleans are not integers. Integer reads reject fractions, sign/range overflow.
Floating reads reject non-finite numbers and overflow. TypeScript Int64/Uint64 use
bigint; safe integer helpers return number and reject unsafe values. YAML loading
must preserve large integers before any typed conversion.

Duration strings accept `ns`, `us`, `µs`, `μs`, `ms`, `s`, `m`, `h`, optionally signed
and compound, e.g. `250us`, `100ns`, `1m30s`. Numbers mean milliseconds. Durations
are signed nanoseconds within the int64 range (Go time.Duration; C++ chrono
nanoseconds; Python integer; TypeScript bigint; Rust i64). Reject overflow and
fractional nanoseconds rather than silently rounding. Each compound component
must itself represent a whole number of nanoseconds.

At maker initialization read the supplied concrete configuration's Properties.
On reload, VerifyConfig performs pure parsing and validation. ApplyConfig repeats
that deterministic parsing on the same candidate and publishes node-owned state;
an unexpected error in Apply is a contract violation, never a silent return.
The SDK normalizes property types; application code owns business constraints.

Serialization is a separate configuration-codec boundary. Public configuration
export/snapshot APIs may include property values; they are not redacted and must
not be logged as safe diagnostics. The no-raw-getter rule applies to the business
Properties reader, not to an access-control boundary. PropertyError itself never
includes the value. Codec implementations use their language's native serialization
mechanism; they need not share Go helper names or expose a standalone bag codec.

Go overlay semantics: maps merge recursively, lists and scalar values replace the
previous value, and arbitrary keys retain exact spelling. Explicit null remains
present-and-null; it is not deletion. There is no deletion sentinel. To disable a
setting, use an application-defined enabled flag or an explicitly supported null.
A scalar accessor rejects null; the application may instead inspect Has/IsNull.
Only an actual verification failure rejects the candidate configuration.

Existing typed configuration fields retain mapstructure's weak conversions for
compatibility with the established configuration contract. Arbitrary Properties
use the stricter documented accessors. This change does not tighten typed fields.
JSON-to-YAML export preserves integer and decimal numbers; it rejects a number
that cannot be represented without precision loss rather than quoting or rounding it.

Integer snapshot values must preserve their mathematical value across encoding
and decoding; never pass a wide integer through an IEEE-754 double intermediary.
Native JSON number codecs retain decimal integers; TS keeps its explicit lossless
Properties payload inside the Temporal envelope. These transports are not a
cross-language snapshot interchange format.

Names of declared configuration fields are reserved, not custom properties.
Programmatic configuration must not place these names in the Properties bag:
the holder itself has no knowledge of the owning schema. Go/Python inline exporters
prioritize typed fields; other native codecs need not preserve a shadow property.
A snapshot is not a supported way to override a typed field through Properties.

Go JSON field names are explicit and use the YAML field names. Zero values remain
explicit in snapshots; YAML omitempty does not remove them from JSON. The generated
custom configuration retains its own named JSON object (`custom`).

## Optional defaults

String, Bool, Int and Duration support a default for an absent key. Go uses
`StringOr`/`BoolOr`/`IntOr`/`DurationOr`; Rust uses `_or` methods. Python and
TypeScript accept an optional second argument; C++ overloads the existing names.
The original no-default call is unchanged.

`limit, err := cfg.Properties().IntOr("page_limit", 1)`

Only absence selects the fallback. Explicit null, wrong types, overflow and
invalid conversions still fail. Present zero, false and empty strings are retained.
Duration defaults use the accessor return type and units (Go duration, C++
nanoseconds, signed nanoseconds in Python/Rust/TypeScript), not numeric-input
milliseconds. Other readers, including Object and Array, have no default form.
