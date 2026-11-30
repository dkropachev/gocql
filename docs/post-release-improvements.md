# Possible improvements after release

Ideas that were considered and deliberately left out of the first release.
Each says why it was deferred and what would bring it back. None is a
commitment; reconsider each one after the release, with user feedback.

## Register held pooled queries once

`Prepared.Run` and `Batch.RunConditional` register the pooled query their rows
hold, so that `Session.Close` stops open rows and dropped rows release their
query (`internal/session/query_registry.go`). The registration allocates a
registry entry and a GC cleanup on every call: three allocations, the only
ones a warm batch rows send makes (`TestRunBatchAllocs`). Registering each pooled
query once, when the pool creates it, and flipping a held flag per call would
remove them for both.

Deferred because it changes how every pooled handle is accounted for, which is
a change to the query registry of its own, with its own benchmark gate.

## Encode only the session's protocol in option templates

`newOptionTemplates` (`internal/session/params_template.go`) encodes the
parameters block of compiled options for both protocol 4 and protocol 5. A
session now speaks one version, fixed by its dialect, so options compiled for
a session could encode only that version's templates, halving the memory and
work of `Session.CompileOptions`. Options compiled on one session stay usable
on another, so the other version's templates would be built on first use.

## A typed column type in schema metadata

`metadata.Column.Type` is the column's CQL type as the schema spells it, a
string such as `frozen<map<text, int>>`. A `DataType cql.DataType` field next
to it would let callers inspect the type (element types, UDT fields, vector
dimension) the way result metadata already allows, without parsing the string.

Deferred because it needs a parser for schema type strings that produces
exactly the `cql.DataType` that result metadata decodes for the same column,
custom types and frozen markers included, and adding the field later is a
compatible change. Reconsider when a user needs typed schema inspection.

## Load configuration from a file

Nothing reads a configuration from JSON or YAML, and `contrib/configfile`,
which [the package layout](package-layout.md) mentions, does not exist.
`docs/driver-config-schema.json` describes the report the driver sends, not
an input format. A loader could decode straight into the value groups
(`config.Metadata`, `config.SchemaChange`, `config.PerShard` and the others)
once they can be decoded: `cql.Option` needs JSON methods where absent or
null means unset, and `SchemaChangeWait`, `metadata.Mode` and `event.Kind`
need `MarshalText`/`UnmarshalText`, as `Dialect`, `cql.Compression` and
`cql.Consistency` have. Durations need a text form, since JSON decodes
`time.Duration` as nanoseconds.

Deferred because every addition is compatible, and the zero-duration rule
(zero is the default for a bound the driver always applies) already lets a
loader pass fields a file leaves out. Reconsider when users ask for
declarative configuration.

## JSON methods on Nullable

`cql.Nullable[T]` has no methods, so `encoding/json` writes it as
`{"Value":...,"Valid":...}`. pgtype's nullable types marshal as the value or
`null`. `MarshalJSON` and `UnmarshalJSON`, with `null` meaning not `Valid`,
would let a row struct go straight to a JSON API.

Deferred because it fixes the JSON form of every `Nullable` field for good,
and adding the methods later is a compatible change. Reconsider when users ask
for it.

## A shared one-shot read on PreparedStream

`PreparedStream` has only `Worker`. Reading one stream takes `Worker()`, `Run`,
the loop, closing the `RowStream`, then closing the `StreamWorker`: two
handles to close, even for one read in a request handler. `Prepared` has a
shared `All` and `Run` backed by a pool. A `PreparedStream.All(ctx, value,
dst *R, options ...execopt.StreamOptions) iter.Seq2[*R, error]` on an internal
pool of stream queries would close that gap. The `RowStream.All` rules would
carry over: a nil `dst` is rejected, and the stream closes when the loop ends.

Deferred because it adds API only, so it fits a minor release, and streams
are an expert API. Reconsider when users ask for a one-shot stream read.

## Latency-aware routing tuning knobs

`routing.LatencyOptions` had `MinimumSamples` (measurements a host needs
before it can be penalized, default 50), `Scale` (how older measurements are
weighed against new ones, default 100ms) and `UpdateInterval` (how often the
fastest latency is recomputed, default 1s), beside `Enabled`,
`ExclusionThreshold` and `RetryPeriod`. The thirteenth API review pass kept
only the last three: the others are internals of the averaging that few users
can tune without measuring the driver itself, and every other driver either
hides them or documents them as expert settings. The driver keeps them at
their defaults (`internal/routing.DefaultLatencyTuning`).

Deferred because adding fields to `LatencyOptions` later is a compatible
change. Reconsider when a user shows a workload the defaults penalize wrongly,
such as hosts that answer too rarely to reach 50 samples.
