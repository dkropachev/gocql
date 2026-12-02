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

## Load configuration from a file

Nothing reads a configuration from JSON or YAML, and `contrib/configfile`,
which [the package layout](package-layout.md) mentions, does not exist.
`docs/driver-config-schema.json` describes the report the driver sends, not
an input format. A loader could decode straight into the value groups
(`config.Metadata`, `config.SchemaChange`, `config.PerShard` and the others)
once they can be decoded: `cql.Option` needs JSON methods where absent or
null means unset, and `SchemaChangeWait`, `metadata.Mode` and `event.Kind`
need `MarshalText`/`UnmarshalText`, as `Dialect`, `config.Compression` and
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
carry over: a nil `dst` makes `All` allocate one row that every iteration
reuses, and the stream closes when the loop ends.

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

## Binding a map or a slice by the prepared markers

`cql.DynamicRow.Map` reads a row into a `map[string]any`, but nothing binds
one: v1's gocqlx had `BindMap`. A `cql.ParamsMap()` binder that encodes each
value with the codec its marker's prepared type selects would close that gap
for dynamic tooling. Deferred because it needs a per-call type switch that the
rest of the mapping API avoids, and it adds API only. Reconsider when users
port gocqlx `BindMap` code.

## The schema change a DDL statement reported

The engine parses a SCHEMA_CHANGE result to decide whether to wait for schema
agreement, but `cql.Result` does not expose it, so a migration tool cannot
tell "created" from "already existed" after `CREATE ... IF NOT EXISTS`. A
`Result.SchemaChange cql.Option[cql.SchemaChange]` would carry the change,
target, keyspace, name and argument types. Deferred because no other driver
exposes it directly and it is a compatible addition.

## Reading the sessions of a multi-page trace in parallel

`cqltrace.FetchAll` reads one trace session at a time, each waiting at least
the settle delay, so a traced request of N pages takes N times that. Reading
them in parallel changes behaviour only. Deferred because it is speed, not
correctness.

## A derived single-column stream decoder

`cql.OneColumnOf[T]` derives the decoder of a single column, but streaming
one needs `cql.StreamOneColumn` with an explicit decoder, such as
`cql.StreamOneColumn(cql.StreamString)`. A `StreamOneColumnOf[T]` would
derive it as `StreamRowOf` derives a field's. Deferred as a compatible
addition: `StreamRowOf` over a one-field struct covers it today.

## Clearing a view's custom payload per call

`execopt.Options.CustomPayload` is a slice, and an empty slice means unset, so
a call cannot clear the payload a `Prepared.With` view sets: the call's options
are laid over the view's field by field. A `cql.Option[[]cql.PayloadEntry]`
would let `cql.Some(nil)` clear it, as the other `cql.Option` fields do.
Deferred because payloads are rare, a view without one serves such calls, and
changing the field's type later is a compatible addition only as a new field.

## Graceful Session.Shutdown

`Session.Close` cancels executions in flight. A `Session.Shutdown(ctx)` that
refuses new executions, waits for those in flight until ctx ends and then
closes would let a server drain on SIGTERM without its own request counter.
Deferred because it is a compatible addition and the semantics of open `Rows`
and stream workers during a drain need a design of their own.

## A fake-server package for application tests

Applications test code that takes a `*gocql.Session` against a real cluster,
or wrap the session behind an interface of their own. A `gocqltest` package
serving scripted responses over the native protocol, which the driver's own
tests already do internally, would make such tests cheap. Deferred because the
need is clear but the shape, how responses are scripted and matched, is not,
and a public package fixes it.

## An execopt.Off for execution timeouts

`execopt.Options.ExecutionTimeout` and `PageTimeout` are `cql.Option`
durations whose set zero means no limit, which `config.Off()` spells. An
`execopt.Off()` would let code that sets execution options turn a timeout off
without importing `config`. Deferred as a compatible addition.

## A slog request logger built on the hooks

An `observe.Hooks` that logs each request, its attempts and retries through
`log/slog`, with bound values redacted by a caller's function, would give
applications request logging without writing hooks. Deferred because it is
a compatible addition that `observe.Hooks` and `BoundValues.Format` already
make a few lines of application code, and its record shape needs users'
input before it becomes API.

## A typed replication strategy

`metadata.Replication.Class` is the server's class text, such as
`org.apache.cassandra.locator.NetworkTopologyStrategy`, which a caller compares
by suffix to tell the strategies apart; `Replication.Factor` already knows
them. A `Replication.Strategy()` returning a `ReplicationStrategy`
(`StrategyNetworkTopology`, `StrategySimple`, `StrategyLocal`,
`StrategyEverywhere`, `StrategyUnknown`) would name them once. Deferred because
it is a compatible addition and the seventeenth review rated it low to medium
confidence. Reconsider when users compare `Class` strings in their own code.

## A Prefer predicate that sees the request and the host

`routing.Prefer(p, prefer)` takes `func(metadata.Route) bool`, while
`FilterHosts` takes `func(*metadata.Snapshot, metadata.HostSnapshot) bool`.
A route carries its host's ID, datacenter, rack and usability, which covers
the preferences seen so far (a datacenter, a rack, a shard), but a preference
by request, such as "the replicas of this table in dc2", or by a host field
a route does not carry, needs the `routing.Info` and the snapshot. Giving
`prefer` `(Info, *metadata.Snapshot, metadata.Route)` would change the
signature of every caller. The seventeenth API review pass deferred it:
until a user needs more than the route, a policy can implement that order
with its own `Fallback` and `routing.FilterPlan`. Reconsider before a
release that may break `Prefer`'s callers, or add a second combinator.

## A policy that treats every datacenter as local

A built-in policy takes the session's local datacenter when its
`routing.Options` name none, so in a session with `WithLocalDatacenter` no
`NewPolicy` options give a policy that routes over every datacenter as one,
as the default policy does in a session without a local datacenter.
`Remote.Fallback` `RemoteAll` comes close but still orders the
local datacenter first. An `Options.AnyDatacenter` flag would cover the
rare execution, such as a cross-datacenter maintenance job, that wants it.
Deferred by the seventeenth API review pass as a compatible addition no
user has asked for.

## Reading gocqlx `db` tags

Struct mappings read only the `cql` tag, so code ported from gocqlx must
retag `db:"name"` fields; the migration guide says so, and a case-only
mismatch names the field. Reading `db` when no `cql` tag is given would ease
the port, at the cost of a second place a mapping's name comes from, which
reflection and cmd/cqlgen would both need. Deferred as a compatible addition;
reconsider if users report the retagging as a blocker.

## Compiled plans for custom codecs

A built-in codec compiles a plan for the column type once, when the
statement is prepared; a custom `Codec[T]` only gets `CheckType` and runs
its checks per value. A `TypeCompiler[T]` interface, returning a codec
compiled for one `DataType`, would let application codecs do the same.
Deferred because it is speed, not correctness, and adds API only.

## A per-datacenter ring builder in routingtest

`routingtest.Ring` places replicas as `SimpleStrategy` does; a test of
`NetworkTopologyStrategy` placement lists its ranges by hand. A
`RingByDatacenter(factors map[string]int, tokens)` would build them.
Deferred by the eighteenth API review pass as a compatible addition.

## Per-table latency for speculation

`retry.Speculation` carries the session's latency percentiles, so a policy
that speculates after a table's own p99 keeps its own histogram, fed from a
`routing.Learner`. Per-table percentiles in `Speculation` would spare it,
at the cost of a histogram per table in the session. Deferred by the
eighteenth API review pass as a compatible addition.

## Event filters over several keyspaces

`event.Filter.Keyspace` selects the Schema events of one keyspace, so a
watcher of several keyspaces subscribes once per keyspace, or to every
keyspace and filters itself. A `Filter.Keyspaces` list would do it in one
subscription. Deferred as a compatible addition; reconsider if users watch
many keyspaces.

## A constructor for hand-built tables

A hand-built `metadata.Table`, such as the expected schema a test compares
with `SameSchema`, needs its `PartitionKey`, `ClusteringColumns` and
`OrderedColumns` filled to agree with `Columns`. A `metadata.NewTable` that
derives them from the columns' kinds and positions would remove the
bookkeeping. Deferred as a compatible addition.

## A contact point flag on endpoint.Peer

A `Translator` tells a contact point that has not been discovered yet by its
zero `Peer.HostID`, as `ExampleAddress` does. A `Peer.ContactPoint` field
would name the case outright. Deferred as a compatible addition; the zero
host ID already carries the information.

## UDTType with any keyspace

`UDTName("", name)` matches a UDT of that name in any keyspace, but
`UDTType("", name)` has no such meaning, so a dynamic UDT value built
before the keyspace is known cannot bind. Letting an empty keyspace in
`UDTType` match any keyspace, as `UDTName` does, would make the two agree.
Deferred by the nineteenth API review pass as a compatible addition.

## Value.Equal

Two dynamic `Value`s cannot be compared without encoding both, as
`SetValue` and `MapValue` now do internally to reject a repeated element or
key. A `Value.Equal` comparing type, state and encoded bytes would expose
it. Deferred by the nineteenth API review pass as a compatible addition.

## AttemptTimeout for streams

An incremental `PreparedStream` (`execopt.StreamOptions.Incremental`) page holds an exclusive
connection, and its exchange context also governs the row reads that follow,
so `execopt.Options.AttemptTimeout` cannot simply bound the wait for the
response header there: a timeout must stop at the header, close the
reservation whose response is still due and leave the page context intact.
Incremental streams ignore the option until that is built. Deferred by the twentieth API
review pass.

## Hooks.Connect

Connection failures (dial, TLS, authentication, setup) show only as
`metrics.Host.ConnectAttempts` and `ConnectErrors` and in log records; a
tracer cannot put a span on a slow handshake or tell which address a failed
dial used. A `Hooks.Connect`/`ConnectEnd` pair, called for each connection
the session opens with its host, shard and outcome, would cover it. Deferred
by the fourteenth API review pass as a compatible addition (`observe.Hooks`
gains hooks as new fields) and recorded by the twentieth.

## Closing idle demand-opened pools

A request that an `execopt.Options.RoutingPolicy` sends to a host the default
policy does not use, such as one in another datacenter, opens that host's
pool, which then stays open for the session's life. Closing such a pool after
it has been idle for a while would bound the cost of occasional remote
routing. Deferred by the twentieth API review pass; the
`execopt.Options.RoutingPolicy` doc states the current behavior.

## StringFormCodec

v1 bound a Go `string` to a uuid, timeuuid, inet, bigint, varint or
decimal column by parsing it, and scanned those columns into a `string`.
v2 maps a `string` to text and ascii only, and the twentieth review pass
made a type with `MarshalText` and `UnmarshalText` map decimal, varint,
uuid, timeuuid and inet through the value's canonical text. A
`StringFormCodec` for a plain `string` field, selected with
`codec=StringFormCodec`, would cover the rest of v1's conversions, bigint
included. Deferred by the twentieth API review pass as a compatible
addition: a field of the column's own type, or a text-marshaling type,
covers the common cases.

## StreamDecoderOf in cmd/cqlgen

`cmd/cqlgen` emits no `StreamColumns` for a struct with a field that has a
buffered codec but no stream decoder, such as a `Varint` or a `cqlgen -udt`
struct, so `cql.StreamRowOf` reflects it and applies `cql.StreamDecoderOf`
there. It could instead emit `cql.StreamDecoderOf(<the buffered decoder>)`
for such a field and keep the generated stream mapping. Deferred by the
twentieth API review pass: the generated output changes for every such
struct, and reflection already decodes them.

## A growth budget for StreamDecoderOf

`cql.StreamDecoderOf` reads a cell into a scratch buffer the stream keeps,
outside `execopt.StreamOptions.MaxGrowBytes`, as `StreamString` allocates
its value outside it: a row with `MaxGrowBytes` of zero must still decode
its string and varint fields. A separate bound on per-value allocation, for
both, would let an application cap a hostile row. Deferred by the
twentieth API review pass.

## Resuming from a worker or a stream

`Prepared.RunFrom` resumes `Run`'s rows from a `Rows.PageStart`. A `Worker`, a
`StreamWorker` and `PreparedStream` have no such call, and a `RowStream`
exposes no page state. A `Worker.RunFrom` and a stream counterpart would
complete the set. Deferred by the twentieth API review pass as compatible
additions.

## Inferred marker types in batch errors

An unprepared call names the bind marker types the driver inferred when the
server rejects the request as invalid. `Batch.AddUnprepared` infers markers
the same way, but the server's error for a BATCH does not say which member
failed, so the driver cannot say whose types to blame. Deferred by the
twentieth API review pass.

## Exec of other row-returning statements

`Exec` rejects a SELECT, prepared or unprepared, before sending it. Other
statements that return rows, such as `LIST ROLES` unprepared, are still sent
and fail on their result columns with the same message. A wider first-word
list would reject them up front. Deferred by the twentieth API review pass.

## A batch-wide write timestamp

v1's `batch.WithTimestamp(ts)` set one timestamp for every member of a
batch. v2 has no counterpart: each member's CQL carries `USING TIMESTAMP ?`
and its parameters type binds the value, which rewrites every member
statement. The BATCH frame has one batch-wide timestamp, which the driver
already fills from the session's timestamp generator. A
`Batch.Timestamp cql.Option[time.Time]` field next to `Kind`, sent in
microseconds and rejected for counter and conditional batches, would make
it a property of the contents, as `Kind` is. It is a compatible addition;
deferred by the twenty-first API review pass, which documented the
per-member marker in the migration guide.

## Combine several per-call CompiledOptions

Every execution call takes `...execopt.CompiledOptions` and fails with a
`cql.ValidationError` of `Field` "options" when given more than one, so a
caller with orthogonal option sets, such as one that traces and one that
reads at ONE, compiles each combination. A call could instead lay the
values left to right, field by field, by the rule a `Prepared.With` view
already applies to call options, and cache the result on the first value
keyed by the rest, as views cache their layers. The error would become a
result, an additive change in behaviour with no change to the API listing.
Not done by the twenty-first API review pass: it costs a cache slot per
combination on the hot path, and the eighth pass chose the variadic as an
optional parameter. Demand for combining unrelated option sets per call,
in the `Unprepared*` and `Batch` calls especially, where there is no view
to hold one of them, would bring it back.
## LogValue for ExecutionError

`cql.Result` and `cql.PageState` implement `slog.LogValuer` with the
driver's log keys (`host`, `dc`, `request_id`), but the error a call returns,
the value most often logged, does not: `slog.Error("insert", "err", err)`
logs it as one string, without its `request_id`, kind or status as fields,
so matching it with the driver's own records means unpacking
`*cqlerr.ExecutionError` by hand. A `(*ExecutionError).LogValue` returning a
group of `msg`, `kind`, `status`, `request_id`, the final attempt's `host`
and `dc`, `keyspace`, `table` and `attempts` (not the statement, as
`Result.LogValue` leaves out the payload) would fix that. It changes the
shape of every `err` attribute in JSON output from a string to an object,
which breaks log pipelines that index the string, so it needs an explicit
decision. Deferred by the twenty-first API review pass; an opt-in wrapper or
a decision to accept the JSON change would bring it back.
## A shared Relation for tables and views

`metadata.Table` and `metadata.View` both declare `Columns`, `Extensions`,
`Keyspace`, `Name`, `PartitionKey`, `ClusteringColumns`, `OrderedColumns`,
`Options`, `ID` and `Version`, and a Schema event's `metadata.ObjectTable`
may name a view, so a handler that needs only the columns looks the object
up as a table and then as a view. A `metadata.Relation` struct holding those
fields, embedded in both (as `cql.Node` is in the node types), with a
`Snapshot.Relation(keyspace, name)` lookup for either, would remove the
double lookup and let helpers take one type. Field reads and keyed literals
would not change; unkeyed literals and reflection would. Deferred by the
twenty-first API review pass: compact and legacy tables are the only users
that gain much, and the shape is worth settling with the per-object
`ToCQL` and `Diff` code, which treat tables and views apart.

## DiffSnapshots

Catching up after an Overflow event or `ChangeSchemaRefreshed` means
calling `metadata.Diff` per keyspace on two snapshots, each `Keyspace`
lookup deep-copying the keyspace, and comparing `Hosts()` by `HostID` by
hand. A `metadata.DiffSnapshots(a, b *Snapshot, opts DiffOptions)
[]SchemaDiff`, with `SchemaDiff` gaining a `Keyspace` field and optionally
host additions and removals, would compare the snapshots' own schema
without copying; the session already computes the same differences for
its refresh and topology events. Deferred by the twenty-first API review
pass as a compatible addition.
## The tablet leader for custom policies

The built-in policy routes a strongly consistent table's requests to the
tablet's Raft leader first: replica 0 of a tablet learned over
TABLETS_ROUTING_V2_EXPERIMENTAL. The public API does not say that
`Snapshot.Replicas` or `routing.ReplicaPlan` lists the leader first, nor
whether a tablet has one, since a tablet learned over V1 or of an eventually
consistent keyspace has a replica 0 that is no leader. A policy wrapping the
built-in one, such as one that skips a slow leader for reads, cannot tell
the leader from the other replicas. A `Snapshot.Leader(keyspace, table,
token) (metadata.Replica, bool)` or a `metadata.Replica.Leader` flag, with
the `Replicas` doc saying the leader comes first when one is known, would
expose it. Deferred by the twenty-first API review pass: leader-aware
routing is experimental, and the addition is compatible.

## Cheaper per-key routing of unprepared statements

Routing an unprepared statement to its partition takes
`Snapshot.Token(keyspace, table, key...)` and then
`execopt.Options.Partition` with the same keyspace and table, and since the
token differs per key, a `Session.CompileOptions` per call, which also
churns the small options cache of a `Prepared.With` view. A
`routing.PartitionOf(m, keyspace, table, key ...cql.Value) (Partition,
error)` helper, and a cheap `execopt.CompiledOptions.WithPartition(p)` that
copies compiled options and validates only the partition, would remove the
repetition and the per-call compile. Deferred by the twenty-first API review
pass: the shape of the second part belongs to the execution options, and
both are compatible additions.
## A UUID version 7 generator

The package generates random (version 4) and time-based (version 1)
UUIDs. `UUID.Compare` already orders a non-version-1 UUID by its first
eight bytes, as a uuid column does, so a version 7 UUID (RFC 9562 §5.7),
whose leading 48 bits are a Unix millisecond timestamp, sorts by time in a
plain uuid clustering column without a node or clock sequence. A
`NewUUIDv7() UUID`, monotonic within the process as RFC 9562 §6.2
describes, would spare users google/uuid for it. Deferred by the
twenty-first API review pass as a compatible addition.
