# Lightweight transactions

A statement is conditional when its `Rows` is a `cql.CASDecoder` decoder or its
CQL is an INSERT, UPDATE, DELETE or BATCH with an `IF` outside string
literals, quoted identifiers and comments; the driver infers it, and there
is no kind to declare. Only an INSERT, UPDATE, DELETE or BATCH can be
conditional: a SELECT or other statement decoded with `CASDecoder` fails with a
`cql.ValidationError` before it is sent. When the server returns result
metadata at prepare time, as ScyllaDB does, `Prepare` also fails if it lacks
the leading `[applied]` column `CASDecoder` needs, or if ScyllaDB reports the
statement is not a lightweight transaction. `prepared.Exec` and
`batch.Exec` reject a statement or batch known to be conditional with
a `cql.ValidationError` whose `Field` is `"Exec"` before sending it, because the result of a
conditional write reports whether it applied. `prepared.Apply(ctx, params)`
returns `(applied, result, err)` for a statement, as `batch.Apply`
does for a batch, whatever the statement's row decoder; `Apply` rejects a
statement known not to be conditional before sending it. Read the previous
values with `One`, `Each`, `All`, `Run` or `batch.RunConditional` and a
`cql.CASDecoder` decoder. `One` with a nil destination on a conditional
statement fails before sending: the row exists whether or not the write
applied, so it reports nothing. ScyllaDB marks conditional statements in
prepared metadata. Server conditional
metadata and SERIAL/LOCAL_SERIAL consistency also force safe conditional
classification. Conditional requests never speculate and use deterministic
replica ordering: a client tries a partition's replicas in the same order
for every conditional request, preferred datacenter and rack first, without
shuffling or random picks. Replicas that are down, unconnected or outside the
allowed datacenters are skipped, and latency avoidance moves a replica it
marked slow to the end of the plan. Otherwise concurrent requests from a
client share one coordinator and its Paxos rounds instead of contending from
several.
The driver has no other notion of a Paxos leader. For a table in a strongly
consistent (`consistency = 'global'`) keyspace, the built-in policy puts
the tablet's Raft leader ahead of that order, unless
`routing.Options.NoLeaderAware` is set or the consistency is ONE or LOCAL_ONE (see "Strongly consistent tables" in [Routing](../load-balancing.md)). A statement
executed with SERIAL or LOCAL_SERIAL consistency is a Paxos read, not a
conditional statement: its `StatementKind` stays `cql.OrdinaryStatement` in
`routing.Info`, `retry.Attempt` and errors, while the driver routes it as a
conditional statement, so a custom routing policy checks
`info.Conditional()`, which reports both. A conditional request whose serial
consistency (`routing.Info.SerialConsistency`) is LOCAL_SERIAL, the default,
stays in the local datacenter under `Remote.Fallback` `routing.RemoteNonLocal`,
and falls back only under `routing.RemoteAll`. `Exec` rejects any statement that
returns rows before it is sent: a prepared one whose prepare metadata has
result columns, or an unprepared one whose first word is SELECT, at any
consistency. To run a SERIAL read only to complete the Paxos rounds in
progress on its partition, call `One(ctx, value, nil)`.

The session's default idempotence (`config.Builder.WithDefaultIdempotence`) does not mark a conditional statement, a SERIAL
read or a counter write: replaying one could apply it twice. The statement's
own `Idempotent` or `execopt.Options.Idempotent` still does.

Use `CASDecoder(decoder)` to decode the applied flag and the returned row through a
typed `CASRow[R]`. `cql.CASApplied`, which is `CASDecoder[cql.EmptyRow](nil)`,
decodes the applied flag alone and skips the returned row. A conditional
batch is sent with `batch.Apply`, which reports whether it applied
and leaves nothing to close, or, to read its rows, with
`batch.RunConditional`, whose rows iterate like `Rows` and whose
`Applied` reports whether the batch applied. Both reject a batch whose
members are all known not to be conditional.
The ordinary `execopt.Options` carries regular and serial consistency; the
session's defaults apply when an explicit override is absent. `execopt.Options.SerialConsistency` is a
`cql.Option[cql.Consistency]`: unset keeps the default, LOCAL_SERIAL unless the session's defaults choose SERIAL, and `cql.Some(cql.ConsistencySerial)` or
`cql.Some(cql.ConsistencyLocalSerial)` sends SERIAL or LOCAL_SERIAL; another level is rejected
with a `cql.ValidationError` when the options are compiled. Every request
carries a serial consistency. Inspect every returned row and close
the result rows even when the condition was not applied.

Cassandra and ScyllaDB return different rows and columns for conditional
statements and batches. See [Cassandra and ScyllaDB differences](../server-differences.md)
for what each one returns and how to decode it portably.
