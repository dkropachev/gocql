# Batches

Append each typed member with `batch.Add(prepared, parameters)`, then
send the batch with `batch.Exec(ctx)`. The batch sends itself on the session
its members belong to; a batch with no members is rejected with a
`*cql.ValidationError`. Members of several statements of one
session may share a batch, and may write tables of different keyspaces. A
member of another session is rejected with a `*cql.ValidationError`, as is
the statement after `gocql.MaxBatchStatements`, and, as `Exec` rejects it, a
prepared statement with result columns, such as a `SELECT`, that is not
conditional:

<!-- snippet
var insert *gocql.Prepared[int32, cql.EmptyRow]
var rows []int32
-->
```go
batch := gocql.Batch{Kind: cql.UnloggedBatch}
for _, r := range rows {
	if err := batch.Add(insert, r); err != nil {
		return err
	}
}
if _, err := batch.Exec(ctx, execopt.Defaults); err != nil {
	return err
}
batch.Reset()
```

For an occasional statement, `batch.AddUnprepared(session, statement,
parameters)` adds it without preparing it. Parameters are described by
`Statement.BindMarkers`, as for `session.UnpreparedExec`, and are compiled on
every call, so prepare a statement you add often. An unprepared member gives
the batch no routing token: the batch routes by its first prepared member,
and takes that member's keyspace and table for routing. A batch of only
unprepared members routes to its partition's replicas when the call sets
`execopt.Options.Partition`, the table and token of the partition, which
also overrides the token of a prepared member.

A batch is idempotent, for speculation and `retry.Safe`, when every member's
statement sets `Statement.Idempotent`; a set `execopt.Options.Idempotent`
overrides that for one execution. A member's kind is resolved as it is
alone: an unclassified member with an `IF` condition is conditional, which
makes the batch conditional, and a member that declares its kind
(`Statement.WithKind`) is trusted without a scan.

A write built by `session.Query()` joins a batch with `AddTo`, or the batch is
built with `session.Query().Batch()`, below.

## Building a batch with `session.Query().Batch()`

`Query().Batch()` takes built writes as members: the `*Write` and
`*WriteReturning[R]` of `Build`. They are the only types that satisfy
`gocql.BatchMember`, which is sealed: a `Select`, a `Schema` statement, a
`Describe`, a `Raw` and a built batch are not members, so passing one to `Add`
is a compile error, not a runtime one. Each `Execute` passes the arguments of every
member, one list each, in the order the members were added:

<!-- snippet
var q = session.Query()
var put, other *gocql.Write
var claim *gocql.WriteReturning[cql.EmptyRow]
-->
```go
plain, err := q.Batch().Add(put, other).Build(ctx)         // *gocql.WriteBatch
res, err := plain.Execute(ctx, []cql.Value{cql.IntValue(1), cql.IntValue(10)}, nil)

cond, err := q.Batch().Add(claim, put).ReturnsApplied[cql.EmptyRow]().Build(ctx) // *gocql.BatchReturning[cql.EmptyRow]
rows, res, err := cond.Execute(ctx, nil, nil)
defer rows.Close()
applied, err := rows.Applied()
```

The built batch is immutable and safe for concurrent use; each `Execute` sends
a batch of its own, so concurrent executions share nothing. `Unlogged()` makes
an unlogged batch, and a batch of counter updates is a counter batch.
`Options` sets the batch's own defaults; the members' defaults do not apply.

What the batch returns follows from its members, as for one write. A batch of
ordinary writes or counter updates returns no rows: its `Execute` returns a
`cql.Result`, and it has no `Applied`. A batch with a conditional member,
a `*WriteReturning`, reports one `[applied]` for all its members and is built with
`ReturnsApplied[R]()`: its `Execute` returns `CASBatchRows[R]`, whose
`Applied` is true when every row says so. Both builders check at `Build`, and
fail with a `cql.ValidationError`:

- a conditional member without `ReturnsApplied`: "batch contains conditional
  statements; use ReturnsApplied";
- `ReturnsApplied` with no conditional member: "batch is not conditional";
- counter updates mixed with other statements, or counter updates in a
  `ReturnsApplied` batch, or `Unlogged` on counter updates;
- no members, a member that is not a built write, a member of another session,
  and more than `MaxBatchStatements` members.

Nothing else is checked: whether the members touch one partition and one
table, mix `IF` kinds on a row, set a timestamp or use `IN` differs between
ScyllaDB and Cassandra and between versions, so the server's own error is
returned unchanged. The members were checked against the server when they were
built, so the batch adds no round trip.

**ScyllaDB and Cassandra answer a conditional batch differently.**

| | ScyllaDB | Cassandra |
|---|---|---|
| rows returned | one for each member, in statement order | one `[applied]` row when the batch applies; when it does not, a row for each row that failed a condition (order unconfirmed) |
| columns | `[applied]`, then the primary key and every member's condition columns | `[applied]` alone when applied; on failure the condition columns (all columns for `IF [NOT] EXISTS`) |
| `[applied]` at PREPARE | described | not described |
| mixed `IF`, `IF EXISTS`, `IF NOT EXISTS` on a row | allowed | rejected |

`Applied` is true only when every row says so, on both. A struct `R` for the
existing row is safe only when its columns are known: use `cql.EmptyRow` to
read `[applied]` alone, or `cql.DynamicRow` to read whatever columns come back.

For the low-level `Batch`, adding a `ReturnsApplied` write with `AddTo` makes
the batch conditional; it reports a single `[applied]` for all its members
(`Apply`, `RunConditional`), not one for each, so a member's `R` does not
receive its own previous row.

`Add` encodes the parameters straight into storage the batch owns, so
later input mutation cannot change the batch. `Add` takes no
pooled query and uses no worker's execution state, so it works while a worker
of the statement runs or has an open `Rows`. `Exec`, `Apply` and
`RunConditional` take one
`execopt.CompiledOptions` from `session.CompileOptions`. A batch response is a single
page, so the paging options, `PageSize` and `Prefetch`, are ignored, and the
options compiled for statements serve batches too. Compile them once and
reuse them, for a one-off batch as well:

<!-- snippet
var batch gocql.Batch
-->
```go
idempotent, err := session.CompileOptions(execopt.Options{Idempotent: cql.Some(true)})
// ...
_, err = batch.Exec(ctx, idempotent)
```

`batch.Len()` and `batch.Size()` report the statements and the bytes of
encoded values the batch holds. The server's `batch_size_warn_threshold` and
`batch_size_fail_threshold` limit the size of the mutations the batch makes,
which also counts per-cell overhead and CQL literals, so `Size` is an
estimate: split a large batch well below the threshold. A batch
may be sent again unchanged. `Reset` empties it and keeps its storage and its
`Kind`, so a reused batch appends without allocating; if a cancelled execution may still be
writing the batch, `Reset` leaves that storage to it. A `Batch` is not safe for
concurrent use.
The batch's `Kind` field selects the native batch kind: `cql.LoggedBatch` (the
zero value), `cql.UnloggedBatch` or `cql.CounterBatch`. The kind follows from
what the batch holds, so it is set once when the batch is built rather than on
each send: a counter batch contains only counter updates, and an unlogged
batch suits members that share a partition. Sending rejects, with a
`cql.ValidationError` naming `cql.CounterBatch` and before anything is sent, a
member that binds a counter value in a logged batch, an `INSERT` in a counter
batch, and both in one unlogged batch. A counter update that adds only literals
has no counter marker to recognize it by, and nor has one added without
preparation: mark it with `cql.Statement.WithCounterUpdate`
(`WithCounterUpdate`), which a member then counts as a counter update, so that
a logged batch rejects it; the server rejects a wrong batch of the others. Prepared metadata, routing,
parameter schemas and observation remain typed. A batch speculates only when it
is idempotent and every member is known to be ordinary.

An unlogged or counter batch spanning several partitions is not atomic: the
coordinator writes each partition separately, and Cassandra can reject the
batch as Unavailable or Overloaded after it sent the earlier partitions'
writes. Such a failure therefore reports `cqlerr.MaybeExecuted`, and
`retry.Safe` does not replay the batch unless it is idempotent; see
[retries](../retry-policy.md).

`batch.Exec` rejects a batch known to be conditional with
a `cql.ValidationError` whose `Field` is `"Exec"` before sending it. To learn only whether a
conditional batch applied, send it with
`applied, result, err := batch.Apply(ctx)`, which leaves
nothing to close. To read the rows the server returns, use
`batch.RunConditional(ctx, decoder)`, which takes a
`cql.CASRows` decoder, such as `prepared.Statement().Rows` of a member's
statement, or `cql.CASApplied` for `[applied]` alone (a nil
decoder is a `cql.ValidationError`), and returns
`CASBatchRows`. Iterate them with
`NextInto`, like the `Rows` of `prepared.Run`, and call `Applied`, which
reports whether the batch applied without you checking every row. `Applied`
counts `[applied]` once when the response arrives, so it consumes no rows:
call it before, during or after iterating, after a `break`, or after `Close`. Close the
rows when done: until then they hold one of the session's pooled queries.
Once they are closed, sending the batch again with the same decoder reuses
their storage. Both reject a batch whose members are all known not to be
conditional, before sending it. See
[lightweight transactions](lightweight-transactions.md).
The rows of a conditional batch differ between Cassandra and ScyllaDB. See
[Cassandra and ScyllaDB differences](../server-differences.md).
