# Cassandra and ScyllaDB differences

The driver works with both Apache Cassandra and ScyllaDB. You name the one you
connect to with the session's dialect: `config.ScyllaV4`, `config.CassandraV4`
or `config.CassandraV5`, passed to `config.New` (see
[connecting](connecting/index.md)). Most responses are the same on both, and
the driver absorbs most of the differences. The ones below change what your
code sees. Code that serves several dialects should handle both;
`Session.Dialect` reports which one a session speaks.

## Features of one server

Some settings work on one dialect only. Using one on another dialect fails,
before anything is sent to the cluster, with a `*cql.ValidationError` whose
`Field` names the setting, wrapping a `*cqlerr.UnsupportedSettingError` that
names both dialects and matches `errors.ErrUnsupported`:

| Setting | Works with | On another dialect |
|---|---|---|
| `config.ConfigBuilder.WithClientRoutes` | `ScyllaV4` | `config.ConfigBuilder.Build` fails |
| `config.Metadata.ServerTimeout` with a positive duration | `ScyllaV4` | `config.ConfigBuilder.Build` fails |
| `config.PerShard` with `ShardAwarePort` set true, or with `SourcePorts` | `ScyllaV4` | `config.ConfigBuilder.Build` fails |
| `config.SnappyCompression` | `ScyllaV4`, `CassandraV4` | `config.ConfigBuilder.Build` fails: protocol v5 compresses with LZ4 only |
| `execopt.Options.Target` with a `ShardID` | `ScyllaV4` | `Session.CompileOptions` and the execution fail |
| `execopt.Options.Now` | `CassandraV5` | `Session.CompileOptions` and the execution fail |

Neither preparations nor executions take a keyspace: qualify the table names
to use one other than the session's. A custom routing policy that routes
to a shard other than 0 finds no connection on Cassandra, which has no shards.

Other ScyllaDB features do nothing on Cassandra, where they have nothing to
act on, and fail nothing: an unset or false `PerShard.ShardAwarePort`, tablet routing
(including `routing.Options.NoLeaderAware`), CDC log table partitioning,
rate-limit errors and client route events. `config.PerShard`'s `Connections`
and `MaxExcess` count a Cassandra node as one shard, so there they apply per
node.

## Partitioners

The driver routes by `int64` tokens: Murmur3 (the default on Cassandra and the
only partitioner on ScyllaDB) and ScyllaDB's CDC partitioner, plus any
`int64` partitioner added with `config.ConfigBuilder.WithPartitioner`. A
Cassandra cluster that uses `RandomPartitioner` or `ByteOrderedPartitioner`
has wider tokens, and `gocql.Connect` to it fails with an error that names the
invalid token.

## Lightweight transactions

Decode conditional results with `cql.CASDecoder(decoder)` into
`cql.CASRow[R]`. `Applied` holds the `[applied]` column. `Previous` holds
the row values the server returned, when it returned any.

What the server returns for a single conditional statement:

| Outcome | Cassandra | ScyllaDB |
|---|---|---|
| Applied | `Applied` only. `Previous` is unset | The values from before the write in `Previous`. `Previous` is unset when the row did not exist |
| Not applied | The current values of the condition columns in `Previous`. Every column for `IF EXISTS` / `IF NOT EXISTS` | The values from before the write in `Previous` |
| Not applied, row absent | `Applied` only. `Previous` is unset | `Previous` is unset |

Write portable code this way:

- Decide on `Applied`. Treat `Previous` as extra information: on an applied
  statement only ScyllaDB fills it.
- Decode `Previous` with a field-mapped decoder: `cql.RowOf[T]()` or
  `cql.Row(...)`. The two servers return different column sets, so inside
  `cql.CASDecoder` such a decoder skips returned columns it has no field for and
  leaves fields without a returned column at their zero value. Give it a field
  for every column you need on either server.
- `Previous` is unset when every returned column is NULL, which is how
  ScyllaDB reports that there was no previous row.

## Conditional batches

`batch.RunConditional` returns the rows of a conditional batch:

| Outcome | Cassandra | ScyllaDB |
|---|---|---|
| Applied | One row, with `Applied` true | One row per statement, in statement order |
| Not applied | One row per table row the conditions read, with `Applied` false | One row per statement, in statement order |

A batch is applied only when all its conditions hold. The portable test is: the
batch was applied if and only if every row reports `Applied`.
`batch.RunConditional` returns `CASBatchRows`, whose `Applied` makes
that test for you. It counts `[applied]` over every row when the response
arrives, so it consumes no rows and answers the same before, during and after
iteration, and after the rows are closed. `batch.Apply` makes the same test and returns only its answer,
with no rows to close. Both reject a batch whose members are all known not
to be conditional before sending it.

On ScyllaDB, row `i` belongs to member `i` of the batch. Every row carries the
same batch-wide `Applied`: there is no per-statement flag, and the server stops
checking conditions at the first that fails. What row `i` adds is `Previous`:
every result column, read from the row ScyllaDB found for member `i`. That is
its clustering row if the batch's read contains it, and otherwise, unless the
member is `IF EXISTS` / `IF NOT EXISTS`, the partition's static row, whose
clustering columns are NULL. Only a table with static columns has one.
`Previous` is unset when no row was found. The read skips a member whose
update does not read the row and that has no condition or only conditions on
static columns, so whether its own row is found depends on the rest of the
batch and on the partition. To find the condition that
failed, compare the conditional members' `Previous` with your conditions.
Count rows as you read them: the count is the member index. This holds only
on ScyllaDB; on Cassandra the rows belong to table rows, not statements.

## Paging

A page can hold fewer rows than the page size, or no rows, while more pages
remain. ScyllaDB also cuts pages at a size limit. `Each`, `All`, `Run` and
streaming already handle this. With `RunPage`, decide whether to continue with
`page.State().More()`, never with the number of rows on the page.

## Unknown LWT outcome

When a conditional write times out, the server cannot say whether it was
applied. Cassandra reports this as `CAS_WRITE_UNKNOWN` on protocol v5, and as a
write timeout of type `CAS` on v4. ScyllaDB reports a write timeout of type
`CAS`. `cqlerr.ExecutionStatusOf(err)` returns `MaybeExecuted` for all
three, and `cqlerr.KindOf(err)` returns `KindTimeout`. An LWT that the
driver's timeout, a lost connection or the caller's cancellation ended has an
unknown outcome too; `cqlerr.ConditionalUnknown(err)` reports every such
case on both servers, so check it instead of matching a specific error, and
read the row back before retrying a conditional write. To see whether the
server reported the timeout, look in every attempt with
`cqlerr.AttemptAs[*cqlerr.CASWriteUnknownError](err)` or
`cqlerr.AttemptAs[*cqlerr.WriteTimeoutError](err)` and its `WriteType`.

## Server-specific errors

ScyllaDB can reject a request with a rate-limit error
(`*cqlerr.RateLimitReachedError`, matching `cqlerr.CodeRateLimitReached`;
`cqlerr.KindOf(err)` reports rate limited). Cassandra never sends one.
Error message text differs between the servers, so match errors with
`errors.Is`, `errors.As` and `cqlerr`, never with their messages. See
[errors](errors.md).
