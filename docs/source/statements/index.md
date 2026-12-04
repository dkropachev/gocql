# Executing statements

`Statement[P,R]` pairs CQL with `ParamEncoder[P]` and `RowDecoder[R]`. A nil
`Params` or `Rows` means none for `cql.EmptyParams` or `cql.EmptyRow`. Prepare
once and share immutable prepared handles. Each `Prepare` call compiles the
statement's codecs and returns a new handle with its own query pool; keep the
handle and share it. The session's prepared cache only spares the PREPARE
round trip for another handle of the same text and keyspace. To execute a prepared statement
once from any goroutine, call `prepared.Exec(ctx, input)`,
`prepared.One(ctx, input, &dst)`, `prepared.Each(ctx, input, &dst, fn)` or
`prepared.All(ctx, input, &dst)`. `Exec` and `Each` return `(Result, error)`,
`One` returns `(bool, Result, error)`, and `All` returns an iterator for a
range loop that yields each row and, once, any error; a successful `All`
run's `Result`, with its warnings, trace and achieved consistency, is not
available, so use `Each` or `Run` when it matters. A `Result` names the coordinator (`Node`), the `Attempts`, `Retries` and
`Speculations`, the `AttemptLatency` and the `AchievedConsistency`, and has
`Warnings()`, `CQLTraces()` and `CustomPayload()`. They run on queries the
statement keeps, and take at
most one `execopt.CompiledOptions` for that call: compile `execopt.Options` once
with `session.CompileOptions(options)`, which runs the session's dialect
checks up front and picks the compiled form its protocol uses; reuse the
result, or pass none for the session default. They return once the execution has finished. `One` detaches borrowed fields
before returning, so the row remains usable. `Each` lends borrowed fields only
during the callback; copy or clone fields that escape it. Every row is decoded
into the same `dst`, and a nil `dst` decodes each into a new value instead; with `cql.ReuseBuffers`, or a `RowWithReset` reset that keeps
slices, `[]byte` fields reuse their capacity, so a slice kept from one row
aliases the next row's data: keep `bytes.Clone(row.Field)`. Return
`gocql.StopIteration` from the callback to finish successfully after enough rows.
A single-error wrapper around StopIteration has the same effect; joined errors
and other callback errors are returned and reported to observers as failures.
`Result.FetchedRows` counts rows fetched in response pages, which may exceed the number
of callback invocations after early stopping.

Build a statement with a constructor: `cql.Select(text, params, rows)` for a
read, `cql.Write(text, params)` for a statement without results, or
`cql.NewStatement(text, params, rows)` for anything else. Go infers the
statement's type arguments from the codecs. A statement without results has
the row type `cql.EmptyRow`; `cql.Write(text, cql.NoParams)` builds one with
neither parameters nor results, such as DDL, and
`session.UnpreparedCommand(ctx, text)` runs one once without preparing it.
Pass `cql.NoParams` for a statement without bind markers, both to build it and
as the value of each call, such as `prepared.Run(ctx, cql.NoParams)`: it is
the `cql.EmptyParams` value and its own encoder. `Select` marks the statement
idempotent, as `WithIdempotent(true)` does for any statement, and rejects at
preparation or execution a statement whose CQL is not a `SELECT`.
`session.Prepare(ctx, statement)` prepares it and validates its codecs
against server metadata. Parameters are copied on admission.

`prepared.Run(ctx, input)` returns `Rows` for pull iteration and
`prepared.RunPage(ctx, input, state, pageSize)` one `Page` for explicit paging.
Each handle holds one of the statement's pooled queries until it is closed. `Session.Close` stops handles still open, and a handle dropped without `Close` releases its query once collected.

For manual cursor lifetimes, explicit paging, or a worker that runs one
statement repeatedly and benefits from skipping the pool hand-off, create one `Worker` per goroutine
with `prepared.Worker()`, or `prepared.With(options).Worker()` to fix its options; it has the same `Exec`, `One`, `Each`, `All`,
`Apply`, `Run` and `RunPage`.
The `session.Unprepared*` calls run a statement without preparing it and take the
parameter columns from `Statement.BindMarkers`; with `cql.DynamicParams` and
no markers, the markers take the types of the values, and with a positional
typed mapping (`cql.OneParam`, `cql.OneParamOf`, `cql.Params` of `cql.ParamAt`
fields, `cql.ParamsOf` with `cql.ByPosition()`) the default CQL type of each
Go type. They take options as `execopt.CompiledOptions`. Compile options built
from request input with `session.CompileOptions` and handle its error, which a
value out of range returns, rather than `session.MustCompileOptions`, which
panics on it and suits constants compiled once at setup:

<!-- snippet
var requested cql.Consistency
var insert cql.Statement[int32, cql.EmptyRow]
var value int32
-->
```go
options, err := session.CompileOptions(execopt.Options{Consistency: cql.Some(requested)})
if err != nil {
    return err // a cql.ValidationError naming the field
}
_, err = session.UnpreparedExec(ctx, insert, value, options)
return err
```

To decode into caller storage,
use `session.PrepareStream` with a `cql.StreamStatement[P,R]` and call
`prepared.Worker(streamOptions)`; this checks the streaming decoder directly
without requiring a buffered row mapping. It buffers pages by default; set
`execopt.StreamOptions.Incremental` for bounded incremental receive.
Workers reject overlap (an open handle, or another goroutine's call) with
`cqlerr.ErrBusy`, wait for an execution that already returned to drain, and own
captured parameters through drain. `worker.Close()` stops a worker at once, and
`worker.Wait(ctx)` waits for its drain.

`execopt.Options` overlays the session's defaults using explicit `Option[T]` values for
settings where zero is meaningful. It carries consistency, paging, tracing,
custom payload, idempotence and host/shard targeting. The driver classifies
each statement as ordinary or conditional; conditional requests send no
client timestamp, keep a fixed replica order and cannot speculate. A
statement is conditional when its rows decode through `cql.CASRows` or its
CQL is an INSERT, UPDATE, DELETE or BATCH with an `IF` condition, and
ordinary otherwise; a SELECT or other statement that cannot be conditional
decoded with `cql.CASRows` is rejected before it is sent. The kind is an
output, reported as `PreparedInfo.StatementKind` and `retry.Attempt.Routing.StatementKind`.
Server-confirmed conditional metadata takes precedence. `Statement.Idempotent`
marks a statement safe to run more than once, for speculation and
`retry.Safe`; prepared statements, their workers and batch members carry it,
and a set `execopt.Options.Idempotent` overrides it for one execution.

## Mapping a struct by position

`cql.ParamsOf`, `cql.RowOf` and `cql.StreamRowOf` match a struct's fields to
bind markers and result columns by name. The server names a `?` marker
after its column, so the two markers of a clustering range share one name,
and a mapping by name rejects them; a result of expressions has names such
as `system.min(ck)`. `cql.ByPosition()` maps the struct's exported fields,
in declaration order and without those a `cql:"-"` tag skips, to marker or
column 0, 1 and so on; the tags still choose codecs and set `notnull` and
`nilunset`. The struct needs exactly one field per marker or column, or
`Prepare` fails naming the struct, so `cql.IgnoreUnknownFields()`,
`cql.IgnoreColumns(...)` and `cql.AllowMissingFields()` do not apply and are
rejected beside it:

```go
type timeRange struct {
    PK       int64
    From, To int32
}

type bounds struct{ Low, High int32 }

stmt := cql.Select(
    "SELECT min(ck), max(ck) FROM app.events WHERE pk = ? AND ck > ? AND ck < ?",
    cql.ParamsOf[timeRange](cql.ByPosition()),
    cql.RowOf[bounds](cql.ByPosition()))
```

A positional mapping has a fixed number of fields, so it can be either side
of `cql.PairRows` and `cql.PairParams`, and an unprepared or batch statement
infers its markers from the fields' Go types without `WithBindMarkers`.
`PairRows` needs one side with a fixed number of columns: when only the
right one has it, as in `cql.PairRows(cql.RowOf[User](), cql.OneColumnOf[int64]())`
for `SELECT id, name, writetime(name)`, the right side takes the trailing columns.

## Markers the server names

A `?` marker outside a column comparison has a name the server gives it,
which a struct field maps only by that name:

| Clause | Marker name | Go type |
|---|---|---|
| `x IN ?` | `in(x)` | a slice of x's type |
| `USING TTL ?` | `[ttl]` | `int32` |
| `USING TIMESTAMP ?` | `[timestamp]` | `int64` |
| `LIMIT ?` | `[limit]` | `int32` |
| `PER PARTITION LIMIT ?` | `[per_partition_limit]` | `int32` |
| `INSERT ... JSON ?` | `[json]` | `string` |

A field whose column is `x` also binds `in(x)`, so `IDs []cql.UUID` with
`cql:"id"` serves `WHERE id IN ?`. For the others, tag a field with the
name, as in `TTL int32` with `cql:"[ttl]"`; name the marker,
`USING TTL :ttl`, so that a field of column `ttl` binds it; or, when it is
the last marker, bind it beside the struct:

```go
type User struct {
    ID   cql.UUID
    Name string
}

user := User{ID: cql.NewRandomUUID(), Name: "ann"}
insert, err := session.Prepare(ctx, cql.Write(
    "INSERT INTO app.users (id, name) VALUES (?, ?) USING TTL ?",
    cql.PairParams(cql.ParamsOf[User](), cql.OneParamOf[int32]())))
if err != nil {
    return err
}
_, err = insert.Exec(ctx, cql.Pair[User, int32]{First: user, Second: 3600})
```

A marker no field maps fails `Prepare` with an error that names these
fixes.

`cql.CheckMapping(m)` reports a struct mapping's own error, such as a bad
tag or a `CQLFields` method that no longer matches the struct's tags, without
a cluster; it looks inside `CASRows`, `PairRows`, `PairParams`,
`ConvertRows` and `ConvertParams`, and returns nil for a custom decoder.

For a unit test that needs no cluster, `cql.EncodeParams(enc, markers, v)`
runs a parameter encoder over the bind-marker `cql.Columns` and returns one
`cql.ValueField` per marker, and `cql.DecodeRow(dec, columns...)` runs a row
decoder over `cql.ValueField`s named and typed as the result columns are.

```{toctree}
:maxdepth: 1

paging
streaming
batches
lightweight-transactions
request-timeouts
```

For occasional statements, `Session.UnpreparedExec`, `UnpreparedOne`, and
`UnpreparedEach` execute typed CQL text and own their cleanup. Parameters must
be described by `Statement.BindMarkers`, unless the driver can infer them:
`cql.DynamicParams` takes the values' types, and a positional typed mapping
the default CQL type of each Go type (`string` is text, `int32` int, `int64`
bigint, `cql.UUID` uuid, `time.Time` timestamp, `[]byte` blob, a slice a
list). A mapping by name, such as `cql.ParamsOf`, whose markers' order only
the CQL gives, sends its values named after its fields, typed by the same
defaults, and the server binds each to the marker of its name: the column of
a `?` marker, or `x` of a `:x` marker. Every field then needs a marker of its
name. A batch cannot name its values, so `Batch.AddUnprepared` needs
`WithBindMarkers` for a mapping by name, as every call does for a Go type
without a default; either fails before it is sent. `cql.ParamsOf` with
`cql.ByPosition()` is positional, so a batch needs no markers for it.

The default type of an integer follows its Go width: `int8` is tinyint,
`int16` smallint, `int32` int and `int64` bigint. Go `int` has no default,
since its width is the platform's and the column may be an int or a bigint:
a field of `int`, or of a slice, map or pointer of one, fails before anything
is sent. Use the Go type of the column's width, or set `WithBindMarkers`.
Only the server checks an inferred type against its column, so an `int64`
bound to an int column fails there, with an `InvalidQuery` error about value
sizes; the driver adds the marker types it inferred to that error, such as
"bind markers inferred as (bigint)". A prepared statement takes its marker
types from the server and has neither problem.

`Session.UnpreparedCommand(ctx, text)` runs text with nothing to bind and
no result, such as DDL, without a statement value. They take at most one `execopt.CompiledOptions`,
as the prepared calls do. Frequent statements should be prepared
once and shared. Create workers once per goroutine, rather than once per
HTTP request, and close each one. A worker dropped without `Close` is closed
when the garbage collector finds it unreachable, which may take a while.

For execution options:

- Omit them to use the session defaults.
- Compile recurring overrides once with `session.CompileOptions` and reuse the result.
- Give a statement its own defaults with `prepared.With(options)`, which
  compiles the `execopt.Options` on the statement's session, once, and
  returns a view of the statement whose calls use them; check the view's
  `Err` where it is made. The view shares the
  preparation, and options passed to a call are laid over its defaults field
  by field: a view that speculates and a call that sets `CQLTrace` do both.
  The order, lowest first, is the session's defaults, the view's fields, then
  the call's. A field none of them sets keeps the session's value.
- Use a request context deadline for a per-request time limit.

Compiled options snapshot explicit overrides and the originating session's defaults,
and belong to that session: another session rejects them with a
`*cql.ValidationError` whose `Field` is `"options"`, before anything is sent.
Compile the options once per session, from `CompiledOptions.Values` if need be;
the zero `CompiledOptions` works on every session. Policies and observers remain shared objects and must
support concurrent use.

Compiling options snapshots custom payloads and the session's defaults and precomputes request
parameters. Keep recurring compiled options alongside prepared statements rather
than rebuilding them per call. A worker's options remain fixed for its lifetime.
Normal default timestamps already vary per execution. A statement whose
timestamp comes from application data binds it with a `USING TIMESTAMP :ts`
marker, which works with every call, a worker included, and costs no compile
per request; `execopt.Options` has no timestamp field. A positional mapping
binds a `?` marker there like any other; a mapping by name binds it from a
field named `ts`, or, for `?`, one tagged `cql:"[timestamp]"`, the name the
server gives it (see Markers the server names, above). A request-specific payload is compiled into a fresh options value and
passed to a one-shot call. Context deadlines
provide request-specific time limits independently of compiled options.

## Workers

A goroutine that runs one statement many times can own a reusable `Worker`:
`prepared.Worker()`, or `prepared.With(options).Worker()`, keeps parameter
buffers and resolved options across executions and skips the one-shot calls'
pool hand-off, which saves about 2 to 4 percent of client CPU at high
concurrency. Several workers can share one preparation. A worker has the
statement's `Exec`, `Apply`, `One`, `Each`, `All`, `Run` and `RunPage`, without
per-call options; `Run` returns typed rows: check `Rows.Err()` after iteration
and close the rows. `RunPage` takes the page size as an argument, so a size
that changes per request needs no new options; zero uses the resolved page
size, and `cql.Unpaged` requests the whole result in one response.

A worker call while a `Rows` or `Page` of that worker is open, or while another
goroutine's call runs, returns `cqlerr.ErrBusy`. Close the worker when the
goroutine finishes with `defer worker.Close()`. Close returns at once;
transport writes and callbacks still in flight drain in the background. Call
`worker.Wait(ctx)` after Close only when the following code must not overlap
those callbacks. A worker dropped without `Close` is closed once the garbage
collector finds it unreachable, but close workers explicitly: collection timing
is unspecified. Do not keep workers in a `sync.Pool`: one the pool drops stays
open until it is closed.
