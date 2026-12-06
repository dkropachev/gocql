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
`prepared.RunPage(ctx, input, state, options)` one `Page` for explicit paging.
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
_, err = insert.Exec(ctx, cql.Pair[User, int32]{First: user, Second: 3600}, execopt.CompiledOptions{})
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
no result, such as DDL, without a statement value. They take one `execopt.CompiledOptions`,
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

## Queries built from raw CQL

`session.Query()` is the one entry point to queries built from CQL text. Its
verbs, `Select`, `Insert`, `Update`, `Delete`, `Create`, `Alter`, `Drop`,
`Truncate`, `Describe` and `Raw`, each return a builder; the verb says what the
statement is, so the driver takes its kind from the builder, through
`cql.Statement.WithKind`, and does not scan the text for an `IF`. A builder is
an immutable value (its methods return a copy), and `Build(ctx)` ends it. Build
is the only place a query touches the session: it scans the first word of the
text once, to check it against the verb and to refuse `USE`, prepares the
statement, checks the declaration against what the server reports, and compiles
the query's defaults. What Build returns holds nothing that changes afterwards:
it needs no lock, and is safe to share.

```go
q := session.Query()

getUser, err := q.Select("SELECT name FROM example.users WHERE id = ?").Build(ctx)
row, found, res, err := getUser.One(ctx, cql.IntValue(42)) // row is a cql.DynamicRow

nameOf, err := q.Select("SELECT name FROM example.users WHERE id = ?").Returns[string]().Build(ctx) // one scalar column
check, err := q.Select("SELECT id FROM example.users WHERE id = ?").PageSize(1).Build(ctx)
res, err = check.Status(ctx, cql.IntValue(42)) // runs the read, returns only the result

put, err := q.Insert("INSERT INTO example.users (id, name) VALUES (?, ?)").Build(ctx)
res, err = put.Execute(ctx, cql.IntValue(42), cql.TextValue("Ada"))

create, err := q.Insert("INSERT INTO example.users (id, name) VALUES (?, ?) IF NOT EXISTS").ReturnsApplied[cql.EmptyRow]().Build(ctx)
result, res, err := create.Execute(ctx, cql.IntValue(42), cql.TextValue("Ada")) // result.Applied; cql.EmptyRow reads [applied] alone

swap, err := q.Update("UPDATE example.users SET name = ? WHERE id = ? IF name = ?").ReturnsApplied[cql.DynamicRow]().Build(ctx)
swapped, res, err := swap.Execute(ctx, cql.TextValue("Grace"), cql.IntValue(42), cql.TextValue("Ada")) // swapped.Previous is the existing row

bump, err := q.Update("UPDATE example.counters SET hits = hits + ? WHERE id = ?").AsCounterUpdate().Build(ctx)
res, err = bump.Execute(ctx, cql.BigIntValue(1), cql.IntValue(42))

alter, err := q.Alter("ALTER TABLE example.users ADD phone text").Build(ctx)
res, err = alter.Execute(ctx)

resp, err := q.Do(ctx, "SELECT name FROM example.users WHERE id = ?", cql.IntValue(42)) // any text but USE
defer resp.Close()
```

| Verb | Declared kind | Built type | Methods |
|---|---|---|---|
| `Select` | ordinary, idempotent | `*Select[R]` | `One`, `All`, `Status` |
| `Insert`, `Update`, `Delete` | ordinary | `*Write` | `Execute`, `AddTo` |
| `Insert`, `Update`, `Delete` with `ReturnsApplied[R]()` | conditional | `*WriteReturning[R]` | `Execute` returning a `cql.CASRow[R]`, `AddTo` |
| `Update` with `AsCounterUpdate()` | ordinary, counter | `*Write` | `Execute`, `AddTo` |
| `Batch` of built writes | from its members | `*WriteBatch`, or `*BatchReturning[R]` with `ReturnsApplied[R]()` | `Execute` of one argument list per member; see [batches](batches.md) |
| `Create`, `Alter`, `Drop`, `Truncate` | unknown | `*Schema` | `Execute` |
| `Describe` | unknown, idempotent | `*Describe` | `One`, `All` |
| `Raw`, `Do` | unknown | `*Raw` | `Execute` returning a `Response` |

Every builder has `Options`; the data verbs have `Unprepared`; `Select`,
`Describe` and `Raw` have `PageSize`, `Select` has `Returns`, and the write verbs
have `ReturnsApplied`. `Unprepared`
sends the statement as a plain `QUERY` every time, as `session.UnpreparedOne`
does. `Options` replaces the query's execution defaults, which a prepared query
takes as `Prepared.With` does, so call it before `PageSize`, which sets one
field of them. A page size outside 1 to `cql.Unpaged` fails Build. `Status`
runs the read as `One` does, so the first page is read and its first row
decoded into a value it discards. `AddTo` adds the query to a `Batch`.

**What an unknown kind means.** `Create`, `Alter`, `Drop`, `Truncate`,
`Describe` and `Raw` declare an unknown kind, which the driver runs
conservatively: no client timestamp, no speculation, replicas in a fixed order,
and not idempotent by the session's default (`execopt.Options.Idempotent`
overrides it). After a statement whose response says the schema changed, the
session waits for schema agreement and refreshes its metadata as configured; a
failure of that wait is a `*cqlerr.SchemaAgreementError`. `USE` is refused by
every verb: the keyspace belongs to the session's configuration. `Describe`
works only against servers that implement `DESCRIBE` as a statement.

**`AsCounterUpdate`** declares an `UPDATE` of a counter column such as
`SET hits = hits + ?`. The driver recognizes a counter update in a prepared
statement from the counter columns of its bind markers and checks the
declaration against them at Build; an unprepared statement has none, so the
declaration is what tells it. A counter update gets no client timestamp, is not
idempotent by the session's default, and counts as a counter update in a batch,
which a logged batch rejects and a counter batch takes. It does not change the
statement's kind, which stays ordinary, and it has no `ReturnsApplied`.

**`ReturnsApplied[R]`** declares that an `Insert`, `Update` or `Delete` is a
lightweight transaction and that it returns its `[applied]` row, with the
existing row decoded into `R`: `cql.EmptyRow` reads `[applied]` alone and
decodes no existing row, `cql.DynamicRow` reads it untyped, and a struct whose
fields map to the columns reads it typed, matched by name as `cql.RowOf`
does. It is the conditional counterpart of `Returns`: both name the type of the
rows that come back. A plain write has no `[applied]` and no `Previous`: its
`Execute` returns only a `cql.Result`, and a conditional statement built
without `ReturnsApplied` is an error, so a condition that did not apply cannot
go unnoticed. The declaration, not the CQL text, decides routing: a
`ReturnsApplied` statement gets no client timestamp, is never speculated and
tries replicas in a fixed order. In a batch, `AddTo` contributes to the batch's
single `[applied]`; the batch reports one outcome, not one for each member.

**A declaration is checked once, at Build, wherever the server can confirm
it.** ScyllaDB reports a prepared lightweight transaction when it prepares it,
so an `Insert`, `Update` or `Delete` without `ReturnsApplied` that the server
reports conditional, or whose result metadata lists `[applied]`, fails Build
("statement returns [applied]; use ReturnsApplied"), as does a `ReturnsApplied`
it reports ordinary ("statement is not conditional"); a counter column among the bind markers of a statement not declared with
`AsCounterUpdate`, and the declaration with no counter column, fail it too.
Cassandra reports neither the flag nor a lightweight transaction's result
columns when preparing, and an unprepared statement has no metadata at all, so
Build cannot check either way there. A lightweight transaction left undeclared
is sent as an ordinary write, and the response, which carries an `[applied]`
column, fails the call with the same message; a `ReturnsApplied` on a statement
that is not conditional fails its first response ("statement is not
conditional"). Both checks run on the response's existing error path, after the
request was sent, so the first call of a wrong declaration was routed as the
declaration said. A counter update left undeclared is not recognized. The
driver does not scan for an `IF` and does not prepare an unprepared statement
to find out.

Arguments are `cql.Value`, one for each bind marker in order, until `Args`
types them (next section). This version has no per-call options (use
`session.Prepare` with `Prepared.With` for those) and no struct rows.

### Typed arguments

`Args1[A]()` to `Args4[A, B, C, D]()` declare that the statement takes that many
positional arguments of those Go types, one for each bind marker in order. The
built query's verbs then take them as typed parameters, with no `cql.Value` and
no boxing:

```go
q := session.Query()
var batch gocql.Batch

put, err := q.Insert("INSERT INTO example.users (id, name) VALUES (?, ?)").Args2[int32, string]().Build(ctx)
res, err := put.Execute(ctx, 42, "Ada")

byID, err := q.Select("SELECT name FROM example.users WHERE id = ?").Args1[int32]().Returns[string]().Build(ctx)
name, found, res, err := byID.One(ctx, 42)

err = put.AddTo(&batch, 43, "Grace") // into a gocql.Batch
```

`Args` is on every data builder (`Select`, `Insert`, `Update`, `Delete`,
`ReturnsApplied[R]()` and `AsCounterUpdate()`), and `Returns` and `Args` can come in
either order. Build is where it is checked, once, so a mistake fails before
anything is sent:

- A prepared query's bind markers must be as many as the arguments, and each
  Go type must encode into its marker's CQL type, as `cql.OneParamOf` does. A
  wrong count fails with the number the server reports and the `Args` that
  matches it.
- An unprepared query sends the types of its arguments, so each type must have
  a default CQL type. Go `int` has none: use `int32` or `int64`.

Four is the limit. A statement with more markers keeps the `cql.Value`
arguments, or goes through `session.Prepare` with a struct. The wire bytes are
those of the untyped query with the same values, and a typed call allocates no
more than the untyped one (`TestArgsWireEqualsUntyped`, `TestArgsAllocs`). The
code for the four arities is generated: `go generate .` rewrites
`query_args_gen.go` from `internal/gen/queryargs`, and `TestArgsGeneratedUpToDate`
fails when it is stale.

## Workers

A goroutine that runs one statement many times can own a reusable `Worker`:
`prepared.Worker()`, or `prepared.With(options).Worker()`, keeps parameter
buffers and resolved options across executions and skips the one-shot calls'
pool hand-off, which saves about 2 to 4 percent of client CPU at high
concurrency. Several workers can share one preparation. A worker has the
statement's `Exec`, `Apply`, `One`, `Each`, `All`, `Run` and `RunPage`, without
per-call options; `Run` returns typed rows: check `Rows.Err()` after iteration
and close the rows. `RunPage` has the page size of the worker's resolved options, and
`cql.Unpaged` requests the whole result in one response.

A worker call while a `Rows` or `Page` of that worker is open, or while another
goroutine's call runs, returns `cqlerr.ErrBusy`. Close the worker when the
goroutine finishes with `defer worker.Close()`. Close returns at once;
transport writes and callbacks still in flight drain in the background. Call
`worker.Wait(ctx)` after Close only when the following code must not overlap
those callbacks. A worker dropped without `Close` is closed once the garbage
collector finds it unreachable, but close workers explicitly: collection timing
is unspecified. Do not keep workers in a `sync.Pool`: one the pool drops stays
open until it is closed.
