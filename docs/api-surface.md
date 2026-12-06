# Execution API surface

The public execution API is a grid: **statement kind** times **output shape**.
Each cell holds exactly one method. Streaming sits outside the grid as its own
API. Apply this whenever you add, rename, remove or review a public method that
executes a statement or reads its results.

## Dialect

A `Session` speaks one `config.Dialect` (`ScyllaV4`, `CassandraV4`,
`CassandraV5`), a value passed to `config.New` and reported by
`Session.Dialect`. It is not a
type parameter: one `*Session` type serves every dialect, so code that takes a
session names no dialect. The grid below is the same for every dialect. A
feature that only one dialect supports returns an error on a session of
another dialect, before anything is sent. See `docs/server-differences.md`.

## Statement kinds

1. **Throwaway**: CQL text executed once, unprepared. UX is the only concern:
   the fewest calls, no handle to close, options optional. Add no
   optimisations that only this path uses; it shares execution code with the
   reusable kinds, so that code keeps its full performance.
2. **Reusable**: a prepared statement. It gets every performance optimisation.
   It comes in two forms:
   - **Worker-owned**: one goroutine owns it, it keeps its buffers and
     resolved options across executions, and the caller closes it.
   - **Shared**: safe for any number of goroutines at once, with no close
     obligation; per-call state comes from an internal pool.
3. **Batch**: a `Batch` of members added by the other kinds, sent as one
   request. It follows the batch rules below; its row of the grid shows
   which method sends it for each output shape.

## Output shapes

1. **None**: success or error only.
2. **One row**.
3. **Many rows**: every row across all pages, in one call.
4. **Pages**: one page per call, resumed from a saved page state. It serves
   callers whose position must outlive the call: a paginated endpoint that
   hands the client a cursor, or a long scan that checkpoints and resumes after
   a restart. The other shapes page under the hood; of them, `Rows` exposes
   the state of the page it is reading (`Rows.PageStart`), which
   `Prepared.RunFrom`, an exception below, resumes from.

## The grid

| | None | One row | Many rows | Pages |
|---|---|---|---|---|
| Throwaway | `Session.UnpreparedExec` | `Session.UnpreparedOne` | `Session.UnpreparedEach`, `Session.UnpreparedAll` | empty by design |
| Worker-owned | `Worker.Exec` | `Worker.One` | `Worker.Each`, `Worker.All`, `Worker.Run` | `Worker.RunPage` |
| Shared | `Prepared.Exec` | `Prepared.One` | `Prepared.Each`, `Prepared.All`, `Prepared.Run` | `Prepared.RunPage` |
| Batch | `Batch.Exec` | `Batch.Apply` | `Batch.RunConditional` | empty by design |

Throwaway pages stay empty: a caller that pages through results is executing
the statement repeatedly, so it prepares the statement. Batch pages stay
empty because a BATCH response is a single page.

A batch sends itself, as a prepared statement does: its members belong to one
session, which `Batch.Add` checks, so the batch needs no session argument.
The batch row names its verbs for what a batch returns: its one-row and
many-rows verbs differ from the other rows', `Apply`, whose one row is
whether a conditional batch applied, and `RunConditional`, whose rows are a
conditional batch's.

`TestExecutionGrid` checks this table against the public API
(`testdata/api.txt`): every cell method exists with its row's prefix, its
column's verb and its row's options form, and every other exported method of
`Session`, `Worker`, `Prepared` and `Batch` is either a cell or on the test's
list of methods outside the grid. `TestExecutionGridBehavior` runs the same statement
through each row against a fake node and fails if a row misses a case's
expected outcome, or if the rows differ in rows, error classification, or the
consistency, page size, value and page state of the requests they send.

## Options

Every entry point takes the one overrides type, `execopt.CompiledOptions`, made
once by `Session.CompileOptions`, which runs the dialect checks up front and
chooses the compiled form the session's protocol uses. One small type configures
something else: `execopt.StreamOptions`, a stream's receive mode. Preparation
takes no options.

- Worker-owned: options are fixed when the worker is created, as the
  defaults of the `With` view `Prepared.Worker` is called on
  (`p.With(options).Worker()`), or the session defaults; `Worker` takes no
  arguments and its methods take no options. A stream worker's overrides
  are the defaults of `PreparedStream.With`.
- Shared: each call ends in `options execopt.CompiledOptions`, one
  parameter whose zero value uses the session defaults (`p.Exec(ctx, v,
  execopt.CompiledOptions{})`), so a second set of options cannot be passed
  and there is no runtime check for it. The type is
  `execopt.CompiledOptions`, not `execopt.Options`, because the shared form is the hot path:
  validation, payload copying and default resolution happen once at setup,
  and each call passes a pointer to the frozen result. `Prepared.With`
  returns a view whose calls use given defaults instead of the session's;
  options passed to a call are laid over them field by field, so the order,
  lowest first, is the session's defaults, the view's fields, then the
  call's. The combination is compiled once and cached
  in a few slots on the view, keyed by the call's compiled options, so a warm
  call allocates nothing, also when one set of options is shared by many
  views. The view shares the preparation and its pool, so it is
  not a new row. A view whose `execopt.Options.SpeculationPolicy` names a policy for
  a statement that cannot speculate (conditional, or not idempotent) fails
  every call, its `Worker` included, with a `cql.ValidationError` before
  sending, so `With` keeps its one-result form.
- Throwaway: each call ends in `options execopt.CompiledOptions`, the same
  single parameter, used as compiled; its zero value uses the session defaults.

A new cell follows the options form of its row.

## Streaming

Streaming is a standalone, performance-first API that decodes into caller
storage. It is always prepared, worker-owned, and has one output shape, many
rows: `Session.PrepareStream` → `PreparedStream.Worker` → `StreamWorker.Run` →
`RowStream`, read by pull (`NextInto`) or range (`All`), as `Rows` is.
Adding another shape or entry point to streaming is a change to
this rule, made with the maintainer.

Streaming and the many-rows methods fetch pages under the hood and expose no
page state. Explicit paging is the pages column only.

## Rules

- A new public execution method fills an empty cell or replaces the method in
  its cell. A second method in an occupied cell is a duplicate: merge the two
  or remove one. The many-rows column is the exception: it holds one method per
  consumption mode, and no others.
  - **Push**, `Each`: the driver calls back with each row.
  - **Range**, `All`: a range-over-func loop; `break` releases the execution.
    It takes a destination like `Each`, yields `(*R, error)`, and returns no
    `Result`; callers that need the result use `Each` or `Run`.
  - **Pull**, `Run` → `Rows`: the caller advances, picks the destination of
    each row, and can pin a page with `Retain`. Absent from the throwaway row,
    because it returns a handle.
- Handles are values, except `*RowStream` and `*PageLease`. `Rows`, `Page` and
  `CASBatchRows` are small values whose copies share one iterator, so they
  are returned, stored and passed like `cql.Result`; `Rows` carries a
  generation, so a copy kept from an earlier execution of a reused query is
  stale and reports `cqlerr.ErrStaleRows`, and a `Page` needs none, since
  each `RunPage` allocates a page that is never reused. `RowStream` stays a
  pointer: it decodes into caller storage it reuses and rejects concurrent
  `NextInto`, so it is one object with an identity, not a view of one.
  `PageLease` is a pointer too: it pins one page until its own `Close`,
  which a copy would release twice.
- A handle returned by the shared form (`Rows`, `Page`) holds a pooled query
  until it is closed. The session registers that query while the handle is
  open, so `Session.Close` stops the handle instead of waiting for it, and a
  `runtime.AddCleanup` releases the query if the handle is dropped unclosed.
- A setting that changes how a cell executes (consistency, timeouts) is an
  option, not a new method, and so is the page size of the pages column:
  `RunPage`, `ReadPage` and `Worker.RunPage` take it from
  `execopt.Options.PageSize`, a `cql.Option[int]` like every other optional
  setting, so a size that changes per request is compiled into options for each
  size, or for a few sizes once. Unpaged execution is the page size
  `cql.Unpaged`, as an option or as a session default
  (`config.Builder.WithDefaults`). Prefetch, in `execopt.Options`, is a `cql.Option[bool]`:
  unset keeps the default, and a set value turns prefetch on or off.
- The none column (`Exec`, `UnpreparedExec`, `Batch.Exec`) rejects a statement
  or batch the driver knows to be conditional with a `cql.ValidationError`
  whose `Field` is `"Exec"` before sending it, as it rejects a statement with
  result columns. A conditional result reports whether the write applied,
  and the none shape cannot return that. The driver infers the kind on every
  server, and the server may mark it, as ScyllaDB does in prepared metadata:
  a `cql.CASRows` decoder, or an INSERT, UPDATE, DELETE or BATCH whose CQL has
  an `IF` outside literals and comments, is conditional. A statement that can
  never be conditional, such as a SELECT, decoded with `cql.CASRows` is
  rejected with a `cql.ValidationError` before it is sent. Prepare fails
  when PREPARE metadata, where the server returns it, lacks the leading
  `[applied]` column a `cql.CASRows` decoder needs.
  The none column also rejects, before sending, a prepared statement whose
  PREPARE metadata has result columns, or an unprepared statement whose
  first word is SELECT: the none shape reads no rows. That holds at every
  consistency: a SERIAL or LOCAL_SERIAL read, run only to complete the
  Paxos rounds in progress on its partition, is run with `One(ctx, value,
  nil)`.
- The one-row column's `One` with a nil destination on a conditional
  statement fails before sending with a `cql.ValidationError`: every
  conditional write returns a row, so whether one exists says nothing of
  whether it applied. `Apply`, an exception below, reports that.
- Each column uses the same verbs in every row that fills it: `Exec`, `One`,
  `Each` with `All` and `Run` (no `Run` in the throwaway row), `RunPage`.
  Throwaway methods carry the `Unprepared` prefix in front of the verb. The
  batch row is the exception described under the grid.
- A member joins a batch through `Batch.Add`, which takes a `Prepared`, the
  form every reusable form starts from; a worker's statement joins through
  the `Prepared` it was made from. `Prepared.Statement` returns the
  statement prepared, whose `Rows` is the decoder `Batch.RunConditional`
  takes. `Prepared.Routing` reports
  where an execution with the given values and options would go. It lives on
  `Prepared`, which every reusable form starts from, and takes the shared
  form's options, so reading a route needs no worker, and `Prepared.Plan`
  returns the routes it would try under the policy the execution would use;
  `PreparedStream.Routing` and `PreparedStream.Plan` do the same for a
  streaming statement.
- Batches follow the batch rules below, not the grid.

## Batches

A batch is a reusable request: it gets the same performance treatment as the
reusable kinds, and its happy path is a reused `Batch` sent with `Batch.Exec`
and no options.

- **Building.** A member joins with a method of the batch, the receiver it
  changes: `Batch.Add(prepared, value)` for a prepared statement, and
  `Batch.AddUnprepared(session, statement, value)` for a throwaway
  statement, which compiles its parameters on every call like the other
  throwaway methods. Both encode the value straight into storage
  the `Batch` owns and touches no execution state. The zero `Batch` is ready,
  and `Reset` keeps the storage and the kind for the next batch. `Len` and
  `Size` report the statements and the encoded value bytes held, so a caller
  can split a batch under the server's batch size thresholds.
- **Kind.** The batch kind is batch state: the exported field `Batch.Kind`
  (`cql.LoggedBatch`, the zero value, `UnloggedBatch` or `CounterBatch`), set
  once while building. The batch's contents decide the kind (a counter batch
  holds only counter updates; unlogged is chosen because the members share a
  partition), so it is not repeated as an argument on each send.
- **Sending.** The batch sends itself, with its own kind, on the session its
  members belong to. A batch with no members has no session and is rejected
  with a `cql.ValidationError` before anything is sent:
  - None: `Batch.Exec`. A batch whose members the driver knows to be
    conditional is rejected before it is sent, because the result of an
    applied-or-not write cannot be returned as success or error alone.
  - One row: `Batch.Apply` → `(applied bool, cql.Result, error)`,
    the one-row shape of a conditional batch: whether it applied, as
    `CASBatchRows.Applied` reports it. It runs `RunConditional` with
    `cql.CASApplied` and closes the rows before it returns, so it leaves no
    handle and keeps no pooled query, and it rejects the same batches.
  - Rows: `Batch.RunConditional` → `CASBatchRows[X]`, the pull form
    of the many-rows column with the decoder fixed to `cql.CASRows`: only a
    conditional batch returns rows. The response is a single page with no
    continuation, so there is no page state and no `Page`. Like
    `Prepared.Run`'s rows, the rows hold a pooled query until they are
    closed, and the session registers it so that `Session.Close` stops them.
    `CASBatchRows` iterates like `Rows`, and its `Applied`, counted over
    every row's `[applied]` when the response arrives and so consuming no
    rows, reports whether every row applied, the one outcome
    test that holds on Cassandra and ScyllaDB alike. A batch whose members
    are all known not to be conditional is rejected before it is sent, the
    mirror of `Exec`'s rule. The driver offers no API mapping rows to
    statements: on ScyllaDB the row counter is the statement index, and on
    Cassandra rows are partition rows, so the mapping is documented, not
    computed.
- **Options.** As for the shared form: one `execopt.CompiledOptions`, so the
  send resolves nothing per call. The paging options, `PageSize` and
  `Prefetch`, are ignored, since a BATCH response is a single page, so the
  options compiled for statements serve batches too.
- **Performance contract.** Once a reused batch has reached its working size,
  appending, `Reset` and `Batch.Exec` allocate nothing
  (`internal/session/batch_allocs_test.go`), and `BenchmarkBatch` is the
  gate for changes to the path. To keep that:
  - `Batch.Exec` runs on a pooled session query and takes the void-result
    path. It returns no handle, and keeps no pooled query once it returns.
  - `Batch.RunConditional` keeps its request, plans and iterator on the
    `Batch` (`batchRows`), reused once the previous rows are closed, while
    `X` and the decoder stay the same, and the `Batch` keeps the applied
    tally of its latest send, tied to that storage. A warm send allocates
    only the held-query registration that `Prepared.Run` also pays
    (`TestRunBatchAllocs`, `TestRunConditionalBatchAllocs`).
  - The wire batch of an attempt reuses the batch's item storage. Only a
    concurrent speculative attempt builds its own.
  - Per-member work at send time is a lookup of the prepared ID on the
    attempt's host. Encoding, routing and validation happen at `Batch.Add`.
  - A cancelled execution that may still read the batch keeps its storage,
    and `Reset` abandons the storage to that execution instead of copying it
    on every send.
- **Routing.** The batch routes by its first routable member's keyspace,
  table and token. Members must share one session, checked at `Batch.Add`;
  they may span keyspaces, as a logged batch may.

## Exceptions

An exception is an execution method outside the grid, kept because it
removes boilerplate from a common call without adding a way to execute.
`TestExecutionGrid` lists each one, with the options form of its row.

- `Session.UnpreparedCommand` runs CQL text, given as a string, with no
  bind markers and no result columns, such as DDL. It is the
  throwaway none cell, `UnpreparedExec`, with `cql.Write(statement, cql.NoParams)` and
  the value `cql.NoParams` filled in, so it takes the throwaway row's
  `execopt.CompiledOptions`. Schema setup and occasional commands are most of the
  throwaway calls, and spelling the statement type and the empty parameters
  out in each one hid the CQL.
- `Prepared.Apply` and `Worker.Apply` run a conditional statement and return
  `(applied bool, cql.Result, error)`, as `Batch.Apply` does for a
  batch, reading only `[applied]` whatever the statement's row decoder. They
  take the options form of their row. They are the one-row shape of a
  conditional statement, where `One` would report a row that always exists;
  without them, reading whether a write applied meant declaring a
  `cql.CASRows` decoder on the statement. A statement known not to be
  conditional is rejected before it is sent. `Session.UnpreparedApply` is
  the same shape for the throwaway row and takes its options form, so an
  occasional conditional write, such as a lock or a migration marker, needs
  no preparation; one that runs often is still prepared.
- `Prepared.RunFrom` is the shared many-rows `Run` started at a saved page
  state instead of the first page, and takes the shared row's options form.
  It resumes a scan from `Rows.PageStart` or `Page.State` after an error or a
  restart with `Run`'s prefetch, which a loop of `RunPage` calls loses.
- `Prepared.ReadPage` is the shared pages cell, `RunPage`, filled: it fetches
  again until it has the rows asked for or the result is complete, so the
  short and empty pages ScyllaDB returns do not reach a paginated endpoint,
  and it returns owned rows with nothing to close. It takes the shared row's
  options form.
- `Prepared.Pages` is the shared pages cell as an iterator, `RunPage` in a
  loop with `Run`'s prefetch, for a loop that works or checkpoints page by
  page. It takes the shared row's options form.

## Session queries

`Session.Query` is not a cell of the grid: it executes nothing. It returns the
entry point whose verbs, `Select`, `Insert`, `Update`, `Delete`, `Create`,
`Alter`, `Drop`, `Truncate`, `Describe` and `Raw`, return immutable builders
over CQL text; the verb declares the statement's kind
(`cql.Statement.WithKind`), so the driver does not scan the text beyond its
first word. `Build(ctx)` is the one place a query prepares, cross-checks its
declaration against the server and compiles its defaults. The built query's own
verbs, `Select.One`, `All` and `Status`, `Write.Execute`, `WriteReturning.Execute`,
`Schema.Execute`, `Describe.One` and `All`, `Raw.Execute` and
`Query.Do`, run on the prepared statement, or throwaway with `Unprepared`; they
take `cql.Value` arguments, or, after `Args1` to `Args4`, typed ones (the
`Select1` to `WriteReturning4` types, generated into `query_args_gen.go`: they
encode through `cql.PairParams` on the caller's stack and check their count and
types at Build), and no per-call options in this version, and use the
grid's rows underneath. `UpdateBuilder.AsCounterUpdate` declares a counter
update (`cql.Statement.CounterUpdate`), which an unprepared statement needs, as
it has no counter column to show it. The write builders' `ReturnsApplied[R]`
declares a lightweight transaction that returns its `[applied]` row, with the
existing row decoded into `R`; a plain `Write` has no `[applied]` API at all. `Query.Batch` takes built writes as members (`BatchMember`): `Build` gives a `WriteBatch` whose `Execute` returns a `cql.Result`, and `ReturnsApplied[R]` first gives a `BatchReturning[R]` whose `Execute` returns `CASBatchRows[R]`, with the server-neutral checks at Build (conditional member and `ReturnsApplied` agree, counter updates are not mixed) and the server's own error for what the servers disagree on. A builder's `Options` and `PageSize` are
defaults laid over the session's, as `Prepared.With` lays them.

## Current deviations

None.

Record any deviation from these rules here, with what resolves it.
