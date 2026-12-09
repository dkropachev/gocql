# Paging and borrowed results

Prefer `One` for a single row and `Each` or `All` to visit every row: they
reuse the worker's scratch space and leave nothing to close. `All` is the range
form, `for row, err := range prepared.All(ctx, parameters, &dst)`; each row is
valid until the next iteration and `break` releases the execution. `All`
returns no `Result`, so a successful run's warnings, trace and achieved
consistency are not available: use `Each` or `Run` when they matter. The
yielded pointer is `dst` for every row, so `append(rows, *row)` keeps a copy
while `append(ptrs, row)` keeps the same row many times. Pass a nil `dst` to
decode each row into a new value the loop may keep; `One` with a nil `dst`
only reports whether a row exists.
`Run(ctx, parameters)`, on a prepared statement or a worker, returns `Rows`,
which must be closed; iterate it
with `NextInto`, which decodes each row into a caller-owned destination and
fetches continuation pages as needed, or range over `rows.All(&dst)`, which
closes the rows when the loop ends. Payload fields still borrow the receive page. Their lifetime ends on
the next advancement or Close unless a retained `PageLease` pins that page.
`CloneRow` explicitly detaches the current row. A retained page survives Session.Close and
does not retain worker input storage.

When the rows run out or iteration fails, `NextInto` returns false and clears
`dst`, so that it holds no field of a released page; `Each` and `All` clear
`dst` the same way when their rows run out or fail. A decoder that preserves
its destination between rows, `cql.ReuseBuffers` or a `cql.RowWithReset`
reset, keeps the last row instead, and a loop or callback that stops early
leaves the row it stopped at, whose borrowed fields have expired. `NextInto`
with a nil `dst` ends iteration with a `cql.ValidationError`, which `Err`
returns; `All` accepts a nil `dst`. A `RowStream` never clears `dst`: its rows
own their storage.

For explicit paging call `RunPage(ctx, parameters, state, options)` with the
zero `cql.PageState` for the first page, and carry the returned page state to
the next call:

The page size is the `PageSize` of the options, such as options compiled once
with `session.CompileOptions(execopt.Options{PageSize: cql.Some(50)})`; unset, it
is the session's default.

<!-- snippet
var prepared *gocql.Prepared[int32, string]
var parameters int32
var state cql.PageState
var fifty execopt.CompiledOptions
func use(*string) {}
-->
```go
page, err := prepared.RunPage(ctx, parameters, state, fifty)
if err != nil {
	return err
}
for row, err := range page.All(nil) { // closes the page when the loop ends
	if err != nil {
		return err
	}
	use(row)
}
state = page.State()
```

`page.State()` resumes after the whole page, not after the last row you
read: rows a loop leaves behind by breaking early are skipped by the next
page. Compile the page size you will serve into the options and read the page to the end;
`page.Remaining()` counts the rows not yet read, also after the page closes.
`prepared.RunPage` serves
concurrent handlers, such as a paginated endpoint: keep `page.State()`, not the
page, or hand out `page.State().Cursor()`. A complete state returns an empty
page whose state is complete, without sending a request, so a client that
sends the last cursor back reads no rows instead of an error. A page size that comes from each request is compiled into options per
size, or for a few allowed sizes once. The page size `cql.Unpaged`, as
`execopt.Options{PageSize: cql.Some(cql.Unpaged)}`, sends no page size, so the
server returns the whole result in one response; `Prefetch` is then ignored,
since there is no next page. Keep it for small results. Check iteration errors and close all delivered pages.

For a paginated endpoint, `prepared.ReadPage(ctx, parameters, state, options)`
reads up to the options' page size, in rows, in one call and returns them, owned, with the state
after the last of them and the `Result`; there is nothing to close. ScyllaDB
can return a page shorter than requested, or an empty one, while more rows
remain; `ReadPage` fetches again for the rows still missing until it has
that many rows or the result is complete, so an endpoint with a page size of 50 items
returns 50 unless the result ends first. A failure returns the rows of the pages read
in full before it, with the state that fetches the failed page again.

<!-- snippet
var prepared *gocql.Prepared[int32, string]
var key []byte
var cursorParam string // the request's cursor parameter
var uid int32
var fifty execopt.CompiledOptions
-->
```go
state, err := cql.OpenPageState(key, cursorParam, []byte(strconv.Itoa(int(uid))))
if err != nil {
	return err
}
items, next, _, err := prepared.ReadPage(ctx, uid, state, fifty)
if err != nil {
	return err
}
cursor := next.NextSealedCursor(key, []byte(strconv.Itoa(int(uid)))) // "" once there is no next page
_, _ = items, cursor
```

To work or checkpoint page by page, range over `prepared.Pages(ctx,
parameters, state)`: each `Page` is closed when the loop body returns for it,
and its `State()` resumes after it. Unlike a loop over `RunPage`, `Pages`
prefetches as `Rows` do, requesting the next page while the body reads the
current one, unless `Prefetch` is false. A failure is yielded once, with a
page whose `State()` fetches the failed page again.

`rows.PageStart()` is the state at the start of the page `Rows` is reading,
the opposite end of the page from `page.State()`, and stays valid after an
error and after `Close`; `prepared.RunFrom(ctx, parameters, state)` returns
`Rows` that start at that page and prefetch as `Run` does. A long scan that
checkpoints `rows.PageStart()` resumes after an error or a restart without
skipping a row; the rows of the page it was reading are read again, so make
their processing idempotent. `Run`, `RunFrom` and `RunPage` that fail return
a handle whose `Err()` is the error and whose state is the one the call
took, the start state for `Run`, so a loop that checkpoints the handle's
state after a failed call resumes there rather than reading the scan as
complete. To save a checkpoint once per page, compare `rows.PageStart()` with
the last state saved using `Equal`. Running the statement again from the
start would read every row again.

<!-- snippet
var prepared *gocql.Prepared[int32, string]
var parameters int32
var state cql.PageState
func save(cql.PageState) {}
func use(*string) {}
-->
```go
for !state.Complete() {
	rows, err := prepared.RunFrom(ctx, parameters, state, execopt.Defaults)
	if err == nil {
		for row, rerr := range rows.All(nil) {
			if rerr != nil {
				err = rerr
				break
			}
			use(row)
			if !rows.PageStart().Equal(state) {
				state = rows.PageStart()
				save(state)
			}
		}
	}
	state = rows.PageStart() // after a failed RunFrom, the state it took
	save(state)
	if err != nil {
		return err // or back off and loop again
	}
}
```

`Rows`, `Each` and `All` prefetch by default: while you read one page, the
next is requested, so one page is in flight. `execopt.Options{Prefetch:
cql.Some(false)}` requests each page only when the previous one is read.
`One` reads one row, so when no options set `PageSize` it asks for at most two
rows.
A server that sends back a paging state the execution has already seen fails
it with `cqlerr.ErrPagingNoProgress`, since paging would loop, and a state
over the session's paging limits (`config.Limits`) with
`cqlerr.ErrPagingStateLimit`.

`page.State()` remains available after the page closes. A state distinguishes
the initial page, a continuation, and completion. `state.Cursor()` encodes
the whole state as a string, unpadded URL-safe base64, which
`cql.ParsePageState(cursor)` decodes; the start state encodes as empty, and
empty input decodes to it, so a request without a cursor starts paging.
`cql.PageState` has no `MarshalText` or `MarshalBinary`, so `encoding/json`
never writes the token of a `PageState` field by itself: put the cursor you
chose, sealed for a client, in a `string` field. The cursor carries the
server token, so authenticate it as the `cql.PageState` doc describes
before trusting one from a client: `state.SealedCursor(key, bind...)` returns
a cursor signed with HMAC-SHA256 under a secret key of at least 16 bytes and
over the `bind` values, such as the statement's CQL and the user the cursor
was issued to, and `cql.OpenPageState(key, cursor, bind...)` verifies it,
rejecting a forged or changed cursor, or one issued for other bind values,
with a `cql.ValidationError`. Sealing authenticates the cursor but does not
encrypt it. A complete state still has a cursor, which costs the client an
empty round trip: `state.NextSealedCursor(key, bind...)` and
`state.NextCursor()` return the cursor only when `More()` is true, and the
empty string otherwise, which the client takes to mean the end. The raw
server token is not exported: it cannot tell
the start from completion, so a cursor built from it alone would restart a
finished query. Use `More()` and `Complete()` to tell the states apart, and
`IsZero()` to spot the start state, which is neither. A `cql.PageState` holds
a slice, so `==` does not compile; `Equal` compares two states. Printing a state, with any `fmt` verb or in a
logged struct, and logging one with `log/slog`, shows `start`, `complete` or
`more(<n> bytes)`, never the token.
A page can hold fewer rows than the page size, or none, while `More()` is
still true, so decide whether to continue with `More()`, never with the
number of rows on the page.

Use `RowWithReset` with `ByteSliceCodec` for reusable owned buffered destinations.
See [streaming](streaming.md) for storage-reusing streaming decoders and explicit
incremental receive before a complete page arrives.

## Paging a `Query().Select`

A built `Session.Query().Select(...)` pages too, with the same state and the
same rules, but untyped: `q.RunPage(ctx, state, args...)` reads one page of
the builder's `PageSize`, and `q.Pages(ctx, state, args...)` ranges over the
pages. Keep `page.State()` to resume from a handler or after a restart; pass
the zero `cql.PageState` to start. A prepared query prefetches the next page
in `Pages`, and an `Unprepared` one reads a page at a time. `ReadPage`,
`RunFrom` and the other helpers above exist on `Prepared` only, as does
paging a `Raw`.
