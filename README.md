# gocql v2

gocql provides a typed Go driver for ScyllaDB and Apache Cassandra. Statements
pair explicit parameter encoders with result decoders. A `Worker` reuses an owned parameter snapshot across retries and paging.

```sh
go get github.com/scylladb/gocql/v2@v2.0.0-rc.1
```

The root package `github.com/scylladb/gocql/v2` (`gocql`) connects and runs
statements. The data vocabulary (statements, types, codecs, values and
consistency levels) lives in `github.com/scylladb/gocql/v2/cql`,
including the streaming decoders that write into caller storage (`cql.Stream*`)
and the values typed by metadata at run time (`cql.Value`, `cql.DynamicRows`).
Session configuration, its execution defaults included, is in `config`.
Cluster metadata (topology and schema) is in `metadata`, host selection in `routing`, authentication
in `auth`, addressing and dialing in `endpoint`, observation in `observe`, and
errors in `cqlerr`. The repository has one Go
module; compression and benchmarks are included in it.

## Typed execution

```go
import (
    gocql "github.com/scylladb/gocql/v2"
    "github.com/scylladb/gocql/v2/config"
    "github.com/scylladb/gocql/v2/cql"
)

// The dialect names the database and protocol version: ScyllaV4,
// CassandraV4 or CassandraV5. Nothing is negotiated.
cfg, err := config.New(config.ScyllaV4, "127.0.0.1:9042").Build()
if err != nil { return err }
session, err := gocql.Connect(ctx, cfg)
if err != nil { return err }
defer session.Close()

// OneParamOf and OneColumnOf derive the codec from the Go type.
statement := cql.Select("SELECT name FROM app.users WHERE id = ?",
    cql.OneParamOf[int32](), cql.OneColumnOf[string]())
prepared, err := session.Prepare(ctx, statement)
if err != nil { return err }
var name string
found, _, err := prepared.One(ctx, int32(42), &name)
if err != nil { return err }
fmt.Println(found, name)
```

Structs map by column name: `cql.ParamsOf` binds a struct's fields and
`cql.RowOf` decodes a row into one, each field to the column its `cql` tag
names, or its name in snake_case. They reflect the struct once, when the
mapping is built; `cmd/cqlgen` generates the same mapping as source, which
they then use instead:

```go
//go:generate go run github.com/scylladb/gocql/v2/cmd/cqlgen -type=User

type User struct {
    ID    cql.UUID `cql:"id"`
    Name  string   `cql:"name"`
    Email string   `cql:"email,notnull"`
    Tags  []string // the column tags
}

insert, err := session.Prepare(ctx, cql.Write(
    "INSERT INTO app.users (id, name, email, tags) VALUES (?, ?, ?, ?)",
    cql.ParamsOf[User]()))
if err != nil { return err }
if _, err := insert.Exec(ctx, User{ID: id, Name: "Ada", Email: "ada@example.com"}); err != nil {
    return err
}

byID, err := session.Prepare(ctx, cql.Select(
    "SELECT id, name, email, tags FROM app.users WHERE id = ?",
    cql.OneParamOf[cql.UUID](), cql.RowOf[User]()))
if err != nil { return err }
var user User
found, _, err := byID.One(ctx, id, &user)
```

`cql.CheckMapping` reports a mapping's tag or field type errors without a
cluster, and `cql.EncodeParams` and `cql.DecodeRow` run a mapping over
`cql.Value`s, for a unit test.

`Exec` handles statements with no result columns. Read rows with `One` for a
single row and `Each` to visit every row: both leave nothing to close. `Exec`
and `Each` return `(Result, error)` and `One` returns `(bool, Result, error)`;
the `Result` reports the coordinator, attempts, latency, row count and any
warnings, trace IDs or custom payload. A nil `Params` or
`Rows` means none when the type is `cql.EmptyParams` or `cql.EmptyRow`.
`cql.NewTimeUUID` and its range helpers return `cql.TimeUUID`, which supports
canonical string/JSON/text formatting and timestamp extraction. Use
`cql.TimeUUIDFromUUID` or `cql.ParseTimeUUID` for checked external input.
`cql.StringCodec` decodes text into an owned `string`; `cql.TextViewCodec` decodes
a `cql.Text` view of the response without copying. `cql.Params` and `cql.Row` build a mapping from explicit fields, while `cql.DynamicRows` and
`cql.DynamicParams` support metadata-driven applications. Custom codecs compile
against immutable `DataType`/`Columns` metadata; execution does not infer codecs
from arbitrary Go values; `cql.ScalarCodec` and `cql.TextMarshalerCodec` build a
scalar codec from two functions or a type's text form. See [custom codecs](docs/source/custom-codecs.md).

## Ownership and streaming

`prepared.Exec(ctx, input)`, `prepared.One(ctx, input, &dst)` and
`prepared.Each(ctx, input, &dst, fn)` run the statement once. They are safe for
concurrent use and run on queries the statement keeps for them, so they
allocate no per-call execution state. Every one of them takes at most one
`execopt.CompiledOptions` from `session.CompileOptions(options)`; passing none
uses the session default. They return
only when the execution has finished. `One` detaches borrowed fields before
returning, so its result remains valid.
`Each` lends borrowed fields only until `fn` returns; clone any values retained
by the callback. `Each` decodes every row into the same `dst`; with
`cql.ReuseBuffers`, or a `RowWithReset` reset that keeps slices, `[]byte` fields
reuse their capacity, so a slice kept from one row aliases the next row's data:
keep `bytes.Clone(row.Field)`. Return `gocql.StopIteration` to stop `Each` successfully; other
callback errors are returned and recorded as failures.

`prepared.All(ctx, input, &dst)` is the range form of `Each`:

```go
for row, err := range prepared.All(ctx, input, &dst) {
	if err != nil {
		return err
	}
	use(row)
}
```

Rows stream page by page, not into memory; each yielded row is valid until the
next iteration, and `break` releases the execution. An error is yielded once.
`All` returns no `Result`, so a successful run's warnings, trace and achieved
consistency are not available; use `Each` or `Run` when they matter.
`prepared.Run(ctx, input)` returns `Rows` for pull iteration, and
`prepared.RunPage(ctx, input, state, pageSize)` returns one `Page` for explicit
paging, such as a paginated endpoint that hands its client a cursor;
`prepared.ReadPage(ctx, input, state, n)` fills a page of `n` owned rows
across the short pages ScyllaDB returns, with nothing to close, and
`prepared.Pages(ctx, input, state)` ranges over pages with prefetch. `Rows`
and `Page` hold one of the statement's pooled queries until closed; `Session.Close` stops
handles still open, and a handle dropped without Close releases its query once
collected.

`prepared.Worker()` creates a reusable `Worker` owned by one goroutine, with
the session's default options or, through `prepared.With(options).Worker()`, others;
any number of workers can share one preparation. It resolves its options once and
skips the one-shot calls' pool hand-off, which saves about 2 to 4 percent of
client CPU at high concurrency. It has the statement's `Exec`, `Apply`, `One`,
`Each`, `All`, `Run` and `RunPage`, without the per-call options. `RunPage` takes the
page size as an argument, so a size that changes per request needs no new
options; zero uses the resolved page size. The page size `cql.Unpaged`, as that argument or as
`execopt.Options{PageSize: cql.Unpaged}`, requests the whole result in one
response.

`session.UnpreparedExec`, `session.UnpreparedApply`, `session.UnpreparedOne`,
`session.UnpreparedEach` and `session.UnpreparedAll` handle occasional CQL text executions without leaving a worker to close; prepare
a statement that runs repeatedly; `session.UnpreparedCommand(ctx, text)` runs
text with nothing to bind, such as DDL. Each call copies its parameters during admission. A worker call while
a `Rows` or `Page` of the worker is open, or while another goroutine's
call runs, returns `ErrBusy`; a call after an execution that already returned
waits until that execution's accepted writes drain. `worker.Close()`
permanently stops the worker and any open handle and returns at once; a call
running in another goroutine is cancelled and returns an error matching
`context.Canceled`. `worker.Wait(ctx)`
waits for the drain. A worker dropped without `Close` is closed once the
garbage collector finds it unreachable, but close workers explicitly: collection
timing is unspecified.

Buffered rows borrow receive pages. Views expire at the next advancement or
Close unless a retained `PageLease` pins the page. `CloneRow` explicitly detaches
the current row. `NextInto` writes typed fields into caller structs while payloads still
borrow their pages.

`session.PrepareStream(ctx, cql.StreamSelect(text, params, decoder))`
prepares directly for caller-storage decoding. Share its immutable handle and
create a `StreamWorker` per goroutine with `prepared.Worker(streamOptions)`. It decodes into
caller storage, reused from row to row. It buffers each page on
normal multiplexed connections by default. `execopt.StreamOptions{Incremental: cql.Some(execopt.IncrementalLimits{})}`
selects bounded incremental receive with an exclusive connection reservation. Read the
[streaming guide](docs/source/statements/streaming.md) and run the complete
[standalone example](examples/streaming/main.go):

```sh
go run ./examples/streaming -hosts 127.0.0.1:9042
```

The example creates and drops its own keyspace, validates every result, seeds
nested blob buffers, checks backing identity across pages, and exercises worker
admission and transport drain. It accepts protocol, compression, authentication
and verified TLS options; see `go run ./examples/streaming -h`.

The following table describes explicit **incremental** mode. Page-buffered
streams support the normal protocol/compression combinations and retain memory
proportional to concurrent response pages, within configured frame and
decompression limits. Idle receive caching is bounded by 16 MiB total, 9 MiB
per object and 64 objects per session.

| Streaming mode | Behavior |
| --- | --- |
| Protocol 4, raw or TLS, no compression | Incremental receive into caller storage |
| Protocol 5, raw or TLS, no compression | Checked segments with bounded staging |
| Protocol 5, raw or TLS, LZ4 | Bounded segment decompression |
| Protocol 4, LZ4 or Snappy frame compression | Explicit `StreamCapabilityError` before streaming submission |

Normal buffered execution supports negotiated LZ4 and Snappy subject to native
protocol rules; protocol 5 compression uses LZ4. Configure
`config.New(config.ScyllaV4, hosts...).WithCompression(config.LZ4Compression)` without a
compressor import.

## Configuration and extensions

Package `config` holds the session configuration. `config.New`
setters store the latest value, including invalid
values. `Build` validates the final settings and reports the first error;
correcting a setting and building again clears that error. Nil optional
providers remove overrides. A zero timeout is the default for a bound the
driver always applies, such as the connect timeout, and turns an optional one
off, such as a stall timeout.

`Connect` snapshots validated configuration before starting workers. Configure
TLS with a `config.TLS` holding a `crypto/tls` config, authentication with
`auth.Password`, `auth.PasswordFunc` for rotating credentials, or an
`auth.Provider`, and
routing/retry/speculation through the `RoutingPolicy`, `RetryPolicy` and `SpeculationPolicy`
fields of `execopt.Options`: for the whole session with `WithDefaults`, which
`Session.Defaults` reads back, and per execution.
Per-execution settings are written as plain `execopt.Options` values (package
`github.com/scylladb/gocql/v2/execopt`), for example
`execopt.Options{PageSize: 100}`, and compiled once into `execopt.CompiledOptions`,
which every execution entry point takes. `session.CompileOptions` makes them,
running the session's dialect checks up front and choosing the compiled form
its protocol uses. Passing none uses the session default. Compiled options
belong to their session: another session rejects them with a
`*cql.ValidationError`.
`endpoint.Dialer`, `endpoint.Resolver`,
`endpoint.Translator`, `ReconnectPolicy`, `routing.TokenPartitioner`,
`routing.Policy`, observers and immutable
metadata snapshots provide typed extension points. Host/shard pool sizing,
advanced shard awareness, cancellation and orphan budgets are independently configured.

## Development

```sh
go test -race -timeout=5m ./...
go test -tags integration -run '^$' ./...
go test -run '^$' -bench SingleConnection -benchtime=1x ./tests/bench/e2e
```

Replay benchmarks execute ten actual SELECT/INSERT cases using typed-control
recordings; [their recipe](tests/bench/e2e/README.md) explains regeneration. Native
integration requires [owned fixtures](tests/fixtures/README.md).

See the [documentation](docs/source/index.md),
[migration guide from v1](docs/source/migrating-from-v1.md),
[API contract](https://github.com/scylladb/gocql/blob/master/feature-specs/gocql-v2-api.md),
[contribution guide](CONTRIBUTING.md) and [license](LICENSE).
