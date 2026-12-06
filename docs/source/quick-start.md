# Quick start

Install the single v2 module:

```sh
go get github.com/scylladb/gocql/v2@v2.0.0-rc.1
```

Most programs import `github.com/scylladb/gocql/v2` (`gocql`),
`github.com/scylladb/gocql/v2/config` and `github.com/scylladb/gocql/v2/cql`.
The complete program [`examples/quickstart`](../../examples/quickstart/main.go)
creates a keyspace and table, then inserts and reads rows; run it against a
local node with:

```sh
go run ./examples/quickstart -hosts 127.0.0.1:9042
```

Its first steps, in short, against a table
`app.users (id int PRIMARY KEY, name text)`:

<!-- snippet
var user struct{ Name string }
-->
```go
// The dialect names the database and protocol version you connect to:
// config.ScyllaV4, config.CassandraV4 or config.CassandraV5. Nothing is
// negotiated (see connecting/index.md).
cfg, err := config.New(config.ScyllaV4, "127.0.0.1:9042").Build()
if err != nil {
    return err
}
session, err := gocql.Connect(ctx, cfg)
if err != nil {
    return err
}
// Close returns at once; Wait joins the connections and callbacks.
defer func() { _ = session.Wait(ctx) }()
defer session.Close()

// Go infers the statement's type arguments from its codecs.
byID, err := session.Prepare(ctx, cql.Select("SELECT name FROM app.users WHERE id = ?",
    cql.OneParamOf[int32](), cql.OneColumnOf[string]()))
if err != nil {
    return err
}
var name string
found, _, err := byID.One(ctx, 42, &name, execopt.CompiledOptions{}) // one row; nothing to close
if err != nil {
    return err
}
fmt.Println(found, name)

all, err := session.Prepare(ctx, cql.Select("SELECT name FROM app.users",
    cql.NoParams, cql.OneColumnOf[string]()))
if err != nil {
    return err
}
_, err = all.Each(ctx, cql.NoParams, &name, func(n *string) error {
    fmt.Println(*n) // every row, page by page; clone what you keep
    return nil
}, execopt.CompiledOptions{})
return err
```

A prepared statement is safe to share between goroutines and needs no Close.
`prepared.Exec` runs a statement without results, `prepared.One` reads one row,
and `prepared.Each` or a range loop over `prepared.All` visits every row.
Parameters are copied on admission. `cql.Write(text, params)` builds a
statement without results; `session.UnpreparedCommand(ctx, text)` runs DDL once.
The [statements guide](statements/index.md) covers the statement constructors,
`cql.NoParams`, struct mappings and the options of each call.

`session.Close()` returns at once: it stops new work and cancels the requests in
flight, and the connections and running callbacks finish in the background.
`session.Wait(ctx)` joins them. Call it after Close when the following code must
not overlap those callbacks, for example at the end of `main` or of a graceful
shutdown.

A goroutine that runs one statement many times can own a reusable `Worker`; see
[the Workers section of the statements guide](statements/index.md). The repository's external-package
`Example` and other `example_*_test.go` files compile against the normal public
API. The complete `examples/streaming` command creates its own schema and
validates its results:

```sh
go run ./examples/streaming -hosts 127.0.0.1:9042
```

Use `session.PrepareStream` with `cql.StreamStatement[P,R]` for a streaming-only
statement, then `prepared.Worker(streamOptions)` per goroutine. No buffered decoder
is needed. `Each` callbacks can return `gocql.StopIteration` to stop successfully.

See [streaming](statements/streaming.md) for capacity and ownership requirements,
and [configuration](connecting/index.md) for TLS/authentication.
