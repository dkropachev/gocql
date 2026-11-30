# Quick start

Install the single v2 module:

```sh
go get github.com/scylladb/gocql/v2@v2.0.0-rc.1
```

Import `github.com/scylladb/gocql/v2` (`gocql`),
`github.com/scylladb/gocql/v2/config` and `github.com/scylladb/gocql/v2/cql`.
Build a configuration with `config.New(dialect, contactPoints...).Build()`,
naming the database and protocol version you connect to: `config.ScyllaV4`,
`config.CassandraV4` or `config.CassandraV5` (see
[connecting](connecting/index.md)), and open it with `gocql.Connect(ctx, cfg)`. Close the session when finished.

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
against server metadata. The prepared statement is safe to share between
goroutines and needs no Close: `prepared.Exec` runs a statement without
results, `prepared.One` reads one row, and `prepared.Each` or a range loop over
`prepared.All` visits every row.
Parameters are copied on admission.

A goroutine that runs one statement many times can own a reusable `Worker`:
`prepared.Worker()`, or `prepared.With(options).Worker()`, keeps parameter buffers and resolved options across
executions, and several workers can share one preparation. A worker has the
statement's `Exec`, `Apply`, `One`, `Each`, `All`, `Run` and `RunPage`, without
per-call options; `Run` returns typed rows: check `Rows.Err()` after iteration
and close the rows. A worker call while a
`Rows` of that worker is open, or while another goroutine's call runs, returns
`cqlerr.ErrBusy`. Close the worker when the goroutine finishes with
`defer worker.Close()`.
Close returns at once; transport writes and callbacks still in flight drain in
the background. Call `worker.Wait(ctx)` after Close only when the following
code must not overlap those callbacks.

`session.Close()` also returns at once: it stops new work and cancels the
requests in flight, and the connections and running callbacks finish in the
background. `session.Wait(ctx)` joins them. Call it after Close when the
following code must not overlap those callbacks, for example at the end of
`main` or of a graceful shutdown.

The repository's external-package `Example` and other `example_*_test.go` files
compile against the normal public API. The complete `examples/streaming` command
creates its own schema and validates its results:

```sh
go run ./examples/streaming -hosts 127.0.0.1:9042
```

Use `session.PrepareStream` with `cql.StreamStatement[P,R]` for a streaming-only
statement, then `prepared.Worker(streamOptions)` per goroutine. No buffered decoder
is needed. `Each` callbacks can return `gocql.StopIteration` to stop successfully.

See [streaming](statements/streaming.md) for capacity and ownership requirements,
and [configuration](connecting/index.md) for TLS/authentication.
