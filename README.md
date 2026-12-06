# gocql v2

gocql provides a typed Go driver for ScyllaDB and Apache Cassandra. Statements
pair explicit parameter encoders with result decoders, so a mismatch between a
Go type and a column fails when the statement is prepared.

```sh
go get github.com/scylladb/gocql/v2@v2.0.0-rc.1
```

## Quick start

The complete program [`examples/quickstart`](examples/quickstart/main.go)
creates a keyspace and a table, inserts rows and reads them back; run it with
`go run ./examples/quickstart -hosts 127.0.0.1:9042`. Its core assumes `gocql`,
`config` and `cql` imported from `github.com/scylladb/gocql/v2` and its
subpackages, and a table `app.users (id int PRIMARY KEY, name text)`:

```go
// The dialect names the database and protocol version: ScyllaV4,
// CassandraV4 or CassandraV5. Nothing is negotiated.
cfg, err := config.New(config.ScyllaV4, "127.0.0.1:9042").Build()
if err != nil { return err }
session, err := gocql.Connect(ctx, cfg)
if err != nil { return err }
// Close returns at once; Wait joins the connections and callbacks.
defer func() { _ = session.Wait(ctx) }()
defer session.Close()

// ParamsOf binds the fields of a struct; see below.
type Person struct {
    ID   int32
    Name string
}

// Statements pair codecs with CQL; Go infers the type arguments.
insert, err := session.Prepare(ctx, cql.Write(
    "INSERT INTO app.users (id, name) VALUES (?, ?)", cql.ParamsOf[Person]()))
if err != nil { return err }
if _, err := insert.Exec(ctx, Person{ID: 42, Name: "Ada"}, execopt.CompiledOptions{}); err != nil {
    return err
}

// OneParamOf and OneColumnOf derive the codec from the Go type.
byID, err := session.Prepare(ctx, cql.Select("SELECT name FROM app.users WHERE id = ?",
    cql.OneParamOf[int32](), cql.OneColumnOf[string]()))
if err != nil { return err }
var name string
found, _, err := byID.One(ctx, 42, &name, execopt.CompiledOptions{})
if err != nil { return err }
fmt.Println(found, name)

// Each visits every row, page by page; All is its range-loop form.
all, err := session.Prepare(ctx, cql.Select("SELECT name FROM app.users",
    cql.NoParams, cql.OneColumnOf[string]()))
if err != nil { return err }
_, err = all.Each(ctx, cql.NoParams, &name, func(n *string) error {
    fmt.Println(*n)
    return nil
}, execopt.CompiledOptions{})
return err
```

Structs map by column name: `cql.ParamsOf` binds a struct's fields and
`cql.RowOf` decodes a row into one, each field to the column its `cql` tag
names, or its name in snake_case. `cmd/cqlgen` generates the same mapping as
source. This snippet assumes a table
`app.accounts (id uuid PRIMARY KEY, name text, email text, tags list<text>)`:

<!-- snippet
var id cql.UUID
-->
```go
//go:generate go run github.com/scylladb/gocql/v2/cmd/cqlgen -type=User

type User struct {
    ID    cql.UUID `cql:"id"`
    Name  string   `cql:"name"`
    Email string   `cql:"email,notnull"`
    Tags  []string // the column "tags", by the snake_case name
}

insert, err := session.Prepare(ctx, cql.Write(
    "INSERT INTO app.accounts (id, name, email, tags) VALUES (?, ?, ?, ?)",
    cql.ParamsOf[User]()))
if err != nil { return err }
if _, err := insert.Exec(ctx, User{ID: id, Name: "Ada", Email: "ada@example.com"}, execopt.CompiledOptions{}); err != nil {
    return err
}

byID, err := session.Prepare(ctx, cql.Select(
    "SELECT id, name, email, tags FROM app.accounts WHERE id = ?",
    cql.OneParamOf[cql.UUID](), cql.RowOf[User]()))
if err != nil { return err }
var user User
found, _, err := byID.One(ctx, id, &user, execopt.CompiledOptions{})
if err != nil { return err }
if !found {
    return errors.New("no such user")
}
```

## Packages

Most programs import `gocql`, `config` and `cql`. The repository is one Go
module; compression and benchmarks are included in it.

| Package | Holds |
| --- | --- |
| `github.com/scylladb/gocql/v2` (`gocql`) | `Connect`, `Session`, `Prepared`, `Worker`, `Batch` |
| `config` | the session configuration and its execution defaults |
| `cql` | statements, types, codecs, values and consistency levels, including the streaming decoders (`cql.Stream*`) and run-time typed values (`cql.Value`, `cql.DynamicRows`) |
| `execopt` | per-execution options |
| `cqlerr` | the errors the driver returns |
| `routing`, `retry` | host selection, retry and speculation policies |
| `observe`, `metrics`, `event`, `cqltrace` | observation: hooks, counters, cluster events, server-side traces |
| `endpoint`, `auth` | addressing and dialing, authentication |
| `metadata` | cluster topology and schema |
| `cmd/cqlgen` | generates struct mappings as source |

## Documentation

- [Quick start](docs/source/quick-start.md), then
  [executing statements](docs/source/statements/index.md), including
  [workers](docs/source/statements/index.md#workers), and
  [streaming into caller storage](docs/source/statements/streaming.md) with its
  [standalone example](examples/streaming/main.go)
- [Connecting and configuration](docs/source/connecting/index.md), including
  [compression](docs/source/connecting/compression.md)
- [All documentation](docs/source/index.md) and the
  [migration guide from v1](docs/source/migrating-from-v1.md)
- [API contract](https://github.com/scylladb/gocql/blob/master/feature-specs/gocql-v2-api.md),
  [contribution guide](CONTRIBUTING.md) and [license](LICENSE)

## Development

```sh
go test -race -timeout=5m ./...
go test -tags integration -run '^$' ./...
go test -run '^$' -bench SingleConnection -benchtime=1x ./tests/bench/e2e
```

Replay benchmarks execute ten actual SELECT/INSERT cases using typed-control
recordings; [their recipe](tests/bench/e2e/README.md) explains regeneration.
Native integration requires [owned fixtures](tests/fixtures/README.md).
