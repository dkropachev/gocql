# Migrating from v1

v2 is a new module, `github.com/scylladb/gocql/v2`, with a typed API. It is
not source compatible with v1 (`github.com/scylladb/gocql`): every call site
that builds a cluster, runs a query or reads rows changes. This page lists what
changes and maps the most used v1 calls to their v2 form.

The two modules have different import paths, so one binary can import both and
move one package at a time. Give one of them an import alias, since both
packages are named `gocql`.

## What changes

- **Statements are typed.** A `cql.Statement[P, R]` names its parameter type
  `P` and row type `R`, and carries the encoder and decoder for them. The
  driver does not reflect over `interface{}` values on each call as v1's
  `Query(stmt, values...)` and `Scan(&a, &b)` did. Struct mappings
  (`cql.ParamsOf`, `cql.RowOf`) are built once and checked against the
  server's metadata when the statement is prepared.
- **Preparation is explicit.** v1 prepared every query with bind values behind
  the scenes. In v2, `session.Prepare` returns a `*gocql.Prepared` that you
  keep and share between goroutines. `session.UnpreparedExec` and its siblings
  run occasional CQL text without preparing it.
- **The context comes first.** Every call that talks to the cluster takes a
  `context.Context` as its first argument; there is no `WithContext`.
- **The database and protocol version are chosen, not negotiated.**
  `config.New` takes `config.ScyllaV4`, `config.CassandraV4` or
  `config.CassandraV5` first, and `gocql.Connect(ctx, cfg)` fails with
  `cqlerr.ServerMismatchError` when the cluster does not match.
- **Configuration is built and validated.** `config.New(...)` returns a
  builder; `Build` validates every setting and returns an immutable
  `config.Config`. Per-request defaults (consistency, timeouts, paging, retry,
  routing, speculation) are an `execopt.Options` passed to
  `Builder.WithDefaults`, and per-call overrides another
  `execopt.Options`. A zero duration means the default for a
  bound the driver always applies, such as `WithConnectTimeout`, and off for
  an optional one, such as `WithReadStallTimeout`.
- **Errors live in `cqlerr`.** Server errors are typed
  (`*cqlerr.WriteTimeoutError`, `*cqlerr.UnavailableError`, ...), and
  `cqlerr.ExecutionStatusOf` reports whether a failed request may have
  changed data.
- **Rows are borrowed.** Text and blob views returned by `cql.TextViewCodec` and
  `cql.BytesViewCodec` point into the response page and expire when the iteration
  moves on; `cql.StringCodec` and `cql.ByteSliceCodec` decode owned copies.
  See [streaming](statements/streaming.md) for the lifetime rules.
- **Defaults differ.** The driver's execution defaults use `LOCAL_QUORUM` (v1 used
  `QUORUM`), `LOCAL_SERIAL`, a 30 second timeout on each page, 5000-row pages, one
  page prefetched, token-aware routing and `retry.Safe`. On ScyllaDB the pool
  keeps one connection per shard unless configured otherwise.
- **`USE` is rejected.** A `USE` statement fails with `cqlerr.ErrUseStmt`; set
  the keyspace with `WithKeyspace` or qualify table names.

## Connecting

v1:

<!-- snippet: skip -->
```go
cluster := gocql.NewCluster("10.0.0.1", "10.0.0.2")
cluster.Keyspace = "app"
cluster.Consistency = gocql.LocalQuorum
cluster.Authenticator = gocql.PasswordAuthenticator{Username: "u", Password: "p"}
cluster.PoolConfig.HostSelectionPolicy = gocql.TokenAwareHostPolicy(gocql.DCAwareRoundRobinPolicy("dc1"))
session, err := cluster.CreateSession()
if err != nil {
	return err
}
defer session.Close()
```

v2:

```go
cfg, err := config.New(config.ScyllaV4, "10.0.0.1", "10.0.0.2").
	WithKeyspace("app").
	WithAuth(auth.Password("u", "p")).
	WithLocalDatacenter("dc1").
	WithDefaults(execopt.Options{Consistency: cql.Some(cql.ConsistencyLocalQuorum)}).
	Build()
if err != nil {
	return err
}
session, err := gocql.Connect(ctx, cfg)
if err != nil {
	return err
}
defer session.Close()
```

| v1 | v2 |
| --- | --- |
| `gocql.NewCluster(hosts...)` | `config.New(config.ScyllaV4, hosts...)`; a host without a port uses `WithPort`. As in v1, hosts that all name one port make it the default, which is also the port of discovered nodes; otherwise the default is 9042. `Build` rejects such hosts when `WithPort` names another port |
| `cluster.CreateSession()` | `cfg, err := builder.Build()`, then `gocql.Connect(ctx, cfg)` |
| `session.Close()`, which waited for the shutdown | `session.Close()` returns at once; `session.Wait(ctx)` waits for the shutdown, running callbacks included |
| `cluster.ProtoVersion` | the dialect passed to `config.New` |
| `cluster.Keyspace` | `WithKeyspace(name)` |
| `cluster.Consistency`, `SerialConsistency`, `PageSize`, `Timeout` | `WithDefaults(execopt.Options{...})` with `Consistency`, `SerialConsistency`, `PageSize`, `AttemptTimeout` and `PageTimeout`. v1's `Timeout` bounded each attempt, one request frame, which failed with `ErrTimeoutNoResponse` and went to the retry policy; `AttemptTimeout` does the same and is off by default. `PageTimeout` (30s by default) bounds a page, its retries included, and ends it with `cqlerr.ErrRequestTimeout`, which is not retried. `ExecutionTimeout` instead bounds the whole execution, every page and the time between pages included |
| `cluster.DefaultIdempotence` | `config.Builder.WithDefaultIdempotence(true)`: every ordinary statement is idempotent unless `execopt.Options.Idempotent` says otherwise |
| `cluster.ConnectTimeout` | `WithConnectTimeout(d)`; zero keeps the 5s default |
| `cluster.WriteTimeout`, `cluster.ReadTimeout` | `WithWriteStallTimeout(d)` and `WithReadStallTimeout(d)`, which drop a connection whose socket accepts or delivers no bytes for d. They are not request timeouts: v1's `Timeout` is the `AttemptTimeout` of `WithDefaults`, under its `PageTimeout` |
| limits on frame sizes, metadata depth and paging state (none in v1) | `WithLimits(config.Limits{...})`; a zero field keeps its default |
| `cluster.NumConns` | `WithPool(config.PerShard{Connections: n})` keeps shard awareness on ScyllaDB; `WithPool(config.PerHost{Connections: n})` keeps n per node |
| `cluster.MaxExcessShardConnectionsRate` | `WithPool(config.PerShard{MaxExcess: cql.Some(n)})`, a number of connections per shard rather than a rate |
| `cluster.MaxRequestsPerConn` | `WithLimits(config.Limits{MaxRequestsPerConnection: n})` |
| `cluster.Port` | `WithPort(port)` |
| `cluster.Authenticator = gocql.PasswordAuthenticator{...}` | `WithAuth(auth.Password(user, password))`; v1's `AllowedAuthenticators` follow the password, `auth.Password(user, password, allowed...)`, with constants such as `auth.PasswordAuthenticator` for the classes, and as in v1 none allows any. A class not allowed fails with an error wrapping `auth.ErrNotAllowed`, which `WithConnectRetry` does not retry. `auth.PasswordFunc(get, allowed...)` asks `get` for the credentials of every connection, for rotating them; `get` should serve cached credentials, since a session opens many connections at once. An empty username fails `Build` for `Password` and the connection for `PasswordFunc`. Other mechanisms implement `auth.Provider` |
| `cluster.SslOpts` | `WithTLS(config.TLS{Config: tlsConfig})`; `config.LoadTLSFiles(base, config.TLSFiles{CertFile, KeyFile, CAFile})` reads v1's `CertPath`, `KeyPath` and `CaPath`, and `config.TLS{Source: files}` with a source from `config.NewTLSFileSource` reloads them. v1 skipped verification unless `EnableHostVerification` was set; v2 verifies by default: without a `ServerName` each connection checks that the node's certificate names its IP address, so a node certificate without its IP address needs the base's `ServerName` set to a name it carries, or `TLS.Identity` returning a `VerifyName` per node, or `ChainOnly` to check the chain alone. `InsecureSkipVerify` reproduces v1's default and is not recommended |
| `cluster.Compressor` | `WithCompression(config.LZ4Compression)` or `config.SnappyCompression` |
| `cluster.PoolConfig.HostSelectionPolicy` | the default policy is token-aware; `WithLocalDatacenter(dc)` and `WithLocalRack(rack)` set its locality, and `routing.NewPolicy(routing.Options{...})` as the `RoutingPolicy` of `WithDefaults`, or of `execopt.Options` for some calls, changes the rest; see [load balancing](load-balancing.md) |
| `cluster.RetryPolicy` | the `RetryPolicy` of `WithDefaults(execopt.Options{...})`, for example `retry.Safe{MaxAttempts: n}` with n attempts in all; nil is the default, and `retry.NeverRetry{}` disables retries; see [retries](retry-policy.md) |
| `cluster.ReconnectionPolicy` | `WithReconnect(endpoint.ReconnectPolicy)`, or `endpoint.ReconnectFunc` for a function; its `Delay(endpoint.Reconnect)` gets the attempt, counted from 1, where v1's `GetInterval(currentRetry)` counted from 0, together with the node and the last error. `WithReconnect(nil)` is the default, `endpoint.Backoff{}`; `endpoint.Backoff` with other bounds and `MaxAttempts` replaces v1's `ExponentialReconnectionPolicy`, and a policy whose `Delay` returns false never reconnects |
| `cluster.ConvictionPolicy` | `WithConviction(endpoint.ConvictionPolicy)`; the default is `endpoint.SimpleConvictionPolicy{}` |
| `cluster.HostFilter` | `WithHostFilter(func(metadata.HostSnapshot) bool)`; to connect to one node by host ID, keep `host.HostID == id` |
| `cluster.AddressTranslator` | `WithAddressTranslator(endpoint.Translator)`, or `endpoint.MapTranslator(map[netip.Addr]string)` for a table from advertised IPs to IPs or DNS names, without ports (`Build` rejects a value with one); `Translate` is asked for the one endpoint a dial opens, its `endpoint.PortKind` saying which (`PortCQL`, `PortTLS`, `PortShardAware`, `PortShardAwareTLS`), and returns an `endpoint.Address`, `endpoint.AddressOf(addr)` for an address unchanged, whose host may be a DNS name: the driver resolves it once per dial and verifies TLS against it |
| `cluster.DNSResolver` | `WithResolver(endpoint.Resolver)`; `*net.Resolver` satisfies it |
| `cluster.Dialer` | `WithDialer(endpoint.Dialer)`; wrap `endpoint.DefaultDialer{}` to keep the default dial |
| `cluster.SocketKeepalive` | `WithSocket(config.Socket{Keepalive: period})`. The default changed from 15s to off: set `Keepalive: 15 * time.Second` to keep v1's probes. `Socket` also holds the source address, Nagle's algorithm, linger and buffer sizes |
| `cluster.DisableShardAwarePort` | `WithPool(config.PerShard{ShardAwarePort: cql.Some(false)})`; `PerShard.SourcePorts` sets the source ports |
| `cluster.ClientRoutesConfig` | `WithClientRoutes(config.ClientRoute{ConnectionID: id, Hostname: host}, ...)` |
| `cluster.Logger` | `WithLogger(*slog.Logger)`; `WithLogRateLimit(cql.Some(d))` sets how repeated records are collapsed, `cql.Some[time.Duration](0)` for none |
| `cluster.QueryObserver`, `BatchObserver` | `WithHooks(observe.Hooks{...})` |
| `cluster.DisableInitialHostLookup` (contact points only) | `WithDiscovery(false)` |
| `cluster.DefaultTimestamp = false` | `WithTimestampGenerator(config.ServerTimestamps)` |
| `cluster.CQLVersion` | `WithStartup(config.Startup{CQLVersion: version})` |
| `cluster.MaxPreparedStmts` | `WithPreparedCacheSize(cql.Some(n))` |
| `cluster.MaxWaitSchemaAgreement` | `WithSchemaChange(config.SchemaChange{Timeout: d})`; its `Poll` sets the poll interval, its `Wait` whether a schema change waits for agreement, and its `Hosts` whether down hosts are waited for (by default they are skipped) |
| `cluster.MetadataSchemaRequestTimeout` | `WithMetadata(config.Metadata{Timeout: d})`; on ScyllaDB its `ServerTimeout` sets the `USING TIMEOUT` of metadata queries |
| `cluster.ApplicationInfo` | `WithStartup(config.Startup{ApplicationName: name, ApplicationVersion: version, ClientID: id})` |
| `cluster.Events.DisableNodeStatusEvents`, `DisableTopologyEvents`, `DisableSchemaEvents` | `WithMetadata(config.Metadata{IgnoreEvents: []event.Kind{event.KindStatus, event.KindTopology, event.KindSchema}})` |
| `cluster.Consistency` with `SerialConsistency` 0 (no serial consistency) | no equivalent: every request carries a serial consistency, LOCAL_SERIAL unless the `SerialConsistency` of `WithDefaults` says SERIAL; statements that are not conditional ignore it |
| `cluster.DisableDriverConfigReporting` | `WithConfigReport(false)` |
| `cluster.InitialReconnectionPolicy` | `WithConnectRetry(endpoint.ReconnectPolicy)`; without it `Connect` tries once. It never retries rejected credentials, an authenticator class not allowed (`auth.ErrNotAllowed`), a server asking for authentication without `WithAuth` (`auth.ErrNoProvider`), an invalid request or a `cqlerr.ServerMismatchError`; `endpoint.Backoff` is a ready-made policy, whose zero value has no attempt limit, so set `MaxAttempts` or a deadline on `Connect`'s context |
| `cluster.ReconnectInterval` | no equivalent: a down node's pool is reopened under `WithReconnect` |
| `cluster.WriteCoalesceWaitTime` | no equivalent: a connection's writer sends every request queued while it was busy in one write |
| `cluster.IgnorePeerAddr` | no equivalent: use `WithAddressTranslator` to dial nodes elsewhere than they advertise |
| `cluster.MaxRoutingKeyInfo` | no equivalent: routing key information comes from each prepared statement's metadata, cached with it under `WithPreparedCacheSize` |
| `cluster.DisableSkipMetadata` | no equivalent: the driver decides for each execution whether to ask for result metadata |
| `cluster.HostDialer` | no equivalent: `WithDialer(endpoint.Dialer)` dials an `endpoint.DialTarget`, and the driver applies TLS (`WithTLS`) on top; `DialTarget.Network` and `DialTarget.DialAddress` are the resolved address to dial, and `DialTarget.Kind` and `DialTarget.Endpoint` name the endpoint dialed and its translated host |
| `cluster.AuthProvider` | no equivalent: an `auth.Provider` passed to `WithAuth` gets each connection's host in `Start` |
| `cluster.WarningsHandlerBuilder` | no equivalent: `cql.Result.Warnings()` returns a request's warnings, and `cqlerr.ExecutionError.Result.Warnings()` those of a failed one |
| `cluster.FrameHeaderObserver`, `cluster.StreamObserver`, `cluster.ConnectObserver` | no equivalent: `WithHooks(observe.Hooks{...})` observes requests and attempts, and `WithLogger` logs connection events |

Settings v1 spread over `ClusterConfig` fields are all builder methods in
v2; `go doc github.com/scylladb/gocql/v2/config.Builder` lists them with
their defaults. See [connecting](connecting/index.md).

## Queries

v1:

<!-- snippet: skip -->
```go
var name string
err := session.Query("SELECT name FROM users WHERE id = ?", id).
	WithContext(ctx).Consistency(gocql.One).Scan(&name)
if errors.Is(err, gocql.ErrNotFound) {
	// no row
}
```

v2:

<!-- snippet
var id int32
-->
```go
selectName, err := session.Prepare(ctx, cql.Select(
	"SELECT name FROM users WHERE id = ?",
	cql.OneParam(cql.Int32Codec),
	cql.OneColumn(cql.StringCodec),
))
if err != nil {
	return err
}
// Prepare once and keep selectName: preparing per request recompiles its
// mappings and starts a new query pool. Compile options once too, and keep
// them with the session.
one, err := session.CompileOptions(execopt.Options{Consistency: cql.Some(cql.ConsistencyOne)})
if err != nil {
	return err
}
var name string
found, _, err := selectName.One(ctx, id, &name, one)
if err != nil {
	return err
}
if !found {
	// no row
}
```

| v1 | v2 |
| --- | --- |
| `session.Query(stmt, values...)` | `session.Prepare(ctx, cql.Select(text, params, rows))` (or `cql.Write`, `cql.NewStatement`) once, then calls on the `*Prepared`; keep the handle: a repeated `Prepare` skips the PREPARE round trip through the session's cache, but still compiles the statement's mappings and returns a handle with a new, empty pool of queries |
| `query.Exec()` | `prepared.Exec(ctx, params)`; `session.UnpreparedExec(ctx, statement, params)` for one-off text, or `session.UnpreparedCommand(ctx, text)` for text without bind markers such as DDL |
| `query.Scan(&a, &b)` | `prepared.One(ctx, params, &row)`; `found` is false instead of `gocql.ErrNotFound` |
| `iter := query.Iter(); for iter.Scan(&a) {...}; iter.Close()` | `prepared.Each(ctx, params, &dst, fn)`, `for row, err := range prepared.All(ctx, params, &dst)`, or `rows, err := prepared.Run(ctx, params)` with `rows.NextInto(&row)`, `rows.Err()` and `rows.Close()` |
| `iter.MapScan(m)`, `iter.SliceMap()` | rows decoded with `cql.MapRows`, a `map[string]any` of owned Go values per row, so `gocql.Collect(prepared.All(ctx, params, nil))` gives `SliceMap`'s shape; or with `cql.DynamicRows`, whose `row.Map()` returns the same map, `row.All()` iterates over the columns, and `row.Get(name)` returns a `cql.Value`. The values have `cql.Value.Any`'s types, not v1's: int is `int32` (v1: `int`), a list or set `[]any` (v1: `[]string` for `list<text>`), a map `[]cql.Entry[any, any]` (v1: `map[string]int`), date `cql.Date` (v1: `time.Time`), varint and decimal `cql.Varint` and `cql.Decimal` (v1: `*big.Int` and `*inf.Dec`), a UDT `map[string]any`, so a ported `m["tags"].([]string)` compiles and then panics. Code that type-asserts reads the row into a struct with `cql.RowOf`, or calls `row.Get(name)` and a typed accessor or `cql.ValueAs` |
| `query.WithContext(ctx)` | `ctx` is the first argument |
| `query.Consistency(c)` | `execopt.Options{Consistency: cql.Some(c)}` |
| `query.SerialConsistency(gocql.LocalSerial)` | `execopt.Options{SerialConsistency: cql.Some(cql.ConsistencyLocalSerial)}` |
| `query.PageSize(n)` | `execopt.Options{PageSize: cql.Some(n)}` |
| `query.Prefetch(threshold)` | `execopt.Options{Prefetch: cql.Some(on)}`: prefetch is on or off, and when on `Rows`, `Each` and `All` request the next page as soon as a page arrives; the `Prefetch` of `WithDefaults` sets the default, true |
| `query.Idempotent(true)` | `statement.WithIdempotent(true)` on the `cql.Statement`, or `execopt.Options{Idempotent: cql.Some(true)}` for one execution |
| a time limit for one query other than the default | `execopt.Options{PageTimeout: cql.Some(d)}`, which replaces the default limit on each page (30s by default) for that execution, `ExecutionTimeout: cql.Some(d)` for a limit on the whole execution (none by default), or `AttemptTimeout: cql.Some(d)` for a limit on each attempt, after which the retry policy decides (none by default); `cql.Some[time.Duration](0)`, a set zero, removes any of them |
| `query.RetryPolicy(p)` | `execopt.Options{RetryPolicy: p}` |
| `query.WithTimestamp(ts)` | a `USING TIMESTAMP ?` marker bound like any parameter; `execopt.Options` has no timestamp field |
| `query.MapScanCAS(m)`, `query.ScanCAS(...)` for whether a write applied | `prepared.Apply(ctx, params)`, or `session.UnpreparedApply(ctx, statement, params)` for an occasional one, which return `(applied, result, err)`; `prepared.One` with a `cql.CASRows` decoder reads the previous values too |
| `query.Attempts()`, `query.Latency()` | the returned `cql.Result`'s `Attempts` and `AttemptLatency`, the sum of the completed attempts' latencies; `Retries` and `Speculations` say how many of the attempts were retries and speculative attempts |
| `iter.NumRows()` | `Result.FetchedRows`, the rows fetched over every page; `rows.Result().FetchedRows` on an open `Rows` |
| `query.Observer(o)` | `execopt.Options{Hooks: o}`, which v2 joins after the session's hooks; add `SessionHooks: cql.Some(false)` for v1's replacement |
| `iter.Host()` | `Result.HostID`; `rows.Result().HostID` on an open `Rows` |
| `query.GetRoutingKey()` | `prepared.Routing(params)`, whose `Token` is the partition's token |
| `query.RoutingKey(key)` | `execopt.Options{Partition: cql.Some(routing.Partition{Keyspace: ks, Table: t, Token: token})}`, for an unprepared statement or a batch of unprepared members; compute `token` with `metadata.Snapshot.Token(ks, t, values...)`, or from raw key bytes with `routing.Murmur3Partitioner().Token` of the key `routing.NewPartitionKey` builds |
| `query.Trace(tracer)` | `execopt.Options{CQLTrace: cql.Some(true)}`, then `cqltrace.Fetch`; see [tracing](tracing.md) |
| a keyspace other than the session's | a qualified table name |
| `query.Release()` | nothing to release; a reusable `prepared.Worker()` is closed with `Close` |

v1 sent a client timestamp with every request. v2 stamps only ordinary
statements. A statement is conditional when its rows decode through
`cql.CASRows` or its CQL is an INSERT, UPDATE, DELETE or BATCH with an `IF`
condition, and ordinary otherwise, on every server; v1's `Query.IsLWT` knew
it only from ScyllaDB's prepared metadata. The driver infers the kind, and
reports it as `PreparedInfo.StatementKind` and
`retry.Attempt.Routing.StatementKind`, unless the statement declares it with
`Statement.WithKind`, or is built by a `Session.Query()` verb, whose builder declares it (a conditional write
with `ReturnsApplied[R]()`) and which is not scanned.
Reading a SELECT through `cql.CASRows` fails before it is sent. A batch of built writes is
`session.Query().Batch().Add(...)`: `Build` for ordinary writes, or `ReturnsApplied[R]()` first when a member is
conditional, whose `Execute` returns `CASBatchRows[R]`; ScyllaDB and Cassandra return different rows for a
conditional batch (see [batches](statements/batches.md)).

One-shot calls take `execopt.CompiledOptions`, from `session.CompileOptions`;
compile them once and reuse them. `prepared.With(options)` takes
`execopt.Options`, compiles them on the statement's session and makes them a
statement's defaults, with any error in the view's `Err`. A goroutine that runs a statement in a loop can own a `*gocql.Worker`
from `prepared.Worker()`, or `prepared.With(options).Worker()` with options of its own. See [statements](statements/index.md).

### Struct mapping

v1 had no struct mapping in the driver; gocqlx added it. v2 maps struct fields
by their `cql` tags or names:

```go
type User struct {
	ID   cql.UUID `cql:"id"`
	Name string   `cql:"name"`
}

insertUser, err := session.Prepare(ctx, cql.Write(
	"INSERT INTO users (id, name) VALUES (?, ?)",
	cql.ParamsOf[User](),
))
```

An untagged field maps the column named by its name in snake_case, as gocqlx
maps it: `CreatedAt` is `created_at` and `UserID` is `user_id`. Unlike
gocqlx, an acronym's plural s stays in its word: `UserIDs` is `user_ids`,
not `user_i_ds`, so a column literally named `user_i_ds` needs a tag. Tag a
field whose column snake_case does not give, such as a column named in one
word (`createdat`).

| gocqlx | v2 |
| --- | --- |
| a field tagged `db:"name"`, gocqlx's default tag | tag it `cql:"name"`: v2 reads only the `cql` tag, so a field with a `db` tag alone maps its name in snake_case, and a column that differs fails at Prepare, naming a field that differs only in case. The tag grammar is `cql:"name,codec=X,notnull,nilunset"`, and `cql:"-"` skips a field as `db:"-"` did |
| a `time.Time` field | the same; `cql.TimestampTimeCodec` maps it by default, truncating to the millisecond as v1 did. Binding the zero `time.Time` fails: v1 wrote it as an empty value, which is almost always a field the application forgot to set. Bind a `cql.Nullable[time.Time]` or nil `*time.Time` for NULL. An empty value that v1 wrote still decodes, as the zero `time.Time`; a `cql.MaybeEmpty[time.Time]` field tells it apart. A date column decodes as midnight UTC, as in v1, and encodes a time at midnight in its own location as that calendar date, or one at midnight UTC as its UTC date |
| a `time.Duration` field | a CQL duration (`cql.TimeDurationCodec`), where v1 wrote a bigint; map a bigint column to an `int64` field. A time column maps the time since midnight, as in v1 |
| a `net.IP` field | the same: an inet column (`cql.IPCodec`), nil for NULL |
| a `[]byte` field | the same: nil binds NULL and `[]byte{}` an empty blob (`cql.ByteSliceCodec`); NULL decodes to nil |
| a `[]byte` field for a text or ascii column | the same: an untagged `[]byte`, or a type defined from it such as `json.RawMessage`, maps a blob or a text or ascii column, whichever the column is, as v1 scanned text into `[]byte`; text is validated as UTF-8 and ascii as ASCII. A `string` field, or `cql.Text` for a borrowed view, also works |
| a field of type `any` (`interface{}`) | a `cql.Value` field for a column of any type, or decode the row with `cql.MapRows` or `cql.DynamicRows` |
| a `cql.Option[T]` field | not a column type: use `*T` or `cql.Nullable[T]` |
| a `*T` field for a nullable column | the same: nil is NULL (`cql.PointerCodec`); `cql.Nullable[T]` also works |
| a `sql.NullString`, `sql.NullInt64`, `sql.NullTime` or `sql.Null[T]` field | the same: the `database/sql` nullable types map as `cql.Nullable` of their value, `Valid` false for NULL; `sql.NullByte` has no column, since CQL integers are signed |
| a `[]T` or `map[K]V` field for a collection | the same; the column's kind picks the codec. A nil slice or map binds NULL, as v1 did, and `[]T{}` an empty collection; NULL decodes to nil |
| a `map[T]struct{}` field for a set | the same |
| an empty value, as of a numeric column | a `cql.MaybeEmpty[T]` field; a plain field fails to decode it |
| a named type, such as `type Status string` | the same: it maps like its underlying type, also as `[]Status`, `*Status`, `cql.Nullable[Status]` or a map key or value |
| an `int` field | the same; it maps a bigint (`cql.IntCodec`). An unprepared call without `WithBindMarkers` cannot infer its marker type from `int`, which has no fixed width: use `int64` or `int32` |
| a `*big.Int` field for a varint | the same (`cql.VarintBigIntCodec`) |
| an `*inf.Dec` field for a decimal | the same: a type with `MarshalText` and `UnmarshalText` maps a decimal, varint, uuid, timeuuid, inet, date, time, timestamp or duration column through the value's canonical text, so `*inf.Dec`, shopspring's `decimal.Decimal`, google/uuid's `UUID` and `civil.Date` need no codec; a struct type with those methods maps through them for every column but a UDT or a tuple. `cql.Decimal` is the driver's own decimal type; `cql.DecimalFromRat` and `Decimal.Rat` convert a `*big.Rat` |
| an `int64` field for a timestamp, in milliseconds | tag it `cql:"name,codec=TimestampCodec"`; untagged, an `int64` maps bigint and counter only. A `time.Time` or `cql.Timestamp` field maps a timestamp with no tag |
| a `string` field for a uuid, timeuuid, inet, bigint, varint or decimal column | a field of the column's type: `cql.UUID`, `cql.TimeUUID`, `netip.Addr`, `int64`, `cql.Varint` or `cql.Decimal`, which v2 maps without converting through text; `cql.ParseUUID` and the other `Parse` functions convert a string. A type with `MarshalText` and `UnmarshalText` still maps those columns but bigint |
| the zero `gocql.UUID` bound to a timeuuid | `cql.NewTimeUUID()` for a new value, or a `cql.Nullable[cql.TimeUUID]` or nil pointer for NULL: binding the zero `cql.TimeUUID` fails, where v1 sent the nil UUID and the server rejected it |
| a struct field for a UDT, scanned by v1 by `cql` tag | the same: a struct with no codec of its own maps a UDT by field name, with the `cql` tag or snake_case as for rows, and also as `[]Address`, `*Address`, a map value and the other derived forms. Every UDT field needs a struct field |
| a UDT struct implementing `gocqlx.UDT` | a plain struct field, as above, or for `UDTName`, `IgnoreUnknownFields` or `AllowMissingFields` a `CQLCodec` method, which `cqlgen -udt=Address` generates, or `cql.WithCodec(cql.CodecOf[Address](cql.UDTName("", "address")))` |
| a UDT value written before `ALTER TYPE ADD` | the same: a missing or NULL UDT field decodes as the zero value |
| `WHERE ck > ? AND ck < ?` bound from one struct | named markers, `WHERE ck > :low AND ck < :high`: the server names both `?` markers `ck`, and `cql.ParamsOf` rejects binding one field to both |
| a tuple scanned into a struct | the same: a struct field maps a tuple by field position |
| one option list for the INSERT, SELECT and streamed mappings of a struct | `cql.Types(cql.WithCodec(...), cql.WithStreamDecoder(...))`, which each mapping applies as far as it uses it |
| `SELECT *` into a struct missing a column | `cql.RowOf[T](cql.IgnoreColumns("big_blob"))` to skip named columns, or `cql.IgnoreUnknownFields()` to skip every column without a field; without either every result column needs a field |

`cql.Params(cql.Param(...))` and `cql.Row(cql.Column(...))` map fields
explicitly. See [data types](data-types.md).

## Paging

v1 resumed with `query.PageState(state)` and read `iter.PageState()`. In v2,
`RunPage` takes the state and options, and returns one `gocql.Page`,
a value handle like `Rows`:

<!-- snippet
var listUsers *gocql.Prepared[cql.EmptyParams, string]
var state cql.PageState
var hundred execopt.CompiledOptions // compiled from execopt.Options{PageSize: cql.Some(100)}
-->
```go
page, err := listUsers.RunPage(ctx, cql.NoParams, state, hundred)
if err != nil {
	return err
}
for user, err := range page.All(nil) { // closes the page when the loop ends
	if err != nil {
		return err
	}
	// use user
}
cursor := page.State().Cursor() // the opaque cursor to hand out
```

The zero `cql.PageState`, as `state` is before the first page, starts
paging. `cql.ParsePageState(cursor)` restores the state, start and completion
included, an empty cursor being the start; `RunPage` with a complete state
returns an empty, complete page without sending a request. v1's raw `PageState()` bytes have
no v2 equivalent: they cannot tell the start from completion. The cursor carries server state: authenticate or encrypt it before giving
it to an untrusted client, with `page.State().NextSealedCursor(key, bind...)`
and `cql.OpenPageState`. v1 returned short or empty ScyllaDB pages as they
came; `listUsers.ReadPage(ctx, cql.NoParams, state, hundred)` fills a page across
them and returns owned rows with nothing to close. See
[paging](statements/paging.md).

## Batches and lightweight transactions

| v1 | v2 |
| --- | --- |
| `session.NewBatch(gocql.UnloggedBatch)` | `batch := gocql.Batch{Kind: cql.UnloggedBatch}` |
| `batch.Query(stmt, values...)` | `batch.Add(prepared, params)`, or `batch.AddUnprepared(session, statement, params)` |
| `session.ExecuteBatch(batch)` | `batch.Exec(ctx)`: the batch sends itself on its members' session |
| `session.ExecuteBatchCAS(batch, dest...)`, `MapExecuteBatchCAS` | `batch.Apply(ctx)` for the applied flag alone; `batch.RunConditional(ctx, cql.CASRows(decoder))` for the rows |
| `query.ScanCAS(dest...)`, `MapScanCAS` | a statement whose `Rows` is `cql.CASRows(decoder)`, read with `One`; `CASRow.Applied` reports the outcome |
| `batch.WithTimestamp(ts)` | a `USING TIMESTAMP ?` marker in each member's CQL, which the server names `[timestamp]`, bound by a field tagged `cql:"[timestamp]"` or a named marker (`USING TIMESTAMP :ts`); a batch has no timestamp field, and `execopt.Options` none either. Without one, the BATCH carries the session timestamp generator's value (`config.Builder.WithTimestampGenerator`) |
| `batch.DefaultTimestamp(false)` | `WithTimestampGenerator(config.ServerTimestamps)` for the session, so the server assigns the write time; per batch, a `USING TIMESTAMP ?` marker in each member |

`Exec` and `batch.Exec` reject a statement or batch known to be conditional,
since only the rows say whether it applied. The driver finds a conditional
statement from its CQL on Cassandra too, which does not mark one in
prepared metadata. See [batches](statements/batches.md) and
[lightweight transactions](statements/lightweight-transactions.md).

## Types

| v1 | v2 |
| --- | --- |
| `gocql.UUID`, `gocql.ParseUUID` | `cql.UUID`, `cql.ParseUUID`; it, `cql.UUIDFromBytes` and the date, time, timestamp and duration parsers fail with a `cql.ValidationError` |
| `gocql.TimeUUID()`, `gocql.UUIDFromTime` | `cql.NewTimeUUID()`, `cql.NewTimeUUIDAt` (type `cql.TimeUUID`). They never repeat a UUID within the process: calls for one timestamp step it by 100 ns, as the Java driver does. The node is a random per-process value with the multicast bit set, not the host's MAC address |
| `gocql.RandomUUID()` | `cql.NewRandomUUID()`, a version 4 `cql.UUID`; `UUID.Compare` orders uuids as a uuid column does |
| `gocql.UUID.Time`, `Clock`, `Node` | the same methods on `cql.TimeUUID`, with `Clock` returning `uint16` and `Node` `[6]byte`; convert a `cql.UUID` with `cql.TimeUUIDFromUUID`, which checks it is version 1 |
| `gocql.UUID.Timestamp` | `cql.TimeUUID.Ticks`, the 100-nanosecond intervals since 1582 |
| `gocql.UUID.MarshalJSON`, `UnmarshalJSON` | `MarshalText`/`UnmarshalText`, which `encoding/json` calls: a UUID is the same quoted string, and JSON null leaves the value unchanged; a zero `cql.TimeUUID` marshals as the nil UUID |
| `[]byte` for a blob | the same: nil binds NULL and `[]byte{}` an empty blob, and NULL decodes to nil (`cql.ByteSliceCodec`) |
| `net.IP` for an inet | the same, with `cql.IPCodec`; `netip.Addr` with `cql.AddrCodec` does not allocate |
| a `gocql.Unmarshaler` that reads NULL as a zero value | a `cql.Decoder` never sees NULL unless it implements `cql.NullDecoder`; otherwise the decode fails with `cql.ErrNull` |
| `gocql.NewNativeType`, `gocql.CollectionType`, `gocql.UDTTypeInfo` | `cql.ScalarType(kind)` or a predeclared type such as `cql.IntType`, `cql.ListType`, `cql.MapType`, `cql.UDTType`; none returns an error: an invalid type reports it through `DataType.Err` |
| a custom (class name) column type | `cql.CustomType(class)`; read it as bytes with `cql.ByteSliceCodec`, `cql.BytesViewCodec` or `cql.ValueCodec` |
| `gocql.Any`, `gocql.One`, `gocql.Two`, `gocql.Three` | `cql.ConsistencyAny`, `cql.ConsistencyOne`, `cql.ConsistencyTwo`, `cql.ConsistencyThree` |
| `gocql.Quorum`, `gocql.All`, `gocql.LocalQuorum`, `gocql.EachQuorum` | `cql.ConsistencyQuorum`, `cql.ConsistencyAll`, `cql.ConsistencyLocalQuorum`, `cql.ConsistencyEachQuorum` |
| `gocql.Serial`, `gocql.LocalSerial`, `gocql.LocalOne` | `cql.ConsistencySerial`, `cql.ConsistencyLocalSerial`, `cql.ConsistencyLocalOne`; `cql.ParseConsistency` reads a level's name |
| `gocql.Marshaler`, `gocql.Unmarshaler` | `cql.ConvertCodec` for a type that converts to a built-in one, `cql.TextMarshalerCodec` for one with `MarshalText`, `cql.ScalarCodec` for another scalar; otherwise `cql.Encoder[T]`, `cql.Decoder[T]`, `cql.Codec[T]`; see [custom codecs](custom-codecs.md) |
| `gocql.UnsetValue` | `cql.BindUnset[T]()`, a `nilunset` field tag, `cql.NilAsUnset()`, or `cql.UnsetValue()` for dynamic values; see [data types](data-types.md) |
| `gocql.Marshal(info, v)`, `gocql.Unmarshal(info, data, &v)` | `cql.ValueOf(typ, cql.CodecOf[T](), v)` and `cql.ValueAs(value, cql.CodecOf[T]())`, through a dynamic `cql.Value` rather than bytes: `CodecOf` derives the codec a struct field of type T maps with |
| `gocql.UUIDFromBytes` for a timeuuid | `cql.TimeUUIDFromBytes`, which checks it is version 1 |
| `*T` or `gocql.NullX` for NULL | `cql.NullableCodec` or `cql.Nullable[T]`, and `cql.PointerCodec` for a `*T`, which struct mappings also use; `cql.NonNull(v)` builds a present `Nullable` |
| NULL scanned into a non-pointer, read as the zero value | the same in `RowOf`, `StreamRowOf` and `CodecOf` fields, and `ParamsOf` binds a zero `time.Time` or `cql.TimeUUID` field back as NULL; `cql.NullAsError()` fails with `cql.ErrNull` instead, a `notnull` tag fails for any NULL, a pointer's included, and a `cql.Nullable[T]` or `*T` field tells NULL apart. `OneColumnOf[T]` reads it as zero too, and `OneColumn(codec)` fails with `cql.ErrNull` |
| `int64` for a counter column | `int64`, with `cql.Int64Codec`; `cql.BigIntValue` binds a counter increment |
| `gocql.UUID.IsEmpty` | `cql.UUID.IsZero`, and `cql.TimeUUID.IsZero` |

## Errors

| v1 | v2 |
| --- | --- |
| `gocql.ErrNotFound` from `Scan` | `One` returns `found == false` |
| `*gocql.RequestErrWriteTimeout`, `RequestErrReadTimeout`, `RequestErrUnavailable` | `*cqlerr.WriteTimeoutError`, `*cqlerr.ReadTimeoutError`, `*cqlerr.UnavailableError` |
| `gocql.RequestError` and its `Code()` | `cqlerr.ServerError`, or `errors.Is(err, cqlerr.CodeOverloaded)` |
| `gocql.ErrTimeoutNoResponse`, `ErrNoConnections` | the same names in `cqlerr` |
| `context.DeadlineExceeded` from the query's own `Timeout` | `cqlerr.ErrTimeoutNoResponse` for an attempt that outlived `AttemptTimeout`, which the retry policy may retry; for a page or execution that outlived `PageTimeout` or `ExecutionTimeout`, an error matching `cqlerr.ErrRequestTimeout`, which also matches `context.DeadlineExceeded` and is `cqlerr.KindTimeout`; the caller's own deadline matches only the latter and is `cqlerr.KindCanceled` |
| `gocql.Ignore` from `RetryPolicy.GetRetryType` | removed: a policy returns `retry.Stop`, and the caller decides what an ignored failure means |
| `gocql.ErrSessionClosed` | `cqlerr.ErrClosed` |
| `gocql.ErrKeyspaceDoesNotExist` | removed: a schema refresh treats a keyspace the server no longer has as dropped; a missing keyspace is `cqlerr.ErrNoKeyspace` |
| `RequestErrWriteTimeout.WriteType`, `RequestErrWriteFailure.WriteType` (strings) | `cqlerr.WriteType` constants (`cqlerr.WriteTypeSimple`, `WriteTypeBatchLog`, `WriteTypeCAS`, ...); its `String` returns the server's name; a type the driver does not know is `WriteTypeUnknown` |
| `ErrorMap` keyed by an address string | `cqlerr.ErrorMap` keyed by `netip.Addr`, an IPv4 replica by its 4-byte address, with a `cqlerr.FailureReason` for each replica in place of the raw code |
| `gocql.ErrNoHosts` | `Builder.Build` rejects an empty contact point list with a `*cql.ValidationError` |

A failed execution returns a `*cqlerr.ExecutionError` that lists every attempt.
`cqlerr.KindOf` groups errors by cause, and `cqlerr.ExecutionStatusOf` reports
whether a retry could apply a write twice. See [errors](errors.md).

## Policies, metadata and observation

| v1 | v2 |
| --- | --- |
| `gocql.TokenAwareHostPolicy(gocql.DCAwareRoundRobinPolicy(dc))` | the default policy with `config.Builder.WithLocalDatacenter(dc)`, or `routing.NewPolicy(routing.Options{Datacenter: dc})` |
| `gocql.TokenAwareHostPolicy(fallback, gocql.ShuffleReplicas())` | the default: replicas are shuffled unless `routing.Options.FixedReplicaOrder` is set |
| `gocql.DCAwareRoundRobinPolicy(dc)` without token awareness | `routing.Options{Datacenter: dc, NoTokenAware: true}` |
| `gocql.DCAwareRoundRobinPolicy` with remote failover (`HostPolicyOptionDisableDCFailover` not set) | `routing.Options{Remote: routing.RemoteOptions{Fallback: routing.RemoteAll}}`, which fails over at any consistency, as v1 did; `routing.RemoteNonLocal` fails over only requests whose consistency is not `LOCAL_*`, so none at v2's `LOCAL_QUORUM` default (v1's default was `QUORUM`); `Remote.MaxHostsPerDC` caps the remote hosts per datacenter |
| `gocql.RackAwareRoundRobinPolicy(dc, rack)` | `WithLocalDatacenter(dc).WithLocalRack(rack)`, or `routing.Options{Datacenter: dc, Rack: rack, NoTokenAware: true}` without token awareness |
| `gocql.HostPoolHostPolicy` and other custom policies | implement `routing.Policy` (Pick and Fallback), or adapt functions with `routing.Funcs` (a cheap first route and the plan) or `routing.PlanFunc` (the plan alone), and optionally `routing.Validator` and `routing.Learner`; test it on `routing/routingtest` snapshots; see [load balancing](load-balancing.md) |
| `&gocql.SimpleRetryPolicy{NumRetries: n}` | `retry.Safe{MaxAttempts: n + 1}`, speculative attempts counted; it retries a non-idempotent request only after a failure that reports it was not executed, or a read timeout that returned no data, and an idempotent one only after a transient failure, never a conditional request that may have executed |
| `&gocql.SimpleSpeculativeExecution{NumAttempts: n, TimeoutDelay: d}` | `retry.FixedSpeculation{After: d, MaxAttempts: n + 1}`, or implement `retry.SpeculationPolicy`; see [speculation](speculative-execution.md) |
| `session.KeyspaceMetadata(name)` | `session.Metadata().Keyspace(name)` on an immutable `*metadata.Snapshot` |
| `session.KeyspaceMetadata(ks)` to read one table | `session.Metadata().Table(ks, name)`, which copies one table rather than the keyspace; `KeyspaceNames()` lists the loaded keyspaces and `Host(id)` finds one host |
| `KeyspaceMetadata.Functions[name]`, `Aggregates[name]` | keyed by signature, such as `"add(int,int)"` or `"merge(map<text,int>)"`, without spaces outside quoted names: `metadata.Keyspace.Function(name, argTypes...)`, or `FunctionsNamed(name)` for every overload, and `metadata.Function.Signature()` returns the key; `session.Metadata().Function(ks, name, argTypes...)` and `Aggregate` copy only that one |
| `AggregateMetadata.FinalFunc`, `StateFunc` | `metadata.Aggregate.FinalFunc`, `StateFunc`: a `cql.Option[metadata.Function]`; `FinalFunc` is unset when the aggregate has none, and `StateFunc` is always set in a snapshot, since the driver rejects a schema whose aggregate names a function the keyspace does not hold |
| `KeyspaceMetadata.ToCQL()` | `metadata.Keyspace.ToCQL()` builds the statements from the metadata; `ServerCQL()` returns ScyllaDB's own `DESCRIBE KEYSPACE` output; `Table`, `View`, `Index`, `Type`, `Function` and `Aggregate` each have a `ToCQL` of their own |
| `KeyspaceMetadata.Tables` to list table names | `session.Metadata().TableNames(keyspace)`, sorted, without copying the schema; `ViewNames`, `TypeNames`, `IndexNames`, `FunctionSignatures` and `AggregateSignatures` list the other objects |
| `ColumnMetadata.Type`, a `TypeInfo` | `metadata.Column.Type` is the type as the schema spells it; `session.Metadata().ColumnType(ks, table, column)` returns its `cql.DataType`, user types resolved, and `metadata.Keyspace.ParseType(text)` parses any schema type of the keyspace |
| `KeyspaceMetadata.Views` or `Indexes` filtered by base table | `session.Metadata().TableViews(ks, table)` and `TableIndexes(ks, table)`, which copy only those |
| `KeyspaceMetadata.StrategyClass`, `StrategyOptions` | `metadata.Keyspace.Replication`, a `metadata.Replication`: `Class`, `Options`, `TabletBased` and `InitialTablets` |
| `KeyspaceMetadata.StrategyOptions` to read a replication factor | `metadata.Keyspace.Replication.Factor(dc)`, or `session.Metadata().Replication(ks).Factor(dc)`, which does not copy the keyspace's schema |
| a missing table, telling "dropped" from "not loaded" | `session.Metadata().Coverage(ks)`: under `metadata.CoverageFull`, a failed `Table` lookup in a keyspace `Replication(ks)` finds means the table does not exist; `Mode()` is the metadata mode |
| `session.KeyspaceMetadata` with a quoted name such as `"MyTable"` | lookups take the internal name, `MyTable`; `metadata.Name(cqlIdent)` converts a CQL identifier, and `metadata.Ident(name)` turns an internal name back into one, quoted only when it must be |
| `gocql.ColumnPartitionKey`, `ColumnClusteringKey`, `ColumnRegular`, `ColumnCompact`, `ColumnStatic` | `metadata.ColumnKindPartitionKey`, `ColumnKindClusteringKey`, `ColumnKindRegular`, `ColumnKindCompact`, `ColumnKindStatic` |
| `HostInfo.HostID()` | `metadata.HostSnapshot.HostID`, through its embedded `cql.Node` |
| `HostInfo.ConnectAddressAndPort()`, `DataCenter()`, `Rack()` | `metadata.HostSnapshot.Address` (host:port text, or the socket path of a Unix socket host), `AddrPort` (a `netip.AddrPort`), `Datacenter`, `Rack`, all from the embedded `cql.Node` |
| `HostInfo.Tokens()` | `session.Metadata().HostTokens(hostID)`, sorted `int64` tokens |
| `HostInfo.Version()`, `SchemaVersion()` | `metadata.HostSnapshot.ReleaseVersion`, the `release_version` text, and `SchemaVersion`, a `cql.UUID` read with the topology, stale after DDL; `Session.AwaitSchemaAgreement` returns the current agreed version |
| `HostInfo.ClusterName()` | `session.Metadata().ClusterName()` |
| `ViewMetadata.ReadRepairChance`, `DcLocalReadRepairChance` | `metadata.View.Options.ReadRepairChance`, `DCLocalReadRepairChance`, each a `cql.Option[float64]`, unset on servers without the option |
| `ViewMetadata.KeyspaceName`, `ViewName`, `BaseTableName` | `metadata.View.Keyspace`, `Name`, `BaseTable`, as `metadata.Table` names them |
| `IndexMetadata.KeyspaceName`, `TableName` | `metadata.Index.Keyspace`, `Table` |
| `IndexMetadata.Options["target"]` | `metadata.Index.Target`, the indexed column, and `TargetKind` (column, keys, values, entries, full); `Options` still holds the server's text |
| `IndexMetadata.Columns`, `PartitionKey`, `ClusteringColumns`, `OrderedColumns` | `metadata.Index.BackingView`, ScyllaDB's view that stores the index; nil on Cassandra |
| `TableMetadata.Equals` and the other metadata `Equals` methods | `Equal`, which compares IDs and schema versions too; `Table`, `View`, `Index`, `Keyspace`, `Type`, `Function`, `Aggregate` and `Column` have `SameSchema` to compare the structure alone, and `metadata.Diff` lists what differs |
| `TableMetadataOptions.GcGraceSeconds`, `MemtableFlushPeriodInMs`, `DefaultTimeToLive` | `metadata.TableOptions.GCGrace`, a `cql.Option[time.Duration]`, and `MemtableFlushPeriod`, `DefaultTTL`, each a `time.Duration` |
| `TableMetadataOptions.DcLocalReadRepairChance`, `BloomFilterFpChance`, `CrcCheckChance`, `MinIndexInterval`, `MaxIndexInterval` | `metadata.TableOptions.DCLocalReadRepairChance`, `BloomFilterFPChance`, `CRCCheckChance`, `MinIndexInterval`, `MaxIndexInterval`, each a `cql.Option`: the loader sets them, and `ToCQL` leaves an unset one to the server default instead of writing zero |
| `TableMetadata.Flags` (`[]string`) | `metadata.Table.Flags`, a `metadata.TableFlags` bit set: `Flags.Has(metadata.TableDense)`; `ToCQL` writes `WITH COMPACT STORAGE` for a dense table |
| ScyllaDB table extensions (`tombstone_gc`, `paxos_grace_seconds`, `per_partition_rate_limit`, `scylla_encryption_options`) read from raw bytes | `metadata.TableOptions.TombstoneGC`, `PaxosGrace`, `PerPartitionRateLimit`, and `Other` (CQL literal text); a view's `synchronous_updates` is `metadata.View.SynchronousUpdates`; `ToCQL` writes them all |
| `ColumnMetadata.ClusteringOrder` (string) and `Order` (`ASC`/`DESC`) | `metadata.Column.ClusteringOrder`, a `metadata.ColumnOrder`: `ColumnOrderAsc`, `ColumnOrderDesc`, or `ColumnOrderNone` for a column that is not a clustering column |
| `TableMetadata.ID`, `ViewMetadata.ID`, `BaseTableID` | `metadata.Table.ID`, `View.ID`, `View.BaseTableID`, and ScyllaDB's schema versions `Table.Version` and `View.Version`, all `cql.UUID` |
| `gocql.Type`, `gocql.TypeInt` and the other kind constants | `cql.Kind`, `cql.KindInt`, ...; `gocql.TypeAscii` is `cql.KindASCII`; an ascii column maps with `cql.StringCodec` or `cql.TextViewCodec`, which validate ASCII for it |
| `gocql.TypeVarchar` and `gocql.TypeText` | `cql.KindText`: text and varchar are one CQL type, and a column of either has that kind, so their types compare `Equal` |
| `ColumnMetadata.Index` (`ColumnIndexMetadata`) | removed: it described the pre-3.0 schema tables, which v2 does not read; use `metadata.Keyspace.Indexes` |
| `ColumnMetadata.ComponentIndex` | removed: a key column's position is its index in `metadata.Table.PartitionKey` or `ClusteringColumns` |
| `session.AwaitSchemaAgreement(ctx)` | `version, err := session.AwaitSchemaAgreement(ctx)`: it also returns the schema version the hosts agreed on |
| `gocql.ObservedQuery`, `QueryObserver` | the `Request`/`RequestEnd` and `Attempt`/`AttemptEnd` hooks of `observe.Hooks`, and `Prepare`/`PrepareEnd` for PREPAREs; `observe.Join` combines several |
| `ObservedQuery.Values`, `ObservedBatch.Values` | `observe.RequestStart.Values`, and each `RequestStart.BatchStatements` entry's `Values`: an `observe.BoundValues` view, valid until the request's `RequestEnd` hook returns, whose `Format` can redact columns |
| `ObservedQuery.Metrics`, per-host query metrics | `Session.HostMetrics`, which appends a `metrics.Host` per host, with its address, datacenter, rack and state: attempts, failures and their kinds (`Host.ErrorsOf`), connection attempts and failures, connections and requests in flight |
| `ObservedQuery.End.Sub(ObservedQuery.Start)` as a latency | `observe.RequestEvent.Waited`, the time the request waited for the cluster, without the time spent reading rows between pages |
| `gocql.ConnectObserver`, `HostStateNotifier` | `session.Subscribe(event.Filter{...})`: `event.KindPool` reports a host's pool connecting (`ChangePoolUp`) or the host marked down (`ChangePoolDown`), `KindStatus` and `KindTopology` the cluster's own events; a DOWN status event makes the session mark the host down, which a `ChangePoolDown` event reports first; each carries the host's `HostID`, `Datacenter` and `Rack` |

## Not carried over

- `session.Query(...).Bind` and other mutable query objects: a statement is
  immutable and its parameters are a typed value.
- Reflection over arbitrary Go values on each call: build the encoder and
  decoder once.
- Protocol version negotiation and protocols 3 and older: pick a dialect.
- `USE` statements: set the session keyspace or qualify table names.
