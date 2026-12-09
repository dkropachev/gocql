# Connecting

A `config.Config` is built, never written by hand. Package
`github.com/scylladb/gocql/v2/config` holds the configuration API:
`config.New(dialect, contactPoints...)` returns a `Builder`, and each method sets one setting; settings you do
not choose keep the driver's behavior, and when a setting is chosen again the
last call wins. Setters only store values. `Build` validates the final configuration and
returns an immutable `Config` or the first validation error. A later setting
replaces an earlier one even if it was invalid, and correcting a setting then building
again clears its error. A nil optional provider removes an override. A zero
timeout is the default for a bound the driver always applies, such as the
connect timeout, and turns an optional one off, such as a stall timeout:

```go
cfg, err := config.New(config.ScyllaV4, "10.0.0.1", "10.0.0.2").
    WithKeyspace("app").
    WithPool(config.PerShard{Connections: 2}).
    WithDefaults(execopt.Options{
        Consistency: cql.Some(cql.ConsistencyLocalQuorum),
        PageTimeout: cql.Some(5 * time.Second),
    }).
    Build()
```

Contact points may include native ports; `WithPort` supplies the port when one is
absent, and is also the port of every discovered node whose metadata reports
none, as ScyllaDB's `system.peers` does not. Without `WithPort`, contact points
that all name one port make it the default, so `config.New(config.ScyllaV4,
"10.0.0.1:19042")` dials discovered nodes on 19042 too, and `Config.String`
shows it. With `WithPort` chosen, `Build` rejects contact points that all name
another port, unless `WithDiscovery(false)` or client routes are set.
`WithPort(0)` clears a chosen port, so the contact points decide it again. `Build` also
rejects a contact point it cannot parse, such as `"h:abc"`, and one that holds a
comma or whitespace, such as `"h1,h2"`: pass each contact point as its own
argument. A single absolute path, optionally prefixed with `unix:`, connects to a
Unix socket: no host discovery is then filled in unless chosen.

## Reusing a configuration

Each setter changes the builder it is called on and returns it, so calls
chain; it does not copy. Two configurations derived from one builder share
it, and the last setter wins for both. Test helpers and per-tenant
configurations that start from a shared base call `Clone` first:

```go
base := config.New(config.ScyllaV4, "10.0.0.1").WithKeyspace("app")
tenantA, err := base.Clone().WithKeyspace("tenant_a").Build()
if err != nil {
	return err
}
tenantB, err := base.Clone().WithKeyspace("tenant_b").Build()
```

A built `Config` is immutable: one can open any number of sessions, and
`gocql.Connect` can be called with it again after a session closed.

## Dialects

`config.New` takes the dialect first: the database and the native protocol
version you connect to.

```go
cfg, err := config.New(config.ScyllaV4, "10.0.0.1").Build()
if err != nil { return err }
session, err := gocql.Connect(ctx, cfg)
```

| Dialect | Database | Protocol |
|---|---|---|
| `config.ScyllaV4` | ScyllaDB | 4, with ScyllaDB's extensions |
| `config.CassandraV4` | Apache Cassandra | 4 |
| `config.CassandraV5` | Apache Cassandra 4.0 or later | 5 |

`config.ParseDialect` reads the names in the first column without the
package, `ScyllaV4`, `CassandraV4` and `CassandraV5`, in any case, and
`config.Dialect` implements `encoding.TextMarshaler` and `TextUnmarshaler`, so
the dialect can come from a flag (`flag.TextVar`) or a configuration file.

The driver negotiates no version: every connection speaks the dialect's, and
`Connect` fails when the cluster does not. It also fails with
`cqlerr.ServerMismatchError` when the cluster is not the dialect's database.
The dialect fixes how the driver reads results that differ between Cassandra
and ScyllaDB ([differences](../server-differences.md)), at no cost per request.
Because the dialect is part of the configuration, `Build` rejects settings the
dialect does not support. Protocol 5 compresses frames with LZ4 only, so
`CassandraV5` with Snappy fails at `Build`; use LZ4 or none.

Every session has the same type, `*gocql.Session`, whatever its dialect, so
code that serves several dialects takes a plain `*gocql.Session`.
`Session.Dialect` reports the dialect when code needs to branch on it. The zero
`Dialect` names none, and `Build` rejects it.

Zero turns a feature off when off is its default:
`WithErrorStatementText(0)`, the default, leaves the statement out of request
errors ([errors](../errors.md)). A feature that is on by default takes a
`cql.Option`, whose unset value keeps the default and whose set zero turns it
off: `WithPreparedCacheSize(cql.Some(0))` caches no prepared statements, and
`WithLogRateLimit(cql.Some[time.Duration](0))` collapses no repeated log records. On/off settings take a bool: `WithDiscovery`
and `WithConfigReport`.

Related settings are grouped into one value per setter, as `WithPool` and
`WithLimits` are: `WithTLS(config.TLS{...})`, `WithSocket(config.Socket{...})`,
`WithHeartbeat(config.Heartbeat{...})`,
`WithMetadata(config.Metadata{...})`, `WithSchemaChange(config.SchemaChange{...})`
and `WithStartup(config.Startup{...})`. Each call replaces the whole setting,
the zero value is the default, and a field left zero or unset keeps its
default. Where zero would be a value of its own, the field is a `cql.Option`:
`Metadata{Refresh: cql.Some[time.Duration](0)}` stops periodic metadata
reloads, `Heartbeat{Interval: cql.Some[time.Duration](0)}` sends no
heartbeats (a set zero duration, written with its type because a bare
`cql.Some(0)` is an `Option[int]`),
`Socket{ResetOnClose: true}` resets connections on close, `Metadata{Mode: metadata.ModeNone}` loads no schema, and
`Socket{Nagle: true}` turns Nagle's algorithm on. A `Socket`
option that differs from its default (`Nagle: true`, a positive `Keepalive`)
is required of a custom dialer's connection; one at its default, such as
`Nagle: false`, is applied best-effort. `SchemaChange.Wait` chooses what a schema change waits for before
it returns: the zero value and default, `config.SchemaChangeWaitRefresh`,
agreement among the nodes and then a metadata reload, `SchemaChangeWaitAgreement`, agreement alone, or `SchemaChangeWaitNone`, nothing.
Agreement skips hosts that are down unless `SchemaChange.Hosts`
is `config.SchemaAgreementAllHosts`. A `cql.ValidationError` from one of these names the setter in
its `Field` and the field, such as `Socket.Linger`, in its message.

```go
cfg, err := config.New(config.ScyllaV4, "10.0.0.1").
	WithTLS(config.TLS{Config: &tls.Config{MinVersion: tls.VersionTLS13}, Port: 9142}).
	WithSocket(config.Socket{Keepalive: 30 * time.Second}).
	WithMetadata(config.Metadata{Keyspaces: []string{"app"}}).
	WithStartup(config.Startup{ApplicationName: "billing", ApplicationVersion: "1.4.0"}).
	Build()
```

A zero duration follows one rule. A bound the driver always applies treats
zero as its default: `WithConnectTimeout(0)` is 5s, `WithDNSTimeout(0)` is 5s,
a zero `Heartbeat.Timeout` is 30s, and a zero `Metadata.Timeout`,
`SchemaChange.Timeout` or `SchemaChange.Poll` is its default too. An optional
feature treats zero as off: the stall timeouts, the
log rate limit, the prepared statement cache, error statement text and the
execution defaults' timeouts. A `cql.Option` field, such as `Heartbeat.Interval`, keeps
its default while unset, and a set zero turns it off. So a value left unset in a flag, an environment
variable or a file can be passed as is. `Build` rejects a negative duration.
A nil provider or policy restores
the driver's default: `WithReconnect(nil)` the default backoff,
`endpoint.Backoff{}`, and a nil `RetryPolicy` or `RoutingPolicy` in `execopt.Options`
keeps the default, `retry.Safe{MaxAttempts: 3}` or the default routing policy. Turning a policy off takes
an explicit value: `retry.NeverRetry{}`, or a reconnect policy (`endpoint.ReconnectFunc` adapts a function) whose `Delay` returns
false. `endpoint.Backoff` is a ready-made exponential policy, with an attempt
limit (`MaxAttempts`) and jitter, for `WithReconnect` and `WithConnectRetry`.
`WithTimestampGenerator(nil)` restores the driver's timestamps too. A
generator call that returns the zero `time.Time` sends no client timestamp, so
the server assigns one; `WithTimestampGenerator(config.ServerTimestamps)` does
that for every request.

## Execution defaults

`WithDefaults` sets the session's execution defaults as an `execopt.Options`:
the fields it sets are laid over the driver's defaults (`LOCAL_QUORUM`,
`LOCAL_SERIAL`, 30s per page and no limit on the whole execution, 5000-row
pages, one page prefetched, token-aware routing, `retry.Safe{MaxAttempts: 3}`
and no speculation), and the fields it leaves unset keep them. A second call
replaces the first whole. `Build` validates the defaults, and a
`cql.ValidationError` names the field after `WithDefaults` in its `Field`,
such as `WithDefaults.PageSize`. The fields that describe one execution
(`Now`, `Target`, `Idempotent`, `CQLTrace`, `CustomPayload`, `Hooks` and
`SessionHooks`) are rejected the same way: choose a `CQLTraceSampler`
instead of `CQLTrace`, and `WithHooks` instead of `Hooks`.
`WithDefaultIdempotence(true)` marks every ordinary statement idempotent,
though not conditional statements, SERIAL reads or counter writes; the
default, false, leaves each statement's own mark.

`Config.Defaults` and `Session.Defaults` return the defaults with every field
that can be a default set, so a configuration can start from another's. They
are meant for `WithDefaults`: compiled as call options, every field they set
overrides the value a `Prepared.With` view sets. They leave `Idempotent`
unset, since `WithDefaultIdempotence` chooses it; `Config.DefaultIdempotence`
and `Session.DefaultIdempotence` report it, so carry it across too, or the
derived configuration stops retrying and speculating ordinary statements:

```go
defaults := session.Defaults()
defaults.PageSize = cql.Some(1000)
cfg, err := config.New(config.ScyllaV4, "10.0.0.1").
	WithDefaults(defaults).
	WithDefaultIdempotence(session.DefaultIdempotence()).
	Build()
```

To change settings for some executions only, set the matching
`execopt.Options` fields; each field left unset keeps the session's value:

```go
reads, err := session.CompileOptions(execopt.Options{
	Consistency:   cql.Some(cql.ConsistencyOne),
	RoutingPolicy: routing.NewPolicy(routing.Options{Datacenter: "dc2"}),
})
```

Every execution calls the hooks `WithHooks` chose unless its
`execopt.Options.SessionHooks` is `cql.Some(false)`.
`Metadata.IgnoreEvents` lists the server
events the session does not listen for; empty listens for all. Refreshes
still deliver the Topology, Schema and ClientRoute events of what they
find, so `Session.Subscribe` rejects only `event.KindStatus` once it is
ignored.

`WithContactPoints` replaces the contact points. Slice arguments are copied,
and `Build` snapshots the finished configuration. `Build` reports an invalid
value with a `*cql.ValidationError` whose `Field` names the setter to fix and
whose message gives the limit, such as `gocql: invalid
WithLimits: MaxRequestsPerConnection must be 0 (the default) or 1 to 32768, got
40000`. `WithTLS` copies its `TLS.Config` when called. Callbacks and provider objects remain shared and must support
concurrent use.

`WithPool` sizes the pool. `config.PerShard{Connections: n}` keeps n
connections to every shard of each node (the zero `PerShard` is the default:
one connection, at most two excess, `MaxExcess`, dialing ScyllaDB's
shard-aware port from the source ports `SourcePorts`, which `ShardAwarePort`
turns off), and `config.PerHost{Connections: n}` keeps n per node regardless of
its shard count; each call replaces the whole setting. `PerHost` turns
shard-aware connection management off: connections use the regular port
only, the node picks their shards, and requests for a shard without a
connection take another shard's connection. Cassandra has no shard-aware port, so `Build` with a Cassandra dialect
rejects `SourcePorts` and a `ShardAwarePort` set true with a
`cql.ValidationError` wrapping a `cqlerr.UnsupportedSettingError`.

`WithConnectRetry(policy)` retries `Connect` when no contact point answers or
none resolves, resolving the contact points again in each round and
waiting `policy.Delay(n)` after the nth failed round, until `Delay` declines or
`Connect`'s context ends; rejected credentials, an authenticator class
`auth.Password` does not allow (`auth.ErrNotAllowed`), a server that asks for
authentication from a session without `WithAuth` (`auth.ErrNoProvider`), an
invalid request and a `cqlerr.ServerMismatchError` end it at once. `Build`
asks the policy once for attempt 1, rejects a negative delay, and the first
retry waits that answer. The policy receives an `endpoint.Reconnect`: its
`Attempt`, its `Err`, the failed round's error from attempt 2 on, so a
policy can give up on one that will not pass, and `Source`
`endpoint.ReconnectConnect`; under
`WithReconnect` the `Source` is `endpoint.ReconnectHost` and `Host` is the
node. Without it `Connect` tries once. The zero
`endpoint.Backoff` has no attempt limit, so bound the retries with
`MaxAttempts` or a deadline on `Connect`'s context:
`WithConnectRetry(endpoint.Backoff{Max: 10 * time.Second, MaxAttempts: 10})`.
`Socket.Linger` and `Metadata.ServerTimeout` round a fraction of their unit, a
second and a millisecond, up.

An explicit incremental stream occupies one configured connection through
idle time and pages. Default page-buffered streams use normal multiplexing. Cancellation interrupts work;
Session.Close rejects new work, cancels requests and returns at once;
Session.Wait joins the writers, workers and callbacks still draining.
Queries copy parameters during admission; the next execution waits within its
context for the preceding execution to drain.

`endpoint.Dialer` receives a typed `endpoint.DialTarget` and customizes host
setup. Besides the network and resolved address to dial (`Network`,
`DialAddress`), the target names the endpoint dialed (`Kind`, an `endpoint.PortKind`) and the address translator's answer for
it (`Endpoint`, whose host may be a DNS name). Hooks honor context cancellation and the selected endpoint/source.
A dialer that cannot open the connection from `DialTarget.LocalAddress`, such
as a SOCKS, SSH or other tunnel, cannot reach a shard through a shard-aware
port: the first such dial logs a warning, and the session dials only the
regular port from then on. `WithPool(config.PerShard{ShardAwarePort:
cql.Some(false)})` skips shard-aware ports from the start.
`endpoint.Resolver`, `endpoint.Translator`, `HostFilter` and `ReconnectPolicy` are
independent extension points. Synchronous callbacks must be prompt and must
not reenter blocking Close/Wait.

`WithResolver` takes an `endpoint.Resolver`, which resolves contact point,
client route and translated host names. `*net.Resolver` satisfies it; the default is
`net.DefaultResolver`. Each lookup runs on the calling goroutine with a context
bounded by `WithDNSTimeout`, so a resolver must return once that context is
done. To prefer or require IPv4, wrap a `*net.Resolver` and filter its result
or pass `"ip4"` as the network.

`WithAddressTranslator` takes an `endpoint.Translator`. On each connection
attempt it is called with the setup context, the node's `endpoint.Peer` (host ID,
datacenter, rack, advertised addresses and ports), the endpoint to dial as a
`netip.AddrPort` and its `endpoint.PortKind`: only the endpoint that attempt
opens, a ScyllaDB shard-aware port (`PortShardAware`, `PortShardAwareTLS`)
when the connection picks its shard by port, else the CQL port (`PortCQL`) or
the `TLS.Port` port (`PortTLS`). It returns the `endpoint.Address` to dial,
a host and a port, or `endpoint.AddressOf(addr)` for the input unchanged. A
host that is a DNS name, such as a load balancer's, is resolved once per
attempt through `WithResolver` within `WithDNSTimeout`, as client route host
names are, and the first address it resolves to is dialed. That name is then
the default name a TLS connection dialed on that endpoint sends and verifies,
in place of the node's IP address. A translation or lookup error fails the
attempt like a dial error, except for a shard-aware port, whose attempt falls
back to the CQL or TLS port.
A contact point is translated too, before it is discovered: its
`Peer.HostID` is the zero UUID, so a translator that builds per-node names
from the host ID returns `endpoint.AddressOf(addr)` for it.
`endpoint.TranslatorFunc` adapts a function.

To restrict a session to the node with one host ID, for example one taken
from `session.Metadata().Hosts()`, keep only that node with `WithHostFilter`;
the contact points still serve discovery:

<!-- snippet
var b *config.Builder
var id cql.UUID
-->
```go
b.WithHostFilter(func(host metadata.HostSnapshot) bool { return host.HostID == id })
```

The filter sees a node's identity and locality (addresses, host ID,
datacenter, rack, release version, shard count), not its state: `Enabled` is
always true there, `Connected` always false, and `Up` is whatever it was when
the driver last saw the node.

```{toctree}
:maxdepth: 1

authentication
compression
tls
```

`ConvictionPolicy.AddFailure(ConvictionEvent)` returns whether a connection
failure should mark the host down. The event carries the error, a detached
read-only `HostSnapshot` that can be retained, the `Source` (a pool connection
or the control connection) and, when the pool asked for one shard, the
`ShardID`. The pool asks for a shard when it dials a shard-aware port and knows
the host's shard count, which a new pool learns from its first connection.
It reports each failed attempt to open such a connection, after reconnection
retries; the event without a shard follows when the host has no connection
left. A dialer that cannot target shards connects wherever the server places
the connection, so `ShardID` names the shard the pool asked for.

A convicting verdict always marks the whole host down, for a shard event once
the pool stops filling and even though other shards are still connected:
there is no per-shard down state. A request for a shard without a connection
already uses another shard of the host, unless it names a shard or is
conditional.

`Reset(ConvictionEvent)` reports that connections opened again: with `ShardID`
set, the connection to a shard whose failure was reported; without it, the
first connection of a pool that had none, such as a new pool at startup or
after the host was marked down, or a pool that lost every connection.
Callbacks run concurrently, some on the goroutine that opens connections, so
they must not block. The default `endpoint.SimpleConvictionPolicy` convicts on every
whole-host failure, ignores single-shard failures, and its Reset is a no-op.
