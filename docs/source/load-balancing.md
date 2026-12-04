# Routing

Set `execopt.Options.RoutingPolicy` to a typed `routing.Policy`, in the session's
execution defaults (`config.Builder.WithDefaults`), or in the options
of some executions to route them by another policy while their other
settings stay the session's. The default is token-aware and
leader-aware with shuffled replicas, and a nil `RoutingPolicy` keeps it.
`routing.NewPolicy(routing.Options{...})` configures
datacenter/rack preference, remote fallback, latency ordering, and turns off
token awareness (`NoTokenAware`), replica shuffling (`FixedReplicaOrder`) or
leader-aware routing (`NoLeaderAware`). The zero `routing.Options` is the
default policy. Invalid options, such as a negative `Remote.MaxHostsPerDC`,
fail `Builder.Build` and `Session.CompileOptions` with a
`cql.ValidationError` whose `Field` names the option
(`Options.Remote.MaxHostsPerDC`, `Options.Latency.ExclusionThreshold`), and
so does the policy's `Validate`, also when a combinator or a
`routing.Forward` wraps the policy. `Remote.MaxHostsPerDC` with
`Remote.Fallback` `routing.RemoteNone` would have no effect and fails the
same way, with `Field` `Options.Remote.Fallback`. `Latency`
turns latency-aware routing on when its `Enabled` is true:
`routing.LatencyOptions{Enabled: true}` takes the defaults, and the zero
`LatencyOptions` keeps it off. A local datacenter or rack without eligible
hosts fails `Validate` with `Field` `Options.Datacenter` or `Options.Rack`
when the policy names it, and `WithLocalDatacenter` or `WithLocalRack` when
it comes from the session. `routing.SingleTarget` pins a typed
host/shard target.

## Local datacenter

`config.Builder.WithLocalDatacenter(dc)` sets the session's local
datacenter, and `WithLocalRack(rack)` optionally its rack. Every built-in policy whose `routing.Options`
name no `Datacenter` of their own takes it: the session's default, and any
an execution sets. Such a policy prefers
replicas in that datacenter and, unless `Remote.Fallback` lets a request
fall back, routes only there. A `routing.Options` with a `Rack` but no `Datacenter` prefers that
rack of the session's local datacenter, and one whose `Datacenter` is the
session's, without a `Rack`, keeps the session's rack. The default
consistency, `LOCAL_QUORUM`, is local to the datacenter of the coordinator,
so the session needs one on a cluster with more than one datacenter.
Set the locality there rather than in the default policy's
`routing.Options`. A default policy whose own `Datacenter` or `Rack`, as a
`routing.NewPolicy` given as is or wrapped in `routing.Forward`,
`FilterHosts`, `Prefer` or as `Concat`'s first policy, differs from
`WithLocalDatacenter` or `WithLocalRack` fails `Build` with a
`*cql.ValidationError` whose `Field` is `WithDefaults.RoutingPolicy`. Without
`WithLocalDatacenter`, such a policy's `Datacenter`, and its `Rack` unless
`WithLocalRack` sets one, becomes the session's locality, which per-call
policies and `Snapshot.Locality` see. Without either, whatever the shape
of the default policy, Connect infers it: the datacenter all the contact
points are in, or the cluster's only one, logged at Info. When the nodes the host
filter accepts span several datacenters and the contact points do not name
one, Connect fails with a `*cql.ValidationError` whose `Field` is
`WithLocalDatacenter` and whose message lists the datacenters. Connect also
fails when the local datacenter, or rack, has no eligible host.
`WithLocalRack` without `WithLocalDatacenter` names a rack within the
datacenter Connect infers; Connect fails with a `Field` of `WithLocalRack`
when that datacenter has no eligible host in the rack, or when there is no
datacenter to infer.

```go
cfg, err := config.New(config.ScyllaV4, "10.0.0.1").
	WithLocalDatacenter("dc1").
	Build()
```

## Connection pools follow the default policy

The session opens connection pools only for the hosts its default routing
policy uses. A policy reports them through the optional
`routing.HostSelector` interface, `Uses(m *metadata.Snapshot, h
metadata.HostSnapshot) bool`, which the session calls with its current
snapshot and the host with every field a snapshot holds, so a policy reads
the session's locality from `m.Locality()`; one that does not implement it
uses every host. The built-in policy uses the hosts of its local datacenter,
its own `Datacenter` or else the session's, and every host when
`Remote.Fallback` is `routing.RemoteNonLocal` or `routing.RemoteAll`, or
without a local datacenter. A default `routing.NewPolicy`, given as is,
with `RemoteNonLocal` at a `LOCAL_*` default consistency opens no pool
outside the local datacenter, since no request at that consistency falls
back; a request at another consistency opens the remote host's pool when
it falls back there;
`routing.SingleTarget` uses its target's host. `routing.Prefer` uses what
the policy it wraps uses, whatever routes it reorders,
`routing.FilterHosts(p, keep)` the hosts `p` uses that
`keep` accepts, and `routing.Concat` what any of its policies uses. A
`routing.PlanFunc` or `routing.Funcs` uses every host: wrap it in
`FilterHosts` to narrow its pools. So with
`WithLocalDatacenter("dc1")` and the default policy, a session holds no
connection to the hosts of other datacenters. The session asks again when a
host joins, comes up or changes datacenter. The host filter still decides
first: a host it rejects gets no pool whatever the policy says. A policy
that uses none of the cluster's hosts, such as one naming a datacenter the
cluster lacks or a `FilterHosts` whose `keep` rejects every host the policy
it wraps uses, fails `Connect` with its validation error; a policy that
validates but uses no host fails it too, with `Field`
`WithDefaults.RoutingPolicy`.

The host filter (`config.Builder.WithHostFilter`) and `FilterHosts`
differ in reach. A host the host filter rejects gets no connection at all:
not for requests, not for the control connection, and not for schema
agreement, and no policy's `Validate` counts it as eligible. A host a
`FilterHosts` rejects is only left out of that policy's routes and pools;
the control connection, discovery, schema agreement and other policies,
such as a per-call `execopt.Options.RoutingPolicy`, still use it.

A request routed to a host that has no pool still runs: an
`execopt.Options.RoutingPolicy` policy or an `execopt.Options.Target` that sends it
to another datacenter opens that host's pool, which the session then keeps
and reconnects like any other. While the pool opens, the request goes on to
the next route of its plan; when no route has a connection, it waits for the
pool, bounded by its context and the connect timeout, and runs there. Only
that first request pays for the dial. Requests whose plan has a connection
never wait and allocate nothing for this.


A custom `routing.Policy` implements Pick and Fallback against
immutable `metadata.Snapshot` and `routing.Info` values. A request pinned to a
host with `execopt.Options.Target`, a `cql.Option[metadata.Target]`, goes
there, to the target's `ShardID` when set, without consulting the policy; it
takes precedence over a `routing.SingleTarget` policy too. A pinned shard is
strict: the request fails rather than use another shard of the host, unless
the target's `AnyShardFallback` is set, just as for `SingleTarget`. The split
serves the happy
path, where the first route serves the request:

- `Pick` returns the first route without building a plan or allocating, or
  false when it has no cheap answer.
- `Fallback` returns a `routing.Plan` of every route the request may take, in
  order. The driver calls it only when the picked route fails or `Pick`
  returned false, and skips the picked route if the plan returns it again.
  A plan returns its routes lazily; `routing.PlanOf(routes...)` makes one
  from routes already in a slice.

A policy can be a pair of functions: `routing.Funcs` adapts a `PickFunc`
and a `FallbackFunc` to `Policy`. A `PickFunc` that ranges over
`routing.ReplicaRoutes`, which allocates nothing, serves most requests
without building a plan, as the built-in policy does; `FallbackFunc` builds
the plan only when the picked route fails. A nil `PickFunc` returns false,
and a nil `FallbackFunc` fails `Validate`, and so `Builder.Build`,
with a `cql.ValidationError`.

```go
// The first usable replica, cheaply; then the replicas and every other
// host: a request without a token, or whose replicas are all down, still
// has a route.
policy := routing.Funcs{
	PickFunc: func(info routing.Info, m *metadata.Snapshot) (metadata.Route, bool) {
		for r := range routing.ReplicaRoutes(info, m) {
			if r.Usable() {
				return r, true
			}
		}
		return metadata.Route{}, false
	},
	FallbackFunc: func(info routing.Info, m *metadata.Snapshot) routing.Plan {
		return routing.ConcatPlans(routing.ReplicaPlan(info, m), routing.HostPlan(m))
	},
}
```

A policy with no cheap first route can be a single function:
`routing.PlanFunc` adapts a `func(routing.Info, *metadata.Snapshot)
routing.Plan` to `Policy`, with a `Pick` that returns false and a
`Fallback` that calls the function, so every request builds a plan.

A policy may also implement two optional interfaces:

- `routing.Validator`: `Validate` checks the policy against a snapshot. The
  session calls it once per snapshot before routing with the policy; while it
  fails, so do the requests the policy would route, and Connect fails when it
  fails for the session's default policy.
- `routing.Learner`: `Learn` receives every attempt's outcome, a
  `routing.AttemptEvent`: the `routing.AttemptStart` the attempt began with,
  embedded, which holds the request's `routing.Info` as `Routing`, and its
  error, latency and status. The session calls it on the attempt's goroutine as the
  attempt ends, so it must be cheap and must not block.

Package `routing/routingtest` builds snapshots from hosts, schema, token
ranges and tablets, so a policy can be tested without a cluster;
`routingtest.Host` makes an up, connected host, `Cluster.Tables` adds
tables without writing their schema, and `routingtest.Request(ks, table,
token)` describes an ordinary request at a session's default levels, with
`StatementKind` set to `cql.OrdinaryStatement`, `Consistency` to
`LOCAL_QUORUM` and `SerialConsistency` to `LOCAL_SERIAL`.
`routingtest.Ring(replicationFactor, tokens)` builds `Cluster.TokenRanges`
from the token each host owns, placing replicas as `SimpleStrategy` does,
split at the ends of the ring as `Snapshot.TokenRanges` returns them; a
snapshot rejects ranges whose `Start` is not the `End` of the range before
them. A keyspace that `Cluster.TokenRanges` names and `Cluster.Keyspaces`
lacks is added as a vnode keyspace, whose ring then routes every table name,
and a `Cluster.Tablets` table and its tablet keyspace are added when
missing, so ring or tablets alone are enough to test routing. A `routing.Info` whose `StatementKind` is left at its
zero value, `cql.UnknownStatement`, routes as possibly conditional, in replica
order without `Pick`. A SERIAL or LOCAL_SERIAL read keeps its own kind,
`cql.OrdinaryStatement`, but runs a Paxos round, so the built-in policies
route it as they route a conditional statement; `info.Conditional()` reports
both, for a custom policy that treats conditional statements apart.

`routing.RoutesFor(policy, info, m)` returns the routes a session would try,
in order: it calls `Validate` first and returns its error, then takes the
route `Pick` gives and the routes of `Fallback` without that one. Test a
policy through it rather than through `Fallback` alone, so that a wrong
`Pick` or a failing `Validate` shows. A routingtest host owns the `End`
token of each range of `Cluster.TokenRanges` whose first replica it is, so
`Snapshot.HostTokens` answers in tests. The routes of a routingtest snapshot
have no pool: `Route.Usable` reports the host's `Up && Connected` from the
`Cluster`, and `routingtest.SetUsable(m, hostID, usable)` changes it later,
as a pool does when a host goes down. `Cluster.Partitioners` registers token
partitioners, as `WithPartitioner` does, and `routing.NewPartitionKey`
encodes a key, so a custom `routing.TokenPartitioner` can be tested on its
own; `routingtest.PartitionKey` is the same, panicking instead of returning
an error.

A request pinned with `execopt.Options.Target` goes to that target without
consulting the policy, so `Pick` and `Fallback` never see the `Target` of a
`routing.Info` set.

The session combines Pick and Fallback into the plan a request follows.
`Plan.Next` lazily returns `metadata.Route` values; Pick and Next must not
perform I/O or mutate inputs. A Route is a host and, optionally, a shard
(`Route.ShardID`, a `cql.Option[uint32]`), resolved by the plan: a request takes a
connection for exactly that shard of that host, or any connection of the host
when the route has no shard, and does not move to another shard or host on its own;
moving on is the plan's next Route. A plan takes routes from the snapshot, with
`routing.HostPlan` (every host once, in the order of `Hosts` from a host
that moves one on with each call, so that a policy that tries every host
spreads its requests across them, as the built-in policy's fallback does)
and `routing.ReplicaPlan` (the replicas of a request's token, each to the shard
that owns the token when the host's sharding is known, in placement order on
every call, since a conditional request must reach the same first replica
each time), which read the
snapshot one route per `Next` without copying its hosts, so a plan a request
abandons after its first route costs little. `routing.Routes` ranges over a
plan, and `slices.Collect(routing.Routes(plan))` collects it into a slice;
`routing.ReplicaRoutes(info, m)` ranges over the replica routes without
allocating, for a `Pick`, and `slices.AppendSeq(buf, routing.ReplicaRoutes(info, m))`
appends them to a buffer the policy reuses, one per concurrent call, as from
a `sync.Pool`. `routing.RouteTo` gives one host,
or one shard of it, and `WithShardID` and `ShardOf` narrow a route.
`Route.Datacenter` and `Route.Rack` name a route's locality, from the latest
snapshot that indexed the host. `Snapshot.Locality()` returns the session's
own datacenter and rack (`WithLocalDatacenter`, `WithLocalRack`), so a
policy compares routes with them without being given them again. These helpers return routes to every host,
including hosts the host filter rejects (`Route.Enabled` reports false) and
hosts that are down (`Route.Usable`, the pool's state now, which can differ
from the `HostSnapshot.Up` of the snapshot at hand).
`routing.FilterPlan` drops routes from a plan lazily, such as the routes to
some shard in a `PlanFunc` for some requests, and `routing.Routes` ranges
over one. A plan that tries the replicas, then every host, concatenates the
two plans with `routing.ConcatPlans`, as the `Funcs` above does:

```go
func replicasThenHosts(info routing.Info, m *metadata.Snapshot) routing.Plan {
	return routing.ConcatPlans(routing.ReplicaPlan(info, m), routing.HostPlan(m))
}
```

`HostPlan` does not skip the replicas; `ConcatPlans` skips a route an
earlier plan returned, so a replica is tried again only on any shard after
its own shard, as the built-in policy's plan does.

Three combinators wrap whole policies, and forward `Validate` and `Learn` to
the policies they wrap: `routing.FilterHosts(p, keep)` routes only to the
hosts `keep` accepts and opens pools only for them,
`routing.Prefer(p, prefer)` tries the routes `prefer` accepts first, and
`routing.Concat(p1, p2, ...)` tries each policy's routes in turn, skipping
repeats. `FilterHosts` fails `Validate` when `keep` rejects every host the
policy it wraps uses. `Prefer` costs little while `prefer` accepts most
picks; a request whose pick it rejects builds the wrapped policy's whole
plan and allocates to hold back the rejected routes, as a `PlanFunc` does
for every request. `Concat` validates when at least one of its policies does, since
its requests can then take that policy's routes, and fails with all their
errors, joined, only when none does. A combinator given a nil policy or
function, or wrapping a policy with a configuration error, such as a
`routing.NewPolicy` given invalid options, fails `Validate` with a
`cql.ValidationError`, whatever its other policies, so
`config.Builder.Build` and `Session.CompileOptions` reject it before
any request. Excluding hosts is `FilterHosts`'s job:

```go
// notDC2 falls back from the local datacenter to the others, for requests
// at any consistency, LOCAL_* included, except that it never routes to, nor
// opens a pool for, a host in dc2.
func notDC2() routing.Policy {
	return routing.FilterHosts(routing.NewPolicy(routing.Options{Remote: routing.RemoteOptions{Fallback: routing.RemoteAll}}), func(_ *metadata.Snapshot, h metadata.HostSnapshot) bool {
		return h.Datacenter != "dc2"
	})
}
```

A `PlanFunc` uses every host, so a plan function that keeps to one
datacenter is wrapped in `FilterHosts`, which also keeps the session's pools
there. `keep` gets the snapshot along with the host, the request's when it
judges a route and the session's current one when it judges a pool, so it
can read the session's own datacenter from `Snapshot.Locality`:

```go
// local routes to the hosts of the session's local datacenter, starting at
// a different one for each request, and the session opens pools only for
// them.
local := routing.FilterHosts(routing.PlanFunc(func(info routing.Info, m *metadata.Snapshot) routing.Plan {
	return routing.HostPlan(m)
}), func(m *metadata.Snapshot, h metadata.HostSnapshot) bool {
	dc, _ := m.Locality()
	return h.Datacenter == dc
})
```

`routing.RoutesFor(p, info, snapshot)` returns the routes a session would try
for a request under a policy, validating it first, in a policy's tests as
in a tool that shows where a request goes. `Prepared.Plan(value, opts...)`
and `PreparedStream.Plan` do so for a statement under the policy its
execution would use, the call's, the view's or the session's, and
`metadata.Route.String` prints a route as `<host ID>/shard3 (dc1/r1)`.

`routing.AttemptStart.Replica` and `cqlerr.AttemptFailure.Replica` report
whether an attempt's host was a replica of the request's token, and
`metrics.Host.NonReplicaAttempts` counts, per host, the attempts with a
token that were not: a rising count means token-aware routing is not
working, as for a mistyped or unloaded keyspace, an unknown partitioner,
`NoTokenAware`, `metadata.ModeNone` or a tablet not learned yet.

Built-in routing follows a route to a replica's shard with a route to any shard
of the same host, except for conditional requests, requests that name a shard
and leaders. Its Pick routes to one random replica when that replica is up and in the
preferred tier (the local rack, else the local datacenter); conditional,
leader-aware, latency-penalized and unshuffled requests go straight to
Fallback. It keeps private immutable indices and does not copy all hosts to
choose its first target.

## Built-in plan order

A plan of `routing.NewPolicy` tries, in order: the tablet's leader when
leader-aware routing applies, the replicas in the local rack (`Rack`), the other
replicas in the local datacenter (`Datacenter`, else the session's local
datacenter, or every datacenter without one), the replicas in other
datacenters when the request may fall back, then the hosts that are no
replicas in the same tiers: local rack, local datacenter, other
datacenters. So when a request falls back, a remote replica comes before a
local host that is no replica. `Remote.Fallback` says which requests may:

| `Remote.Fallback` | Requests that may fall back to other datacenters |
|---|---|
| `routing.RemoteNone` (zero, default) | none |
| `routing.RemoteNonLocal` | those at a consistency other than `LOCAL_ONE`, `LOCAL_QUORUM` and `LOCAL_SERIAL`, except a conditional one (`routing.Info.Conditional`) whose serial consistency, `Info.SerialConsistency`, is `LOCAL_SERIAL` |
| `routing.RemoteAll` | every request, `LOCAL_*` ones included |

A remote coordinator counts its own datacenter's replicas for a `LOCAL_*`
consistency, which is why `RemoteNonLocal` keeps those requests local. The
session's default consistency is `LOCAL_QUORUM` and its default serial
consistency `LOCAL_SERIAL`, so `RemoteNonLocal` applies only to requests
set to another consistency, such as `QUORUM` through `WithDefaults` or a
call's options; Connect logs a warning when the default policy has
`RemoteNonLocal` at a `LOCAL_*` default consistency. For datacenter
failover at the default consistency, use `RemoteAll`:

```go
cfg, err := config.New(config.ScyllaV4, "10.0.0.1").
	WithLocalDatacenter("dc1").
	WithDefaults(execopt.Options{RoutingPolicy: routing.NewPolicy(routing.Options{
		Remote: routing.RemoteOptions{Fallback: routing.RemoteAll},
	})}).
	Build()
```

`Remote.MaxHostsPerDC`, when positive, caps how many hosts of each other
datacenter a plan tries, replicas included; it limits plans, not pools:
when the session pools the other datacenters, it opens a pool to every host
there. Hosts that are down or have no connection come after
every reachable host that latency-aware routing does not hold back.
The replicas of a tier come in an order random per request, or with
`FixedReplicaOrder` in an order fixed for each replica set; the hosts that are no
replicas take turns. A conditional request (LWT), one whose statement is not
known to be ordinary, and one whose consistency is `SERIAL` or `LOCAL_SERIAL`
keep the replicas' order and do not rotate the hosts.

- With `NoTokenAware`, or without a token, a plan has no replicas and starts
  with the hosts.
- A host the host filter (`config.Builder.WithHostFilter`) skips is in
  no plan, a `SingleTarget` one included, and does not count for `Validate`.
- With `Latency` enabled, a host measured much slower than the fastest is
  tried after every other host until `RetryPeriod` passes.
- A table with tablets is placed by its tablets, not by the token ring. A
  token no known tablet holds has no replicas, and the plan starts with the
  hosts; the response then carries the tablet, which later plans use.
- A replica's route goes to its tablet's shard, or to the shard that owns the
  token, followed by a route to any shard of the same host, except for a
  conditional request, a statement not known to be ordinary, a request that
  names its shard, and a leader.
  `SingleTarget` routes only to its host and, when its target names a shard,
  only to that shard, unless the target sets `AnyShardFallback`: then to the
  shard first when the host has it, then to any shard.

A tablet hint in a response replaces every tablet its range overlaps, so a
migrated, split or merged tablet takes effect once a background worker
publishes it, unless the schema or the table's tablets changed since the
request was sent; a plan already built keeps the tablets it was built with.
When more hints arrive than the driver can queue, it forgets every tablet it
knows and relearns them from later responses; a plan already built then skips
its remaining replicas, of tablets or of the token ring, and goes on with the
hosts. A snapshot keeps its own tablets regardless: `Snapshot.Replicas`,
`TokenRanges` and `routing.ReplicaPlan` on a snapshot the application holds
still answer from them.

`config.Builder.WithPartitioner(name, partitioner)` maps a partitioner
class name to a `routing.TokenPartitioner`, next to the built-in
`routing.Murmur3Partitioner()` and `routing.CDCPartitioner()`.
`PartitionKey.ForEach` streams canonical encoded components without
gathering, and `PartitionKey.WriteTo` writes them to an `io.Writer`, such as
a `hash.Hash`; consume borrowed spans synchronously. Unknown partitioners disable token routing
with a diagnostic. Tablet placement and opaque version identities survive in
immutable snapshots; retained snapshots remain valid after refresh.

## Strongly consistent tables

A ScyllaDB keyspace created with `consistency = 'global'` keeps each tablet
strongly consistent: one replica, the tablet's Raft leader, coordinates its
writes and its linearizable reads, and any other replica only forwards them
there. Unless `NoLeaderAware` is set, the built-in policy
tries the leader first, ahead of nearer replicas:

- Each connection negotiates `TABLETS_ROUTING_V2_EXPERIMENTAL` when the server
  offers it (ScyllaDB 2026.3 and later started with the
  `strongly-consistent-tables` experimental feature), and
  `TABLETS_ROUTING_V1` otherwise; a server offering neither, such as
  Cassandra, gets no tablet routing.
- On a V2 connection every prepared EXECUTE carries one byte sampled from the
  version of the tablet the driver knows for the request's token. When the
  server's tablet differs, the response reports the tablet's range, replicas
  and shards, leader first, and its version, which later plans use. A
  response with no report means the driver's tablet is current.
- `metadata.Replication.Consistency`, a `cql.Option`, is
  `metadata.ConsistencyGlobal` for such a keyspace and
  `metadata.ConsistencyEventual` for any other; it is read from
  `system_schema.scylla_keyspaces` on every schema refresh when the session's
  connections negotiate V2, and is unset, unknown, otherwise.
- The leader comes first for every request, write, read or conditional
  statement, whose consistency is not `ONE` or `LOCAL_ONE`. Requests at `ONE`
  or `LOCAL_ONE` keep the usual replica order, since any replica can serve
  such a read, and so do eventually consistent keyspaces and tablets learned
  over V1, which report no leader.
- The leader is not preferred when the policy would not otherwise use it: a
  host the host filter skips, one outside the local datacenter that the
  request may not fall back to (`Remote.Fallback`), or one that is down or has no connection. With
  `Latency` enabled, a leader measured slow is tried last, like any slow
  host. The plan then
  continues as usual and a replica forwards the request. Retries and
  speculative attempts follow the rest of the plan.
- A batch is routed like any other batch, by its first statement with a
  token, so it goes to the leader of that statement's tablet; the driver does
  not consider the tablets of its other statements.

## Where did my request go?

Each stage of a request has its own answer:

- **Before any statement**: `session.Metadata()` returns a `metadata.Snapshot`.
  `Snapshot.Token(keyspace, table, key...)` computes a partition's token from
  its partition-key values, `Snapshot.Replicas(keyspace, table, token)` lists
  its replicas, each a `metadata.Replica` with its host and shard, the same
  ones `routing.ReplicaPlan` routes to, and
  `Snapshot.PartitionReplicas(keyspace, table, key...)` does both.
  `Replica.Target()` pins a request to one of them. A token of a tablet table whose tablet the
  session has not learned yet is `cqlerr.ErrPlacementUnknown`, of
  `KindUnavailable`, since asking again later can succeed;
  `session.RefreshPlacement(ctx, keyspace, table)` reads every tablet of the
  table from `system.tablets` and returns a snapshot that holds them.
  `Snapshot.TokenRanges`, `Snapshot.Hosts` and `Snapshot.HostTokens` describe the ring;
  `TokenRanges` also reports whether its ranges are complete, which a tablet
  table's are only once every tablet is known. No range wraps around the
  ring: the vnode range from the last token to the first comes as
  `(math.MinInt64, first]` and `(last, math.MaxInt64]`, so each range's
  `Start` and `End` bound a `token(pk) > ? AND token(pk) <= ?` scan as they
  are, and `TokenRange.Contains(token)` tests a token. Lookups take internal names:
  `metadata.Name` converts a CQL identifier such as `"MyTable"`.
- **Statement and values, before executing**: `Prepared.Routing(value)`
  returns the keyspace, table, token and statement kind, and the consistency
  and any host or shard pinned by the options passed after the value, without
  sending anything; `PreparedStream.Routing(value)` does the same for a
  streaming statement. Pass its token to `Snapshot.Replicas`
  for the candidate replicas; `Prepared.Plan(value)` and
  `PreparedStream.Plan(value)` return the routes the execution's policy, the
  call's, the view's or the session's, would try. These are the candidates, not a promise: the
  routing policy picks among them when the request runs, and the built-in
  policy picks a random replica.
- **After executing**: `Result.HostID` names the host of the attempt that
  produced the result, `Result.Address`, `Datacenter` and `Rack` its
  connection and location (the fields of the embedded `cql.Node`), and
  `Result.Attempts` how many attempts ran. The shard
  is not in `Result`: storing it on every call slowed the w64 read path by
  about 7%, so it comes from the observer below. A
  failed call's `*cqlerr.ExecutionError` lists each attempt's host, shard,
  status and error (see [Errors](errors.md)). For every attempt as it happens,
  including speculative and cancelled ones, set
  an `observe.Hooks` `AttemptEnd` hook (see [Tracing](tracing.md)).

## Writing your own policy

`routing.Policy` is a public interface, so a health-weighted or pool-based
policy, such as an adapter for a host-pool library, can live outside the
driver. A wrapper of another policy, built-in or not, embeds
`routing.Forward` with the wrapped policy as its `Policy`, and overrides
what it needs. It must not embed the `routing.Policy` interface: an
embedded interface promotes only `Pick` and `Fallback`, so the session
would no longer validate the wrapped policy, feed its `Learn` or open pools
only for the hosts it uses. `Forward`'s `Validate`, `Learn` and `Uses`
forward to its `Policy` when it implements `Validator`, `Learner` and
`HostSelector`, as the combinators do. A `Forward` with a nil `Policy`, or
one whose `Policy` has a configuration error, such as a
`routing.NewPolicy` given invalid options, fails `Validate`, and
`Builder.Build`, with a `cql.ValidationError`. For the
`*routing.Builtin` that `routing.NewPolicy` returns, embedding the
`*routing.Builtin` itself does the same.

A request tries `Pick`'s route before `Fallback`'s, so a wrapper that
overrides `Fallback` overrides `Pick` too, if only to return false;
otherwise most requests take the wrapped policy's pick and never reach the
new plan. To drop or reorder routes, `FilterHosts` and `Prefer` handle both.
A wrapper that overrides `Learn` calls the wrapped one itself:

```go
// skipFailed avoids, for its first route, a host whose last attempt failed.
type skipFailed struct {
	routing.Forward // its Policy: from routing.NewPolicy, or any other
	failed          sync.Map // host ID -> struct{}
}

func (p *skipFailed) Pick(info routing.Info, m *metadata.Snapshot) (metadata.Route, bool) {
	r, ok := p.Forward.Pick(info, m)
	if _, bad := p.failed.Load(r.HostID()); ok && bad {
		return metadata.Route{}, false // the driver asks Fallback instead
	}
	return r, ok
}

func (p *skipFailed) Learn(e routing.AttemptEvent) {
	switch {
	case e.Kind == cqlerr.KindCanceled:
	case e.Err != nil:
		p.failed.Store(e.HostID, struct{}{})
	default:
		p.failed.Delete(e.HostID)
	}
	p.Forward.Learn(e)
}
```

A wrapper that only routes some requests elsewhere first overrides `Pick`
alone:

```go
// pinned sends every request first to one host, then follows the policy it
// wraps, whose validation, learning and host selection it keeps.
type pinned struct {
	routing.Forward
	host cql.UUID
}

func (p pinned) Pick(info routing.Info, m *metadata.Snapshot) (metadata.Route, bool) {
	return routing.RouteTo(m, metadata.Target{HostID: p.host})
}

// pinnedThenLocal tries host first, then the default policy's routes.
func pinnedThenLocal(host cql.UUID) routing.Policy {
	return pinned{Forward: routing.Forward{Policy: routing.NewPolicy(routing.Options{})}, host: host}
}
```

Pick, Fallback, `Plan.Next` and Learn run concurrently for many requests,
so a policy's own state must be safe for concurrent use.
