// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package routing

import (
	"math"
	"sync/atomic"

	"github.com/scylladb/gocql/v2/cql"
	pool "github.com/scylladb/gocql/v2/internal/pool"
	"github.com/scylladb/gocql/v2/routing"
)

// AnyShard is a Route's shard when any connection of its host will do.
const AnyShard = pool.AnyShard

// Route is a destination a routing plan resolved fully: a host and a shard.
// A request takes a connection for the shard of the route's host and does not
// move to another shard or host on its own; moving on is the plan's next
// Route. Policies take routes from a MetadataSnapshot (HostRoutes, ReplicaRoutes).
type Route struct {
	host  *pool.HostRoute
	shard int32
}

// InternalNewRoute returns a route to shard of host.
func InternalNewRoute(host *pool.HostRoute, shard int32) Route {
	return Route{host: host, shard: shard}
}

// InternalRouteOf returns a route to t's host and shard that belongs to no
// session; a request resolves its host through its session's pools.
func InternalRouteOf(t Target) Route {
	shard := AnyShard
	if t.ShardID.Set && t.ShardID.Value <= math.MaxInt32 {
		shard = int32(t.ShardID.Value)
	}
	return Route{host: pool.NewHostRoute(t.HostID), shard: shard}
}

// InternalShard returns the route's shard, or AnyShard.
func (r Route) InternalShard() int32 { return r.shard }

// InternalHost returns the route's host handle.
func (r Route) InternalHost() *pool.HostRoute { return r.host }

// HostID returns the ID of the route's host.
func (r Route) HostID() cql.UUID {
	if r.host == nil {
		return cql.UUID{}
	}
	return r.host.ID()
}

// Target describes the route.
func (r Route) Target() Target {
	t := Target{HostID: r.HostID()}
	if r.shard >= 0 {
		t.ShardID = cql.Option[uint32]{Value: uint32(r.shard), Set: true}
	}
	return t
}

// WithShard returns the route to shard of the same host.
func (r Route) WithShard(shard int32) Route { return Route{host: r.host, shard: shard} }

// ShardOf returns the shard owning token on the route's host, or AnyShard
// when its sharding is not known.
func (r Route) ShardOf(token int64) int32 {
	if r.host == nil {
		return AnyShard
	}
	return r.host.ShardOf(token)
}

// Usable reports whether the route's host is up and has connections.
func (r Route) Usable() bool { return r.host != nil && r.host.Usable() }

// shardOf returns the shard owning token on a host of shards shards that
// ignores msbIgnore most significant token bits.
func shardOf(token int64, shards uint32, msbIgnore uint8) int32 {
	z := uint64(token+math.MinInt64) << msbIgnore
	sum := ((z & 0xffffffff) * uint64(shards) >> 32) + (z>>32)*uint64(shards)
	return int32(sum >> 32)
}

// HostRoutes returns a route to every host of the snapshot, for any shard.
func (m *MetadataSnapshot) HostRoutes() []Route {
	if m == nil {
		return nil
	}
	x := m.routingIndex()
	out := make([]Route, len(x.routes))
	for i, h := range x.routes {
		out[i] = Route{host: h, shard: AnyShard}
	}
	return out
}

// hostPlanRound is the turn of the next hostPlan: each plan starts one host
// further on, as the built-in policy's fallback takes turns, so that a
// policy that tries every host spreads its first attempts.
var hostPlanRound atomic.Uint64

// hostPlan returns a plan of HostRoutes that reads the snapshot's host index
// one route per Next, without copying it, starting at the next turn's host
// and wrapping around.
func (m *MetadataSnapshot) hostPlan() hostPlan {
	if m == nil {
		return hostPlan{}
	}
	routes := m.routingIndex().routes
	if len(routes) == 0 {
		return hostPlan{}
	}
	start := int(hostPlanRound.Add(1) % uint64(len(routes)))
	return hostPlan{routes: routes, start: start}
}

type hostPlan struct {
	routes []*pool.HostRoute
	start  int
	cursor int
}

func (p *hostPlan) Next() (Route, bool) {
	if p.cursor >= len(p.routes) {
		return Route{}, false
	}
	k := p.start + p.cursor
	if k >= len(p.routes) {
		k -= len(p.routes)
	}
	p.cursor++
	return Route{host: p.routes[k], shard: AnyShard}, true
}

// replicaTargets returns the replicas of info's token in placement order,
// as routing.ReplicaRoutes reads them: the snapshot's own slice, which the
// caller must not modify.
func (m *MetadataSnapshot) replicaTargets(info routing.Info) []Target {
	if m == nil || !info.Token.Set || info.Keyspace == "" || info.Table == "" {
		return nil
	}
	replicas, _ := m.placementReplicas(info.Keyspace, info.Table, info.Token.Value)
	return replicas
}

// replicaTargetRoute returns the route routing.ReplicaRoutes gives replica t
// of token, and false when the snapshot has no host for it.
func (m *MetadataSnapshot) replicaTargetRoute(t Target, token int64) (Route, bool) {
	if m == nil {
		return Route{}, false
	}
	x := m.routingIndex()
	hosts := SnapshotData(m).InternalHosts
	i, ok := x.host(t.HostID)
	if !ok || i >= len(hosts) {
		return Route{}, false
	}
	return replicaRoute(x.routes[i], t, &hosts[i], cql.Option[uint32]{}, token), true
}

// replicaPlan returns a plan of ReplicaRoutes(info) that resolves one
// replica per Next, without building the routes up front.
func (m *MetadataSnapshot) replicaPlan(info routing.Info) replicaPlan {
	if m == nil || !info.Token.Set || info.Keyspace == "" || info.Table == "" {
		return replicaPlan{}
	}
	replicas, _ := m.placementReplicas(info.Keyspace, info.Table, info.Token.Value)
	return replicaPlan{snapshot: m, index: m.routingIndex(), replicas: replicas, token: info.Token.Value}
}

type replicaPlan struct {
	snapshot *MetadataSnapshot
	index    *InternalRoutingHostIndex
	replicas []Target
	token    int64
}

func (p *replicaPlan) Next() (Route, bool) {
	for len(p.replicas) > 0 {
		hosts := SnapshotData(p.snapshot).InternalHosts
		t := p.replicas[0]
		p.replicas = p.replicas[1:]
		i, ok := p.index.host(t.HostID)
		if !ok || i >= len(hosts) {
			continue
		}
		return replicaRoute(p.index.routes[i], t, &hosts[i], cql.Option[uint32]{}, p.token), true
	}
	return Route{}, false
}

// ReplicaRoutes returns a route to each replica of info's token, to its
// shard: the one tablet placement names, or for a vnode replica the shard
// that owns the token on its host. A route goes to any shard when the host's
// sharding is not known, as on Cassandra.
func (m *MetadataSnapshot) ReplicaRoutes(info routing.Info) []Route {
	return m.AppendReplicaRoutes(nil, info)
}

// AppendReplicaRoutes appends ReplicaRoutes(info) to out.
func (m *MetadataSnapshot) AppendReplicaRoutes(out []Route, info routing.Info) []Route {
	if m == nil || !info.Token.Set || info.Keyspace == "" || info.Table == "" {
		return out
	}
	// The snapshot's own placement, stale or not, as Replicas reads it.
	replicas, _ := m.placementReplicas(info.Keyspace, info.Table, info.Token.Value)
	x := m.routingIndex()
	hosts := SnapshotData(m).InternalHosts
	if out == nil {
		out = make([]Route, 0, len(replicas))
	}
	for _, t := range replicas {
		i, ok := x.host(t.HostID)
		if !ok || i >= len(hosts) {
			continue
		}
		out = append(out, replicaRoute(x.routes[i], t, &hosts[i], cql.Option[uint32]{}, info.Token.Value))
	}
	return out
}

// RouteTo returns a route to any shard of the host with id, and false when
// the snapshot has no such host.
func (m *MetadataSnapshot) RouteTo(id cql.UUID) (Route, bool) {
	if m == nil {
		return Route{}, false
	}
	x := m.routingIndex()
	i, ok := x.host(id)
	if !ok || i >= len(x.routes) {
		return Route{}, false
	}
	return Route{host: x.routes[i], shard: AnyShard}, true
}

// InternalNextTarget returns the target of plan's next route, leaving out
// the route to any shard of the same host that a built-in plan returns
// after a route to a shard. The target is strict when no such route follows.
func InternalNextTarget(plan QueryPlan) (Target, bool) {
	r, ok := plan.Next()
	if !ok {
		return Target{}, false
	}
	t := r.Target()
	strict := true
	switch p := plan.(type) {
	case *InternalLazyRoutingPlan:
		if p.fallback.host != nil {
			p.fallback, strict = Route{}, false
		}
	case *InternalTargetPlan:
		if p.fallback {
			p.fallback, strict = false, false
		}
	}
	t.AnyShardFallback = t.ShardID.Set && !strict
	return t, true
}
