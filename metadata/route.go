// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package metadata

import (
	"math"
	"unsafe"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/link"
)

// anyShard is a Route's shard when any connection of its host will do. It
// matches internal/routing.AnyShard, which a test checks.
const anyShard int32 = -1

// Route is a destination a routing plan resolved fully: a host and,
// optionally, one of its shards. A request takes a connection for the
// route's shard of its host, or any connection of the host when the route
// has no shard, and does not move to another shard or host on its own;
// moving on is the plan's next Route. Policies take routes from a Snapshot
// through routing.HostPlan, whose routes have no shard, routing.ReplicaPlan
// and routing.ReplicaRoutes, whose routes have the shard that tablet
// placement names or, for a vnode replica, the shard that owns the token
// when the host's sharding is known, and routing.RouteTo, and narrow them
// with WithShardID and ShardOf. The zero Route has no host.
type Route struct {
	// host is the session's handle of the host. The engine reads it
	// through the mirror in internal/routing.
	//
	// unsafe: it holds a *pool.HostRoute, which this package cannot
	// name; an unsafe.Pointer keeps it visible to the GC.
	host  unsafe.Pointer
	shard int32
}

// HostID returns the ID of the route's host.
func (r Route) HostID() cql.UUID {
	if r.host == nil {
		return cql.UUID{}
	}
	id, _ := link.Get[func(unsafe.Pointer) (cql.UUID, bool)](link.RouteHost)(r.host)
	return id
}

// Usable reports whether the route's host is up and has connections, as its
// connection pool reports it now. It can differ from the HostSnapshot.Up and
// Connected of the snapshot the route came from, which hold the host's state
// when that snapshot was published. A route of a routingtest snapshot,
// which has no pool, reports its host's Up && Connected, or what
// routingtest.SetUsable set since.
func (r Route) Usable() bool {
	if r.host == nil {
		return false
	}
	_, usable := link.Get[func(unsafe.Pointer) (cql.UUID, bool)](link.RouteHost)(r.host)
	return usable
}

// Enabled reports whether the session's host filter
// (config.Builder.WithHostFilter) accepts the route's host, as the
// latest snapshot that indexed the host has it. routing.HostPlan,
// ReplicaPlan, ReplicaRoutes and RouteTo return routes to hosts the filter
// rejects, and to hosts that are down, too; a request does not take a route to a host the
// filter rejects.
func (r Route) Enabled() bool {
	if r.host == nil {
		return false
	}
	return link.Get[func(unsafe.Pointer) bool](link.RouteEnabled)(r.host)
}

// Datacenter returns the datacenter of the route's host, as the latest
// snapshot that indexed the host has it, and empty for a route with no host.
// The latest snapshot can be newer than the one the route came from, whose
// HostSnapshot.Datacenter it then may not match.
func (r Route) Datacenter() string {
	if r.host == nil {
		return ""
	}
	dc, _ := link.Get[func(unsafe.Pointer) (string, string)](link.RouteLocality)(r.host)
	return dc
}

// Rack returns the rack of the route's host, as Datacenter does its
// datacenter.
func (r Route) Rack() string {
	if r.host == nil {
		return ""
	}
	_, rack := link.Get[func(unsafe.Pointer) (string, string)](link.RouteLocality)(r.host)
	return rack
}

// ShardID returns the route's shard, unset when any connection of its host
// will do or the route has no host.
func (r Route) ShardID() cql.Option[uint32] {
	if r.host == nil {
		return cql.Option[uint32]{}
	}
	return shardOption(r.shard)
}

// ShardOf returns the shard owning token on the route's host, from its
// connections' sharding or else from HostSnapshot.Shards and
// ShardingIgnoreMSB, unset when neither is known.
func (r Route) ShardOf(token int64) cql.Option[uint32] {
	if r.host == nil {
		return cql.Option[uint32]{}
	}
	return shardOption(link.Get[func(unsafe.Pointer, int64) int32](link.RouteShardOf)(r.host, token))
}

// WithShardID returns the route to shard of the same host. An unset shard, or
// one above math.MaxInt32, which no server has, routes to any connection of
// the host. ShardOf's result is a valid argument.
func (r Route) WithShardID(shard cql.Option[uint32]) Route {
	s := anyShard
	if shard.Set && shard.Value <= math.MaxInt32 {
		s = int32(shard.Value)
	}
	return Route{host: r.host, shard: s}
}

// Target describes the route.
func (r Route) Target() Target {
	return Target{HostID: r.HostID(), ShardID: r.ShardID()}
}

// String describes the route for logs: its Target, as Target.String
// formats it, then its host's datacenter and rack, as in
// "<host ID>/shard3 (dc1/r1)", or "<host ID> (dc1/r1)" for a route to any
// shard of the host. The zero Route is "<none>".
func (r Route) String() string {
	if r.host == nil {
		return "<none>"
	}
	return r.Target().String() + " (" + r.Datacenter() + "/" + r.Rack() + ")"
}

func shardOption(shard int32) cql.Option[uint32] {
	if shard < 0 {
		return cql.Option[uint32]{}
	}
	return cql.Option[uint32]{Value: uint32(shard), Set: true}
}
