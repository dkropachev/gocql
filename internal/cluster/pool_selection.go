// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cluster

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	implEndpoint "github.com/scylladb/gocql/v2/internal/endpoint"
	implRouting "github.com/scylladb/gocql/v2/internal/routing"
	"github.com/scylladb/gocql/v2/internal/transport"
	"github.com/scylladb/gocql/v2/routing"
)

// poolable reports whether the session keeps a connection pool for host:
// the host filter accepts it, and the default profile's routing policy may
// route to it (routing.HostSelector) or a request already routed to it. A
// host the policy does not use, such as one in another datacenter when the
// policy keeps requests local, gets a pool only once a request routes to it;
// see demandHost.
func (s *Core) poolable(host *implEndpoint.HostInfo) bool {
	if s.privateStorage.InternalCfg.FilterHost(host) {
		return false
	}
	return s.routable(host) || s.isDemanded(implEndpoint.InternalHostInfoHostUUID(host))
}

// routable reports whether the default profile's routing policy may route
// to host. Without a typed configuration, as in tests, every host is.
//
// The policy judges host in the session's current snapshot, whose Locality
// it reads, and as a snapshot holds it, with every field: built from the
// live host, as the next snapshot will hold it, since a host that is being
// added or brought up may not be in the current one yet, or not with its
// current state.
func (s *Core) routable(host *implEndpoint.HostInfo) bool {
	p := s.Peripheral()
	p.InternalMu.RLock()
	profile, local, rack := p.InternalConfig.DefaultProfile, p.InternalConfig.LocalDatacenter, p.InternalConfig.LocalRack
	p.InternalMu.RUnlock()
	if profile == nil || profile.Routing == nil || host == nil {
		return true
	}
	m := p.InternalSnapshot.Load()
	if m == nil {
		// No snapshot yet: one that knows only the session's locality.
		index := implRouting.InternalBuildRoutingHostIndex(nil)
		index.InternalSetLocal(local, rack)
		m = implRouting.NewMetadataSnapshot(implRouting.SnapshotState{InternalHostIndex: index})
	}
	h, _, _ := snapshotV2HostTokens(s, host)
	return implRouting.PoolsHost(profile.Routing, profile.Consistency, m.Public(), h)
}

func (s *Core) isDemanded(id cql.UUID) bool {
	if s.privateStorage.demanded == nil {
		return false
	}
	_, ok := s.privateStorage.demanded.Load(id)
	return ok
}

// demandHost opens the pool of the host r routes to when the host has none
// because the default profile's policy does not use it, and reports whether
// a request should wait for that pool: the host is up, the host filter
// accepts it, and its pool is being opened. A route whose host has a pool, or
// is down, filtered or gone, reports false; the request moves on as before.
// It runs only for a route that found no connection, off the hot path.
func (s *Core) demandHost(r implRouting.Route) bool {
	route := r.InternalHost()
	if route == nil || !route.Bound() || s.privateStorage.InternalHostSource == nil || s.privateStorage.demanded == nil || s.Closed() {
		return false
	}
	id := route.ID()
	if pool := route.Pool(); pool != nil {
		// A pool a request opened that has no connection yet is worth
		// waiting for; any other pool without a connection is not.
		if !s.isDemanded(id) || pool.Size() > 0 {
			return false
		}
		v, _ := s.privateStorage.demanded.Load(id)
		return v.(*atomic.Bool).Load()
	}
	host := s.privateStorage.InternalHostSource.InternalGetHost(id.String())
	if host == nil || !host.IsUp() || s.privateStorage.InternalCfg.FilterHost(host) {
		return false
	}
	if s.routable(host) && !s.isDemanded(id) {
		// The session opens this host's pool itself; its absence means
		// the pool is down or not open yet, as before.
		return false
	}
	v, _ := s.privateStorage.demanded.LoadOrStore(id, new(atomic.Bool))
	filling := v.(*atomic.Bool)
	if !filling.CompareAndSwap(false, true) {
		return true // another request is opening it
	}
	s.logger().Debug("opening the pool of a host the default routing policy does not use, for a request routed to it", "host", host.ConnectAddressAndPort())
	if !s.Peripheral().InternalStartWorker(func() {
		defer filling.Store(false)
		s.startPoolFill(host)
	}) {
		filling.Store(false)
		return false
	}
	return true
}

// awaitDemanded waits until one of routes, whose pools demandHost is
// opening, has a connection, bounded by ctx and the connect timeout, and
// returns it, with whether it is to another shard than its route's; else
// it returns the error of a request that found no connection.
func (s *Core) awaitDemanded(ctx context.Context, routes []implRouting.Route, info routing.Info) (*transport.Conn, bool, error) {
	limit := s.privateStorage.InternalCfg.ConnectTimeout
	if limit <= 0 {
		limit = 5 * time.Second
	}
	deadline := time.NewTimer(limit)
	defer deadline.Stop()
	tick := time.NewTicker(2 * time.Millisecond)
	defer tick.Stop()
	for {
		for _, r := range routes {
			if conn := sessionPickRoute(s, r, info); conn != nil {
				return conn, ShardMissed(conn, r.InternalShard()), nil
			}
		}
		select {
		case <-ctx.Done():
			return nil, false, s.noConnection(ctx)
		case <-deadline.C:
			return nil, false, s.noConnection(ctx)
		case <-tick.C:
		}
		if s.Closed() {
			return nil, false, s.noConnection(ctx)
		}
	}
}
