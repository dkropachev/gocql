// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cluster

import (
	"context"
	"fmt"
	"math"
	"runtime/debug"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	implEndpoint "github.com/scylladb/gocql/v2/internal/endpoint"
	logging "github.com/scylladb/gocql/v2/internal/logging"
	implPool "github.com/scylladb/gocql/v2/internal/pool"
	implRouting "github.com/scylladb/gocql/v2/internal/routing"
	"github.com/scylladb/gocql/v2/internal/transport"
	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/routing"
)

// TypedGeneration returns the session's prepared-schema generation.
func (s *Core) TypedGeneration() uint64 {
	return sessionTypedSchemaGeneration(s)
}

// SelectTypedConn returns a connection for a request: from the
// first of plan's routes that has one, or, without a plan, of the request's
// pinned host, or of any host.
func (s *Core) SelectTypedConn(ctx context.Context, routing routing.Info, plan implRouting.QueryPlan) (*transport.Conn, error) {
	conn, _, err := s.SelectTypedConnShard(ctx, routing, plan)
	return conn, err
}

// SelectTypedConnShard is SelectTypedConn, and also reports whether the
// connection is to another shard of its host than the one the request was
// routed to, as routing.AttemptStart.ShardMiss reports it.
func (s *Core) SelectTypedConnShard(ctx context.Context, routing routing.Info, plan implRouting.QueryPlan) (*transport.Conn, bool, error) {
	if err := transport.ContextError(ctx); err != nil {
		return nil, false, err
	}
	if s.Closed() {
		return nil, false, cqlerr.ErrClosed
	}
	if s.privateStorage.InternalPool == nil || s.privateStorage.InternalHostSource == nil {
		return nil, false, s.noConnection(ctx)
	}
	if plan != nil {
		// demanded holds the routes whose host had no pool because the
		// default profile's policy does not use it; their pools are opening.
		var demanded [4]implRouting.Route
		n := 0
		// wanted is the shard the last route with one named on host: a
		// built-in plan follows a route to a shard with a route to any
		// shard of the same host.
		var host cql.UUID
		wanted := implRouting.AnyShard
		for {
			r, ok := plan.Next()
			if !ok {
				if n > 0 {
					return s.awaitDemanded(ctx, demanded[:n], routing)
				}
				return nil, false, s.noConnection(ctx)
			}
			if shard := r.InternalShard(); shard >= 0 {
				host, wanted = r.HostID(), shard
			} else if r.HostID() != host {
				wanted = implRouting.AnyShard
			}
			if conn := sessionPickRoute(s, r, routing); conn != nil {
				return conn, ShardMissed(conn, wanted), nil
			}
			if n < len(demanded) && s.demandHost(r) {
				demanded[n] = r
				n++
			}
		}
	}
	if routing.Target.Set {
		shard := implRouting.AnyShard
		if routing.Target.Value.ShardID.Set {
			shard = int32(min(routing.Target.Value.ShardID.Value, math.MaxInt32))
		}
		r := implRouting.InternalNewRoute(s.privateStorage.InternalPool.InternalRoute(routing.Target.Value.HostID), shard)
		if conn := sessionPickRoute(s, r, routing); conn != nil {
			return conn, ShardMissed(conn, shard), nil
		}
		if s.demandHost(r) {
			return s.awaitDemanded(ctx, []implRouting.Route{r}, routing)
		}
		return nil, false, s.noConnection(ctx)
	}
	hosts := s.privateStorage.InternalHostSource.InternalHostsView()
	if len(hosts) == 0 {
		return nil, false, s.noConnection(ctx)
	}
	start := int(s.privateStorage.nextTypedHost.Add(1) % uint64(len(hosts)))
	for i := 0; i < len(hosts); i++ {
		r := implRouting.InternalNewRoute(s.privateStorage.InternalPool.InternalRoute(implEndpoint.InternalHostInfoHostUUID(hosts[(start+i)%len(hosts)])), implRouting.AnyShard)
		if conn := sessionPickRoute(s, r, routing); conn != nil {
			return conn, false, nil
		}
	}
	return nil, false, s.noConnection(ctx)
}

// ShardMissed reports whether conn is to another shard of its host than
// shard, the one a request was routed to, AnyShard for none. A host that is
// not shard-aware has no shards to miss.
func ShardMissed(conn *transport.Conn, shard int32) bool {
	if shard < 0 || implEndpoint.ScyllaHostFeaturesData(&conn.InternalScyllaSupported.ScyllaHostFeatures).InternalNrShards <= 0 {
		return false
	}
	return int32(implEndpoint.ScyllaConnectionFeaturesData(&conn.InternalScyllaSupported).InternalShard) != shard
}

// noConnection is the error for a request that found no connection. Close
// cancels the executions it finds and then closes the pools, so a request
// that passed SelectTypedConn's checks just before Close can find every pool
// empty. It reports its context's error once that has ended, and ErrClosed
// once Close has begun; the error also matches ErrNoConnections, so
// ExecutionStatusOf still reports the request as not executed.
func (s *Core) noConnection(ctx context.Context) error {
	if err := transport.ContextError(ctx); err != nil {
		return err
	}
	if s.Closed() {
		return errClosedNoConnection
	}
	return cqlerr.ErrNoConnections
}

var errClosedNoConnection = fmt.Errorf("%w (%w)", cqlerr.ErrClosed, cqlerr.ErrNoConnections)

// sessionPickRoute returns a connection of r's host for r's shard,
// or nil. A route that belongs to no session resolves its host by ID.
func sessionPickRoute(s *Core, r implRouting.Route, routing routing.Info) *transport.Conn {
	host := r.InternalHost()
	if host == nil || routing.Target.Set && host.ID() != routing.Target.Value.HostID {
		return nil
	}
	pool := host.Pool()
	if pool == nil && !host.Bound() {
		pool = s.privateStorage.InternalPool.InternalRoute(host.ID()).Pool()
	}
	if pool == nil || pool.InternalHost == nil || s.privateStorage.InternalCfg.FilterHost(pool.InternalHost) {
		return nil
	}
	if conn, ok := pool.PickRoute(r.InternalShard()); ok {
		return conn
	}
	if !pool.InternalHost.IsUp() {
		return nil
	}
	// A pool without a typed picker picks the legacy way, strictly when
	// the route names a shard.
	return s.PickTypedPool(pool, r.Target(), routing)
}

// ObserveSafely calls fn, an observer hook or a policy's Learn, logging a
// panic in it with ctx, the request's context, instead of raising it. A nil
// ctx logs without one. The record names hook, the call that panicked (see
// the Hook constants), the request requestID, unless it is zero, the panic
// value and the goroutine's stack.
func (s *Core) ObserveSafely(ctx context.Context, hook string, requestID uint64, fn func()) {
	defer func() {
		if v := recover(); v != nil && s.privateStorage.InternalLogger != nil {
			stack := debug.Stack()
			func() {
				defer func() { _ = recover() }()
				if ctx == nil {
					ctx = context.Background()
				}
				args := []any{logging.KeyHook, hook}
				if requestID != 0 {
					args = append(args, logging.KeyRequestID, requestID)
				}
				args = append(args, logging.KeyPanic, v, logging.KeyStack, string(stack))
				s.logger().ErrorContext(ctx, hookPanicMessage(hook), args...)
			}()
		}
	}()
	fn()
}

// hookPanicMessage is the message of the record ObserveSafely logs for a
// panic in hook: one per hook, so that the logger's rate limit, which keys
// on the message, keeps one hook's panics from hiding another's.
func hookPanicMessage(hook string) string {
	switch hook {
	case HookRequest:
		return "Request hook panicked"
	case HookRequestEnd:
		return "RequestEnd hook panicked"
	case HookAttempt:
		return "Attempt hook panicked"
	case HookAttemptEnd:
		return "AttemptEnd hook panicked"
	case HookPrepare:
		return "Prepare hook panicked"
	case HookPrepareEnd:
		return "PrepareEnd hook panicked"
	case HookRetry:
		return "Retry hook panicked"
	case HookLearn:
		return "Learn hook panicked"
	case HookCQLTraceSampler:
		return "CQLTraceSampler hook panicked"
	}
	return "hook panicked"
}

// The hook names ObserveSafely logs: the observe.Hooks member, or the
// function one returned, that panicked.
const (
	HookRequest         = "Request"
	HookRequestEnd      = "RequestEnd"
	HookAttempt         = "Attempt"
	HookAttemptEnd      = "AttemptEnd"
	HookPrepare         = "Prepare"
	HookPrepareEnd      = "PrepareEnd"
	HookRetry           = "Retry"
	HookLearn           = "Learn"
	HookCQLTraceSampler = "CQLTraceSampler"
)

// pickTypedPool carries native shard targets through connection selection without
// manufacturing an old query object or discarding table-specific tablet routing.
func (s *Core) PickTypedPool(pool *implPool.InternalHostConnPool, target metadata.Target, routing routing.Info) *transport.Conn {
	pool.InternalMu.RLock()
	pickable, repair := pool.InternalPickable()
	var conn *transport.Conn
	if pickable {
		conn = pickTypedPoolLocked(s, pool, target, routing)
	}
	pool.InternalMu.RUnlock()
	if repair {
		pool.InternalScheduleTypedRepair()
	}
	return conn
}

// pickTypedPoolLocked picks from a pickable pool. Must be called with pool.mu held.
func pickTypedPoolLocked(s *Core, pool *implPool.InternalHostConnPool, target metadata.Target, routing routing.Info) *transport.Conn {
	if picker, ok := pool.InternalConnPicker.(*implPool.InternalTypedConnPicker); ok {
		return picker.InternalPickTarget(target, routing)
	}
	picker, ok := pool.InternalConnPicker.(*implPool.InternalScyllaConnPicker)
	if !ok {
		if routing.Token.Set && !target.ShardID.Set && !routing.Target.Value.ShardID.Set {
			if p, ok := pool.InternalConnPicker.(implPool.InternalInt64ConnPicker); ok {
				return p.PickInt64(routing.Token.Value)
			}
		}
		conn := pool.InternalConnPicker.Pick(nil)
		shard := target.ShardID
		if routing.Target.Value.ShardID.Set {
			shard = routing.Target.Value.ShardID
		}
		if conn != nil && shard.Set && (implPool.StrictTarget(target) || implPool.PinnedShard(routing)) && uint32(implEndpoint.ScyllaConnectionFeaturesData(&conn.InternalScyllaSupported).InternalShard) != shard.Value {
			return nil
		}
		return conn
	}
	shard := target.ShardID
	if !shard.Set && routing.Token.Set && routing.Keyspace != "" && routing.Table != "" {
		if targets, err := s.Metadata().Replicas(routing.Keyspace, routing.Table, routing.Token.Value); err == nil {
			for _, candidate := range targets {
				if candidate.Host.HostID == implEndpoint.InternalHostInfoHostUUID(pool.InternalHost) && candidate.ShardID.Set {
					shard = candidate.ShardID
					break
				}
			}
		}
	}
	picker.InternalMu.RLock()
	defer picker.InternalMu.RUnlock()
	if len(picker.InternalConns) == 0 {
		return nil
	}
	index := -1
	if shard.Set {
		if uint64(shard.Value) < uint64(len(picker.InternalConns)) {
			index = int(shard.Value)
		} else if implPool.StrictTarget(target) || implPool.PinnedShard(routing) || implPool.ConditionalRoute(routing) {
			return nil
		}
	} else if routing.Token.Set {
		index = picker.InternalShardOf(implEndpoint.InternalInt64Token(routing.Token.Value))
	}
	if index >= 0 && index < len(picker.InternalConns) && picker.InternalConns[index] != nil {
		conn := picker.InternalConns[index]
		if shard.Set || implPool.ConditionalRoute(routing) {
			return conn
		}
		return picker.InternalMaybeReplaceWithLessBusyConnection(conn)
	}
	if index >= 0 && (implPool.StrictTarget(target) || implPool.PinnedShard(routing) || implPool.ConditionalRoute(routing)) {
		return nil
	}
	return picker.InternalLeastBusyConn()
}

// ApplyTypedFeedbackStamped records the tablet routing hint response, from
// host, carries for the request requestID, and reports whether it carried
// one, accepted or rejected.
func (s *Core) ApplyTypedFeedbackStamped(ctx context.Context, response *transport.InternalResponsePage, routing routing.Info, stamp implRouting.InternalTabletFeedbackStamp, features transport.InternalFramerConfig, requestID uint64, host string) bool {
	if response == nil || routing.Keyspace == "" || routing.Table == "" || s.privateStorage.InternalMetadataDescriber == nil {
		return false
	}
	key := TabletHintKeyV1
	if features.InternalTabletsRoutingV2 {
		key = TabletHintKeyV2
	} else if !features.InternalTabletsRoutingV1 {
		return false
	}
	for _, entry := range response.Payload() {
		if entry.Key != key || entry.Value == nil {
			continue
		}
		hint, err := transport.InternalParseTypedTabletPayload(cql.BorrowBytes(entry.Value), routing.Keyspace, routing.Table, features.InternalTabletsRoutingV2)
		if err != nil {
			if s.privateStorage.InternalLogger != nil {
				args := []any{logging.KeyHost, host, logging.KeyKeyspace, routing.Keyspace, logging.KeyTable, routing.Table, logging.Err(err)}
				if requestID != 0 {
					args = append(args, logging.KeyRequestID, requestID)
				}
				s.logger().WarnContext(ctx, "tablet hint rejected", args...)
			}
			return true
		}
		s.QueueTabletFeedback(hint, stamp)
		return true
	}
	return false
}

// The custom payload keys of a tablet routing hint, by protocol extension.
const (
	TabletHintKeyV1 = "tablets-routing-v1"
	TabletHintKeyV2 = "tablets-routing-v2"
)
