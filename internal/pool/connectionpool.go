/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
/*
 * Content before git sha 34fdeebefcbf183ed7f916f931aa0586fdaa1b40
 * Copyright (c) 2012, The Gocql authors,
 * provided under the BSD-3-Clause License.
 * See the NOTICE file distributed with this work for additional information.
 */

package pool

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"log/slog"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/endpoint"
	"github.com/scylladb/gocql/v2/internal/connectivity"
	"github.com/scylladb/gocql/v2/internal/logging"
	"github.com/scylladb/gocql/v2/internal/tablets"
	"github.com/scylladb/gocql/v2/internal/transport"
	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/metrics"

	"github.com/scylladb/gocql/v2/internal/debounce"
	implEndpoint "github.com/scylladb/gocql/v2/internal/endpoint"
	// interface to implement to receive the host information
)

type SetHosts interface {
	SetHosts(hosts []*implEndpoint.HostInfo)
}

// interface to implement to receive the tablets value
type SetTablets interface {
	SetTablets(tablets tablets.TabletInfoList)
}

type InternalPolicyConnPool struct {
	InternalServices      InternalPoolServices
	InternalHostConnPools map[cql.UUID]*InternalHostConnPool
	routes                map[cql.UUID]*HostRoute
	// counters, guarded by InternalMu, holds each host's counters by host
	// ID. They outlive the host's pools, so that a host that goes down and
	// comes back keeps its counts; InternalForgetHost drops them.
	counters         map[cql.UUID]*HostCounters
	InternalKeyspace string
	InternalPort     int
	InternalNumConns int
	InternalMu       sync.RWMutex
	// closed is set by Close: a host pool made afterwards is closed at
	// once instead of joining the map, where nothing would close it.
	closed bool
}

// countersLocked returns the counters of the host with id, creating them.
// p.InternalMu must be held for writing.
func (p *InternalPolicyConnPool) countersLocked(id cql.UUID) *HostCounters {
	c := p.counters[id]
	if c == nil {
		if p.counters == nil {
			p.counters = make(map[cql.UUID]*HostCounters)
		}
		c = new(HostCounters)
		p.counters[id] = c
	}
	return c
}

// InternalForgetHost drops the counters of the host with id, once the host
// left the cluster.
func (p *InternalPolicyConnPool) InternalForgetHost(id cql.UUID) {
	if p == nil {
		return
	}
	p.InternalMu.Lock()
	delete(p.counters, id)
	p.InternalMu.Unlock()
}

func (p *InternalPolicyConnPool) SetHosts(hosts []*implEndpoint.HostInfo) {
	p.InternalMu.Lock()
	defer p.InternalMu.Unlock()
	if p.closed {
		return
	}

	toRemove := make(map[cql.UUID]struct{})
	for hostID := range p.InternalHostConnPools {
		toRemove[hostID] = struct{}{}
	}

	pools := make(chan *InternalHostConnPool)
	createCount := 0
	for _, host := range hosts {
		if !host.IsUp() {
			// don't create a connection pool for a down host
			continue
		}
		hostID := implEndpoint.InternalHostInfoHostUUID(host)
		if _, exists := p.InternalHostConnPools[hostID]; exists {
			// still have this host, so don't remove it
			delete(toRemove, hostID)
			continue
		}

		createCount++
		counters := p.countersLocked(hostID)
		go func(host *implEndpoint.HostInfo) {
			// create a connection pool for the host
			pool := p.InternalServices.NewHostPool(
				host,
				p.InternalNumConns,
				p.InternalKeyspace,
			)
			pool.InternalCounters = counters
			pools <- pool
		}(host)
	}

	// add created pools
	for createCount > 0 {
		pool := <-pools
		createCount--
		if pool.Size() > 0 {
			// add pool only if there a connections available
			p.InternalHostConnPools[implEndpoint.InternalHostInfoHostUUID(pool.InternalHost)] = pool
			p.routeChangedLocked(implEndpoint.InternalHostInfoHostUUID(pool.InternalHost), pool)
		}
	}

	for addr := range toRemove {
		pool := p.InternalHostConnPools[addr]
		delete(p.InternalHostConnPools, addr)
		p.routeChangedLocked(addr, nil)
		go pool.Close()
	}
}

func (p *InternalPolicyConnPool) InFlight() int {
	p.InternalMu.RLock()
	count := 0
	for _, pool := range p.InternalHostConnPools {
		count += pool.InFlight()
	}
	p.InternalMu.RUnlock()

	return count
}

func (p *InternalPolicyConnPool) Size() int {
	p.InternalMu.RLock()
	count := 0
	for _, pool := range p.InternalHostConnPools {
		count += pool.Size()
	}
	p.InternalMu.RUnlock()

	return count
}

// AppendHostMetrics appends a metrics.Host to dst for each of hosts, the
// session's metadata, and for each host pool of a host hosts does not
// hold, in that order, and returns the extended slice. A host without a pool
// reports its counters with no connections.
func (p *InternalPolicyConnPool) AppendHostMetrics(dst []metrics.Host, hosts []metadata.HostSnapshot) []metrics.Host {
	start := len(dst)
	var pools []*InternalHostConnPool
	var counters []*HostCounters
	if p != nil {
		p.InternalMu.RLock()
	}
	for _, h := range hosts {
		dst = append(dst, metrics.Host{HostID: h.HostID, AddrPort: h.Address, Datacenter: h.Datacenter, Rack: h.Rack, Up: h.Up, Enabled: h.Enabled})
		if h.Address.IsValid() {
			dst[len(dst)-1].Address = h.Address.String()
		}
		var pool *InternalHostConnPool
		var c *HostCounters
		if p != nil {
			pool, c = p.InternalHostConnPools[h.HostID], p.counters[h.HostID]
		}
		pools, counters = append(pools, pool), append(counters, c)
	}
	if p != nil {
		listed := make(map[cql.UUID]struct{}, len(hosts))
		for _, h := range hosts {
			listed[h.HostID] = struct{}{}
		}
		for id, pool := range p.InternalHostConnPools {
			if _, ok := listed[id]; ok {
				continue
			}
			up := pool.InternalHost.IsUp()
			dst = append(dst, metrics.Host{HostID: id, Up: up, Enabled: true})
			pools, counters = append(pools, pool), append(counters, p.counters[id])
		}
		// Each pool is read after the map's lock is released: Size and
		// InFlight take the pool's own lock.
		p.InternalMu.RUnlock()
	}
	for i, pool := range pools {
		h := &dst[start+i]
		c := counters[i]
		if pool != nil && pool.InternalCounters != nil {
			c = pool.InternalCounters
		}
		if c != nil {
			h.Attempts = c.Attempts.Load()
			h.Errors = c.Errors.Load()
			c.ErrorKinds.fillHost(h)
			h.ConnectAttempts = c.ConnectAttempts.Load()
			h.ConnectErrors = c.ConnectErrors.Load()
			h.Prepares = c.Prepares.Load()
			h.Reprepares = c.Reprepares.Load()
			h.PrepareErrors = c.PrepareErrors.Load()
			h.Orphans = c.Orphans.Load()
			h.OffShardAttempts = c.OffShardAttempts.Load()
			h.TabletHints = c.TabletHints.Load()
		}
		if pool == nil {
			continue
		}
		h.Address = pool.InternalHost.ConnectAddressAndPort()
		h.AddrPort = pool.InternalHost.ConnectAddrPort()
		h.Datacenter = pool.InternalHost.DataCenter()
		h.Rack = pool.InternalHost.Rack()
		h.Connections = pool.Size()
		h.InFlight = pool.InFlight()
		h.Shards = pool.shards()
		h.ShardAwarePort = pool.shardAwarePort()
	}
	return dst
}

// shards is the host's shard count as the pool's picker sees it, 0 before
// its first connection.
func (pool *InternalHostConnPool) shards() int {
	pool.InternalMu.RLock()
	defer pool.InternalMu.RUnlock()
	if _, ok := pool.InternalConnPicker.(InternalNopConnPicker); ok {
		return 0
	}
	return max(1, pool.InternalConnPicker.GetShardCount())
}

// shardAwarePortPicker is a picker that may open connections through a
// host's shard-aware port.
type shardAwarePortPicker interface {
	// usesShardAwarePort reports whether the picker would now ask for a
	// shard of its own on a new connection: the session allows it, the
	// host has several shards, and no fallback to the regular port after a
	// connection landed on the wrong shard is active.
	usesShardAwarePort() bool
}

// shardAwarePort reports whether the pool opens its connections through the
// host's shard-aware port, as metrics.Host.ShardAwarePort reports it.
func (pool *InternalHostConnPool) shardAwarePort() bool {
	if pool.InternalHost == nil || pool.InternalHost.ScyllaShardAwarePort() == 0 && pool.InternalHost.ScyllaShardAwarePortTLS() == 0 {
		return false
	}
	pool.InternalMu.RLock()
	picker, ok := pool.InternalConnPicker.(shardAwarePortPicker)
	pool.InternalMu.RUnlock()
	return ok && picker.usesShardAwarePort()
}

func (p *InternalPolicyConnPool) InternalGetPool(host *implEndpoint.HostInfo) (pool *InternalHostConnPool, ok bool) {
	hostID := implEndpoint.InternalHostInfoHostUUID(host)
	p.InternalMu.RLock()
	pool, ok = p.InternalHostConnPools[hostID]
	p.InternalMu.RUnlock()
	return
}

// Rare path (SetHostID/GetHostPoolByID); getPool is the hot path and skips this parse.
func (p *InternalPolicyConnPool) InternalGetPoolByHostID(hostID string) (pool *InternalHostConnPool, ok bool) {
	id, err := cql.ParseUUID(hostID)
	if err != nil {
		return nil, false
	}
	p.InternalMu.RLock()
	pool, ok = p.InternalHostConnPools[id]
	p.InternalMu.RUnlock()
	return
}

// iteratePool runs iter for each host pool, stopping early if it returns false.
//
// The unlock is deferred because iter is caller-supplied: a panic, or a
// runtime.Goexit from something like t.Fatal, would otherwise skip a bare
// RUnlock and leave the read lock held forever, wedging every later addHost,
// removeHost and Close on the pool. The other bare RUnlocks in this file only
// guard reads of internal state and cannot panic.
func (p *InternalPolicyConnPool) InternalIteratePool(iter func(info HostPoolInfo) bool) {
	p.InternalMu.RLock()
	defer p.InternalMu.RUnlock()

	for _, pool := range p.InternalHostConnPools {
		if !iter(pool) {
			break
		}
	}
}

func (p *InternalPolicyConnPool) Close() {
	p.InternalMu.Lock()
	p.closed = true
	pools := make([]*InternalHostConnPool, 0, len(p.InternalHostConnPools))
	for id, pool := range p.InternalHostConnPools {
		pools = append(pools, pool)
		delete(p.InternalHostConnPools, id)
		p.routeChangedLocked(id, nil)
	}
	p.InternalMu.Unlock()
	for _, pool := range pools {
		pool.closeForSession()
	}
}

func (p *InternalPolicyConnPool) InternalEnsureHost(host *implEndpoint.HostInfo) *InternalHostConnPool {
	hostID := implEndpoint.InternalHostInfoHostUUID(host)
	p.InternalMu.Lock()
	pool, ok := p.InternalHostConnPools[hostID]
	if !ok {
		pool = p.InternalServices.NewHostPool(
			host,
			p.InternalNumConns,
			p.InternalKeyspace,
		)
		pool.InternalCounters = p.countersLocked(hostID)
		if p.closed {
			p.InternalMu.Unlock()
			pool.closeForSession()
			return pool
		}

		p.InternalHostConnPools[hostID] = pool
		p.routeChangedLocked(hostID, pool)
	}
	p.InternalMu.Unlock()

	return pool
}

// InternalAddHost opens host's pool and fills it. It returns the error of a
// fill that left the pool with no connection, which the session reports
// when no pool opened.
func (p *InternalPolicyConnPool) InternalAddHost(host *implEndpoint.HostInfo) error {
	pool := p.InternalEnsureHost(host)
	pool.InternalFill_debounce()
	pool.InternalMu.RLock()
	defer pool.InternalMu.RUnlock()
	return pool.emptyErr
}

func (p *InternalPolicyConnPool) InternalRemoveHost(hostID cql.UUID) {
	p.InternalMu.Lock()
	pool, ok := p.InternalHostConnPools[hostID]
	if !ok {
		p.InternalMu.Unlock()
		return
	}

	delete(p.InternalHostConnPools, hostID)
	p.routeChangedLocked(hostID, nil)
	p.InternalMu.Unlock()

	go pool.Close()
}

// HostCounters are the per-host counters metrics.Host reports. Executions
// add to them as their attempts end, PREPAREs as they are sent and end, and
// the pool's connections as they orphan a stream.
type HostCounters struct {
	Attempts, Errors                    atomic.Uint64
	ConnectAttempts, ConnectErrors      atomic.Uint64
	Prepares, Reprepares, PrepareErrors atomic.Uint64
	Orphans                             atomic.Uint64
	OffShardAttempts, TabletHints       atomic.Uint64
	// ErrorKinds counts the attempts Errors counts by cqlerr.KindOf.
	ErrorKinds ErrorCounts
}

// InternalCountOrphan counts a stream one of the pool's connections
// abandoned while the host may still answer it, in the host's Orphans.
func (pool *InternalHostConnPool) InternalCountOrphan() {
	if pool.InternalCounters != nil {
		pool.InternalCounters.Orphans.Add(1)
	}
}

// CountersOf returns the counters of the pool conn belongs to, or nil for a
// connection outside a host pool, such as the control connection.
func CountersOf(conn *transport.Conn) *HostCounters {
	if pool, ok := conn.InternalErrorHandler.(*InternalHostConnPool); ok {
		return pool.InternalCounters
	}
	return nil
}

// hostConnPool is a connection pool for a single host.
// Connection selection is based on a provided ConnSelectionPolicy
func (pool *InternalHostConnPool) logger() *slog.Logger { return logging.Or(pool.InternalLogger) }

type InternalHostConnPool struct {
	InternalServices   InternalPoolServices
	InternalConnPicker ConnPicker
	typed              atomic.Pointer[InternalTypedConnPicker]
	InternalLogger     *slog.Logger
	InternalRepairCtx  context.Context
	// emptyErr, guarded by InternalMu, is the error of the last fill that
	// left the pool with no connection, cleared once one opens; Connect
	// reports it when no pool opened any.
	emptyErr error
	// closeErr is what a stream reservation waiting on the closed pool
	// returns: cqlerr.ErrConnectionClosed when the host's pool closed, as
	// on the host's removal, so that the request can move to another host,
	// and cqlerr.ErrClosed when the session closed. Guarded by InternalMu.
	closeErr error
	// lastFillErr is the error the last fill stopped with, nil when it
	// filled the pool: the Err of the reconnect policy's next call.
	// Guarded by InternalMu.
	lastFillErr  error
	InternalHost *implEndpoint.HostInfo
	// InternalCounters counts the attempts sent on the pool's connections
	// and the connections it opens, for Session.HostMetrics. The policy
	// pool shares them between the host's successive pools.
	InternalCounters   *HostCounters
	InternalDebouncer  *debounce.SimpleDebouncer
	reservationChanged chan struct{}
	// failedShards holds the shards whose failed connections the
	// conviction policy saw and that have not connected since.
	failedShards         map[uint32]struct{}
	InternalRepairCancel context.CancelFunc
	InternalKeyspace     string
	InternalSize         int
	generation           uint64
	reconnectAttempt     int
	legacy               atomic.Bool // the installed picker is not typed
	// protection for connPicker, closed, filling, failedShards and
	// shardConvicted
	InternalMu                            sync.RWMutex
	InternalClosed                        bool
	InternalFilling                       bool
	InternalState                         poolState
	InternalStarted                       bool
	InternalRepairScheduled, retryStopped bool
	// shardConvicted reports that the conviction policy convicted the host
	// on a shard failure; fillingStopped marks the host down.
	shardConvicted bool
}

func (pool *InternalHostConnPool) String() string {
	pool.InternalMu.RLock()
	defer pool.InternalMu.RUnlock()
	size, _ := pool.InternalConnPicker.Size()
	return fmt.Sprintf("[filling=%v closed=%v conns=%v size=%v host=%v]",
		pool.InternalFilling, pool.InternalClosed, size, pool.InternalSize, pool.InternalHost)
}

func (services InternalPoolServices) NewHostPool(host *implEndpoint.HostInfo, size int, keyspace string) *InternalHostConnPool {
	baseCtx := services.Context
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	repairCtx, repairCancel := context.WithCancel(baseCtx)
	pool := &InternalHostConnPool{
		InternalRepairCtx: repairCtx, InternalRepairCancel: repairCancel,
		InternalServices:   services,
		InternalHost:       host,
		InternalSize:       size,
		InternalKeyspace:   keyspace,
		InternalConnPicker: InternalNopConnPicker{},
		InternalFilling:    false,
		InternalClosed:     false,
		InternalLogger:     services.Logger,
		InternalDebouncer:  debounce.NewSimpleDebouncer(),
		InternalCounters:   new(HostCounters),
	}

	// the pool is not filled or connected
	return pool
}

// Pick a connection from this connection pool for the given query.
func (pool *InternalHostConnPool) Pick(token implEndpoint.Token) *transport.Conn {
	pool.InternalMu.RLock()
	pickable, repair := pool.InternalPickable()
	var conn *transport.Conn
	if pickable {
		conn = pool.InternalConnPicker.Pick(token)
	}
	pool.InternalMu.RUnlock()
	if repair {
		pool.InternalScheduleTypedRepair()
	}
	return conn
}

// PickInt64 picks a connection for the given raw int64 routing token, avoiding
// the Token interface boxing. Picks fall back to the boxed path when the
// connPicker does not support raw-int64 picking.
func (pool *InternalHostConnPool) PickInt64(token int64) *transport.Conn {
	pool.InternalMu.RLock()
	pickable, repair := pool.InternalPickable()
	var conn *transport.Conn
	if pickable {
		if p, ok := pool.InternalConnPicker.(InternalInt64ConnPicker); ok {
			conn = p.PickInt64(token)
		} else {
			conn = pool.InternalConnPicker.Pick(implEndpoint.InternalInt64Token(token))
		}
	}
	pool.InternalMu.RUnlock()
	if repair {
		pool.InternalScheduleTypedRepair()
	}
	return conn
}

// pickable reports whether the pool is open and has (or is filling)
// connections, and whether a typed pool misses connections, in which case
// the caller requests repair with InternalScheduleTypedRepair after
// releasing pool.mu. Must be called with pool.mu held.
func (pool *InternalHostConnPool) InternalPickable() (pickable, repair bool) {
	if pool.InternalClosed {
		return false, false
	}

	size, missing := pool.InternalConnPicker.Size()
	if missing > 0 && !pool.retryStopped {
		// Legacy callers retain their existing debounce path. Typed runtime repair
		// always uses ReconnectPolicy.
		if _, typed := pool.typedConfig(); typed {
			repair = true
		} else {
			go pool.InternalFill_debounce()
		}

		if size == 0 {
			return false, repair
		}
	}

	return true, repair
}

// Size returns the number of connections currently active in the pool
func (pool *InternalHostConnPool) Size() int {
	pool.InternalMu.RLock()
	defer pool.InternalMu.RUnlock()

	size, _ := pool.InternalConnPicker.Size()
	return size
}

// Connections returns the number of connections the host pools hold.
func (p *InternalPolicyConnPool) Connections() int {
	if p == nil {
		return 0
	}
	p.InternalMu.RLock()
	pools := make([]*InternalHostConnPool, 0, len(p.InternalHostConnPools))
	for _, pool := range p.InternalHostConnPools {
		pools = append(pools, pool)
	}
	p.InternalMu.RUnlock()
	n := 0
	for _, pool := range pools {
		n += pool.Size()
	}
	return n
}

// Size returns the number of connections currently active in the pool
func (pool *InternalHostConnPool) InFlight() int {
	pool.InternalMu.RLock()
	defer pool.InternalMu.RUnlock()

	size := pool.InternalConnPicker.InFlight()
	return size
}

// Close closes the connection pool for its host, as when the host is
// removed: a stream reservation waiting on it fails with
// cqlerr.ErrConnectionClosed.
func (pool *InternalHostConnPool) Close() { pool.closeWith(cqlerr.ErrConnectionClosed) }

// closeForSession closes the connection pool because its session closed: a
// stream reservation waiting on it fails with cqlerr.ErrClosed.
func (pool *InternalHostConnPool) closeForSession() { pool.closeWith(cqlerr.ErrClosed) }

// reservationClosedErr returns the error of a stream reservation that found
// the pool closed, or its repair context ended: closeErr, or
// cqlerr.ErrClosed when the session's context ended before the pool
// closed. The caller holds InternalMu.
func (pool *InternalHostConnPool) reservationClosedErr() error {
	if pool.closeErr == nil {
		return cqlerr.ErrClosed
	}
	return pool.closeErr
}

func (pool *InternalHostConnPool) closeWith(err error) {
	pool.InternalMu.Lock()
	if pool.InternalClosed {
		pool.InternalMu.Unlock()
		return
	}
	pool.InternalClosed = true
	pool.closeErr = err
	pool.InternalState = InternalPoolClosed
	pool.generation++
	pool.signalReservationLocked()
	if pool.InternalRepairCancel != nil {
		pool.InternalRepairCancel()
	}
	pool.InternalMu.Unlock()

	pool.InternalConnPicker.Close()
}

// Fill the connection pool
func (pool *InternalHostConnPool) InternalFill() {
	if _, typed := pool.typedConfig(); !typed {
		pool.fillNow()
		return
	}
	pool.InternalMu.Lock()
	initial := !pool.InternalStarted && !pool.InternalClosed
	if initial {
		pool.InternalStarted = true
	}
	pool.InternalMu.Unlock()
	if initial {
		pool.fillNow()
	} else {
		pool.InternalScheduleTypedRepair()
	}
}
func (pool *InternalHostConnPool) fillNow() {
	pool.InternalMu.RLock()
	// avoid filling a closed pool, or concurrent filling
	if pool.InternalClosed || pool.InternalFilling {
		pool.InternalMu.RUnlock()
		return
	}

	// determine the filling work to be done
	startCount, fillCount := pool.InternalConnPicker.Size()

	// avoid filling a full (or overfull) pool
	if fillCount <= 0 {
		pool.InternalMu.RUnlock()
		return
	}

	// switch from read to write lock
	pool.InternalMu.RUnlock()
	pool.InternalMu.Lock()

	startCount, fillCount = pool.InternalConnPicker.Size()
	if pool.InternalClosed || pool.InternalFilling || fillCount <= 0 {
		// looks like another goroutine already beat this
		// goroutine to the filling
		pool.InternalMu.Unlock()
		return
	}

	// ok fill the pool
	pool.InternalFilling = true
	if startCount == 0 {
		pool.InternalState = poolInitializing
	}

	// allow others to access the pool while filling
	pool.InternalMu.Unlock()
	// only this goroutine should make calls to fill/empty the pool at this
	// point until after this routine or its subordinates calls
	// fillingStopped

	// fill only the first connection synchronously
	if startCount == 0 {
		err := pool.InternalConnect()
		pool.logConnectErr(err)

		if err != nil {
			// probably unreachable host
			pool.fillingStopped(err)
			return
		}
		// Reset before the rest of the fill starts, so that the policy
		// sees it ahead of any shard failure that fill reports.
		pool.resetConviction()
		// notify the session that this node is connected
		pool.InternalServices.Worker(func() { pool.InternalServices.Connected(pool) })

		// filled one, let's reload it to see if it has changed
		pool.InternalMu.RLock()
		_, fillCount = pool.InternalConnPicker.Size()
		pool.InternalMu.RUnlock()
	}

	// fill the rest of the pool asynchronously
	go func() {
		err := pool.InternalConnectMany(fillCount)

		// mark the end of filling
		pool.fillingStopped(err)

		if err == nil && startCount > 0 {
			// notify the session that this node is connected again
			pool.InternalServices.Worker(func() { pool.InternalServices.Connected(pool) })
		}
	}()
}

func (pool *InternalHostConnPool) InternalFill_debounce() {
	pool.InternalDebouncer.Debounce(pool.InternalFill)
}

func (pool *InternalHostConnPool) logConnectErr(err error) {
	if opErr, ok := errors.AsType[*net.OpError](err); ok && (opErr.Op == "dial" || opErr.Op == "read") {
		// connection refused
		// these are typical during a node outage so avoid log spam.
		pool.logger().Debug("unable to dial host", logging.KeyHost, pool.InternalHost.ConnectAddress().String(), logging.Err(err))
	} else if err != nil {
		// unexpected error
		pool.logger().Warn("failed to connect to host", logging.KeyHost, pool.InternalHost.ConnectAddress().String(), logging.Err(err))
	}
}

// transition back to a not-filling state.
func (pool *InternalHostConnPool) fillingStopped(err error) {
	if err != nil {
		pool.logger().Debug("pool filling stopped", logging.KeyHost, pool.InternalHost.ConnectAddress().String(), logging.Err(err))
		// wait for some time to avoid back-to-back filling
		// this provides some time between failed attempts
		// to fill the pool for the host to recover
		if _, typed := pool.typedConfig(); !typed {
			sleepCtx(pool.InternalRepairCtx, time.Duration(rand.Int31n(100)+31)*time.Millisecond)
		}
	}

	pool.InternalMu.Lock()
	count, missing := pool.InternalConnPicker.Size()
	if !pool.InternalClosed {
		pool.lastFillErr = err
		pool.emptyErr = nil
		if count == 0 {
			pool.emptyErr = err
		}
		if count > 0 {
			pool.InternalState = InternalPoolReady
			if err == nil && missing == 0 {
				pool.reconnectAttempt = 0
				pool.retryStopped = false
			}
		} else if err != nil {
			pool.InternalState = poolBroken
		}
	}
	host := pool.InternalHost
	// A closed pool no longer speaks for its host, which may be served by
	// a new pool by now, and its fill fails because Close cancelled it, not
	// because the host did: report nothing and leave the host alone.
	closed := pool.InternalClosed
	convict := pool.shardConvicted && !closed
	pool.shardConvicted = false
	pool.InternalMu.Unlock()

	// if we errored and the size is now zero, make sure the host is marked as down
	// see https://github.com/apache/cassandra-gocql-driver/issues/1614
	pool.logger().Debug("pool size after filling stopped", logging.KeyHost, host.ConnectAddress().String(), "conns", count)
	if err != nil && count == 0 && !closed {
		// An empty failed pool supplies its detached physical host context. Avoid
		// looking the pool up through its parent while initial SetHosts may be
		// waiting for this fill to finish under the parent's membership lock.
		snapshot, _ := implEndpoint.SnapshotHost(host)
		if pool.InternalServices.Conviction.AddFailure(endpoint.ConvictionEvent{Err: err, Host: snapshot, Source: endpoint.ConvictionPool}) {
			convict = true
		}
	}
	if convict {
		pool.InternalServices.Down(host)
	}

	// The fill ends only after the policy saw its failures, so the Reset of
	// the next fill cannot reach the policy ahead of them.
	pool.InternalMu.Lock()
	pool.InternalFilling = false
	pool.InternalMu.Unlock()
	if missing > 0 {
		pool.InternalScheduleTypedRepair()
	}
}

// resetConviction resets the conviction policy for the host when a pool
// without connections opens one. It runs on the filling goroutine before the
// rest of the fill starts.
func (pool *InternalHostConnPool) resetConviction() {
	pool.InternalMu.Lock()
	pool.failedShards = nil
	pool.InternalMu.Unlock()
	if policy := pool.InternalServices.Conviction; policy != nil {
		snapshot, _ := implEndpoint.SnapshotHost(pool.InternalHost)
		policy.Reset(endpoint.ConvictionEvent{Host: snapshot, Source: endpoint.ConvictionPool})
	}
}

// shardFailed reports a failed connection to shard, chosen by the picker out
// of shards, to the conviction policy, once per connection attempt after the
// reconnection retries. shards is zero when the picker did not choose the
// shard. A convicting verdict marks the host down when filling stops.
func (pool *InternalHostConnPool) shardFailed(err error, shard, shards int) {
	policy := pool.InternalServices.Conviction
	if policy == nil || shards <= 0 || pool.InternalRepairCtx.Err() != nil {
		return
	}
	snapshot, _ := implEndpoint.SnapshotHost(pool.InternalHost)
	convict := policy.AddFailure(endpoint.ConvictionEvent{Err: err, Host: snapshot, ShardID: cql.Some(uint32(shard)), Source: endpoint.ConvictionPool})
	pool.InternalMu.Lock()
	if pool.failedShards == nil {
		pool.failedShards = make(map[uint32]struct{})
	}
	pool.failedShards[uint32(shard)] = struct{}{}
	pool.shardConvicted = pool.shardConvicted || convict
	pool.InternalMu.Unlock()
}

// shardConnected resets the conviction policy for shard when its failure was
// reported.
func (pool *InternalHostConnPool) shardConnected(shard, shards int) {
	policy := pool.InternalServices.Conviction
	if policy == nil || shards <= 0 {
		return
	}
	pool.InternalMu.Lock()
	_, failed := pool.failedShards[uint32(shard)]
	delete(pool.failedShards, uint32(shard))
	pool.InternalMu.Unlock()
	if failed {
		snapshot, _ := implEndpoint.SnapshotHost(pool.InternalHost)
		policy.Reset(endpoint.ConvictionEvent{Host: snapshot, ShardID: cql.Some(uint32(shard)), Source: endpoint.ConvictionPool})
	}
}

// connectMany creates new connections concurrent.
func (pool *InternalHostConnPool) InternalConnectMany(count int) error {
	if count <= 0 {
		return nil
	}
	workers := min(count, 32)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var connectErr error
	next := 0
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			for {
				mu.Lock()
				if connectErr != nil || next >= count {
					mu.Unlock()
					return
				}
				next++
				mu.Unlock()
				if pool.InternalRepairCtx.Err() != nil {
					return
				}
				err := pool.InternalConnect()
				pool.logConnectErr(err)
				if err != nil {
					mu.Lock()
					if connectErr == nil {
						connectErr = err
					}
					mu.Unlock()
					return
				}
			}
		}()
	}
	wg.Wait()
	return connectErr
}

// create a new connection to the host and add it to the pool
func (pool *InternalHostConnPool) InternalConnect() (err error) {
	pool.InternalMu.Lock()
	picker := pool.InternalConnPicker
	shardID, nrShards := picker.NextShard()
	generation := pool.generation
	var pickerGeneration uint64
	if typed, ok := picker.(*InternalTypedConnPicker); ok {
		pickerGeneration = typed.InternalOpeningGeneration()
	}
	pool.InternalMu.Unlock()
	if typed, ok := picker.(*InternalTypedConnPicker); ok {
		defer typed.InternalDialFinished(shardID, nrShards)
	}

	// Past these attempts, the session's reconnectTypedDownedHosts loop retries
	// the host when the session has a reconnect policy.
	var conn *transport.Conn
	counters := pool.InternalCounters
	reconnectionPolicy := pool.InternalServices.Reconnection
	for i := 0; i < reconnectionPolicy.GetMaxRetries(); i++ {
		if counters != nil {
			counters.ConnectAttempts.Add(1)
		}
		conn, err = pool.InternalServices.Dial(pool.InternalRepairCtx, pool.InternalHost, pool, shardID, nrShards)
		if err == nil {
			break
		}
		if counters != nil {
			counters.ConnectErrors.Add(1)
		}
		if opErr, ok := errors.AsType[*net.OpError](err); ok {
			// if the error is not a temporary error (ex: network unreachable) don't
			//  retry
			if !opErr.Temporary() {
				break
			}
		}
		pool.logger().Debug("connection failed; reconnecting", logging.KeyHost, pool.InternalHost.ConnectAddress().String(),
			logging.Err(err), "attempt", i, "policy", fmt.Sprintf("%T", reconnectionPolicy))
		// Session or pool close cancels the repair context: stop retrying
		// then instead of sleeping out the remaining attempts.
		if !sleepCtx(pool.InternalRepairCtx, reconnectionPolicy.GetInterval(i)) {
			break
		}
	}

	if err != nil {
		pool.shardFailed(err, shardID, nrShards)
		return err
	}
	// Validate rejects a non-positive limit, but a custom policy can still
	// return one here, which leaves conn nil without an error.
	if conn == nil {
		return fmt.Errorf("gocql: no connection attempted, %T.GetMaxRetries is not positive",
			reconnectionPolicy)
	}
	// A dialed connection that fails its setup counts as a failed
	// connection attempt too.
	defer func() {
		if err != nil && counters != nil {
			counters.ConnectErrors.Add(1)
		}
	}()

	openingCtx, openingCancel := conn.InternalOpeningContext(pool.InternalRepairCtx)
	defer openingCancel()
	stopAndJoin := conn.InternalSetupCancellation(openingCtx)
	defer stopAndJoin()
	if pool.InternalKeyspace != "" {
		if err = conn.InternalUseKeyspaceContext(openingCtx, pool.InternalKeyspace); err != nil {
			conn.Close()
			pool.shardFailed(err, shardID, nrShards)
			return err
		}
	}
	if err = conn.InternalValidateOpeningTarget(openingCtx); err != nil {
		conn.Close()
		pool.shardFailed(err, shardID, nrShards)
		return err
	}
	// A setup cancellation callback cannot survive publication and later close a
	// connection after it has begun serving unrelated requests.
	stopAndJoin()
	if err = openingCtx.Err(); err != nil {
		conn.Close()
		return err
	}

	// add the Conn to the pool
	pool.InternalMu.Lock()
	if pool.InternalClosed || generation != pool.generation || openingCtx.Err() != nil {
		pool.InternalMu.Unlock()
		conn.Close()
		return nil
	}

	typed := conn.InternalCfg != nil && conn.InternalCfg.TypedConfig != nil
	if typed {
		implEndpoint.HostInfoData(pool.InternalHost).InternalMu.Lock()
		if conn.InternalTargetEpoch != implEndpoint.HostInfoData(pool.InternalHost).InternalTransportGeneration || conn.InternalOpeningSharderEpoch != implEndpoint.HostInfoData(pool.InternalHost).InternalSharderGeneration && (implEndpoint.ScyllaHostFeaturesData(&conn.InternalScyllaSupported.ScyllaHostFeatures).InternalNrShards != implEndpoint.ScyllaHostFeaturesData(&implEndpoint.HostInfoData(pool.InternalHost).InternalScyllaFeatures).InternalNrShards || implEndpoint.ScyllaHostFeaturesData(&conn.InternalScyllaSupported.ScyllaHostFeatures).InternalMsbIgnore != implEndpoint.ScyllaHostFeaturesData(&implEndpoint.HostInfoData(pool.InternalHost).InternalScyllaFeatures).InternalMsbIgnore) {
			implEndpoint.HostInfoData(pool.InternalHost).InternalMu.Unlock()
			pool.InternalMu.Unlock()
			conn.Close()
			return connectivity.Superseded("pool generation", "opening attempt belongs to superseded endpoint/route")
		}
	}
	// lazily initialize the connPicker when we know the required type
	if err := pool.InternalInitConnPicker(conn); err != nil {
		if typed {
			implEndpoint.HostInfoData(pool.InternalHost).InternalMu.Unlock()
		}
		pool.InternalMu.Unlock()
		conn.Close()
		return err
	}
	put := func() error {
		if p, ok := pool.InternalConnPicker.(*InternalTypedConnPicker); ok {
			_, oldTyped := picker.(*InternalTypedConnPicker)
			if !oldTyped {
				return p.InternalPutInitial(conn)
			}
			return p.InternalPut(conn, pickerGeneration, true)
		}
		return pool.InternalConnPicker.Put(conn)
	}
	if err := put(); err != nil {
		if typed {
			implEndpoint.HostInfoData(pool.InternalHost).InternalMu.Unlock()
		}
		pool.InternalMu.Unlock()
		if p, ok := pool.InternalConnPicker.(*InternalTypedConnPicker); ok {
			closeConns(p.takeRetired()...)
		}
		conn.Close()
		pool.logger().Debug("connection not added to pool", logging.KeyHost, pool.InternalHost.ConnectAddress().String(), logging.Err(err))
		return nil
	}
	if typed {
		if implEndpoint.HostInfoData(pool.InternalHost).InternalScyllaFeatures != conn.InternalScyllaSupported.ScyllaHostFeatures {
			implEndpoint.InternalHostInfoSetScyllaFeaturesLocked(pool.InternalHost, conn.InternalScyllaSupported.ScyllaHostFeatures)
		}
		implEndpoint.HostInfoData(pool.InternalHost).InternalMu.Unlock()
	}
	pool.InternalState = InternalPoolReady
	pool.signalReservationLocked()
	pool.InternalMu.Unlock()
	if p, ok := pool.InternalConnPicker.(*InternalTypedConnPicker); ok {
		closeConns(p.takeRetired()...)
	}
	conn.InternalFinalizeConnection()
	pool.shardConnected(shardID, nrShards)

	return nil
}

func (pool *InternalHostConnPool) InternalInitConnPicker(conn *transport.Conn) error {
	if _, ok := pool.InternalConnPicker.(InternalNopConnPicker); !ok {
		return nil
	}
	if cfg, ok := pool.typedConfig(); ok {
		picker, err := InternalNewTypedConnPicker(conn, cfg.Pool)
		if err != nil {
			return err
		}
		pool.InternalConnPicker = picker
		pool.typed.Store(picker)
		return nil
	}
	if conn.InternalIsScyllaConn() && implEndpoint.ScyllaHostFeaturesValueData(conn.InternalGetScyllaSupported().ScyllaHostFeatures).InternalNrShards != 0 {
		pool.InternalConnPicker = newScyllaConnPicker(conn, pool.InternalLogger)
		return nil
	}
	pool.InternalConnPicker = InternalNewDefaultConnPicker(pool.InternalSize)
	return nil
}

// handle any error from a Conn
func (pool *InternalHostConnPool) HandleError(conn *transport.Conn, err error, closed bool) {
	if !closed {
		return
	}
	pool.InternalMu.Lock()
	if pool.InternalClosed {
		pool.InternalMu.Unlock()
		return
	}
	pool.InternalConnPicker.Remove(conn)
	pool.signalReservationLocked()
	if n, _ := pool.InternalConnPicker.Size(); n == 0 {
		pool.InternalState = poolBroken
	}
	pool.InternalMu.Unlock()
	pool.logger().Debug("pool connection error", logging.KeyHost, conn.InternalAddr, logging.Err(err))
	if _, typed := pool.typedConfig(); typed {
		pool.InternalScheduleTypedRepair()
	} else {
		go pool.InternalFill_debounce()
	}
}

func (pool *InternalHostConnPool) GetConnectionCount() int {
	pool.InternalMu.Lock()
	defer pool.InternalMu.Unlock()
	return pool.InternalConnPicker.GetConnectionCount()
}

func (pool *InternalHostConnPool) GetExcessConnectionCount() int {
	pool.InternalMu.Lock()
	defer pool.InternalMu.Unlock()
	return pool.InternalConnPicker.GetExcessConnectionCount()
}

func (pool *InternalHostConnPool) GetShardCount() int {
	pool.InternalMu.Lock()
	defer pool.InternalMu.Unlock()
	return pool.InternalConnPicker.GetShardCount()
}

func (pool *InternalHostConnPool) Host() implEndpoint.HostInformation {
	return pool.InternalHost
}

func (pool *InternalHostConnPool) IsClosed() bool {
	pool.InternalMu.Lock()
	defer pool.InternalMu.Unlock()
	return pool.InternalClosed
}

// sleepCtx waits for d or until ctx ends, and reports whether d elapsed.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	if ctx == nil {
		time.Sleep(d)
		return true
	}
	if ctx.Err() != nil {
		return false
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}
