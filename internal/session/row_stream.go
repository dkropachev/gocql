// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements. See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership. The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package session

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	implCluster "github.com/scylladb/gocql/v2/internal/cluster"
	"github.com/scylladb/gocql/v2/internal/codec"
	"github.com/scylladb/gocql/v2/internal/cqltype"
	implEndpoint "github.com/scylladb/gocql/v2/internal/endpoint"
	"github.com/scylladb/gocql/v2/internal/model"
	"github.com/scylladb/gocql/v2/internal/paging"
	implPool "github.com/scylladb/gocql/v2/internal/pool"
	implRouting "github.com/scylladb/gocql/v2/internal/routing"
	"github.com/scylladb/gocql/v2/internal/transport"
	"github.com/scylladb/gocql/v2/internal/wire"
	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/retry"
	"github.com/scylladb/gocql/v2/routing"
)

// StreamOptions configures a stream query; streaming is pull-driven. The
// query validates and resolves CompiledOptions for its session once, when it is
// created.
type StreamOptions struct {
	Options Options
	Limits  transport.StreamLimits
	// Incremental reserves an exclusive connection and bounds receive scratch.
	// The default buffers a complete page on normal multiplexed connections.
	Incremental bool
}
type StreamInfo struct {
	Result               cql.Result
	DeliveredRows, Pages int64
	OutputStarted        bool
}

// RowStream writes only during NextInto. Incremental mode owns a pool slot.
// Output belongs to the caller and remains valid after Close. A nil or zero
// RowStream has no rows.
type RowStream[R any] struct {
	state          cql.PageState
	privateStorage rowStreamStorage[R]
}

func (rt *InternalSessionRuntime) runStream[B, R any](ctx context.Context, bound *Bound[B], decoder cql.StreamRowDecoder[R], options CompiledOptions, streamLimits transport.StreamLimits, incremental bool, plans *streamPlanCache[R]) (*RowStream[R], error) {
	if decoder == nil {
		return nil, notSent(cqltype.TypeValidation("stream decoder", "nil decoder"))
	}
	limits, err := transport.InternalCheckedStreamLimits(streamLimits)
	if err != nil {
		return nil, notSent(err)
	}
	runctx, cancel, request, err := rt.admit(ctx, bound, options)
	if err != nil {
		return nil, err
	}
	session := rt.Core
	// A stream never prefetches or speculates, whatever its profile says.
	if o := request.options; o.InternalProfile.Prefetch != 0 || o.InternalProfile.Speculation != nil {
		o = request.ownOptions()
		o.InternalProfile.Prefetch = 0
		o.InternalOptions.Prefetch = cql.Option[int]{Set: true, Value: 0}
		o.InternalProfile.Speculation = nil
	}
	request.responseDest = nil // a stream handle keeps its pages beyond the query's generation
	cursor := func() *RowStream[R] {
		opaqueStorageValue := new(RowStream[R])
		opaqueStorageValue.privateStorage.cursor = executionCursor(request)
		opaqueStorageValue.privateStorage.ctx = runctx
		opaqueStorageValue.privateStorage.cancel = cancel
		opaqueStorageValue.privateStorage.session = session
		opaqueStorageValue.privateStorage.request = request
		opaqueStorageValue.privateStorage.limits = limits
		opaqueStorageValue.privateStorage.decoder = decoder
		opaqueStorageValue.state = cql.PageState{}
		opaqueStorageValue.privateStorage.history = paging.InternalPagingHistory{InternalMaxCount: rt.config.Limits.MaxPagingStates, InternalMaxBytes: rt.config.Limits.MaxPagingStateBytes}
		opaqueStorageValue.privateStorage.pageBuffered = !incremental
		opaqueStorageValue.privateStorage.bufferedPlans = plans
		if plans != nil {
			plans.mu.Lock()
			opaqueStorageValue.privateStorage.plan = plans.plan
			opaqueStorageValue.privateStorage.columns = plans.columns
			plans.mu.Unlock()
		}
		return opaqueStorageValue
		// Construction owns active until headers/metadata have selected a checked plan.
	}()
	cursor.privateStorage.active.Lock()
	err = cursor.loadPage()
	if err == nil {
		// StreamQuery.Close and Session.Close mark the query or session closed
		// before they cancel runctx, so the cancellation they cause reports
		// ErrClosed, as their stop below does, whichever runs first.
		owner := executionCursor(request)
		cursor.privateStorage.stop = context.AfterFunc(runctx, func() {
			cause := transport.ContextError(runctx)
			if session.Closed() || owner.stopped() {
				cause = cqlerr.ErrClosed
			}
			rowStreamCloseWithError(cursor, cause)
		})
	}
	cursor.privateStorage.active.Unlock()
	if err != nil {
		rowStreamFail(cursor, err)
		cursor.privateStorage.active.Lock()
		rowStreamCleanup(cursor, false)
		cursor.privateStorage.active.Unlock()
		if failure, ok := errors.AsType[*ExecutionError](err); ok {
			failure.Result = cursor.Info().Result
			return nil, failure
		}
		failure := newExecutionError(err, cursor.Info().Result, cqlerr.ExecutionStatusOf(err), nil)
		rt.describeStatement(failure, request)
		return nil, failure
	}
	request.InternalLogical.installStop(stopFunc(func() { rowStreamCloseWithError(cursor, cqlerr.ErrClosed) }))
	return cursor, nil
}

func (s *RowStream[R]) setError(err error) {
	if err == nil {
		return
	}
	if errors.Is(err, context.Canceled) && s.privateStorage.session.Closed() {
		err = cqlerr.ErrClosed
	}
	s.privateStorage.mu.Lock()
	if s.privateStorage.err == nil {
		s.privateStorage.err = err
	}
	s.privateStorage.mu.Unlock()
}
func rowStreamFail[R any](s *RowStream[R], err error) {
	if errors.Is(err, context.Canceled) && s.privateStorage.session.Closed() {
		err = cqlerr.ErrClosed
	}
	s.privateStorage.mu.Lock()
	if !s.privateStorage.terminal && s.privateStorage.err == nil {
		s.privateStorage.err = err
	}
	s.privateStorage.terminal = true
	s.privateStorage.mu.Unlock()
}

func (s *RowStream[R]) Err() error {
	if s == nil {
		return nil
	}
	s.privateStorage.mu.Lock()
	defer s.privateStorage.mu.Unlock()
	return s.privateStorage.err
}
func (s *RowStream[R]) Info() StreamInfo {
	if s == nil {
		return StreamInfo{}
	}
	s.privateStorage.mu.Lock()
	defer s.privateStorage.mu.Unlock()
	info := s.privateStorage.info
	info.Result = codec.CloneResult(info.Result)
	return info
}

// OutputStarted reports whether a row has been written to caller storage.
func (s *RowStream[R]) OutputStarted() bool {
	if s == nil {
		return false
	}
	s.privateStorage.mu.Lock()
	defer s.privateStorage.mu.Unlock()
	return s.privateStorage.info.OutputStarted
}
func (s *RowStream[R]) Columns() cql.Columns {
	if s == nil {
		return cql.Columns{}
	}
	s.privateStorage.mu.Lock()
	defer s.privateStorage.mu.Unlock()
	return s.privateStorage.columns
}
func (s *RowStream[R]) Close() error {
	if s == nil || s.privateStorage.session == nil { // nil or zero: nothing to close
		return nil
	}
	if !s.privateStorage.cursor.current() {
		return s.Err()
	}
	return rowStreamCloseWithError(s, nil)
}
func rowStreamCloseWithError[R any](s *RowStream[R], err error) error {
	s.privateStorage.mu.Lock()
	if s.privateStorage.closeDone == nil {
		s.privateStorage.closeDone = make(chan struct{})
	}
	done := s.privateStorage.closeDone
	if s.privateStorage.closing.Load() {
		s.privateStorage.mu.Unlock()
		<-done
		return s.Err()
	}
	s.privateStorage.closing.Store(true)
	if !s.privateStorage.terminal && s.privateStorage.err == nil && err != nil {
		s.privateStorage.err = err
	}
	s.privateStorage.terminal = true
	s.privateStorage.mu.Unlock()
	defer close(done)

	// An explicit Close of an incremental stream that no NextInto is running
	// keeps its connection when the rest of the current response is small:
	// discarding those bytes is far cheaper than closing the connection and
	// dialing a replacement. The reservation is returned before cancellation,
	// whose callback would otherwise close the connection.
	if err == nil && s.privateStorage.active.TryLock() {
		if finishAbandonedResponse(s) {
			if err := s.privateStorage.reservation.InternalClose(true); err != nil {
				s.setError(err)
			}
			s.privateStorage.reservation = nil
		}
		s.privateStorage.active.Unlock()
	}

	// Publish termination before cancellation so our own cancellation callback
	// cannot turn successful explicit Close into a context error. Every caller
	// joins the same completion, including callback and session shutdown paths.
	s.privateStorage.cancel()
	s.privateStorage.active.Lock()
	rowStreamCleanup(s, false)
	s.privateStorage.active.Unlock()
	return s.Err()
}

// abandonedResponseDrainLimit bounds the unread response bytes an explicit
// Close discards to keep an incremental stream's connection.
const abandonedResponseDrainLimit = 1 << 20

// finishAbandonedResponse reads and discards the unread rest of an
// incremental stream's current response, reporting whether the reservation
// is back at a response boundary and its connection can be reused. Active is
// held.
func finishAbandonedResponse[R any](s *RowStream[R]) bool {
	p := &s.privateStorage
	if p.pageBuffered || p.cleaned || p.reservation == nil || p.response == nil || p.err != nil {
		return false
	}
	response := p.response
	if response.InternalTerminal {
		return p.reservation.InternalComplete
	}
	body := response.InternalBody
	if body == nil || body.Remaining() > abandonedResponseDrainLimit {
		return false
	}
	err := p.reservation.InternalWithIO(response.InternalCtx, func() error {
		if err := body.Skip(); err != nil {
			return err
		}
		if err := body.RequireEnd(); err != nil {
			return err
		}
		response.InternalTerminal = true
		return p.reservation.InternalFinishResponse()
	})
	return err == nil
}

// active is held; no driver mutex is held while calling application code.
func rowStreamCleanup[R any](s *RowStream[R], reusable bool) {
	if s.privateStorage.cleaned {
		return
	}
	s.privateStorage.cleaned = true
	if s.privateStorage.bufferedPage != nil {
		s.privateStorage.bufferedPage.Owner.Release()
		s.privateStorage.bufferedPage = nil
		s.privateStorage.bufferedBody = nil
		s.privateStorage.bufferedReader = nil
	}
	if s.privateStorage.stop != nil {
		s.privateStorage.stop()
	}
	if s.privateStorage.reservation != nil {
		if err := s.privateStorage.reservation.InternalClose(reusable); err != nil {
			s.setError(err)
		}
		s.privateStorage.reservation = nil
	}
	if s.privateStorage.pageCancel != nil {
		s.privateStorage.pageCancel()
		s.privateStorage.pageCancel = nil
	}
	if s.privateStorage.response != nil {
		s.privateStorage.response.InternalReleaseMetadata()
		s.privateStorage.response = nil
	}
	if s.privateStorage.attemptMetadata != nil {
		s.privateStorage.attemptMetadata.InternalReleaseMetadata()
		s.privateStorage.attemptMetadata = nil
	}
	s.privateStorage.history.InternalClear()
	s.privateStorage.cancel()
	s.privateStorage.request.InternalLogical.InternalFinish(s.Info().Result, s.Err())
	s.privateStorage.request.InternalLogical.releaseInput()
}
func (s *RowStream[R]) NextInto(dst *R) bool {
	if s == nil || s.privateStorage.session == nil { // nil or zero: no rows
		return false
	}
	if !s.privateStorage.cursor.current() {
		return false
	}
	s.privateStorage.mu.Lock()
	terminalBefore := s.privateStorage.terminal
	s.privateStorage.mu.Unlock()
	if terminalBefore {
		return false
	}
	if !s.privateStorage.advancing.CompareAndSwap(false, true) {
		s.privateStorage.mu.Lock()
		active := !s.privateStorage.terminal
		if active && s.privateStorage.err == nil {
			s.privateStorage.err = cqltype.TypeValidation("stream advance", "concurrent NextInto")
		}
		s.privateStorage.mu.Unlock()
		if active {
			s.privateStorage.cancel()
		}
		return false
	}
	defer s.privateStorage.advancing.Store(false)
	s.privateStorage.active.Lock()
	defer s.privateStorage.active.Unlock()
	s.privateStorage.mu.Lock()
	terminal := s.privateStorage.terminal
	s.privateStorage.mu.Unlock()
	if terminal || s.privateStorage.closing.Load() {
		return false
	}
	if err := transport.ContextError(s.privateStorage.ctx); err != nil {
		rowStreamFail(s, err)
		rowStreamCleanup(s, false)
		return false
	}
	if dst == nil {
		rowStreamFail(s, cqltype.TypeValidation("stream destination", "nil destination"))
		rowStreamCleanup(s, false)
		return false
	}
	if s.privateStorage.pageBuffered {
		return s.nextBuffered(dst)
	}
	for {
		if s.privateStorage.response.InternalIndex < s.privateStorage.response.InternalRowCount {
			s.privateStorage.mu.Lock()
			s.privateStorage.info.OutputStarted = true
			s.privateStorage.mu.Unlock()
			ok, err := transport.InternalDecodeStreamRow(s.privateStorage.response, s.privateStorage.plan, dst)
			if err != nil {
				rowStreamFail(s, err)
				rowStreamCleanup(s, false)
				return false
			}
			if ok {
				s.privateStorage.mu.Lock()
				s.privateStorage.info.DeliveredRows++
				s.privateStorage.mu.Unlock()
				return true
			}
		} else if !s.privateStorage.response.InternalTerminal {
			// Finish an empty response without touching a destination or Reset.
			err := s.privateStorage.reservation.InternalWithIO(s.privateStorage.response.InternalCtx, func() error {
				if err := s.privateStorage.response.InternalBody.RequireEnd(); err != nil {
					return err
				}
				s.privateStorage.response.InternalTerminal = true
				return s.privateStorage.reservation.InternalFinishResponse()
			})
			if err != nil {
				rowStreamFail(s, err)
				rowStreamCleanup(s, false)
				return false
			}
		}
		next := cqltype.CompletePageState()
		if s.privateStorage.response.InternalMetadata.PagingState != nil {
			next = cqltype.PageStateOwned(append([]byte{}, s.privateStorage.response.InternalMetadata.PagingState...))
		}
		if !next.More() {
			s.privateStorage.mu.Lock()
			s.privateStorage.terminal = true
			s.privateStorage.mu.Unlock()
			rowStreamCleanup(s, true)
			return false
		}
		if err := s.privateStorage.history.InternalAdd(next); err != nil {
			rowStreamFail(s, err)
			rowStreamCleanup(s, false)
			return false
		}
		s.state = next
		if s.privateStorage.pageCancel != nil {
			s.privateStorage.pageCancel()
			s.privateStorage.pageCancel = nil
		}
		if err := s.loadPage(); err != nil {
			rowStreamFail(s, err)
			rowStreamCleanup(s, false)
			return false
		}
	}
}

// streamRoutes is the query plan of a stream's page, if it has one, with the
// next usable route looked up ahead of acquire when held is set.
type streamRoutes struct {
	plan  implRouting.QueryPlan
	pool  *implPool.InternalHostConnPool // route's pool, when held
	route implRouting.Route
	held  bool
}

// usablePool returns the pool of host for a stream: routed when it is set,
// the session's pool of host otherwise, or nil when there is none or its host
// is down or filtered out.
func (s *RowStream[R]) usablePool(host cql.UUID, routed *implPool.InternalHostConnPool) *implPool.InternalHostConnPool {
	pool := routed
	if pool == nil {
		implCluster.SessionData(s.privateStorage.session).InternalPool.InternalMu.RLock()
		pool = implCluster.SessionData(s.privateStorage.session).InternalPool.InternalHostConnPools[host]
		implCluster.SessionData(s.privateStorage.session).InternalPool.InternalMu.RUnlock()
	}
	if pool == nil || pool.InternalHost == nil || !pool.InternalHost.IsUp() || (&implCluster.SessionData(s.privateStorage.session).InternalCfg).FilterHost(pool.InternalHost) {
		return nil
	}
	return pool
}

// nextRoute holds the next route of routes.plan whose host has a usable
// pool, skipping the others, and reports whether there is one.
func (s *RowStream[R]) nextRoute(routes *streamRoutes) bool {
	for !routes.held {
		r, ok := routes.plan.Next()
		if !ok {
			return false
		}
		if pool := s.usablePool(r.Target().HostID, r.InternalHost().Pool()); pool != nil {
			routes.route, routes.pool, routes.held = r, pool, true
		}
	}
	return true
}

func (s *RowStream[R]) acquire(routes *streamRoutes) error {
	request := s.privateStorage.request
	var target metadata.Target
	var routed *implPool.InternalHostConnPool // the pool of the plan's route
	if s.privateStorage.retryTarget != nil {
		target = *s.privateStorage.retryTarget
		s.privateStorage.retryTarget = nil
	} else if request.connection != nil {
		target = metadata.Target{HostID: implEndpoint.InternalHostInfoHostUUID(request.connection.InternalHost)}
	} else if routes.plan != nil {
		if !s.nextRoute(routes) {
			return cqlerr.ErrNoConnections
		}
		target = routes.route.Target()
		// A stream's route may fall back to another shard of its host.
		target.AnyShardFallback = target.ShardID.Set
		routed = routes.pool
		routes.held, routes.pool = false, nil
	} else if request.routing.Target.Set {
		target = request.routing.Target.Value
	} else {
		hosts := implCluster.SessionData(s.privateStorage.session).InternalHostSource.InternalGetHostsList()
		for _, host := range hosts {
			if host != nil && host.IsUp() && !(&implCluster.SessionData(s.privateStorage.session).InternalCfg).FilterHost(host) {
				target.HostID = implEndpoint.InternalHostInfoHostUUID(host)
				break
			}
		}
		if target.HostID.IsZero() {
			return cqlerr.ErrNoConnections
		}
	}
	pool := s.usablePool(target.HostID, routed)
	if pool == nil {
		return cqlerr.ErrNoConnections
	}
	for {
		var reservation *transport.InternalExclusiveConn
		var err error
		if request.connection != nil {
			reservation, err = request.connection.InternalReserveExclusiveWithLimits(s.privateStorage.ctx, s.privateStorage.limits)
		} else {
			reservation, err = pool.InternalReserveStreamWithLimits(s.privateStorage.ctx, target, request.routing, s.privateStorage.limits)
		}
		if err != nil {
			return err
		}
		s.privateStorage.reservation = reservation
		s.privateStorage.shardMiss = target.ShardID.Set && implCluster.ShardMissed(reservation.InternalConn, int32(min(target.ShardID.Value, math.MaxInt32)))
		state := request.InternalPrepared()
		if state == nil {
			return nil
		}
		prepared := state.host(implEndpoint.InternalHostInfoHostUUID(reservation.InternalConn.InternalHost))
		if prepared != nil && prepared.InternalEpoch.InternalCurrent() {
			s.privateStorage.prepared = prepared
			// Conditional PREPARE responses may omit result columns. The actual
			// response supplies and validates their shape before decoding output.
			knownColumns := prepared.InternalColumns.Len() != 0 || request.routedKind() == cql.OrdinaryStatement
			if knownColumns && (s.privateStorage.plan == nil || !s.privateStorage.columns.Equal(prepared.InternalColumns)) {
				plan, err := s.privateStorage.decoder.Compile(prepared.InternalColumns)
				if err != nil {
					return err
				}
				if plan == nil {
					return cqltype.TypeValidation("stream plan", "decoder returned nil plan")
				}
				s.privateStorage.plan = plan
				s.rememberPlan(prepared.InternalColumns, plan)
				s.privateStorage.mu.Lock()
				s.privateStorage.columns = prepared.InternalColumns
				s.privateStorage.mu.Unlock()
			}
			return nil
		}
		// Preparation uses shared I/O before any execution submission. Return the
		// idle reservation before entering that path; no decoder/output has run.
		conn := reservation.InternalConn
		if err = reservation.InternalClose(true); err != nil {
			return err
		}
		s.privateStorage.reservation = nil
		s.privateStorage.prepared, err = request.source().onConn(s.privateStorage.ctx, InternalRuntimeFor(s.privateStorage.session), conn, request.InternalValues, false, nil, request.InternalLogical.prepareCaller())
		if err != nil {
			return err
		}
	}
}
func (s *RowStream[R]) wireRequest(consistency cql.Consistency, attempt int, resent *model.AttemptRequest) (*model.AttemptRequest, error) {
	r := s.privateStorage.request
	conn := s.privateStorage.reservation.InternalConn
	rt := InternalRuntimeFor(s.privateStorage.session)
	w := new(model.AttemptRequest)
	if err := rt.newAttempt(w, conn, r, s.state, consistency); err != nil {
		return nil, err
	}
	if resent != nil {
		// An UNPREPARED repair sends the same attempt again: it keeps the
		// time its Now option gave.
		w.HasNowInSeconds, w.NowInSeconds = resent.HasNowInSeconds, resent.NowInSeconds
	} else if err := r.setAttemptNow(w, attempt, false); err != nil {
		return nil, err
	}
	setPrepared(w, s.privateStorage.prepared, conn)
	w.Params = paramsTemplate(r.options, w, conn.InternalVersion)
	return w, nil
}

// loadPage loads s's next page.
func (s *RowStream[R]) loadPage() error {
	if s.privateStorage.pageBuffered {
		return s.loadBufferedPage()
	}
	var log attemptLog
	request := s.privateStorage.request
	page, started := request.InternalLogical.nextPage()
	request.page = page
	err := rowStreamLoadPage(s, &log)
	if err != nil {
		request.InternalLogical.failPage(started)
	}
	if err == nil || log.empty() {
		return err
	}
	failure := log.error(err, cql.Result{RequestID: request.InternalLogical.requestID()})
	InternalRuntimeFor(s.privateStorage.session).describeStatement(failure, s.privateStorage.request)
	return failure
}

// exchange sends wireRequest on the stream's reservation to conn and returns
// the response, the prepared metadata observed before sending it, and the
// request it sent. A statement the node no longer knows is prepared again on
// conn and sent once more on a new reservation to its shard, within the same
// attempt, as the general path repairs it on its connection: no attempt,
// retry or policy decision is counted for the repair. repairFailed reports
// that the repair itself failed with err, which leaves the stream without a
// reservation.
func (s *RowStream[R]) exchange(ctx context.Context, wireRequest *model.AttemptRequest, conn *transport.Conn, routes *streamRoutes, consistency cql.Consistency) (response *transport.InternalStreamResponse, observed uint64, sent *model.AttemptRequest, repairFailed bool, err error) {
	request := s.privateStorage.request
	for repaired := false; ; repaired = true {
		wireRequest.Lease = request.InternalOwner.InternalWriterLease(request.InternalValues.Framed)
		observed = request.source().observe()
		response, err = s.privateStorage.reservation.InternalExchange(ctx, wireRequest)
		wireRequest.Lease.Release()
		unprepared, ok := errors.AsType[*cqlerr.UnpreparedError](err)
		if repaired || !ok || s.Info().OutputStarted || !request.source().rejected(unprepared.StatementID, wireRequest.PreparedID) {
			return response, observed, wireRequest, false, err
		}
		if response != nil {
			response.InternalReleaseMetadata()
		}
		if err := s.privateStorage.reservation.InternalClose(true); err != nil {
			s.privateStorage.reservation = nil
			return nil, observed, wireRequest, true, err
		}
		s.privateStorage.reservation = nil
		s.privateStorage.retryTarget = &metadata.Target{HostID: conn.InternalHostID(), ShardID: cql.Option[uint32]{Set: implEndpoint.ScyllaHostFeaturesData(&conn.InternalScyllaSupported.ScyllaHostFeatures).InternalNrShards > 0, Value: uint32(implEndpoint.ScyllaConnectionFeaturesData(&conn.InternalScyllaSupported).InternalShard)}}
		if s.privateStorage.prepared, err = request.source().onConn(ctx, InternalRuntimeFor(s.privateStorage.session), conn, request.InternalValues, true, s.privateStorage.prepared, request.InternalLogical.prepareCaller()); err != nil {
			return nil, observed, wireRequest, true, err
		}
		if err := s.acquire(routes); err != nil {
			return nil, observed, wireRequest, true, err
		}
		if wireRequest, err = s.wireRequest(consistency, 0, wireRequest); err != nil {
			return nil, observed, wireRequest, true, err
		}
	}
}

// rowStreamLoadPage loads the page loadPage numbered, recording its failed
// attempts in log.
func rowStreamLoadPage[R any](s *RowStream[R], log *attemptLog) error {
	request := s.privateStorage.request
	snapshot := s.privateStorage.session.Metadata()
	request.tabletFeedback = s.privateStorage.session.CaptureTabletFeedback(request.routing, snapshot)
	tablet := lookupRequestTablet(snapshot, request)
	request.tabletVersionBlock = tablet.VersionBlock(request.routing)
	var routes streamRoutes
	if policy := request.options.InternalProfile.Routing; policy != nil {
		var err error
		if routes.plan, err = routePlan(policy, request.routing, snapshot, new(implRouting.InternalLazyRoutingPlan), &tablet); err != nil {
			return err
		}
	}
	pagectx := s.privateStorage.ctx
	if timeout := request.options.InternalProfile.PageTimeout; timeout > 0 {
		pagectx, s.privateStorage.pageCancel = context.WithTimeoutCause(s.privateStorage.ctx, timeout, cqlerr.ErrRequestTimeout)
	}
	consistency := request.options.InternalProfile.Consistency
	pageStarted := time.Now() // read by the retry policy as retry.Attempt.Elapsed
	for attempt := 1; ; attempt++ {
		if err := transport.ContextError(pagectx); err != nil {
			return err
		}
		if s.privateStorage.reservation == nil {
			if err := s.acquire(&routes); err != nil {
				return err
			}
		}
		if s.privateStorage.prepared != nil && !s.privateStorage.prepared.InternalEpoch.InternalCurrent() {
			// Reconcile before submitting a continuation page. This prepares
			// and validates the same canonical input, then sends the next page
			// state; it never replays a page that has exposed caller output.
			if s.Info().OutputStarted && !s.state.More() {
				return InternalRuntimeFor(s.privateStorage.session).schemaChanged(request.statement, cqlerr.SchemaChangedDependency, request.InternalValues.Columns, request.InternalPrepared().InternalParameters)
			}
			conn := s.privateStorage.reservation.InternalConn
			if err := s.privateStorage.reservation.InternalClose(true); err != nil {
				return err
			}
			s.privateStorage.reservation = nil
			prepared, err := request.source().onConn(pagectx, InternalRuntimeFor(s.privateStorage.session), conn, request.InternalValues, false, nil, request.InternalLogical.prepareCaller())
			if err != nil {
				return err
			}
			s.privateStorage.prepared = prepared
			s.privateStorage.retryTarget = &metadata.Target{HostID: conn.InternalHostID(), ShardID: cql.Option[uint32]{Set: implEndpoint.ScyllaHostFeaturesData(&conn.InternalScyllaSupported.ScyllaHostFeatures).InternalNrShards > 0, Value: uint32(implEndpoint.ScyllaConnectionFeaturesData(&conn.InternalScyllaSupported).InternalShard)}}
			if err := s.acquire(&routes); err != nil {
				return err
			}
		}
		wireRequest, err := s.wireRequest(consistency, attempt, nil)
		if err != nil {
			return err
		}
		conn := s.privateStorage.reservation.InternalConn
		hostID := conn.InternalHostID()
		started := time.Now()
		start := routing.AttemptStart{RequestID: request.InternalLogical.id, SessionID: request.InternalLogical.sessionID(), Page: int(request.page), Attempt: attempt, Node: connNode(conn), ShardID: connShard(conn), Consistency: consistency, Started: started, Routing: request.routing, ShardMiss: s.privateStorage.shardMiss, Replica: request.onReplica(conn)}
		var end context.Context
		if request.InternalLogical.observesAttempts() {
			end = request.InternalLogical.startAttempt(start)
		}
		response, observed, wireRequest, repairFailed, err := s.exchange(pagectx, wireRequest, conn, &routes, consistency)
		err = partialBatchError(err, request)
		var traces []cql.CQLTraceRef
		if response != nil {
			traces = response.InternalInfo.CQLTraces()
		}
		finished := time.Now()
		event := routing.AttemptEvent{AttemptStart: start, Finished: finished, Latency: finished.Sub(started), Err: err}
		attemptEnded(&event)
		if len(traces) > 0 {
			event.CQLTraceID = cql.Option[cql.UUID]{Value: traces[len(traces)-1].ID, Set: true}
		}
		rt := InternalRuntimeFor(s.privateStorage.session)
		rt.countAttempt(request, conn, start.ShardMiss)
		rt.countAttemptEnd(request, conn, err)
		request.InternalLogical.endAttempt(end, &event)
		if policy := request.options.InternalProfile.Routing; policy != nil {
			s.privateStorage.session.ObserveSafely(request.InternalLogical.logContext(), implCluster.HookLearn, event.RequestID, func() { policy.Learn(event) })
		}
		s.privateStorage.mu.Lock()
		s.privateStorage.info.Result.RequestID = request.InternalLogical.requestID()
		s.privateStorage.info.Result.Attempts++
		s.privateStorage.info.Result.AttemptLatency += event.Latency
		s.privateStorage.info.Result.Node = event.Node
		s.privateStorage.info.Result.AchievedConsistency = cql.Some(consistency)

		// Warnings and custom payload describe the latest attempt, including
		// terminal server errors after output; the metadata parser already owns
		// their bytes. CQL trace IDs accumulate across attempts and pages, since
		// each names a trace session the caller may want to read.
		var warnings []string
		var payload []cql.PayloadEntry
		if response != nil {
			warnings, payload = response.InternalInfo.Warnings(), response.InternalInfo.CustomPayload()
		}
		// CQLTraces returns a copy, which the new refs extend.
		tracedOK := err == nil && len(traces) > 0
		all := s.privateStorage.info.Result.CQLTraces()
		for _, trace := range traces {
			trace.HostID, trace.Page, trace.Attempt, trace.Failed = hostID, int(request.page), attempt, err != nil
			all = append(all, trace)
		}
		codec.SetDiagnostics(&s.privateStorage.info.Result, warnings, all, payload)
		s.privateStorage.mu.Unlock()
		// Latest failed-attempt extensions remain budgeted until replacement or
		// terminal cleanup, including while another attempt allocates metadata.
		if s.privateStorage.attemptMetadata != nil {
			s.privateStorage.attemptMetadata.InternalReleaseMetadata()
			s.privateStorage.attemptMetadata = nil
		}
		if err == nil {
			page := &resultMetadataObservation{kind: response.InternalKind, columns: response.InternalColumns, columnCount: response.InternalColumnCount, noMetadata: response.InternalMetadata.NoMetadata, metadataChanged: response.InternalMetadata.MetadataChanged, metadataID: response.InternalMetadata.MetadataID}
			err = selectPreparedMetadata(request.InternalPrepared(), conn.InternalHostID(), s.privateStorage.prepared, wireRequest.ResultMetadataID, conn.InternalTracksResultMetadataID(), page, observed)
			if err == nil {
				if s.privateStorage.plan == nil || !s.privateStorage.columns.Equal(page.columns) {
					s.privateStorage.plan, err = s.privateStorage.decoder.Compile(page.columns)
					if err == nil && s.privateStorage.plan == nil {
						err = cqltype.TypeValidation("stream plan", "decoder returned nil plan")
					}
					if err == nil {
						s.rememberPlan(page.columns, s.privateStorage.plan)
					}
				}
				if err == nil {
					if s.privateStorage.response == nil {
						err = response.InternalInstallColumns(page.columns)
					} else {
						err = response.InternalInstallColumnsReusing(page.columns, s.privateStorage.response)
					}
				}
			}
			if err == nil {
				prior := s.privateStorage.response
				s.privateStorage.response = response
				s.privateStorage.mu.Lock()
				s.privateStorage.columns = page.columns
				s.privateStorage.info.Pages++
				s.privateStorage.info.Result.FetchedRows += int64(response.InternalRowCount)
				s.privateStorage.mu.Unlock()
				rt.recordPage(request, time.Since(pageStarted))
				if prior != nil {
					prior.InternalReleaseMetadata()
				}
				return nil
			}
		}
		if response != nil {
			s.privateStorage.attemptMetadata = response
		}
		if tracedOK {
			// The response failed validation after its refs were recorded as
			// served: mark them failed, as the attempt now is.
			s.privateStorage.mu.Lock()
			result := &s.privateStorage.info.Result
			refs := result.CQLTraces()
			for i := len(refs) - len(traces); i < len(refs); i++ {
				refs[i].Failed = true
			}
			codec.SetDiagnostics(result, result.Warnings(), refs, result.CustomPayload())
			s.privateStorage.mu.Unlock()
		}
		log.fail(err, request, conn, start.ShardMiss, attempt, consistency, event.CQLTraceID, false, event.Latency)
		// OutputStarted is set before Reset, so no decoder/partial row ever
		// replays. A failed UNPREPARED repair left no reservation to retry
		// on, and asks no policy, as the general path's does not.
		if s.Info().OutputStarted || repairFailed {
			return err
		}
		// The next route is looked up, and held for acquire, before the
		// policy decides, so that it reads whether one is left.
		last := consultsRetryPolicy(request) && routes.plan != nil && !s.nextRoute(&routes)
		choice := decideRetry(pagectx, request, conn, start.ShardMiss, err, attempt, consistency, started, pageStarted, false, 0, attempt, last)
		if choice.applied.Action == retry.Next && request.connection == nil && routes.plan != nil && checkDecision(choice.applied, err) == nil && !s.nextRoute(&routes) {
			// The plan has no route left: stop with the attempt's own
			// error, and report Stop to the Retry hook.
			choice.exhausted()
		}
		choice.report()
		decision := choice.applied
		if decision.Action == retry.Stop {
			return err
		}
		if invalid := checkDecision(decision, err); invalid != nil {
			return invalid
		}
		if decision.Consistency.Set {
			consistency = decision.Consistency.Value
		}
		if decision.Action == retry.Same && s.privateStorage.reservation.InternalClosing.Load() {
			s.privateStorage.retryTarget = &metadata.Target{HostID: conn.InternalHostID(), ShardID: cql.Option[uint32]{Set: implEndpoint.ScyllaHostFeaturesData(&conn.InternalScyllaSupported.ScyllaHostFeatures).InternalNrShards > 0, Value: uint32(implEndpoint.ScyllaConnectionFeaturesData(&conn.InternalScyllaSupported).InternalShard)}}
		}
		if decision.Action == retry.Next || s.privateStorage.reservation.InternalClosing.Load() {
			s.privateStorage.reservation.InternalClose(false)
			s.privateStorage.reservation = nil
			s.privateStorage.prepared = nil
		}
		if decision.Delay > 0 {
			timer := time.NewTimer(decision.Delay)
			select {
			case <-pagectx.Done():
				timer.Stop()
				return transport.ContextError(pagectx)
			case <-timer.C:
			}
		}
		rt.countRetry(request)
		s.privateStorage.mu.Lock()
		s.privateStorage.info.Result.Retries++
		s.privateStorage.mu.Unlock()
	}
}

type rowStreamStorage[R any] struct {
	ctx             context.Context
	decoder         cql.StreamRowDecoder[R]
	plan            cql.CompiledStreamRow[R]
	err             error
	bufferedPage    *transport.InternalResponsePage
	bufferedBody    *wire.Stream
	bufferedReader  *cql.StreamRowReader
	bufferedPlans   *streamPlanCache[R]
	attemptMetadata *transport.InternalStreamResponse
	closeDone       chan struct{}
	retryTarget     *metadata.Target
	cancel          context.CancelFunc
	stop            func() bool
	session         *implCluster.Core
	request         *InternalExecutionRequest
	response        *transport.InternalStreamResponse
	reservation     *transport.InternalExclusiveConn
	prepared        *InternalHostPrepared
	pageCancel      context.CancelFunc
	cursor          queryCursor
	columns         cql.Columns
	history         paging.InternalPagingHistory
	info            StreamInfo
	limits          transport.StreamLimits
	active          sync.Mutex
	mu              sync.Mutex
	bufferedIndex   int32
	advancing       atomic.Bool
	closing         atomic.Bool
	pageBuffered    bool
	terminal        bool
	cleaned         bool
	// shardMiss reports that the reservation is to another shard than the
	// one its route named, as routing.AttemptStart.ShardMiss reports it.
	shardMiss bool
}
