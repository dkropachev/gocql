// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"
	"weak"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/internal/binding"
	implCluster "github.com/scylladb/gocql/v2/internal/cluster"
	"github.com/scylladb/gocql/v2/internal/codec"
	cqltype "github.com/scylladb/gocql/v2/internal/cqltype"
	implMetadata "github.com/scylladb/gocql/v2/internal/metadata"
	model "github.com/scylladb/gocql/v2/internal/model"
	"github.com/scylladb/gocql/v2/internal/paging"
	"github.com/scylladb/gocql/v2/internal/pool"
	routing "github.com/scylladb/gocql/v2/internal/routing"
	"github.com/scylladb/gocql/v2/internal/schemafence"
	"github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/internal/transport"
	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/metrics"
	"github.com/scylladb/gocql/v2/observe"
	"github.com/scylladb/gocql/v2/retry"
	routing2 "github.com/scylladb/gocql/v2/routing"
)

type prepareCacheKey struct {
	InternalCql, InternalKeyspace string
}
type prepareFlight struct {
	done  chan struct{}
	state *InternalPreparedState
	err   error
	// joined counts the callers that joined the flight; tests read it.
	joined atomic.Int32
}
type InternalSessionRuntime struct {
	*implCluster.Core
	// registry holds the in-flight executions no reusable query owns. It is
	// allocated once, so the runtime keeps the field layout it had with the
	// executions map in this slot.
	registry         *executionRegistry
	queries          map[weak.Pointer[queryState]]*queryEntry
	schema           *schemafence.InternalPreparedSchemaTracker
	preparing        map[prepareCacheKey]*prepareFlight
	InternalProfile  *settings.Profile
	InternalPrepared map[prepareCacheKey]*InternalPreparedState
	pools            map[*queryPoolEntry]struct{}
	// pooledWake, guarded by InternalMu, is the channel Close waits on for
	// pooledBusy to reach zero.
	pooledWake chan struct{}
	// collected queues Debug reports of queries collected without Close,
	// written outside the cleanup that queued them.
	collected []collectedQuery
	// batchPool keeps the queries that run the session's batches, created
	// by the first batch.
	batchPool *queryPool[cql.EmptyParams, cql.EmptyRow]
	// observerHooks points at config.Hooks, nil when it has no hook;
	// setConfig sets it.
	observerHooks *observe.Hooks
	batchErr      error
	// closing is closed when Close starts stopping executions.
	closing              chan struct{}
	InternalPrepareOrder []prepareCacheKey
	defaultOptions       InternalResolvedOptions // the zero CompiledOptions resolved for this session
	config               settings.Config
	prepareWorkers       sync.WaitGroup
	batchOnce            sync.Once
	closingOnce          sync.Once
	prepareWorkersMu     sync.Mutex
	InternalMu           sync.Mutex
	prepareWorkersClosed bool
	// collectedFinal is set once Session.Close wrote the last queued
	// reports; later collections queue none.
	collectedFinal bool

	// The fields below are written on the request path. Each group has its
	// own cache line, so that the writes do not evict the read-mostly fields
	// above (config, defaultOptions) from other cores' caches, nor one
	// another's lines.
	_         cacheLinePad
	requestID atomic.Uint64
	// timestamps is written with requestID, by the same admission.
	timestamps startTimestamps
	_          cacheLinePad
	// attempts..inflight feed Metrics only.
	// requests counts the registered executions. It is written next to
	// inflight, after registerExecution accepted the execution, so it never
	// counts an admission that is then refused and never decreases.
	requests, pages, attempts, errors, retries, speculations atomic.Uint64
	inflight                                                 atomic.Int64
	// prepares counts the PREPAREs sent, reprepares those of them for a
	// statement already prepared, and prepareErrors those that failed.
	prepares, reprepares, prepareErrors atomic.Uint64
	// errorKinds counts the failed executions by cqlerr.KindOf.
	errorKinds pool.ErrorCounts
	// pooledBusy counts busy queries of prepared statements' one-shot pools.
	// Close waits for it to reach zero on pooledWake.
	pooledBusy atomic.Int64
	_          cacheLinePad
}

// startTimestamps is the session's default client timestamp source. It takes
// each timestamp from the start time admission already read, instead of
// reading the clock again.
type startTimestamps struct{ last atomic.Int64 }

// next returns started in microseconds, raised above every timestamp returned
// before, so the timestamps are strictly increasing and never earlier than
// their start. Uncontended, it takes one CAS. Once another request has raised
// the last timestamp to started or beyond, one increment past it is used; the
// CAS is retried only while the last timestamp stays below started.
func (t *startTimestamps) next(started time.Time) int64 {
	now := started.UnixMicro()
	for {
		prev := t.last.Load()
		if now <= prev {
			return t.last.Add(1)
		}
		if t.last.CompareAndSwap(prev, now) {
			return now
		}
	}
}

// cacheLineSize is the coherence unit hot counters are padded to.
const cacheLineSize = 64

// cacheLinePad keeps the fields on either side of it off one cache line,
// whatever the alignment of the struct that holds it.
type cacheLinePad struct{ _ [cacheLineSize]byte }

func InternalRuntimeFor(s *implCluster.Core) *InternalSessionRuntime {
	// The runtime is created once per session and never replaced, so every
	// call after initialization takes this lock-free path.
	if rt, ok := implCluster.SessionData(s).InternalTypedReady.Load().(*InternalSessionRuntime); ok {
		return rt
	}
	implCluster.SessionData(s).InternalTypedMu.Lock()
	defer implCluster.SessionData(s).InternalTypedMu.Unlock()
	if implCluster.SessionData(s).InternalTypedState == nil {
		rt := &InternalSessionRuntime{Core: s, InternalPrepared: make(map[prepareCacheKey]*InternalPreparedState), closing: make(chan struct{}), registry: new(executionRegistry)}
		rt.InternalSetProfile(nil)
		implCluster.SessionData(s).InternalTypedState = rt
	}
	rt := implCluster.SessionData(s).InternalTypedState.(*InternalSessionRuntime)
	if rt.Core == nil {
		rt.Core = s
	}
	if rt.schema == nil {
		rt.schema = s.SchemaTracker()
	}
	implCluster.SessionData(s).InternalTypedReady.Store(rt)
	return rt
}

// sessionDone is closed once Close starts stopping executions. Waits that
// involve no connection, such as retry delays, select on it: closing the
// connections ends the others, so Close need not cancel each execution.
func (rt *InternalSessionRuntime) sessionDone() <-chan struct{} { return rt.closing }

func (rt *InternalSessionRuntime) metricsSnapshot() metrics.Snapshot {
	m := metrics.Snapshot{Requests: rt.requests.Load(), Pages: rt.pages.Load(), Attempts: rt.attempts.Load(), Errors: rt.errors.Load(), Retries: rt.retries.Load(), Speculations: rt.speculations.Load(), InFlight: int(rt.inflight.Load()), Prepares: rt.prepares.Load(), Reprepares: rt.reprepares.Load(), PrepareErrors: rt.prepareErrors.Load()}
	return rt.errorKinds.FillSnapshot(m)
}

// attemptEnded fills the outcome fields of an attempt event from its error,
// which partialBatchError has marked.
func attemptEnded(event *routing2.AttemptEvent) {
	if event.Err == nil {
		event.ExecutionStatus = cqlerr.Executed
		return
	}
	event.ExecutionStatus = cqlerr.ExecutionStatusOf(event.Err)
	event.Kind = cqlerr.KindOf(event.Err)
}

// prepareTyped prepares statement for Session.Prepare, bounded by ctx and, as
// a one-page execution is, by the session's default profile ExecutionTimeout and
// PageTimeout, whichever expires first. Concurrent calls for the same
// statement share one PREPARE. A caller that joined another's PREPARE does not
// inherit that caller's cancellation or deadline: when the shared PREPARE ends
// on its starter's context while the joiner's own context is live, the joiner
// starts again.
func (s *InternalSessionRuntime) prepareTyped(ctx context.Context, statement, keyspace string, options PrepareOptions) (*InternalPreparedState, error) {
	if timeout := prepareTimeout(s.defaultOptions.InternalProfile); timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = InternalExecutionContext(ctx, timeout)
		defer cancel()
	}
	for {
		state, joined, err := s.prepareTypedOnce(ctx, statement, keyspace, options)
		if !joined || err == nil || ctx.Err() != nil || !isContextError(err) {
			return state, err
		}
	}
}

// prepareTimeout is the time limit of a preparation under profile, that of a
// one-page execution.
func prepareTimeout(profile settings.Profile) time.Duration {
	return profile.OnePageTimeout()
}

// isContextError reports whether err ended on a context's cancellation or
// deadline.
func isContextError(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// prepareTypedOnce is one try of prepareTyped. joined reports that the result
// came from a PREPARE another caller started.
func (s *InternalSessionRuntime) prepareTypedOnce(ctx context.Context, statement, keyspace string, options PrepareOptions) (state *InternalPreparedState, joined bool, err error) {
	rt := s
	generation := s.Core.TypedGeneration()
	tracker := rt.InternalSchemaTracker()
	started := tracker.InternalStart()
	key := prepareCacheKey{InternalCql: statement, InternalKeyspace: keyspace}
	rt.InternalMu.Lock()
	cached := rt.InternalPrepared[key]
	if cached != nil && cached.cacheCurrent() {
		rt.touchPrepare(key)
		rt.InternalMu.Unlock()
		return cached, false, nil
	}
	if cached != nil {
		delete(rt.InternalPrepared, key)
		rt.forgetPrepareOrder(key)
	}
	if flight := rt.preparing[key]; flight != nil {
		flight.joined.Add(1)
		rt.InternalMu.Unlock()
		select {
		case <-ctx.Done():
			return nil, true, transport.ContextError(ctx)
		case <-flight.done:
			return flight.state, true, flight.err
		}
	}
	flight := &prepareFlight{done: make(chan struct{})}
	if rt.preparing == nil {
		rt.preparing = make(map[prepareCacheKey]*prepareFlight)
	}
	rt.preparing[key] = flight
	rt.InternalMu.Unlock()
	defer func() {
		rt.InternalMu.Lock()
		flight.state = state
		flight.err = err
		delete(rt.preparing, key)
		close(flight.done)
		rt.InternalMu.Unlock()
	}()
	conn := options.privateStorage.InternalConnection
	if conn == nil {
		conn, err = s.Core.SelectTypedConn(ctx, routing2.Info{Target: cql.Option[metadata.Target]{Value: metadata.Target{HostID: options.HostID.Value}, Set: options.HostID.Set}, StatementKind: cql.OrdinaryStatement}, nil)
	}
	if err != nil {
		return nil, false, err
	}
	wireKeyspace := keyspace
	if !conn.InternalWire().QueryKeyspace {
		if keyspace != implCluster.SessionData(s.Core).InternalCfg.Keyspace && !qualifiedForKeyspace(statement, keyspace) {
			return nil, false, cqltype.TypeValidation("prepare keyspace", "protocol v4 requires the session keyspace")
		}
		wireKeyspace = ""
	}
	endPrepare := s.startPrepare(ctx, s.observerHooks, conn, statement, keyspace, false, 0)
	page, err := conn.InternalExecuteTyped(ctx, &model.AttemptRequest{Statement: statement, Keyspace: wireKeyspace, Prepare: true})
	endPrepare(err)
	if page != nil {
		defer page.Owner.Release()
	}
	if err != nil {
		return nil, false, err
	}
	if page == nil {
		return nil, false, &cql.ProtocolError{Stage: "prepare", Err: fmt.Errorf("missing response")}
	}
	info, err := s.hostPreparedInfo(conn, page, &InternalPreparedState{InternalStatement: statement, InternalKeyspace: keyspace})
	if err != nil {
		return nil, false, err
	}
	dependencies := tracker.InternalDependencies(info.Keyspace, page.BindColumns(), page.Columns)
	epoch := dependencies.InternalSince(started)
	result := &model.ResultSchemaIdentity{InternalColumns: page.Columns, InternalEpoch: epoch, InternalTracker: dependencies.InternalTracker}
	state = &InternalPreparedState{InternalSession: s.Core, InternalProtocol: conn.InternalVersion, InternalStatement: statement, InternalKeyspace: keyspace, InternalParameters: page.BindColumns(), hasCounter: hasCounterColumn(page.BindColumns()), InternalColumns: page.Columns, InternalInfo: info, InternalDependencies: dependencies, InternalInitialEpoch: epoch, partitioner: s.Core.PreparedPartitionerName(info.Keyspace, info.Table)}
	state.view.Store(&preparedView{hosts: map[cql.UUID]*InternalHostPrepared{conn.InternalHostID(): {InternalId: page.PreparedID(), InternalMetadataID: page.MetadataID, InternalColumns: page.Columns, InternalGeneration: generation, InternalRevision: 1, InternalEpoch: epoch, InternalResult: result}}, result: result, resultHost: conn.InternalHostID()})

	tracker.InternalMu.RLock()
	defer tracker.InternalMu.RUnlock()
	rt.InternalMu.Lock()
	defer rt.InternalMu.Unlock()
	if cached = rt.InternalPrepared[key]; cached != nil && cached.cacheCurrent() {
		rt.touchPrepare(key)
		return cached, false, nil
	}
	limit := rt.config.PreparedCacheSize
	if rt.InternalProfile == nil && limit == 0 {
		limit = 1000
	}
	if limit == 0 || !epoch.InternalCurrent() {
		return state, false, nil
	}
	for len(rt.InternalPrepared) >= limit && len(rt.InternalPrepareOrder) > 0 {
		old := rt.InternalPrepareOrder[0]
		rt.InternalPrepareOrder[0] = prepareCacheKey{}
		rt.InternalPrepareOrder = rt.InternalPrepareOrder[1:]
		delete(rt.InternalPrepared, old)
	}
	rt.InternalPrepared[key] = state
	rt.touchPrepare(key)
	return state, false, nil
}
func (s *InternalSessionRuntime) prepareOnConn(ctx context.Context, conn *transport.Conn, state *InternalPreparedState, values model.EncodedValues, force bool) (*InternalHostPrepared, error) {
	return s.prepareOnConnExpected(ctx, conn, state, values, force, nil)
}
func (s *InternalSessionRuntime) prepareOnConnExpected(ctx context.Context, conn *transport.Conn, state *InternalPreparedState, values model.EncodedValues, force bool, failed *InternalHostPrepared) (*InternalHostPrepared, error) {
	return s.prepareForRequest(ctx, conn, state, values, force, failed, prepareCaller{})
}

// prepareCaller is the request a re-PREPARE is sent for, as its Prepare
// hook sees it: ctx, the request's observer context (see logContext), id,
// its ID, and hooks, the execution's hooks, nil for none. The zero
// prepareCaller names no request, and the session's Prepare hook then sees
// the context of the call that prepares.
type prepareCaller struct {
	ctx     context.Context
	hooks   *observe.Hooks
	id      uint64
	request bool
}

// prepareCaller returns l's request as a re-PREPARE's Prepare hook sees it,
// or the zero prepareCaller without a logical execution.
func (l *logicalExecution) prepareCaller() prepareCaller {
	if l == nil {
		return prepareCaller{}
	}
	return prepareCaller{ctx: l.observerCtx, id: l.id, hooks: l.hooks, request: true}
}

// prepareForRequest is prepareOnConnExpected for the request caller names:
// when this call starts the PREPARE, the Prepare hook sees caller.ctx, the
// context the request's Request hook returned, as the Attempt and Retry
// hooks do, and caller.id in observe.PrepareStart.RequestID; the hook is the
// request's execution's, as for Attempt and Retry. ctx bounds the wait; it
// is the hook's context only for the zero caller, whose PREPARE the
// session's hooks see.
func (s *InternalSessionRuntime) prepareForRequest(ctx context.Context, conn *transport.Conn, state *InternalPreparedState, values model.EncodedValues, force bool, failed *InternalHostPrepared, caller prepareCaller) (*InternalHostPrepared, error) {
	if err := transport.ContextError(ctx); err != nil {
		return nil, err
	}
	if s.Core.Closed() {
		return nil, cqlerr.ErrClosed
	}
	if err := state.reconcilePendingConflict(); err != nil {
		return nil, err
	}
	id := conn.InternalHostID()
	cached := state.host(id)
	if cached != nil && cached.InternalEpoch.InternalCurrent() && (!force || failed != nil && cached != failed) {
		return cached, nil
	}
	epoch := state.InternalDependencies.InternalSnapshot()
	state.InternalMu.Lock()
	cached = state.host(id)
	if cached != nil && cached.InternalEpoch.InternalCurrent() && (!force || failed != nil && cached != failed) {
		state.InternalMu.Unlock()
		return cached, nil
	}
	flight := state.preparing[id]
	if flight == nil || flight.previous != cached || !flight.epoch.InternalEqual(epoch) {
		flight = &hostPrepareFlight{done: make(chan struct{}), previous: cached, epoch: epoch, started: state.InternalDependencies.InternalTracker.InternalStart()}
		if state.preparing == nil {
			state.preparing = make(map[cql.UUID]*hostPrepareFlight)
		}
		rt := s
		if !rt.beginPreparedWorker(s.Core) {
			state.InternalMu.Unlock()
			return nil, cqlerr.ErrClosed
		}
		state.preparing[id] = flight
		parameters := values.Columns
		hookCtx := caller.ctx
		if hookCtx == nil {
			hookCtx = ctx
		}
		hooks := caller.hooks
		if !caller.request {
			hooks = rt.observerHooks
		}
		go func() {
			defer rt.prepareWorkers.Done()
			timeout := s.config.Metadata.RequestTimeout
			sharedCtx, cancel := InternalExecutionContext(conn.InternalCtx, timeout)
			defer cancel()
			result, err := s.prepareHost(sharedCtx, hookCtx, hooks, conn, state, parameters, flight, caller.id)
			state.InternalMu.Lock()
			flight.result = result
			flight.err = err
			if state.preparing[id] == flight {
				delete(state.preparing, id)
			}
			close(flight.done)
			state.InternalMu.Unlock()
		}()
	}
	flight.waiters.Add(1)
	state.InternalMu.Unlock()
	select {
	case <-ctx.Done():
		return nil, transport.ContextError(ctx)
	case <-flight.done:
		return flight.result, flight.err
	}
}

// prepareHost prepares state's statement again on conn's host, bounded by
// ctx. hookCtx and requestID, the context and request of the call that
// started it, are the ones the Prepare hook of hooks, that call's, sees.
func (s *InternalSessionRuntime) prepareHost(ctx, hookCtx context.Context, hooks *observe.Hooks, conn *transport.Conn, state *InternalPreparedState, parameters cql.Columns, flight *hostPrepareFlight, requestID uint64) (entry *InternalHostPrepared, err error) {
	conflict := false
	defer func() {
		if conflict {
			if refreshErr := state.noteMetadataConflict(); err == nil {
				err = refreshErr
			}
		}
	}()
	wireKeyspace := state.InternalKeyspace
	if !conn.InternalWire().QueryKeyspace {
		wireKeyspace = ""
	}
	endPrepare := s.startPrepare(hookCtx, hooks, conn, state.InternalStatement, state.InternalKeyspace, true, requestID)
	page, err := conn.InternalExecuteTyped(ctx, &model.AttemptRequest{Statement: state.InternalStatement, Keyspace: wireKeyspace, Prepare: true})
	endPrepare(err)
	if page != nil {
		defer page.Owner.Release()
	}
	if err != nil {
		return nil, err
	}
	if page == nil {
		return nil, &cql.ProtocolError{Stage: "prepare", Err: fmt.Errorf("missing response")}
	}
	if !state.InternalParameters.Equal(page.BindColumns()) || !parameters.Equal(page.BindColumns()) {
		return nil, s.schemaChanged(state.InternalStatement, cqlerr.SchemaChangedParameters, parameters, page.BindColumns())
	}
	info, err := s.hostPreparedInfo(conn, page, state)
	if err != nil {
		return nil, err
	}
	if !slices.Equal(info.PartitionKeyIndexes, state.InternalInfo.PartitionKeyIndexes) || info.Keyspace != state.InternalInfo.Keyspace || info.Table != state.InternalInfo.Table || len(state.InternalInfo.PartitionKeyIndexes) > 0 && s.Core.PreparedPartitionerName(info.Keyspace, info.Table) != state.partitioner {
		return nil, s.schemaChanged(state.InternalStatement, cqlerr.SchemaChangedRouting, state.InternalParameters, page.BindColumns())
	}
	if info.StatementKind != state.InternalInfo.StatementKind {
		return nil, s.schemaChanged(state.InternalStatement, cqlerr.SchemaChangedStatementKind, state.InternalParameters, page.BindColumns())
	}
	revision := uint64(1)
	if flight.previous != nil {
		revision = flight.previous.InternalRevision + 1
	}
	state.InternalDependencies.InternalExtend(state.InternalInfo.Keyspace, state.InternalParameters, page.Columns)
	epoch := state.InternalDependencies.InternalSince(flight.started)
	result := &model.ResultSchemaIdentity{InternalColumns: page.Columns, InternalEpoch: epoch, InternalTracker: state.InternalDependencies.InternalTracker}
	if current := state.loadView().result; current != nil && current.InternalColumns.Equal(page.Columns) {
		result.InternalColumns = current.InternalColumns
		if current.InternalEpoch.InternalEqual(epoch) {
			result = current
		}
	}
	candidate := &InternalHostPrepared{InternalId: page.PreparedID(), InternalMetadataID: page.MetadataID, InternalColumns: result.InternalColumns, InternalGeneration: s.Core.TypedGeneration(), InternalRevision: revision, InternalEpoch: epoch, InternalResult: result}

	// Exact-entry/epoch CAS. A losing response keeps its own immutable candidate;
	// it is never republished against a newly loaded host revision.
	state.InternalDependencies.InternalTracker.InternalMu.RLock()
	defer state.InternalDependencies.InternalTracker.InternalMu.RUnlock()
	state.InternalMu.Lock()
	defer state.InternalMu.Unlock()
	if v := state.loadView(); v.hosts[conn.InternalHostID()] == flight.previous && flight.epoch.InternalCurrent() && candidate.InternalEpoch.InternalCurrent() {
		conflict = v.resultHost != conn.InternalHostID() && v.result != nil && !v.result.InternalColumns.Equal(result.InternalColumns)
		state.publishHost(conn.InternalHostID(), candidate, !conflict, result)
		if !conflict {
			state.InternalInitialEpoch = candidate.InternalEpoch
			state.InternalColumns = result.InternalColumns
		}
	}
	return candidate, nil
}
func (s *InternalSessionRuntime) hostPreparedInfo(conn *transport.Conn, page *transport.InternalResponsePage, state *InternalPreparedState) (PreparedInfo, error) {
	info := PreparedInfo{Keyspace: state.InternalKeyspace, PartitionKeyIndexes: page.PkIndexes()}
	if conn.InternalFramers.InternalDefaults.InternalFlagLWT != 0 {
		info.StatementKind = cql.OrdinaryStatement
	}
	if page.Lwt {
		info.StatementKind = cql.ConditionalStatement
	}
	for _, columns := range []cql.Columns{page.BindColumns(), page.Columns} {
		if col, ok := columns.At(0); ok && info.Table == "" {
			if col.Keyspace != "" {
				info.Keyspace = col.Keyspace
			}
			info.Table = col.Table
		}
	}
	for _, index := range info.PartitionKeyIndexes {
		if index < 0 || index >= page.BindColumns().Len() {
			return PreparedInfo{}, &cql.ProtocolError{Stage: "prepare", Err: fmt.Errorf("invalid partition key index %d", index)}
		}
	}
	return info, nil
}

// selectPreparedResponse resolves a response using only the attempt's retained
// immutable entry. Later schema events do not invalidate bytes already received.
type resultMetadataObservation struct {
	metadata                    *model.ResultSchemaIdentity
	columns                     cql.Columns
	metadataID                  []byte
	columnCount                 int
	kind                        int
	noMetadata, metadataChanged bool
}

func selectPreparedResponse(state *InternalPreparedState, host cql.UUID, prepared *InternalHostPrepared, sentID []byte, tracksID bool, response *transport.InternalResponsePage, observed ...uint64) error {
	v := resultMetadataObservation{columns: response.Columns, columnCount: response.ColumnCount, kind: response.Kind, noMetadata: response.NoMetadata, metadataChanged: response.MetadataChanged, metadataID: response.MetadataID, metadata: response.InternalMetadata}
	err := selectPreparedMetadata(state, host, prepared, sentID, tracksID, &v, observed...)
	response.Columns = v.columns
	response.InternalMetadata = v.metadata
	return err
}
func selectPreparedMetadata(state *InternalPreparedState, host cql.UUID, prepared *InternalHostPrepared, sentID []byte, tracksID bool, response *resultMetadataObservation, observed ...uint64) (err error) {
	if response.noMetadata {
		if prepared == nil || prepared.InternalResult == nil || prepared.InternalColumns.Len() != response.columnCount || !bytes.Equal(prepared.InternalMetadataID, sentID) || len(response.metadataID) > 0 && !bytes.Equal(response.metadataID, prepared.InternalMetadataID) || tracksID && len(prepared.InternalMetadataID) == 0 {
			return &cql.ProtocolError{Stage: "result metadata", Err: fmt.Errorf("missing matching metadata")}
		}
		response.columns = prepared.InternalColumns
		response.metadata = prepared.InternalResult
		return nil
	}
	if state == nil || prepared == nil || response.kind != 2 {
		return nil
	}
	conflict := false
	defer func() {
		if conflict {
			if refreshErr := state.noteMetadataConflict(); err == nil {
				err = refreshErr
			}
		}
	}()
	v := state.loadView()
	conflict = v.hosts[host] == prepared && v.resultHost != host && v.result != nil && !v.result.InternalColumns.Equal(response.columns)
	changed := !prepared.InternalColumns.Equal(response.columns) || len(response.metadataID) > 0 && !bytes.Equal(prepared.InternalMetadataID, response.metadataID)
	if !changed {
		response.columns = prepared.InternalColumns
		response.metadata = prepared.InternalResult
		return nil
	}
	result := prepared.InternalResult
	if !prepared.InternalColumns.Equal(response.columns) {
		result = &model.ResultSchemaIdentity{InternalColumns: response.columns, InternalTracker: state.InternalDependencies.InternalTracker}
	}
	response.metadata = result
	started := state.InternalDependencies.InternalTracker.InternalStart()
	if len(observed) > 0 {
		started = observed[0]
	}
	state.InternalDependencies.InternalExtend(state.InternalInfo.Keyspace, state.InternalParameters, response.columns)
	candidate := *prepared
	candidate.InternalEpoch = state.InternalDependencies.InternalSince(started)
	if result != prepared.InternalResult {
		result.InternalEpoch = candidate.InternalEpoch
	}
	candidate.InternalRevision++
	candidate.InternalColumns = result.InternalColumns
	candidate.InternalResult = result
	candidate.InternalMetadataChanged = response.metadataChanged
	if len(response.metadataID) > 0 {
		candidate.InternalMetadataID = response.metadataID
	}
	state.InternalDependencies.InternalTracker.InternalMu.RLock()
	defer state.InternalDependencies.InternalTracker.InternalMu.RUnlock()
	state.InternalMu.Lock()
	defer state.InternalMu.Unlock()
	if v := state.loadView(); v.hosts[host] == prepared && prepared.InternalEpoch.InternalCurrent() && candidate.InternalEpoch.InternalCurrent() {
		conflict = conflict || v.resultHost != host && v.result != nil && !v.result.InternalColumns.Equal(response.columns)
		adopt := v.result == prepared.InternalResult && !conflict
		state.publishHost(host, &candidate, adopt, result)
		if adopt {
			state.InternalInitialEpoch = candidate.InternalEpoch
			state.InternalColumns = result.InternalColumns
		}
	}
	return nil
}

type logicalExecution struct {
	started time.Time
	// hooks are the execution's hooks, nil without any.
	hooks *observe.Hooks
	// observerCtx is what the Request hook returned, or the caller's
	// context without that hook. Log records of the request carry it, and
	// requestEnd, the RequestEnd hook, receives it.
	observerCtx    context.Context
	requestEnd     func(context.Context, observe.RequestEvent)
	ddlCoordinator atomic.Pointer[cql.UUID]
	rt             *InternalSessionRuntime
	request        *InternalExecutionRequest
	// requestStart holds what the Request hook received, which the
	// request's observe.RequestEvent carries. It is storage beside the
	// execution, set only with a RequestEnd hook: the query's inlineStart, or
	// the start of an observedLogical. A RequestStart inline here would
	// more than double the execution an admission allocates.
	requestStart *observe.RequestStart
	lifetime     executionLifetime
	id           uint64
	// waited sums, in nanoseconds, the latencies recordPage recorded and the
	// time failed pages waited (failPage), for observe.RequestEvent.Waited.
	// Pages add to it as they end, which a prefetched page does on its own
	// goroutine, before the application reaches it.
	waited   atomic.Int64
	finished atomic.Bool
	// pages counts the pages the execution started; nextPage numbers them.
	pages atomic.Int32
	// lifetime.attemptTimed and lifetime.untracked are this execution's;
	// see executionLifetime.
}

// observedLogical is an execution without a query, allocated with the
// storage for the start its RequestEnd hook receives.
type observedLogical struct {
	logical logicalExecution
	start   observe.RequestStart
}

func (l *logicalExecution) InternalFinish(result cql.Result, err error) {
	if l == nil {
		return
	}
	// A reused execution starts unfinished; only the first call records it.
	if !l.finished.CompareAndSwap(false, true) {
		return
	}
	rt := l.rt
	// The latency percentiles are recorded per page as each succeeds
	// (recordPage), so a caller's time reading rows stays out of them.
	if !l.lifetime.untracked {
		rt.inflight.Add(-1)
		if err != nil {
			rt.errors.Add(1)
			rt.errorKinds.Add(err)
		}
	}
	if end := l.requestEnd; end != nil {
		perfAdd(0, 1)
		event := observe.RequestEvent{RequestStart: *l.requestStart, Result: codec.CloneResult(result), Err: err, Finished: time.Now(), Waited: time.Duration(l.waited.Load()), Pages: int(l.pages.Load())}
		if err != nil {
			event.Kind = cqlerr.KindOf(err)
		}
		ctx := l.observerCtx
		rt.ObserveSafely(ctx, implCluster.HookRequestEnd, l.id, func() { end(ctx, event) })
		// The start's values are borrowed from the request: drop them.
		*l.requestStart = observe.RequestStart{}
	}
}

// nextPage numbers the page the execution starts, counting it in the
// session's metrics, and returns its 1-based number and, with a RequestEnd
// hook, when it started, for failPage.
func (l *logicalExecution) nextPage() (int32, time.Time) {
	if l == nil {
		return 1, time.Time{}
	}
	if !l.lifetime.untracked {
		l.rt.pages.Add(1)
	}
	page := l.pages.Add(1)
	started := l.started
	if l.requestEnd != nil && (page > 1 || started.IsZero()) {
		started = time.Now()
	}
	return page, started
}

// failPage counts a page that started at started and failed in
// observe.RequestEvent.Waited, up to now: a prefetched page fails before
// the application reaches it, so the time the application then spends
// reading the previous page stays out of Waited.
func (l *logicalExecution) failPage(started time.Time) {
	if l == nil || l.requestEnd == nil || started.IsZero() {
		return
	}
	l.waited.Add(int64(max(time.Since(started), 0)))
}

// startRequest calls the Request hook, if any, with the caller's context,
// and keeps the start for the RequestEnd hook, if any, unless the Request
// hook returned nil to skip the request.
func (l *logicalExecution) startRequest(ctx context.Context) {
	l.observerCtx = ctx
	request := l.request
	start := observe.RequestStart{RequestID: l.id, SessionID: l.rt.ID(), Started: l.started, Statement: request.statement, Routing: request.routing, PageSize: requestPageSize(request), CQLTrace: request.cqlTrace, Idempotent: request.isIdempotent(), Batch: request.batchKind()}
	if source := request.InternalSource; source != nil && source.prepared() != nil {
		start.Prepared = true
	}
	if request.batch == nil {
		start.Values = encodedBoundValues(&request.InternalValues)
	} else {
		start.BatchStatements = request.batch.boundStatements()
	}
	skipped := false
	if request := l.hooks.Request; request != nil {
		l.rt.ObserveSafely(ctx, implCluster.HookRequest, l.id, func() {
			observerCtx := request(ctx, start)
			// After the call, so that a panic skips nothing.
			skipped = observerCtx == nil
			if !skipped {
				l.observerCtx = observerCtx
			}
		})
	}
	if end := l.hooks.RequestEnd; end != nil && !skipped {
		l.requestEnd = end
		*l.requestStart = start
	}
}

// logContext returns the context the request's log records carry: the
// one the Request hook returned, or the caller's.
func (l *logicalExecution) logContext() context.Context {
	if l == nil || l.observerCtx == nil {
		return context.Background()
	}
	return l.observerCtx
}

// observesAttempts reports whether the execution has an Attempt or an
// AttemptEnd hook.
func (l *logicalExecution) observesAttempts() bool {
	return l != nil && l.hooks != nil && (l.hooks.Attempt != nil || l.hooks.AttemptEnd != nil)
}

// requestID returns l's request ID, or zero without a logical execution.
func (l *logicalExecution) requestID() uint64 {
	if l == nil {
		return 0
	}
	return l.id
}

// sessionID returns the ID of the session that runs l, or the zero UUID
// without a logical execution.
func (l *logicalExecution) sessionID() cql.UUID {
	if l == nil || l.rt == nil {
		return cql.UUID{}
	}
	return l.rt.ID()
}

// startAttempt calls the Attempt hook, if any, and returns the context to
// pass endAttempt with the completed attempt: nil without an AttemptEnd
// hook, or when the Attempt hook returned nil to skip the attempt.
func (l *logicalExecution) startAttempt(start routing2.AttemptStart) context.Context {
	if l == nil || l.hooks == nil {
		return nil
	}
	ctx := l.observerCtx
	if attempt := l.hooks.Attempt; attempt != nil {
		given := ctx
		l.rt.ObserveSafely(given, implCluster.HookAttempt, l.id, func() {
			// A panic leaves ctx the context Attempt was given.
			ctx = attempt(given, start)
		})
	}
	if l.hooks.AttemptEnd == nil {
		return nil
	}
	return ctx
}

// endAttempt calls the AttemptEnd hook with ctx, what startAttempt returned
// for the attempt, unless it is nil.
func (l *logicalExecution) endAttempt(ctx context.Context, event *routing2.AttemptEvent) {
	if ctx == nil {
		return
	}
	perfAdd(1, 1)
	end := l.hooks.AttemptEnd
	l.rt.ObserveSafely(l.logContext(), implCluster.HookAttemptEnd, event.RequestID, func() { end(ctx, *event) })
}

// runtimeOf returns s's runtime, or nil for a nil session so that the
// runtime's methods report the nil session as their callers did.
func runtimeOf(s *implCluster.Core) *InternalSessionRuntime {
	if s == nil {
		return nil
	}
	return InternalRuntimeFor(s)
}

// InternalAdmitExecution admits b for execution on s; tests use it to drive
// admission without executing.
func InternalAdmitExecution[R any](ctx context.Context, s *implCluster.Core, b *Bound[R], options CompiledOptions) (context.Context, context.CancelFunc, *InternalExecutionRequest, error) {
	return runtimeOf(s).admit(ctx, b, options)
}

// admit is admitRequest, reporting a refusal as a request that was not sent.
func (rt *InternalSessionRuntime) admit[R any](ctx context.Context, b *Bound[R], options CompiledOptions) (context.Context, context.CancelFunc, *InternalExecutionRequest, error) {
	runctx, cancel, request, err := rt.admitRequest(ctx, b, options)
	if err != nil {
		err = notSent(err)
		if b != nil {
			rt.describeStatement(err, &b.privateStorage.InternalRequest)
		}
	}
	return runctx, cancel, request, err
}

// InternalNotSent is notSent for the root package's facade, whose own
// argument checks refuse a call before anything is sent.
func InternalNotSent(err error) error { return notSent(err) }

// notSent reports err, a failure before a request was sent, as an
// ExecutionError whose status says nothing was applied.
func notSent(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := errors.AsType[*ExecutionError](err); ok {
		return err
	}
	return newExecutionError(err, cql.Result{}, cqlerr.NotExecuted, nil)
}

func (rt *InternalSessionRuntime) admitRequest[R any](ctx context.Context, b *Bound[R], options CompiledOptions) (context.Context, context.CancelFunc, *InternalExecutionRequest, error) {
	if ctx == nil || rt == nil || b == nil || b.privateStorage.InternalRequest.InternalOwner == nil {
		return nil, nil, nil, cqltype.TypeValidation("execution", "nil context, session or binding")
	}
	if err := transport.ContextError(ctx); err != nil {
		return nil, nil, nil, err
	}
	s := rt.Core
	if s.Closed() {
		return nil, nil, nil, cqlerr.ErrClosed
	}
	if err := options.sessionError(rt); err != nil {
		return nil, nil, nil, err
	}
	var request *InternalExecutionRequest
	query := b.privateStorage.InternalRequest.query
	if query != nil {
		request = &query.request
	} else {
		request = new(InternalExecutionRequest)
	}
	*request = b.privateStorage.InternalRequest
	// A query resolved its own options when it was created; a pooled
	// query's come with each call. The request points at shared options;
	// CompiledOptions that need resolving for this session resolve into
	// scratch of the request's own.
	var resolved *InternalResolvedOptions
	if query != nil && !query.perCall && request.batch == nil {
		resolved = query.resolved
	} else if resolved = options.shared(rt); resolved == nil {
		resolved = options.resolve(rt, request.optionsScratch())
	}
	request.options = resolved
	values := &resolved.InternalOptions
	if err := checkDialectOptions(&rt.config, values); err != nil {
		return nil, nil, nil, err
	}
	if query := request.query; query != nil {
		request.responseDest = &query.response
	}
	if values.privateStorage.InternalConnection != nil {
		request.connection = values.privateStorage.InternalConnection
	}
	if state := request.InternalPrepared(); state != nil && state.InternalSession != s {
		return nil, nil, nil, cqltype.TypeValidation("session", "prepared statement belongs to another session")
	}
	if request.connection != nil && !implCluster.InternalConnectionOwnedBy(request.connection, s) {
		return nil, nil, nil, cqltype.TypeValidation("connection", "connection belongs to another session")
	}
	request.keyspace = b.privateStorage.InternalRequest.keyspace
	if request.keyspace == "" {
		request.keyspace = implCluster.SessionData(s).InternalCfg.Keyspace
	}
	if request.routing.Keyspace == "" {
		request.routing.Keyspace = implCluster.SessionData(s).InternalCfg.Keyspace
	}
	request.routing.Consistency = resolved.InternalProfile.Consistency
	request.routing.SerialConsistency = resolved.InternalProfile.SerialConsistency.Value
	request.routing.Target = values.Target
	applyPartition(&request.routing, values)
	// SERIAL/LOCAL_SERIAL main consistency is a Paxos read. It is routed and
	// retried like a conditional statement (strict replica order, no
	// speculation, no client timestamp), but its result is ordinary rows, so
	// the none column's up-front conditional rejection does not apply.
	// routing.Info, errors and retry policies see the statement's own kind:
	// an outcome-unknown SERIAL read applied nothing.
	request.serialRead = resolved.InternalProfile.Consistency.IsSerial()
	hooks := rt.observerHooks
	if overridesObserver(values) {
		// NewCompiledOptions found the hooks for its session; options
		// resolved for another session find them here.
		hooks = resolved.observerHooks
		if hooks == nil {
			hooks = executionHooks(rt, values)
		}
	}
	if err := request.InternalOwner.InternalAdmit(); err != nil {
		return nil, nil, nil, err
	}
	inline := query != nil && canUseDirectProfile(resolved.InternalProfile)
	var runctx context.Context
	var cancel context.CancelFunc
	var stop context.CancelFunc // cancels from another goroutine (query or session stop)
	// One clock reading starts both the execution and its deadline.
	started := time.Now()
	if inline && query.execCtx != nil {
		runctx, cancel = query.execCtx.beginAt(ctx, resolved.InternalProfile.ExecutionTimeout, started)
		stop = query.execCtx.cancelFunc
	} else {
		runctx, cancel = InternalExecutionContext(ctx, resolved.InternalProfile.ExecutionTimeout)
		stop = cancel
	}
	var logical *logicalExecution
	var startStore *observe.RequestStart
	switch {
	case inline:
		// A previous generation becomes idle only after all accepted writes
		// and callbacks drain. The direct path has no speculative finishers.
		logical, startStore = &query.inlineLogical, &query.inlineStart
	case hooks != nil && hooks.RequestEnd != nil:
		observed := new(observedLogical)
		logical, startStore = &observed.logical, &observed.start
	default:
		logical = new(logicalExecution)
	}
	// Only session-owned executions are joined through their lifetime channel.
	// Reusable queries are joined by queryState.wait.
	var done chan struct{}
	if request.query == nil {
		done = make(chan struct{})
	}
	*logical = logicalExecution{lifetime: executionLifetime{cancel: stop, done: done}, id: rt.requestID.Add(1), started: started, hooks: hooks, rt: rt, request: request, requestStart: startStore}
	request.InternalLogical = logical
	if err := rt.registerExecution(request.InternalLogical, request.InternalOwner); err != nil {
		// registerExecution refuses a closing or closed session or a closed
		// query; either way this id is not a request.
		cancel()
		request.InternalLogical.releaseInput()
		return nil, nil, nil, err
	}
	logical.lifetime.untracked = values.privateStorage.InternalUntracked
	if !logical.lifetime.untracked {
		rt.requests.Add(1)
		rt.inflight.Add(1)
	}
	request.cqlTrace = values.CQLTrace.Value
	if sample := resolved.InternalProfile.CQLTraceSampler; sample != nil && !values.CQLTrace.Set {
		request.cqlTrace = sampleCQLTrace(ctx, rt, logical, sample, request.routing)
	}
	if hooks != nil && (hooks.Request != nil || hooks.RequestEnd != nil) {
		logical.startRequest(ctx)
	} else {
		logical.observerCtx = ctx
	}
	if mode := rt.config.Timestamps.Mode(); mode != settings.ServerTimestampMode && request.routedKind() == cql.OrdinaryStatement && !request.hasCounter {
		if mode == settings.DriverTimestampMode {
			request.timestamp, request.hasTimestamp = rt.timestamps.next(started), true
		} else {
			// A generator that returns no timestamp leaves it to the server.
			request.timestamp, request.hasTimestamp = rt.config.Timestamps.Generator()()
		}
	}
	return runctx, cancel, request, nil
}

// Run executes b on s and returns an iterator over its rows.
func Run[R any](ctx context.Context, s *implCluster.Core, b *Bound[R], options CompiledOptions) (Rows[R], error) {
	return runtimeOf(s).run(ctx, b, options)
}

func (rt *InternalSessionRuntime) run[R any](ctx context.Context, b *Bound[R], options CompiledOptions) (Rows[R], error) {
	return rt.runFrom(ctx, b, cql.PageState{}, options)
}

// RunFrom executes b on s from state, a continuation state or the start
// state, and returns an iterator over its rows from that page on, as Run
// does. The caller handles a complete state, which has no rows to fetch.
func RunFrom[R any](ctx context.Context, s *implCluster.Core, b *Bound[R], state cql.PageState, options CompiledOptions) (Rows[R], error) {
	rows, err := runtimeOf(s).runFrom(ctx, b, state, options)
	if err != nil && b != nil {
		runtimeOf(s).describeStatement(err, &b.privateStorage.InternalRequest)
	}
	return rows, err
}

func (rt *InternalSessionRuntime) runFrom[R any](ctx context.Context, b *Bound[R], state cql.PageState, options CompiledOptions) (Rows[R], error) {
	if state.More() {
		// The token may come from an untrusted client; one larger than the
		// session keeps for its own executions is refused before it is sent.
		if limit := rt.config.Limits.MaxPagingStateBytes; limit > 0 && int64(len(cqltype.PageToken(state))) > limit {
			return Rows[R]{}, notSent(fmt.Errorf("%w: page state token of %d bytes is over the %d-byte limit", cqlerr.ErrPagingStateLimit, len(cqltype.PageToken(state)), limit))
		}
	}
	runctx, cancel, request, err := rt.admit(ctx, b, options)
	if err != nil {
		return Rows[R]{}, err
	}
	response, err := rt.executePage(runctx, request, state)
	if err != nil {
		cancel()
		request.InternalLogical.InternalFinish(InternalExecutionErrorResult(err), err)
		request.InternalLogical.releaseInput()
		return Rows[R]{}, err
	}
	rows, err := rt.newRowsFromResponse(runctx, cancel, b, request, response)
	if err == nil && state.More() {
		// The rows are not yet the caller's, so nothing else reads them.
		impl := rows.impl
		impl.privateStorage.pageState = state
		if err := impl.privateStorage.history.InternalAdd(state); err != nil && impl.privateStorage.nextErr == nil {
			impl.privateStorage.nextErr = err
		}
	}
	return rows, err
}

func (rt *InternalSessionRuntime) newRowsFromResponse[R any](runctx context.Context, cancel context.CancelFunc, b *Bound[R], request *InternalExecutionRequest, response *transport.InternalResponsePage) (Rows[R], error) {
	plans := b.privateStorage.plans
	if plans == nil {
		plans = &InternalResultPlanCache[R]{}
	}
	// A reusable query's iterator storage is free again: this execution was
	// admitted only after the previous one drained, which needs its rows
	// closed or stopped. Stale handles carry the previous generation.
	// Elsewhere the first page shares the iterator's allocation.
	holder, gen := b.privateStorage.rows, uint64(0)
	// A pooled query serves other callers once these rows close, so its rows
	// live in storage of their own: a closed handle another goroutine still
	// holds then never reads storage a later execution reuses. A batch's rows
	// live in storage the batch owns, which RunBatch reuses only once they
	// are closed and which numbers its own generations.
	queryOwned := holder != nil && request.query != nil && !request.query.perCall
	if queryOwned {
		gen = request.query.generation.Load()
		*holder = rowsHolder[R]{}
	} else if holder != nil && request.batch != nil {
		*holder = rowsHolder[R]{}
	} else {
		holder = new(rowsHolder[R])
	}
	if err := newPageInto(&holder.page, response, b.privateStorage.InternalRows, plans); err != nil {
		cancel()
		request.InternalLogical.InternalFinish(response.Result, err)
		request.InternalLogical.releaseInput()
		return Rows[R]{}, err
	}
	rows := &holder.rows
	rows.gen.Store(gen)
	rows.privateStorage.cursor = executionCursor(request)
	rows.privateStorage.ctx = runctx
	rows.privateStorage.cancel = cancel
	rows.privateStorage.session = rt.Core
	rows.privateStorage.request = request
	rows.privateStorage.decoder = b.privateStorage.InternalRows
	rows.privateStorage.page = &holder.page
	rows.privateStorage.info = response.Result
	rows.privateStorage.plans = plans
	rows.privateStorage.history = paging.InternalPagingHistory{InternalMaxCount: rt.config.Limits.MaxPagingStates, InternalMaxBytes: rt.config.Limits.MaxPagingStateBytes}
	if queryOwned {
		// A query's iterator lends the query's inline history storage; the
		// history counts from zero, so earlier tokens there are never read.
		rows.privateStorage.history.InternalInline = &request.query.historyInline
	}
	rows.startPrefetch()
	rows.privateStorage.execution = request.InternalLogical
	request.InternalLogical.installStop(rows)
	return newRowsHandle(rows), nil
}

// RunPage executes one page of b, resuming from state. A pageSize of zero uses
// the page size options resolve to; cqltype.Unpaged requests the whole result
// in one response; any other positive value is this page's size. A complete
// state returns an empty page, also complete, without sending a request.
func RunPage[R any](ctx context.Context, s *implCluster.Core, b *Bound[R], state cql.PageState, pageSize int32, options CompiledOptions) (*Page[R], error) {
	return runtimeOf(s).runSinglePage(ctx, b, state, pageSize, options)
}

// completedPage returns the empty page RunPage returns for a complete state:
// it has no rows, no columns and a complete State, and holds nothing.
func completedPage[R any]() *Page[R] { return new(Page[R]) }

// runSinglePage executes one page of b; see RunPage.
func (rt *InternalSessionRuntime) runSinglePage[R any](ctx context.Context, b *Bound[R], state cql.PageState, pageSize int32, options CompiledOptions) (*Page[R], error) {
	page, err := rt.runSinglePageOnce(ctx, b, state, pageSize, options)
	if err != nil && b != nil {
		// Covers the refusals runSinglePageOnce makes before admission.
		rt.describeStatement(err, &b.privateStorage.InternalRequest)
	}
	return page, err
}

func (rt *InternalSessionRuntime) runSinglePageOnce[R any](ctx context.Context, b *Bound[R], state cql.PageState, pageSize int32, options CompiledOptions) (*Page[R], error) {
	if state.Complete() {
		return completedPage[R](), nil
	}
	// The token may come from an untrusted client; one larger than the
	// session keeps for its own executions is refused before it is sent.
	if limit := rt.config.Limits.MaxPagingStateBytes; limit > 0 && int64(len(cqltype.PageToken(state))) > limit {
		return nil, notSent(fmt.Errorf("%w: page state token of %d bytes is over the %d-byte limit", cqlerr.ErrPagingStateLimit, len(cqltype.PageToken(state)), limit))
	}
	if pageSize < 0 {
		return nil, notSent(cqltype.TypeValidation("pageSize", "must not be negative"))
	}
	runctx, cancel, request, err := rt.admit(ctx, b, options)
	if err != nil {
		return nil, err
	}
	if pageSize == cql.Unpaged {
		pageSize = 0 // no page size on the wire
	} else if pageSize == 0 {
		pageSize = request.options.InternalProfile.PageSize
	}
	if pageSize != request.options.InternalProfile.PageSize {
		// The page size applies to this request only, so it goes in a copy
		// of the shared options. Their parameters template, encoded for the
		// resolved page size, then no longer matches, so the request
		// encodes its parameters field by field.
		request.ownOptions().InternalProfile.PageSize = pageSize
	}
	// A Page outlives its query's generation as a stale handle whose
	// accessors still read its response, so it never uses query storage.
	request.responseDest = nil
	response, err := rt.executePage(runctx, request, state)
	if err != nil {
		cancel()
		request.InternalLogical.InternalFinish(InternalExecutionErrorResult(err), err)
		request.InternalLogical.releaseInput()
		return nil, err
	}
	plans := b.privateStorage.plans
	if plans == nil {
		plans = &InternalResultPlanCache[R]{}
	}
	page, err := newPageWithPlans(response, b.privateStorage.InternalRows, plans, nil)
	if err != nil {
		cancel()
		request.InternalLogical.InternalFinish(response.Result, err)
		request.InternalLogical.releaseInput()
		return nil, err
	}
	page.privateStorage.ctx = runctx
	page.privateStorage.cursor = executionCursor(request)
	page.privateStorage.cancel = cancel
	page.privateStorage.session = rt.Core
	// The page can outlive the request: Session.Close or Query.Close stops the
	// execution and retires the query, which clears request. The closures
	// keep the execution itself.
	logical := request.InternalLogical
	page.privateStorage.release = func() {
		cancel()
		logical.InternalFinish(response.Result, page.privateStorage.err)
		logical.releaseInput()
	}
	logical.installStop(stopFunc(func() {
		logical.InternalFinish(response.Result, cqlerr.ErrClosed)
		logical.releaseInput()
	}))
	return page, nil
}

// Exec executes b on s; the statement must not return rows.
func Exec[R any](ctx context.Context, s *implCluster.Core, b *Bound[R], options CompiledOptions) (cql.Result, error) {
	return runtimeOf(s).exec(ctx, b, options)
}

func (rt *InternalSessionRuntime) exec[R any](ctx context.Context, b *Bound[R], options CompiledOptions) (cql.Result, error) {
	if b == nil {
		return cql.Result{}, notSent(cqltype.TypeValidation("binding", "nil binding"))
	}
	if b.privateStorage.InternalRequest.routing.StatementKind == cql.ConditionalStatement {
		result, err := conditionalExec()
		rt.describeStatement(err, &b.privateStorage.InternalRequest)
		return result, err
	}
	if returnsRows(&b.privateStorage.InternalRequest) {
		if err := rt.execColumns(&b.privateStorage.InternalRequest); err != nil {
			return InternalExecutionErrorResult(err), err
		}
	}
	runctx, cancel, request, err := rt.admit(ctx, b, options)
	if err != nil {
		return InternalExecutionErrorResult(err), err
	}
	response, err := rt.executePage(runctx, request, cql.PageState{})
	if err != nil {
		cancel()
		result := InternalExecutionErrorResult(err)
		request.InternalLogical.InternalFinish(result, err)
		request.InternalLogical.releaseInput()
		return result, err
	}
	// Acknowledgements have no row framing or continuation. Avoid constructing
	// an iterator, page, result-plan cache, and no-row decoder on this path.
	if response.Columns.Len() == 0 && response.RowCount == 0 && response.Rows.Len() == 0 && !response.State.More() {
		result := response.Result
		response.Owner.Release()
		cancel()
		request.InternalLogical.InternalFinish(result, nil)
		request.InternalLogical.releaseInput()
		return result, nil
	}
	// Unexpected row results retain full draining, framing validation and the
	// established result-columns error, including all continuation pages.
	execution := &Bound[cql.EmptyRow]{privateStorage: BoundStorage[cql.EmptyRow]{InternalRows: execRowsDecoder{}}}
	rows, err := rt.newRowsFromResponse(runctx, cancel, execution, request, response)
	if err != nil {
		return InternalExecutionErrorResult(err), err
	}
	defer rows.Close()
	rows.impl.privateStorage.rejectColumns = true
	var row cql.EmptyRow
	for rows.NextInto(&row) {
	}
	return rows.Info(), rows.Err()
}

// apply executes b, a conditional statement, once and reports whether its
// condition applied: the [applied] column of the first row, read through
// cql.CASApplied, so the statement's own row decoder does not matter. The
// response is released before apply returns. A statement known not to be
// conditional is rejected before it is sent.
func (rt *InternalSessionRuntime) apply[R any](ctx context.Context, b *Bound[R], options CompiledOptions, scratch *eachScratch) (bool, cql.Result, error) {
	if b == nil {
		return false, cql.Result{}, notSent(cqltype.TypeValidation("binding", "nil binding"))
	}
	if b.privateStorage.InternalRequest.routing.StatementKind == cql.OrdinaryStatement {
		err := notSent(cqltype.TypeValidation("Apply", "statement is not conditional; run it with Exec"))
		rt.describeStatement(err, &b.privateStorage.InternalRequest)
		return false, InternalExecutionErrorResult(err), err
	}
	runctx, cancel, request, err := rt.admit(ctx, b, options)
	if err != nil {
		return false, InternalExecutionErrorResult(err), err
	}
	applied, result, err := rt.applyPage(runctx, request, scratch)
	*scratch = eachScratch{} // drop response references
	cancel()
	request.InternalLogical.InternalFinish(result, err)
	request.InternalLogical.releaseInput()
	return applied, result, err
}

func (rt *InternalSessionRuntime) applyPage(ctx context.Context, request *InternalExecutionRequest, scratch *eachScratch) (bool, cql.Result, error) {
	response, err := rt.executePage(ctx, request, cql.PageState{})
	if err != nil {
		return false, InternalExecutionErrorResult(err), err
	}
	result := response.Result
	var row cql.CASRow[cql.EmptyRow]
	err = rt.decodeEach(ctx, response, codec.CASApplied, &InternalResultPlanCache[cql.CASRow[cql.EmptyRow]]{}, &row, nil, scratch)
	response.Owner.Release()
	switch {
	case errors.Is(err, errStopEach):
		return row.Applied, result, nil
	case err != nil:
		return false, result, err
	default:
		return false, result, cqltype.TypeValidation("Apply", "conditional statement returned no rows")
	}
}

// execColumns rejects an Exec of a statement that returns rows before it is
// sent: a prepared statement whose prepare metadata has result columns, or
// an unprepared one whose first word is SELECT. Exec reads no rows, and a
// read sent anyway, even a SERIAL or LOCAL_SERIAL one run to complete the
// Paxos rounds in progress on its partition, could only fail on its result
// columns once the server had run it: One with a nil destination runs such
// a read. It stays out of line, off Exec's path.
//
//go:noinline
func (rt *InternalSessionRuntime) execColumns(request *InternalExecutionRequest) error {
	if rt.Closed() {
		return nil // admission reports cqlerr.ErrClosed
	}
	err := notSent(execRowsError())
	rt.describeStatement(err, request)
	return err
}

// returnsRows reports whether request is known to return rows: a prepared
// statement whose prepare metadata has result columns, or CQL text whose
// first word is SELECT.
func returnsRows(request *InternalExecutionRequest) bool {
	if src, ok := request.InternalSource.(preparedSource); ok {
		return src.state.InternalColumns.Len() != 0
	}
	return binding.InternalFirstWordIs(request.statement, "SELECT")
}

// execRowsError is the error of an Exec of a statement that returns rows,
// whether it is rejected before it is sent or its result has columns.
func execRowsError() error {
	return cqltype.TypeValidation("Exec", "the statement returns rows; read them with One, Each, All or Run, or run it for its effect alone with One(ctx, value, nil)")
}

// execRowsErrorFor is execRowsError for a result with columns: one that leads
// with [applied] is a lightweight transaction's, and the error says so. It
// runs only when the result has columns, which an Exec does not expect.
func execRowsErrorFor(columns cql.Columns) error {
	if first, ok := columns.At(0); ok && first.Name == "[applied]" {
		return cqltype.TypeValidation("Exec", "statement returns [applied]; use ReturnsApplied (a Query), or Apply, One, Each, All or Run to read it")
	}
	return execRowsError()
}

// conditionalExec rejects an Exec of a statement known to be conditional
// before it is sent. It stays out of line so that the check costs exec
// nothing but a compare.
//
//go:noinline
func conditionalExec() (cql.Result, error) {
	err := notSent(cqltype.TypeValidation("Exec", "conditional statements return rows: use Apply, or One, Each, All or Run to read them; for a batch, Apply or RunConditional"))
	return InternalExecutionErrorResult(err), err
}

type typedAttemptOutcome struct {
	response    *transport.InternalResponsePage
	err         error
	conn        *transport.Conn
	event       routing2.AttemptEvent
	consistency cql.Consistency
}

// beginAttempt tells the request's hooks that an attempt on conn starts,
// whose shard miss is miss, and returns its start time and the context for
// its AttemptEnd hook, nil without one.
func (s *InternalSessionRuntime) beginAttempt(request *InternalExecutionRequest, conn *transport.Conn, miss bool, index int, consistency cql.Consistency, speculative bool) (time.Time, context.Context) {
	var requestID uint64
	if request.InternalLogical != nil {
		requestID = request.InternalLogical.id
	}
	started := time.Now()
	if !request.InternalLogical.observesAttempts() {
		return started, nil
	}
	end := request.InternalLogical.startAttempt(routing2.AttemptStart{RequestID: requestID, SessionID: request.InternalLogical.sessionID(), Page: int(request.page), Attempt: index, Node: connNode(conn), ShardID: connShard(conn), Consistency: consistency, Started: started, Speculative: speculative, Routing: request.routing, ShardMiss: miss, Replica: request.onReplica(conn)})
	return started, end
}

// attemptOutcome reports one finished attempt to the AttemptEnd hook, with
// end, the context beginAttempt returned, and to the routing policy, and
// returns it for the execution loop.
func (s *InternalSessionRuntime) attemptOutcome(request *InternalExecutionRequest, conn *transport.Conn, miss bool, index int, started time.Time, response *transport.InternalResponsePage, err error, consistency cql.Consistency, speculative bool, end context.Context) typedAttemptOutcome {
	var requestID uint64
	if request.InternalLogical != nil {
		requestID = request.InternalLogical.id
	}
	event := routing2.AttemptEvent{AttemptStart: routing2.AttemptStart{RequestID: requestID, SessionID: request.InternalLogical.sessionID(), Page: int(request.page), Attempt: index, Node: connNode(conn), ShardID: connShard(conn), Consistency: consistency, Started: started, Speculative: speculative, Routing: request.routing, ShardMiss: miss, Replica: request.onReplica(conn)}, Err: err, CQLTraceID: responseTraceID(response), TabletHint: responseTabletHint(response)}
	event.Finished = time.Now()
	event.Latency = event.Finished.Sub(started)
	attemptEnded(&event)
	s.countAttemptEnd(request, conn, err)
	request.InternalLogical.endAttempt(end, &event)
	if policy := request.options.InternalProfile.Routing; policy != nil {
		s.Core.ObserveSafely(request.InternalLogical.logContext(), implCluster.HookLearn, event.RequestID, func() { policy.Learn(event) })
	}
	return typedAttemptOutcome{response: response, err: err, conn: conn, event: event, consistency: consistency}
}

// inlineSpeculation is the state a first attempt running on its execution's
// goroutine shares with the speculative attempts its timer starts.
type inlineSpeculation struct {
	timer *time.Timer
	// err is the error of a policy that asked for a negative delay, which
	// ends the execution.
	err     error
	due     time.Time // when timer next starts an attempt, or zero
	first   time.Time // when the page's first attempt started; see speculationDelay
	winner  typedAttemptOutcome
	mu      sync.Mutex
	running bool // the first attempt is still waiting
	won     bool
}

// claimWin records a successful speculative attempt that finished while the
// first attempt still waits, and cancels the page so that the wait ends.
func (sp *inlineSpeculation) claimWin(outcome typedAttemptOutcome, cancelPage context.CancelFunc) bool {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	if !sp.running || sp.won {
		return false
	}
	sp.won, sp.winner = true, outcome
	cancelPage()
	return true
}

// speculationOnly reports whether speculation is all that keeps request off
// the direct path.
func speculationOnly(request *InternalExecutionRequest) bool {
	profile := request.options.InternalProfile
	if profile.Speculation == nil || request.InternalLogical == nil || request.connection != nil {
		return false
	}
	profile.Speculation = nil
	return canUseDirectProfile(profile)
}

// speculationSkip reports why a request of kind, idempotent or not, whose
// speculation policy is set would not speculate, or cql.SpeculationNotSkipped
// when it would.
func speculationSkip(kind cql.StatementKind, idempotent bool) cql.SpeculationSkip {
	switch {
	case kind != cql.OrdinaryStatement:
		return cql.SpeculationSkippedConditional
	case !idempotent:
		return cql.SpeculationSkippedNotIdempotent
	default:
		return cql.SpeculationNotSkipped
	}
}

// requestSpeculationSkip is speculationSkip for request, and
// cql.SpeculationNotSkipped when it has no speculation policy.
func requestSpeculationSkip(request *InternalExecutionRequest) cql.SpeculationSkip {
	if request.options.InternalProfile.Speculation == nil {
		return cql.SpeculationNotSkipped
	}
	return speculationSkip(request.routedKind(), request.isIdempotent())
}

// speculationDelay returns the delay before the speculative attempt that
// follows started attempts, if request speculates. first holds when the
// page's first attempt started; the first call records it. A policy that
// returns a negative delay fails the execution with the error.
func (s *InternalSessionRuntime) speculationDelay(ctx context.Context, request *InternalExecutionRequest, started int, first *time.Time) (time.Duration, bool, error) {
	if request.options.InternalProfile.Speculation == nil || requestSpeculationSkip(request) != cql.SpeculationNotSkipped {
		return 0, false, nil
	}
	perfAdd(2, 1)
	now := time.Now()
	if first.IsZero() {
		*first = now
	}
	p50, p95, p99 := s.LatencyPercentiles()
	delay, ok := request.options.InternalProfile.Speculation.Delay(retry.Speculation{
		Context:         ctx,
		AttemptsStarted: started,
		Elapsed:         now.Sub(*first),
		Routing:         request.routing,
		LatencyP50:      p50,
		LatencyP95:      p95,
		LatencyP99:      p99,
	})
	if !ok {
		return 0, false, nil
	}
	if delay < 0 {
		return 0, false, cqltype.TypeValidation("speculation delay", "negative delay %v", delay)
	}
	perfAdd(3, 1)
	return delay, true, nil
}

// pagePlan builds the routing plan for one page's attempts.
// tablet is the request's tablet, looked up in metadata.
func (s *InternalSessionRuntime) pagePlan(request *InternalExecutionRequest, metadata *routing.MetadataSnapshot, tablet *routing.InternalTabletLookup, direct bool) (routing.QueryPlan, error) {
	policy := request.options.InternalProfile.Routing
	if policy == nil {
		return nil, nil
	}
	if direct {
		storage := new(routing.InternalLazyRoutingPlan)
		if request.query != nil { // the plan lives in the query's storage
			storage = &request.query.routing
		}
		return routePlan(policy, request.routing, metadata, storage, tablet)
	}
	// The general path's plan is looked ahead of on a failed attempt, for
	// retry.Attempt.LastRoute; the lookahead shares the storage's
	// allocation.
	g := new(generalPlan)
	plan, err := routePlan(policy, request.routing, metadata, &g.storage, tablet)
	if err != nil || plan == nil {
		return plan, err
	}
	g.ahead.plan = plan
	return &g.ahead, nil
}

// routePlan returns the plan of the request info describes under policy,
// in m. A request pinned to a host follows the pinned plan without
// consulting the policy; any other first has the policy validated against
// m. A built-in policy's plan uses storage and the request's tablet.
func routePlan(policy routing.RoutingPolicy, info routing2.Info, m *routing.MetadataSnapshot, storage *routing.InternalLazyRoutingPlan, tablet *routing.InternalTabletLookup) (routing.QueryPlan, error) {
	if info.Target.Set {
		return routing.PinnedPlan(info, m, storage), nil
	}
	if err := policy.Validate(m); err != nil {
		return nil, err
	}
	if builtin, ok := policy.(*routing.InternalRoutingPolicy); ok {
		return builtin.InternalPlanWith(info, m, storage, tablet), nil
	}
	return routing.NewPlan(policy, info, m), nil
}

// pinnedUsable reports whether a continuation page may reuse conn.
func pinnedUsable(conn *transport.Conn) bool {
	return conn != nil && !conn.Closed() && (conn.InternalHost == nil || conn.InternalHost.IsUp())
}

// executePage executes one page of request, starting from state.
func (s *InternalSessionRuntime) executePage(ctx context.Context, request *InternalExecutionRequest, state cql.PageState) (*transport.InternalResponsePage, error) {
	page, started := request.InternalLogical.nextPage()
	request.page = page
	response, err := s.executePageAttempts(ctx, request, state)
	if err != nil {
		request.InternalLogical.failPage(started)
		s.describeStatement(err, request)
	}
	return response, err
}

// releasePageContext ends a page's context and frees the query's page
// context slot the page held, if any.
func releasePageContext(cancel context.CancelFunc, busy *queryState) {
	if cancel != nil {
		cancel()
	}
	if busy != nil {
		busy.pageCtxBusy.Store(false)
	}
}

func (s *InternalSessionRuntime) executePageAttempts(ctx context.Context, request *InternalExecutionRequest, state cql.PageState) (*transport.InternalResponsePage, error) {
	direct := canExecuteDirect(request)
	if !direct {
		pageRequest := *request
		pageRequest.responseDest = nil // concurrent attempts cannot share it
		request = &pageRequest         // speculative branches retain this page's routing capture.
	}
	// A deadline context already supplies cancellation for this page's attempts.
	// With no page deadline, retain an independent cancellation scope so a winner
	// still stops speculative siblings without cancelling the logical execution.
	pageTimeout := request.options.InternalProfile.PageTimeout
	// cancel ends the page's context; busy, when set, is the query whose
	// page context this page holds. Both are released by a direct deferred
	// call rather than a closure, which would allocate on every page now
	// that pages have a deadline by default.
	var cancel context.CancelFunc
	var busy *queryState
	deadline, bounded := ctx.Deadline()
	if !direct {
		ctx, cancel = InternalExecutionContext(ctx, pageTimeout)
	} else if pageTimeout > 0 && (!bounded || time.Until(deadline) > pageTimeout) {
		// Pages of one execution normally run one at a time, so the query's
		// page context is reused; it follows the execution context directly.
		// A page that overlaps another (a prefetch racing a close), or one of
		// an execution without a query, takes a context of its own.
		if query := request.query; query != nil && query.pageCtxBusy.CompareAndSwap(false, true) {
			if query.pageCtx == nil {
				query.pageCtx = newExecutionContext()
			}
			ctx, cancel = query.pageCtx.begin(ctx, pageTimeout)
			busy = query
		} else {
			ctx, cancel = InternalExecutionContext(ctx, pageTimeout)
		}
	}
	defer releasePageContext(cancel, busy)
	metadata := s.Core.Metadata()
	request.tabletFeedback = s.Core.CaptureTabletFeedback(request.routing, metadata)
	tablet := lookupRequestTablet(metadata, request)
	request.tabletVersionBlock = tablet.VersionBlock(request.routing)
	if direct && pinnedUsable(request.pinned) {
		// A continuation page goes to the connection that served the previous
		// page; a plan is built only if that attempt has to be retried.
		return s.executePageDirect(ctx, request, state, nil)
	}
	plan, err := s.pagePlan(request, metadata, &tablet, direct)
	if err != nil {
		return nil, err
	}
	if direct {
		return s.executePageDirect(ctx, request, state, plan)
	}
	// pageStarted is when the page's first attempt starts, as the retry
	// policy reads it in retry.Attempt.Elapsed.
	pageStarted := time.Now()
	outcomes := make(chan typedAttemptOutcome)
	type delayedAttempt struct {
		conn        *transport.Conn
		due         time.Time
		consistency cql.Consistency
		miss        bool
	}
	// Retries waiting for their delay, and a timer for the earliest of them.
	// The nil channels disable their receive cases until a retry actually
	// needs a delay. Most pages complete without scheduling any.
	var delayed []delayedAttempt
	var delayTimer *time.Timer
	var delayFired <-chan time.Time
	var closing <-chan struct{}
	armDelay := func() {
		if len(delayed) == 0 {
			delayFired, closing = nil, nil
			return
		}
		due := delayed[0].due
		for _, d := range delayed[1:] {
			if d.due.Before(due) {
				due = d.due
			}
		}
		if delayTimer == nil {
			delayTimer = time.NewTimer(time.Until(due))
		} else {
			delayTimer.Reset(time.Until(due))
		}
		delayFired, closing = delayTimer.C, s.sessionDone()
	}
	aggregate := cql.Result{RequestID: request.InternalLogical.requestID(), SpeculationSkipped: requestSpeculationSkip(request)}
	startedCount, active := 0, 0
	// inflight lists the attempts started on goroutines whose outcome the
	// loop has not received, so that an execution the context ends can
	// report them.
	var inflight []inflightAttempt
	var log attemptLog
	// spec coordinates a first attempt running on this goroutine with the
	// speculative attempts that its timer starts.
	var spec inlineSpeculation
	// launch starts an attempt on conn, whose shard miss is miss, or on a
	// connection it selects when conn is nil.
	launch := func(conn *transport.Conn, miss bool, consistency cql.Consistency, speculative bool) error {
		var err error
		if conn == nil && request.connection != nil {
			conn, miss = request.connection, false
		}
		if conn == nil {
			conn, miss, err = s.Core.SelectTypedConnShard(ctx, request.routing, plan)
			if err != nil {
				return err
			}
		}
		startedCount++
		active++
		index := startedCount
		inflight = append(inflight, inflightAttempt{conn: conn, number: index, consistency: consistency, speculative: speculative, started: time.Now(), miss: miss})
		request.InternalOwner.retain()
		s.countAttempt(request, conn, miss)
		if speculative {
			aggregate.Speculations++
			if request.InternalLogical.tracked() {
				s.speculations.Add(1)
			}
		}
		go func() {
			defer request.InternalOwner.InternalRelease()
			started, end := s.beginAttempt(request, conn, miss, index, consistency, speculative)
			response, err := s.executeTypedAttempt(ctx, conn, request, state, consistency, index, speculative)
			outcome := s.attemptOutcome(request, conn, miss, index, started, response, err, consistency, speculative, end)
			if err == nil && spec.claimWin(outcome, cancel) {
				return
			}
			select {
			case outcomes <- outcome:
			case <-ctx.Done():
				if response != nil {
					response.Owner.Release()
				}
			}
		}()
		return nil
	}
	var firstOutcome *typedAttemptOutcome
	var inline typedAttemptOutcome
	// specDue is when the inline first attempt's speculation timer would
	// next start an attempt, or zero.
	var specDue time.Time
	var won bool
	// ended is set when the page context ended the inline first attempt.
	var ended bool
	if speculationOnly(request) {
		// The first attempt runs on this goroutine. A speculative attempt
		// gets a goroutine of its own only when its timer fires, and stops
		// this wait if it wins.
		consistency := request.options.InternalProfile.Consistency
		conn, miss, err := s.Core.SelectTypedConnShard(ctx, request.routing, plan)
		if err != nil {
			return nil, newExecutionError(err, aggregate, cqlerr.NotExecuted, nil)
		}
		if conn.InternalStreamObserver != nil {
			// A stream-observed connection keeps its attempt on a goroutine.
			if err := launch(conn, miss, consistency, false); err != nil {
				return nil, newExecutionError(err, aggregate, cqlerr.NotExecuted, nil)
			}
		} else {
			// The first delay is asked for before the attempt is sent, so
			// a negative one fails the execution with nothing sent.
			delay, speculates, err := s.speculationDelay(ctx, request, 1, &spec.first)
			if err != nil {
				return nil, newExecutionError(err, aggregate, cqlerr.NotExecuted, nil)
			}
			startedCount, active = 1, 1
			s.countAttempt(request, conn, miss)
			started, end := s.beginAttempt(request, conn, miss, 1, consistency, false)
			// The callback takes spec.mu, so even after a zero delay it runs
			// only once the timer is stored.
			spec.mu.Lock()
			spec.running = true
			if speculates {
				spec.due = started.Add(delay)
				spec.timer = time.AfterFunc(delay, func() {
					spec.mu.Lock()
					defer spec.mu.Unlock()
					if !spec.running || spec.err != nil || request.InternalLogical != nil && request.InternalLogical.ddlCoordinator.Load() != nil {
						return
					}
					spec.due = time.Time{}
					if launch(nil, false, consistency, true) == nil {
						delay, ok, err := s.speculationDelay(ctx, request, startedCount, &spec.first)
						if err != nil {
							// End the first attempt's wait: the execution
							// fails with err.
							spec.err = err
							cancel()
						} else if ok {
							spec.due = time.Now().Add(delay)
							spec.timer.Reset(delay)
						}
					}
				})
			}
			spec.mu.Unlock()
			response, err := s.executeTypedAttempt(ctx, conn, request, state, consistency, 1, false)
			spec.mu.Lock()
			spec.running = false
			if spec.timer != nil {
				spec.timer.Stop()
			}
			won, specDue = spec.won, spec.due
			specErr := spec.err
			spec.mu.Unlock()
			inline = s.attemptOutcome(request, conn, miss, 1, started, response, err, consistency, false, end)
			if specErr != nil {
				// The policy asked for a negative delay: the attempts it
				// left in flight are abandoned, as on a context's end.
				if inline.response != nil {
					inline.response.Owner.Release()
				}
				if won && spec.winner.response != nil {
					spec.winner.response.Owner.Release()
				}
				aggregate.Attempts = startedCount
				log.abandon(specErr, request, inflightAttempt{conn: conn, number: 1, consistency: consistency, started: started, miss: miss})
				for _, a := range inflight {
					log.abandon(specErr, request, a)
				}
				return nil, log.error(specErr, aggregate)
			}
			switch {
			case won && inline.err == nil:
				// Both succeeded before this attempt saw the cancel: keep its
				// response and drop the speculative one.
				if spec.winner.response != nil {
					spec.winner.response.Owner.Release()
				}
				active--
				firstOutcome = &inline
			case won:
				// A speculative attempt won and cancelled the page context,
				// which ended this attempt: the winner is the page's outcome.
				if inline.response != nil {
					inline.response.Owner.Release()
				}
				active--
				inline = spec.winner
				firstOutcome = &inline
			case inline.err != nil && ctx.Err() != nil:
				// The page context (the caller's, or the page timeout) ended
				// the attempt: the loop ends the execution as it does for
				// attempts on goroutines.
				if inline.response != nil {
					inline.response.Owner.Release()
				}
				// It ended without reaching the loop: record it as the
				// loop records a failed attempt.
				active--
				log.fail(inline.err, request, conn, miss, 1, consistency, inline.event.CQLTraceID, false, inline.event.Latency)
				ended = true
			default:
				firstOutcome = &inline
			}
		}
	} else if err := launch(nil, false, request.options.InternalProfile.Consistency, false); err != nil {
		return nil, newExecutionError(err, aggregate, cqlerr.NotExecuted, nil)
	}
	var timer *time.Timer
	var speculate <-chan time.Time
	// arm schedules the next speculative attempt. It returns the error of
	// a policy that asked for a negative delay, which ends the execution.
	arm := func() error {
		if timer != nil {
			timer.Stop()
			timer = nil
		}
		speculate = nil
		delay, ok, err := s.speculationDelay(ctx, request, startedCount, &spec.first)
		if !ok {
			return err
		}
		timer = time.NewTimer(delay)
		speculate = timer.C
		return nil
	}
	// specFailed ends the execution with arm's error; the attempts in
	// flight are abandoned, as on a context's end.
	specFailed := func(err error) (*transport.InternalResponsePage, error) {
		aggregate.Attempts = startedCount
		for _, a := range inflight {
			log.abandon(err, request, a)
		}
		return nil, log.error(err, aggregate)
	}
	if firstOutcome == nil && !ended {
		if err := arm(); err != nil {
			return specFailed(err)
		}
	} else if firstOutcome != nil && !won && !specDue.IsZero() && (startedCount > 1 || firstOutcome.err != nil) {
		// Attempts remain: keep the schedule the inline attempt started.
		timer = time.NewTimer(max(time.Until(specDue), 0))
		speculate = timer.C
	}
	defer func() {
		if timer != nil {
			timer.Stop()
		}
		if delayTimer != nil {
			delayTimer.Stop()
		}
	}()
	var lastErr error
	// contextEnded ends the execution with the context's error.
	contextEnded := func() (*transport.InternalResponsePage, error) {
		aggregate.Attempts = startedCount
		failure := transport.ContextError(ctx)
		// An abandoned in-flight attempt may have been applied.
		for _, a := range inflight {
			log.abandon(failure, request, a)
		}
		if request.InternalLogical != nil {
			if coordinator := request.InternalLogical.ddlCoordinator.Load(); coordinator != nil {
				aggregate.HostID = *coordinator
				failure = schemaChangeFailure(failure)
				log.raise(cqlerr.PartiallyExecuted)
			}
		}
		return nil, log.error(failure, aggregate)
	}
	for {
		var outcome typedAttemptOutcome
		if firstOutcome != nil {
			outcome, firstOutcome = *firstOutcome, nil
		} else {
			received := false
			select {
			case <-ctx.Done():
				return contextEnded()
			case <-closing:
				// A closing session ends the delayed retries instead of
				// launching them.
				delayed = delayed[:0]
				armDelay()
				lastErr = cqlerr.ErrClosed
				if active == 0 {
					return nil, log.error(lastErr, aggregate)
				}
			case now := <-delayFired:
				due := delayed[:0]
				var launchErr error
				for _, pending := range delayed {
					if pending.due.After(now) {
						due = append(due, pending)
						continue
					}
					if err := launch(pending.conn, pending.miss, pending.consistency, false); err != nil {
						launchErr = err
					} else {
						s.countRetry(request)
						aggregate.Retries++
						if err := arm(); err != nil {
							return specFailed(err)
						}
					}
				}
				clear(delayed[len(due):])
				delayed = due
				armDelay()
				if launchErr != nil {
					lastErr = launchErr
					if active == 0 && len(delayed) == 0 {
						return nil, log.error(launchErr, aggregate)
					}
				}
			case <-speculate:
				if request.InternalLogical != nil && request.InternalLogical.ddlCoordinator.Load() != nil {
					speculate = nil
					continue
				}
				if err := launch(nil, false, request.options.InternalProfile.Consistency, true); err == nil {
					if err := arm(); err != nil {
						return specFailed(err)
					}
				} else {
					speculate = nil
				}
			case outcome = <-outcomes:
				received = true
				inflight = removeInflight(inflight, outcome.event.Attempt)
			}
			if !received {
				continue
			}
		}
		{
			active--
			response, attemptErr := outcome.response, outcome.err
			aggregate.Attempts = startedCount
			aggregate.AttemptLatency += outcome.event.Latency
			aggregate.Node = outcome.event.Node
			aggregate.AchievedConsistency = cql.Some(outcome.consistency)
			if response != nil {
				mergeResponseResult(&aggregate, response, cql.CQLTraceRef{HostID: outcome.event.HostID, Page: outcome.event.Page, Attempt: outcome.event.Attempt, Failed: attemptErr != nil, Speculative: outcome.event.Speculative})
			}
			if attemptErr == nil {
				s.recordPage(request, time.Since(pageStarted))
				response.Result = aggregate
				response.Result.FetchedRows = int64(response.RowCount)
				if response.PagingState != nil {
					response.State = cqltype.PageStateOwned(response.PagingState)
				} else {
					response.State = cqltype.CompletePageState()
				}
				return response, nil
			}
			// Automatic post-DDL work cannot cause a successful statement to replay.
			if response != nil && response.SchemaChange() {
				response.Owner.Release()
				log.fail(attemptErr, request, outcome.conn, outcome.event.ShardMiss, outcome.event.Attempt, outcome.consistency, outcome.event.CQLTraceID, outcome.event.Speculative, outcome.event.Latency)
				log.raise(cqlerr.PartiallyExecuted)
				return nil, log.error(schemaChangeFailure(attemptErr), aggregate)
			}
			lastErr = attemptErr
			log.fail(attemptErr, request, outcome.conn, outcome.event.ShardMiss, outcome.event.Attempt, outcome.consistency, outcome.event.CQLTraceID, outcome.event.Speculative, outcome.event.Latency)
			if response != nil {
				response.Owner.Release()
			}
			if ctx.Err() != nil {
				// The context ended before this failure reached the loop. A
				// cancellation, such as Session.Close's, and the failure it
				// causes (the closed connection) can arrive in either order;
				// the cancellation is the cause.
				return contextEnded()
			}
			last := consultsRetryPolicy(request) && lastRoute(plan)
			choice := decideRetry(ctx, request, outcome.conn, outcome.event.ShardMiss, attemptErr, outcome.event.Attempt, outcome.consistency, outcome.event.Started, pageStarted, outcome.event.Speculative, active, startedCount+len(delayed), last)
			// next is the connection a Next decision goes to, nextMiss
			// whether it is to another shard than the request was routed
			// to. It is chosen now, before a delay, so that a plan with no
			// route left stops with the attempt's own error and the Retry
			// hook reports Stop.
			var next *transport.Conn
			var nextMiss bool
			var nextErr error
			if choice.applied.Action == retry.Next && request.connection == nil && checkDecision(choice.applied, attemptErr) == nil {
				if next, nextMiss, nextErr = s.Core.SelectTypedConnShard(ctx, request.routing, plan); nextErr != nil && planExhausted(ctx, nextErr) {
					choice.exhausted()
					nextErr = nil
				}
			}
			choice.report()
			decision := choice.applied
			if decision.Action == retry.Stop {
				if active == 0 && len(delayed) == 0 {
					return nil, log.error(lastErr, aggregate)
				}
				continue
			}
			if err := checkDecision(decision, attemptErr); err != nil {
				return nil, log.error(err, aggregate)
			}
			consistency := outcome.consistency
			if decision.Consistency.Set {
				consistency = decision.Consistency.Value
			}
			if nextErr != nil {
				// The context ended or the session closed while the next
				// connection was chosen.
				lastErr = nextErr
				if active == 0 && len(delayed) == 0 {
					return nil, log.error(lastErr, aggregate)
				}
				continue
			}
			conn, miss := outcome.conn, outcome.event.ShardMiss
			if decision.Action == retry.Next {
				conn, miss = next, nextMiss
			}
			if decision.Delay > 0 {
				perfAdd(5, 1)
				delayed = append(delayed, delayedAttempt{conn: conn, consistency: consistency, due: time.Now().Add(decision.Delay), miss: miss})
				armDelay()
				continue
			}

			if err := launch(conn, miss, consistency, false); err != nil {
				lastErr = err
				if active == 0 {
					return nil, log.error(lastErr, aggregate)
				}
			} else {
				s.countRetry(request)
				aggregate.Retries++
				if err := arm(); err != nil {
					return specFailed(err)
				}
			}
		}
	}
}

// newAttempt validates request for conn and builds its attempt at state in
// w, without the prepared statement, the batch or the parameters template.
// The caller owns w, so an attempt that does not outlive its caller stays
// off the heap.
func (s *InternalSessionRuntime) newAttempt(w *model.AttemptRequest, conn *transport.Conn, request *InternalExecutionRequest, state cql.PageState, consistency cql.Consistency) error {
	opts := &request.options.InternalOptions
	version := conn.InternalWire()
	if !version.QueryKeyspace && request.keyspace != "" && request.keyspace != implCluster.SessionData(s.Core).InternalCfg.Keyspace && !requestQualifiedForKeyspace(request, request.keyspace) {
		return cqltype.TypeValidation("keyspace", "protocol v4 requires the session keyspace")
	}
	if opts.Now != nil && !version.NowInSeconds {
		return cqltype.TypeValidation("now in seconds", "requires protocol v5")
	}
	*w = model.AttemptRequest{TabletVersionBlock: request.tabletVersionBlock, Statement: request.statement, Values: request.InternalValues.Framed, ValueCount: len(request.InternalValues.Cells), Consistency: consistency, PageSize: int(request.options.InternalProfile.PageSize), Keyspace: request.keyspace, Trace: request.cqlTrace, Payload: opts.CustomPayload, ValueNames: valueNames(request), Timeout: request.options.InternalProfile.AttemptTimeout}
	if !version.QueryKeyspace {
		w.Keyspace = ""
	}
	if state.More() {
		w.PagingState = cqltype.PageToken(state)
	}
	if request.options.InternalProfile.SerialConsistency.Set {
		w.SerialConsistency = request.options.InternalProfile.SerialConsistency.Value
	}
	if request.hasTimestamp {
		w.Timestamp = request.timestamp
		w.DefaultTimestamp = true
	}
	return nil
}

// attemptNow calls the request's Now option for attempt number attempt of the
// request's page, and returns the seconds it names since the Unix epoch; it
// is called once per attempt that sends now_in_seconds. A time the protocol's
// int32 cannot hold is a cql.ValidationError of Now, which fails the attempt
// before anything is sent.
func (r *InternalExecutionRequest) attemptNow(attempt int, speculative bool) (int32, error) {
	now := r.options.InternalOptions.Now(routing2.NowInfo{Page: int(r.page), Attempt: attempt, Speculative: speculative})
	seconds := now.Unix()
	if seconds < math.MinInt32 || seconds > math.MaxInt32 {
		return 0, nowRange(now)
	}
	return int32(seconds), nil
}

// nowRange is the error of a Now option that names a time whose seconds since
// the Unix epoch do not fit the protocol's int32.
//
//go:noinline
func nowRange(now time.Time) error {
	return &cql.ValidationError{Field: "Now", Err: fmt.Errorf("%v is outside the seconds since the Unix epoch an int32 holds", now)}
}

// setAttemptNow sets now_in_seconds on w when the request's options have a
// Now.
func (r *InternalExecutionRequest) setAttemptNow(w *model.AttemptRequest, attempt int, speculative bool) error {
	if r.options.InternalOptions.Now == nil {
		return nil
	}
	seconds, err := r.attemptNow(attempt, speculative)
	if err != nil {
		return err
	}
	w.HasNowInSeconds, w.NowInSeconds = true, seconds
	return nil
}

// executeTypedAttempt sends one attempt of request on conn. Its error reports
// the attempt's execution status, a batch's partial application included
// (see partialBatchError).
func (s *InternalSessionRuntime) executeTypedAttempt(ctx context.Context, conn *transport.Conn, request *InternalExecutionRequest, state cql.PageState, consistency cql.Consistency, attempt int, speculative bool) (*transport.InternalResponsePage, error) {
	response, err := s.sendTypedAttempt(ctx, conn, request, state, consistency, attempt, speculative)
	if err != nil && request.batch != nil {
		err = partialBatchError(err, request)
	}
	return response, err
}

// sendTypedAttempt is executeTypedAttempt before its error is marked.
func (s *InternalSessionRuntime) sendTypedAttempt(ctx context.Context, conn *transport.Conn, request *InternalExecutionRequest, state cql.PageState, consistency cql.Consistency, attempt int, speculative bool) (*transport.InternalResponsePage, error) {
	wireRequest := new(model.AttemptRequest)
	if err := s.newAttempt(wireRequest, conn, request, state, consistency); err != nil {
		return nil, err
	}
	if err := request.setAttemptNow(wireRequest, attempt, speculative); err != nil {
		return nil, err
	}
	source := request.source()
	prepared, err := source.onConn(ctx, s, conn, request.InternalValues, false, nil, request.InternalLogical.prepareCaller())
	if err != nil {
		return nil, err
	}
	setPrepared(wireRequest, prepared, conn)
	if request.batch != nil {
		wireRequest.Batch, err = s.prepareBatchAttempt(ctx, conn, request.batch, nil, request.InternalLogical.prepareCaller())
		defer request.batch.releaseAttempt(wireRequest.Batch)
		if err != nil {
			return nil, err
		}
	}
	// After the batch is set, so that a batch takes no template.
	wireRequest.Params = paramsTemplate(request.options, wireRequest, conn.InternalVersion)
	lease := request.InternalOwner.InternalWriterLease(request.InternalValues.Framed)
	defer lease.Release()
	wireRequest.Lease = lease
	// One UNPREPARED repair, or for a batch one per entry: the server names
	// one missing statement per response, and its cache can have evicted
	// several of a batch's statements.
	repairs := 1
	if request.batch != nil {
		repairs = max(1, len(request.batch.entries))
	}
	var repaired []byte
	for repair := 0; repair <= repairs; repair++ {
		observed := source.observe()
		if dest := request.responseDest; dest != nil && prepared != nil {
			// The parser returns these columns for equal result metadata, so
			// that checking the response against them compares identities.
			dest.Columns = prepared.InternalColumns
		}
		response, executeErr := conn.InternalExecuteTypedInto(ctx, wireRequest, request.responseDest)
		if len(wireRequest.PreparedID) > 0 && wireRequest.Batch == nil {
			if s.Core.ApplyTypedFeedbackStamped(ctx, response, request.routing, request.tabletFeedback, conn.InternalFramers.InternalDefaults, request.InternalLogical.requestID(), conn.Address()) {
				s.countTabletHint(request, conn)
			}
		}
		if unprepared, ok := errors.AsType[*cqlerr.UnpreparedError](executeErr); ok && repair < repairs && !bytes.Equal(unprepared.StatementID, repaired) {
			repaired = unprepared.StatementID
			if response != nil {
				response.Owner.Release()
			}
			if source.rejected(unprepared.StatementID, wireRequest.PreparedID) {
				prepared, err = source.onConn(ctx, s, conn, request.InternalValues, true, prepared, request.InternalLogical.prepareCaller())
				if err != nil {
					return nil, err
				}
				setPrepared(wireRequest, prepared, conn)
				continue
			}
			if request.batch != nil {
				if err = s.repairBatch(ctx, conn, request.batch, unprepared.StatementID, request.InternalLogical.prepareCaller()); err != nil {
					return nil, err
				}
				wireRequest.Batch, err = s.prepareBatchAttempt(ctx, conn, request.batch, wireRequest.Batch, request.InternalLogical.prepareCaller())
				if err != nil {
					return nil, err
				}
				continue
			}
			return nil, executeErr
		}
		if executeErr != nil {
			return response, executeErr
		}
		if response == nil {
			return nil, &cql.ProtocolError{Stage: "execute", Err: fmt.Errorf("missing response")}
		}
		if err := selectPreparedResponse(source.prepared(), conn.InternalHostID(), prepared, wireRequest.ResultMetadataID, conn.InternalTracksResultMetadataID(), response, observed); err != nil {
			// Hand the rejected response back with its error, as for a
			// server error: callers record its CQL trace as a failed
			// attempt's and then release it.
			return response, err
		}

		if response.SchemaChange() {
			if request.InternalLogical != nil {
				coordinator := conn.InternalHostID()
				request.InternalLogical.ddlCoordinator.Store(&coordinator)
			}
			config := s.config.Metadata
			if config.AutomaticAgreement {
				if err := s.Core.AwaitV2SchemaAgreementOn(ctx, conn); err != nil {
					return response, err
				}
			}
			if config.AutomaticAgreement && config.RefreshAfterAgreement {
				var refreshErr error
				if response.Keyspace() != "" {
					refreshErr = s.Core.RefreshV2Keyspace(ctx, response.Keyspace())
				} else {
					refreshErr = s.Core.RefreshMetadata(ctx)
				}
				if refreshErr != nil && !errors.Is(refreshErr, implMetadata.InternalErrKeyspaceDoesNotExist) {
					return response, refreshErr
				}
			}
		}
		return response, nil
	}
	return nil, fmt.Errorf("gocql: failed unprepared repair")
}

// schemaChangeFailure returns err, the failure of the automatic schema
// agreement or metadata refresh after a schema change the server applied,
// as a cqlerr.SchemaAgreementError whose Applied is set: the agreement's own
// error, or a new one that wraps err.
func schemaChangeFailure(err error) error {
	if agreement, ok := errors.AsType[*cqlerr.SchemaAgreementError](err); ok {
		agreement.Applied = true
		return err
	}
	return &cqlerr.SchemaAgreementError{Applied: true, Err: err}
}

func (rt *InternalSessionRuntime) forgetPrepareOrder(key prepareCacheKey) {
	order := rt.InternalPrepareOrder[:0]
	for _, old := range rt.InternalPrepareOrder {
		if old != key {
			order = append(order, old)
		}
	}
	clear(rt.InternalPrepareOrder[len(order):])
	rt.InternalPrepareOrder = order
}
func (rt *InternalSessionRuntime) touchPrepare(key prepareCacheKey) {
	rt.forgetPrepareOrder(key)
	rt.InternalPrepareOrder = append(rt.InternalPrepareOrder, key)
}

func InternalExecutionErrorResult(err error) cql.Result {
	if failure, ok := errors.AsType[*ExecutionError](err); ok {
		return failure.Result
	}
	return cql.Result{}
}

// hasCounterColumn reports whether columns, a statement's parameters, include
// a counter: executing the statement is then a counter write.
func hasCounterColumn(columns cql.Columns) bool {
	for i := range columns.Len() {
		if column, _ := columns.At(i); column.Type.Kind() == cql.KindCounter {
			return true
		}
	}
	return false
}

// applyPartition sets the keyspace, table and token of info from the
// execution's Partition option, when set.
func applyPartition(info *routing2.Info, values *Options) {
	part, ok := values.Partition.Get()
	if !ok {
		return
	}
	if part.Keyspace != "" {
		info.Keyspace = part.Keyspace
	}
	info.Table = part.Table
	info.Token = cql.Some(part.Token)
}

// lookupRequestTablet finds the tablet of request's token in m, through its
// prepared statement's placement cache when it has one and the execution
// routes to the statement's own table, not a Partition option's.
func lookupRequestTablet(m *routing.MetadataSnapshot, request *InternalExecutionRequest) routing.InternalTabletLookup {
	if source, ok := request.InternalSource.(preparedSource); ok && source.state != nil && (request.options == nil || !request.options.InternalOptions.Partition.Set) {
		return routing.InternalLookupTabletCached(m, request.routing, &source.state.tabletPlacement)
	}
	return routing.InternalLookupTablet(m, request.routing)
}
