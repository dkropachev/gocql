// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"bytes"
	"context"
	"fmt"
	"sync/atomic"
	"unsafe"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/binding"
	implCluster "github.com/scylladb/gocql/v2/internal/cluster"
	"github.com/scylladb/gocql/v2/internal/cqltype"
	"github.com/scylladb/gocql/v2/internal/model"
	"github.com/scylladb/gocql/v2/internal/transport"
	"github.com/scylladb/gocql/v2/internal/wire"
	"github.com/scylladb/gocql/v2/routing"
)

// Batch collects statements, each with its values, to send as one CQL
// BATCH request. Prepared.AddToBatch and Query.AddToBatch append a
// statement; Session.ExecBatch and Session.RunConditionalBatch send the batch.
// Statements of several prepared statements and queries may share a batch
// when they belong to one session, and may write tables of several keyspaces.
//
// Appending copies the encoded values into storage the batch owns and reuses:
// once a batch has grown to its working size, appending and Reset allocate
// nothing. The zero Batch is empty, logged and ready to use. A Batch is not
// safe for concurrent use and must not be copied. It may be sent any number of
// times; Reset empties it for the next batch and keeps its Kind.
type Batch struct {
	_       noCopy
	session *implCluster.Core
	// lastQuery is the query of the latest execution, tracked by its
	// generation lastGen.
	lastQuery *queryState
	// rows is the *batchRows[R] of the latest RunBatch, reused by the next
	// RunBatch with the same R once its rows are closed.
	rows    any
	entries []batchEntry
	// values holds the encoded values of every entry back to back.
	values []byte
	// state is the execution state lent to an execution while no earlier
	// one may still read it.
	state   batchState
	routing routing.Info
	// params encodes AddToBatch values straight into values.
	params binding.ParameterBuffer
	// exec is the request Session.ExecBatch admits; admission copies it.
	exec    Bound[cql.EmptyRow]
	lastGen uint64
	// shared reports that an execution no longer tracked may still read
	// entries or values: Reset must abandon them instead of reusing them.
	shared bool
	// notIdempotent reports a member not marked idempotent, which makes
	// the batch not idempotent.
	notIdempotent bool
	// counterMember and plainMember report a member known to update a
	// counter and one known not to (see memberCounterOf), which
	// validateBatch checks against Kind.
	counterMember, plainMember bool
	// Kind is the batch's kind, sent with every execution of the batch. The
	// zero value is LoggedBatch.
	Kind cql.BatchKind
}

// batchEntry is one statement of a batch. Its encoded values are
// values[start:end] of the batch.
type batchEntry struct {
	source     statementSource
	statement  string
	columns    cql.Columns
	start, end int
	count      int
	// kind is the statement's classification when it joined the batch.
	kind cql.StatementKind
}

// memberCounter is what the driver knows, from a batch member's CQL and bind
// markers, of whether the member updates a counter. Only the server knows
// for sure: an UPDATE that adds a literal to a counter has no counter marker.
type memberCounter uint8

const (
	// counterUnknown: the member may or may not update a counter.
	counterUnknown memberCounter = iota
	// counterUpdate: the member binds a counter value, so it updates a
	// counter.
	counterUpdate
	// notCounter: the member is an INSERT, which a counter table rejects.
	notCounter
)

// memberCounterOf returns what statement, a batch member with bind markers
// columns, tells of whether it updates a counter: declaredCounter, the
// member's cql.Statement.WithCounterUpdate, or a counter column among its bind
// markers, which a statement executed without preparation lacks.
func memberCounterOf(statement string, columns cql.Columns, declaredCounter bool) memberCounter {
	switch {
	case declaredCounter || hasCounterColumn(columns):
		return counterUpdate
	case binding.InternalFirstWordIs(statement, "INSERT"):
		return notCounter
	default:
		return counterUnknown
	}
}

// batchState is the batch an execution sends: a snapshot of the
// Batch's entries and values when the execution started.
type batchState struct {
	entries []batchEntry
	values  []byte
	// attempt is the wire batch an attempt lends while attemptBusy is set;
	// a concurrent speculative attempt builds its own.
	attempt     model.TypedBatchRequest
	attemptBusy atomic.Bool
	kind        cql.BatchKind
}

// Len returns the number of statements in the batch.
func (b *Batch) Len() int {
	if b == nil {
		return 0
	}
	return len(b.entries)
}

// Size returns the bytes of the batch's encoded values, length prefixes
// included.
func (b *Batch) Size() int {
	if b == nil {
		return 0
	}
	return len(b.values)
}

// Reset empties the batch, keeping its storage and Kind for the next
// statements. If
// an execution of the batch may still be writing it, which happens after its
// context was cancelled, Reset leaves the storage to that execution instead.
func (b *Batch) Reset() {
	if b.shared || !b.drained() {
		b.entries, b.values = nil, nil
	} else {
		clear(b.entries)
		b.entries, b.values = b.entries[:0], b.values[:0]
	}
	b.session, b.routing, b.shared, b.notIdempotent = nil, routing.Info{}, false, false
	b.counterMember, b.plainMember = false, false
}

// drained reports whether the latest execution of the batch, if any, has
// stopped reading it.
func (b *Batch) drained() bool {
	if q := b.lastQuery; q != nil && q.generation.Load() == b.lastGen {
		q.mu.Lock()
		busy := q.busy
		q.mu.Unlock()
		return !busy
	}
	return true
}

// begin returns the state for an execution of the batch. While an earlier
// execution may still read the batch's state, this one gets its own, and
// the batch's storage is left to the earlier one at the next Reset.
func (b *Batch) begin() *batchState {
	state := &b.state
	if !b.drained() {
		state = new(batchState)
		b.shared = true
	}
	// The wire batch's item storage is kept for the next execution.
	state.kind, state.entries, state.values = b.Kind, b.entries, b.values
	return state
}

// core returns the session of b's members, nil for an empty or nil batch.
func (b *Batch) core() *implCluster.Core {
	if b == nil {
		return nil
	}
	return b.session
}

// request returns the batch's request routing.
func (b *Batch) requestRouting() routing.Info {
	return b.routing
}

// validateBatch checks that batch can be sent on s. A BATCH response is one page
// with no continuation, so paging options do not apply to it and are
// ignored: the options compiled for statements serve batches too.
func validateBatch(s *implCluster.Core, batch *Batch) error {
	if batch == nil {
		return cqltype.TypeValidation("batch", "nil batch")
	}
	if len(batch.entries) == 0 {
		return cqltype.TypeValidation("batch", "empty")
	}
	if kind := batch.Kind; kind != cql.LoggedBatch && kind != cql.UnloggedBatch && kind != cql.CounterBatch {
		return cqltype.TypeValidation("batch kind", "unknown kind")
	}
	if batch.session != s {
		return cqltype.TypeValidation("batch session", "statements belong to another session")
	}
	// The server rejects a counter update in a logged batch, any other
	// write in a counter batch, and a batch that mixes the two; the driver
	// rejects what it knows of them before sending.
	switch {
	case batch.Kind == cql.CounterBatch && batch.plainMember:
		return cqltype.TypeValidation("batch kind", "a cql.CounterBatch takes only counter updates, and a member is an INSERT")
	case batch.Kind == cql.LoggedBatch && batch.counterMember:
		return cqltype.TypeValidation("batch kind", "a logged batch takes no counter update, and a member binds a counter; send counter updates in a cql.CounterBatch")
	case batch.counterMember && batch.plainMember:
		return cqltype.TypeValidation("batch kind", "a batch cannot mix a counter update with an INSERT; send counter updates in a cql.CounterBatch")
	}
	return nil
}

// add appends one statement whose encoded values are values, copying them
// into the batch. r is the statement's routing.
func (b *Batch) add(s *implCluster.Core, source statementSource, statement string, r *routing.Info, idempotent, declaredCounter bool, values model.EncodedValues) error {
	if err := b.admit(s, r); err != nil {
		return err
	}
	start := len(b.values)
	n := int(values.Framed.Len())
	b.values = append(b.values, make([]byte, n)...)
	if _, err := values.Framed.CopyTo(b.values[start:]); err != nil {
		b.values = b.values[:start]
		return err
	}
	b.appendEntry(s, source, statement, r, idempotent, declaredCounter, values, start)
	return nil
}

// addValue encodes value with plan straight into the batch's storage and
// appends the statement. template is the statement's routing; the token is
// computed from the encoded values. b.params keeps viewing the entry's bytes
// until the next add; nothing reads them through it.
func (b *Batch) addValue[P any](s *implCluster.Core, source statementSource, statement string, template *routing.Info, idempotent, declaredCounter bool, plan cql.CompiledParams[P], columns cql.Columns, value P, allowUnset bool) error {
	if err := b.admit(s, template); err != nil {
		return err
	}
	start := len(b.values)
	storage, values, err := b.params.EncodeAppend(plan, columns, value, allowUnset, b.values)
	if err != nil {
		return err
	}
	r := *template
	r.Token, err = source.token(values.Cells)
	if err == nil {
		b.values = storage
		b.appendEntry(s, source, statement, &r, idempotent, declaredCounter, values, start)
	}
	return err
}

// admit checks that a statement of session s with routing r may join b.
func (b *Batch) admit(s *implCluster.Core, r *routing.Info) error {
	if b == nil {
		return cqltype.TypeValidation("batch", "nil batch")
	}
	if len(b.entries) == implCluster.MaxBatchStatements {
		return cqltype.TypeValidation("batch", "full (%d statements)", implCluster.MaxBatchStatements)
	}
	if b.session != nil && b.session != s {
		return cqltype.TypeValidation("batch session", "statements belong to different sessions")
	}
	return nil
}

// appendEntry records a statement whose values are b.values[start:].
func (b *Batch) appendEntry(s *implCluster.Core, source statementSource, statement string, r *routing.Info, idempotent, declaredCounter bool, values model.EncodedValues, start int) {
	counter := memberCounterOf(statement, values.Columns, declaredCounter)
	b.entries = append(b.entries, batchEntry{
		source:    source,
		statement: statement,
		columns:   values.Columns,
		start:     start,
		end:       len(b.values),
		count:     len(values.Cells),
		kind:      r.StatementKind,
	})
	switch counter {
	case counterUpdate:
		b.counterMember = true
	case notCounter:
		b.plainMember = true
	}
	if len(b.entries) == 1 {
		b.routing.StatementKind = cql.OrdinaryStatement
	}
	if !idempotent {
		b.notIdempotent = true
	}
	b.session = s
	// Members may span keyspaces, as a logged batch may. The batch routes by
	// its first member with a token, so its keyspace and table come from that
	// member; until one joins, the first member's keyspace stands in.
	if !b.routing.Token.Set {
		if r.Token.Set {
			b.routing.Token, b.routing.Table = r.Token, r.Table
			if r.Keyspace != "" {
				b.routing.Keyspace = r.Keyspace
			}
		} else if b.routing.Keyspace == "" {
			b.routing.Keyspace = r.Keyspace
		}
	}
	// Every member's kind is resolved before it joins (see
	// binding.ResolveKind), so one conditional member makes the batch
	// conditional and the batch is otherwise ordinary.
	if r.StatementKind == cql.ConditionalStatement {
		b.routing.StatementKind = cql.ConditionalStatement
	}
}

// InternalAddBound appends bound's statement and values to batch.
func InternalAddBound[R any](batch *Batch, s *implCluster.Core, bound *Bound[R]) error {
	if bound == nil || bound.privateStorage.InternalRequest.InternalOwner == nil {
		return cqltype.TypeValidation("batch item", "nil binding")
	}
	request := &bound.privateStorage.InternalRequest
	if state := request.InternalPrepared(); state != nil && state.InternalSession != s {
		return cqltype.TypeValidation("batch session", "prepared statement belongs to another session")
	}
	if err := request.InternalOwner.InternalAdmit(); err != nil {
		return err
	}
	defer request.InternalOwner.InternalRelease()
	return batch.add(s, request.InternalSource, request.statement, &request.routing, request.idempotent, request.hasCounter, request.InternalValues)
}

// queryExec prepares the batch's request for an execution on query q,
// which began its own execution generation for it. Admission copies the
// request into the query's inline request.
func (b *Batch) queryExec(dst *InternalExecutionRequest, q *queryState) {
	state := b.begin()
	b.lastQuery, b.lastGen = q, q.generation.Load()
	*dst = InternalExecutionRequest{InternalOwner: q.owner, query: q, routing: b.requestRouting(), batch: state, hasCounter: b.Kind == cql.CounterBatch || b.counterMember, idempotent: !b.notIdempotent}
}

// batchQueries returns the pool of queries that run rt's batches, created on
// first use. A batch runs on a pooled query, as a prepared statement's
// one-shot call does, so that sending a reused batch allocates nothing.
func (rt *InternalSessionRuntime) batchQueries() (*queryPool[cql.EmptyParams, cql.EmptyRow], error) {
	rt.batchOnce.Do(func() {
		s := rt.Core
		rt.batchPool, rt.batchErr = newQueryPool(s, func(base *queryPoolBase) (*Query[cql.EmptyParams, cql.EmptyRow], error) {
			q := &Query[cql.EmptyParams, cql.EmptyRow]{}
			q.bound.privateStorage.rows = &q.rows
			if err := newQueryState(s, &q.state, q.retire, base); err != nil {
				return nil, err
			}
			q.state.resolved = CompiledOptions{}.resolveFixed(q.state.runtime)
			q.state.execCtx = newExecutionContext()
			return q, nil
		})
	})
	return rt.batchPool, rt.batchErr
}

// beginBatch validates a batch call on s and takes a pooled query that has
// begun an execution for it. The caller releases the query's owner when the
// execution no longer needs it.
func beginBatch(ctx context.Context, s *implCluster.Core, batch *Batch) (*Query[cql.EmptyParams, cql.EmptyRow], error) {
	q, err := beginBatchQuery(ctx, s, batch)
	if err != nil {
		runtimeOf(s).describeBatch(err, batch)
	}
	return q, err
}

func beginBatchQuery(ctx context.Context, s *implCluster.Core, batch *Batch) (*Query[cql.EmptyParams, cql.EmptyRow], error) {
	if err := validateBatch(s, batch); err != nil {
		return nil, notSent(err)
	}
	pool, err := InternalRuntimeFor(s).batchQueries()
	if err != nil {
		return nil, notSent(err)
	}
	return pool.begin(ctx)
}

// sendBatchRows sends batch on s on a pooled query it holds until the rows
// are closed, and returns the batch's storage the rows use.
func sendBatchRows[R any](ctx context.Context, s *implCluster.Core, batch *Batch, decoder cql.RowDecoder[R], options CompiledOptions) (*batchRows[R], Rows[R], error) {
	q, err := beginBatch(ctx, s, batch)
	if err != nil {
		return nil, Rows[R]{}, err
	}
	r := batch.rowsFor(decoder)
	batch.queryExec(&r.bound.privateStorage.InternalRequest, &q.state)
	q.hold()
	rows, err := q.state.runtime.run(ctx, &r.bound, options)
	q.state.owner.InternalRelease()
	if err != nil {
		return nil, Rows[R]{}, err
	}
	return r, r.retag(rows), nil
}

// batchRows is the storage of one RunBatch execution with row type R: its
// request, its result plans and its iterator. A Batch keeps it, so that a
// reused batch sent again with RunBatch allocates nothing.
type batchRows[R any] struct {
	bound  Bound[R]
	plans  InternalResultPlanCache[R]
	holder rowsHolder[R]
	// gen numbers the executions that used holder, so that a handle kept
	// from an earlier one is stale. The pooled query each execution runs
	// on has a generation of its own, which another query can repeat.
	gen  uint64
	used bool
}

// rowsFor returns the storage for a RunBatch of b decoded with decoder. It
// reuses the storage of b's latest RunBatch with the same R once that
// execution's rows are closed, keeping its compiled plans while decoder is
// the same value.
func (b *Batch) rowsFor[R any](decoder cql.RowDecoder[R]) *batchRows[R] {
	r, ok := b.rows.(*batchRows[R])
	if !ok || !r.idle() {
		r = new(batchRows[R])
		r.bound.privateStorage.rows = &r.holder
		r.bound.privateStorage.plans = &r.plans
		b.rows = r
	} else if !sameRowDecoder(r.bound.privateStorage.InternalRows, decoder) {
		r.plans = InternalResultPlanCache[R]{}
	}
	r.bound.privateStorage.InternalRows = decoder
	return r
}

// idle reports whether no rows of r's latest execution are open.
func (r *batchRows[R]) idle() bool {
	if !r.used {
		return true
	}
	rows := &r.holder.rows
	rows.privateStorage.mu.Lock()
	closed := rows.privateStorage.closed
	rows.privateStorage.mu.Unlock()
	return closed
}

// retag gives rows, just created in r's storage, a generation of r's own.
func (r *batchRows[R]) retag(rows Rows[R]) Rows[R] {
	r.used = true
	r.gen++
	rows.impl.gen.Store(r.gen)
	rows.gen = r.gen
	return rows
}

// sameRowDecoder reports whether a and b are the same interface value: the
// same dynamic type and the same data word. A decoder kept in a variable and
// passed again matches; an equal decoder built anew may not, which only
// costs a plan compile. Plain == would panic on decoders that are not
// comparable, such as cql.Row's.
//
// unsafe: every Go interface value is two pointer words, the type (or itab)
// and the data; they are compared, never dereferenced.
func sameRowDecoder[R any](a, b cql.RowDecoder[R]) bool {
	type iface struct{ tab, data unsafe.Pointer }
	return *(*iface)(unsafe.Pointer(&a)) == *(*iface)(unsafe.Pointer(&b))
}

func (e *batchEntry) sourceOrText() statementSource {
	if e.source == nil {
		return cqlText{}
	}
	return e.source
}

func (e *batchEntry) encoded() model.EncodedValues {
	return model.EncodedValues{Columns: e.columns}
}

// prepareBatchAttempt fills the wire batch of one attempt on conn. It
// refills request when given one, and otherwise takes the state's own wire
// batch unless another attempt holds it; the caller releases that with
// releaseAttempt.
func (s *InternalSessionRuntime) prepareBatchAttempt(ctx context.Context, conn *transport.Conn, batch *batchState, request *model.TypedBatchRequest, caller prepareCaller) (*model.TypedBatchRequest, error) {
	if request == nil {
		if batch.attemptBusy.CompareAndSwap(false, true) {
			request = &batch.attempt
		} else {
			request = new(model.TypedBatchRequest)
		}
	}
	request.Kind = batch.kind
	items := request.Items[:0]
	if cap(items) < len(batch.entries) {
		items = make([]model.TypedBatchItem, 0, len(batch.entries))
	}
	for i := range batch.entries {
		entry := &batch.entries[i]
		item := model.TypedBatchItem{Statement: entry.statement, Values: wire.ChainOf(batch.values[entry.start:entry.end]), ValueCount: entry.count}
		prepared, err := entry.sourceOrText().onConn(ctx, s, conn, entry.encoded(), false, nil, caller)
		if err != nil {
			return request, err
		}
		if prepared != nil {
			item.PreparedID = prepared.InternalId
		}
		items = append(items, item)
	}
	request.Items = items
	return request, nil
}

// releaseAttempt returns the state's wire batch if request is it.
func (batch *batchState) releaseAttempt(request *model.TypedBatchRequest) {
	if request == &batch.attempt {
		batch.attemptBusy.Store(false)
	}
}

func (s *InternalSessionRuntime) repairBatch(ctx context.Context, conn *transport.Conn, batch *batchState, id []byte, caller prepareCaller) error {
	for i := range batch.entries {
		entry := &batch.entries[i]
		state := entry.sourceOrText().prepared()
		if state == nil {
			continue
		}
		cached := state.host(conn.InternalHostID())
		if cached != nil && bytes.Equal(cached.InternalId, id) {
			_, err := entry.sourceOrText().onConn(ctx, s, conn, entry.encoded(), true, nil, caller)
			return err
		}
	}
	return &cql.ProtocolError{Stage: "batch unprepared", Err: fmt.Errorf("unknown statement ID")}
}
