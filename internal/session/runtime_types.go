// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"sync/atomic"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/internal/cqltype"
	"github.com/scylladb/gocql/v2/internal/model"
	"github.com/scylladb/gocql/v2/internal/routing"
	"github.com/scylladb/gocql/v2/internal/runtimeerrors"
	"github.com/scylladb/gocql/v2/internal/transport"
	"github.com/scylladb/gocql/v2/internal/wire"
	routing2 "github.com/scylladb/gocql/v2/routing"
)

// inputOwner serializes close against admission. Each admitted operation and
// transport writer has an independent reference; result leases never use it.
//
// The reference count and the closed flag share one atomic word, so admission,
// retention and release take no lock. The transition to zero references runs
// onIdle, and, once closed, the drain callback, as the releasing call's final
// actions.
type inputOwner struct {
	done    chan struct{} // nil for execution owners, which are never waited on
	onDrain func()
	onIdle  func()
	release func() // bound InternalRelease, reused by writer leases
	writer  ownerWriterLease
	state   atomic.Int64 // ownerClosed | reference count
	drained atomic.Bool
}

// ownerWriterLease is an input owner's reusable writer lease. A writer lease
// is never shared: its holders drop it at the final release, so once that
// release finished it can be initialised again. inUse covers the whole
// lease lifetime, including the final release's reads of the lease.
type ownerWriterLease struct {
	owner *inputOwner
	wire.Lease
	inUse atomic.Bool
}

func (w *ownerWriterLease) ReleaseLease() {
	owner := w.owner
	w.inUse.Store(false)
	owner.InternalRelease()
}

const (
	ownerClosed   = int64(1) << 62
	ownerRefsMask = ownerClosed - 1
)

func InternalNewInputOwner() *inputOwner {
	return &inputOwner{done: make(chan struct{})}
}

// resetExecution prepares a reusable execution owner for its next generation.
// The previous generation has drained: its last action was the drain callback,
// which runs after the final release and never touches the owner again.
func (o *inputOwner) resetExecution(onDrain func()) {
	o.state.Store(ownerClosed | 1)
	o.drained.Store(false)
	o.done, o.onDrain, o.onIdle = nil, onDrain, nil
	if o.release == nil {
		o.release = o.InternalRelease
	}
}

// refs reports the current reference count.
func (o *inputOwner) refs() int { return int(o.state.Load() & ownerRefsMask) }

// closed reports whether the owner stopped admitting operations.
func (o *inputOwner) closed() bool { return o.state.Load()&ownerClosed != 0 }

func (o *inputOwner) InternalAdmit() error {
	for {
		v := o.state.Load()
		if v&ownerClosed != 0 {
			return cqlerr.ErrClosed
		}
		if o.state.CompareAndSwap(v, v+1) {
			return nil
		}
	}
}
func (o *inputOwner) retain() { o.state.Add(1) }

// drain retires a closed owner whose last reference is gone, once. The drain
// callback may admit the next generation of a reusable owner, so the caller
// must not touch the owner after invoking it.
func (o *inputOwner) drain() {
	if !o.drained.CompareAndSwap(false, true) {
		return
	}
	drain := o.onDrain
	o.onDrain = nil
	if o.done != nil {
		close(o.done)
	}
	if drain != nil {
		drain()
	}
}
func (o *inputOwner) InternalRelease() {
	var v int64
	for {
		v = o.state.Load()
		if v&ownerRefsMask == 0 {
			// Invariant: every release pairs with a driver-taken reference.
			panic("gocql: unbalanced input owner release")
		}
		if o.state.CompareAndSwap(v, v-1) {
			break
		}
	}
	if v&ownerRefsMask != 1 {
		return
	}
	if o.onIdle != nil {
		o.onIdle()
	}
	if v&ownerClosed != 0 {
		o.drain()
	}
}
func (o *inputOwner) InternalClose() {
	for {
		v := o.state.Load()
		if v&ownerClosed != 0 {
			return
		}
		if o.state.CompareAndSwap(v, v|ownerClosed) {
			if v&ownerRefsMask == 0 {
				o.drain()
			}
			return
		}
	}
}
func (o *inputOwner) InternalWait(ctx context.Context) error {
	done := o.done
	if !o.closed() {
		return cqltype.TypeValidation("binding", "Wait requires Close first")
	}
	select {
	case <-done:
		return nil
	default:
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return transport.ContextError(ctx)
	}
}
func (o *inputOwner) InternalWriterLease(chain wire.Chain) *wire.Lease {
	o.retain()
	// One attempt at a time normally holds the writer lease; a retry whose
	// previous writer still holds it gets a lease of its own.
	if w := &o.writer; w.inUse.CompareAndSwap(false, true) {
		w.owner = o
		wire.InitLease(&w.Lease, chain, w)
		return &w.Lease
	}
	if o.release != nil {
		return wire.NewLease(chain, o.release)
	}
	return wire.NewLease(chain, o.InternalRelease)
}

type InternalExecutionRequest struct {
	InternalSource statementSource // the statement; nil sends InternalStatement as CQL text
	query          *queryState
	// responseDest is query-owned storage for the first page's response on
	// the direct path. It is cleared once that page succeeded, so that
	// continuation and prefetched pages get storage of their own; Each, which
	// releases every page before requesting the next, lends it again.
	responseDest *transport.InternalResponsePage
	// served is the connection whose attempt produced the last direct page;
	// pinned, when set, is where the next page's first attempt goes.
	served, pinned  *transport.Conn
	connection      *transport.Conn
	InternalOwner   *inputOwner
	batch           *batchState
	InternalLogical *logicalExecution
	// options are the request's resolved options: the session's defaults,
	// frozen CompiledOptions or a query's own resolution, all shared, so
	// never changed through the request. An execution that overrides them
	// first takes a copy of its own with ownOptions.
	options        *InternalResolvedOptions
	statement      string
	keyspace       string
	InternalValues model.EncodedValues
	tabletFeedback routing.InternalTabletFeedbackStamp
	routing        routing2.Info
	// timestamp is the client timestamp the request sends when
	// hasTimestamp: its options' own or one admission generated.
	timestamp          int64
	tabletVersionBlock byte
	// hasCounter reports a counter write: a statement with a counter
	// parameter or a counter batch. Counter writes take no client timestamp.
	// It is set when the request is bound, so admission does not scan the
	// values.
	hasCounter   bool
	hasTimestamp bool
	// cqlTrace reports that the request's attempts ask for a CQL trace
	// session: its options' CQLTrace, or its profile's sampler chose it at
	// admission.
	cqlTrace bool
	// page is the 1-based number of the page the request is fetching;
	// executePage numbers each page as it starts.
	page int32
	// idempotent is the statement's cql.Statement.Idempotent, or for a
	// batch whether every member is; Options.Idempotent overrides it.
	idempotent bool
	// serialRead reports a SERIAL or LOCAL_SERIAL read, which admission
	// sets: it runs as a conditional statement does (see routedKind), while
	// routing.StatementKind keeps the statement's own kind for what the
	// caller and the routing policy see.
	serialRead bool
}

// statementKind returns the kind of r's statement the caller sees, in
// routing.Info.StatementKind, ExecutionError.StatementKind and
// retry.Attempt.Routing.StatementKind: the statement's own kind, a SERIAL or
// LOCAL_SERIAL read's included.
func (r *InternalExecutionRequest) statementKind() cql.StatementKind {
	return r.routing.StatementKind
}

// routedKind returns the kind r runs as: ConditionalStatement for a SERIAL
// or LOCAL_SERIAL read, which gets no client timestamp, no speculation and
// a strict shard pin as a conditional statement does, and its own kind
// otherwise.
func (r *InternalExecutionRequest) routedKind() cql.StatementKind {
	if r.serialRead {
		return cql.ConditionalStatement
	}
	return r.routing.StatementKind
}

// isIdempotent reports whether r may run more than once: its options'
// Idempotent when set, else whether its statement or its profile is. The
// profile's Idempotent does not mark a conditional request, a SERIAL read
// included, a statement not known to be ordinary (UnknownStatement) or a
// counter write, which are never safe to replay by default: only the
// statement's own flag or the options' do. A statement's own flag is an
// explicit opt-in: cql.Select sets it, but preparation and unprepared
// binding reject a Select-built statement that is not a SELECT
// (binding.CheckSelectBuilt), so it never marks a write.
func (r *InternalExecutionRequest) isIdempotent() bool {
	if r.options == nil { // refused before its options were resolved
		return r.idempotent
	}
	if o := r.options.InternalOptions.Idempotent; o.Set {
		return o.Value
	}
	if r.idempotent {
		return true
	}
	return r.options.InternalProfile.Idempotent && r.routedKind() == cql.OrdinaryStatement && !r.hasCounter
}

// batchKind returns the kind of batch r sends, unset when r is not a batch.
func (r *InternalExecutionRequest) batchKind() cql.Option[cql.BatchKind] {
	if r.batch == nil {
		return cql.Option[cql.BatchKind]{}
	}
	return cql.Some(r.batch.kind)
}

// partialBatch reports whether r is a batch that a server may apply in part
// before it rejects it as Unavailable or Overloaded: an unlogged or counter
// batch.
func (r *InternalExecutionRequest) partialBatch() bool {
	return r.batch != nil && r.batch.kind != cql.LoggedBatch
}

// ownOptions makes request's options its own to change, for an execution
// that overrides them: a copy in scratch the request's query keeps for its
// executions, or in new storage without a query. The query's next
// execution begins only after this one drained, so it never shares the
// scratch with a running execution.
func (r *InternalExecutionRequest) ownOptions() *InternalResolvedOptions {
	scratch := r.optionsScratch()
	if r.options != scratch {
		*scratch = *r.options
		r.options = scratch
	}
	return scratch
}

// optionsScratch returns storage for options resolved or overridden for one
// execution of r. It is off the default path, so it is not inlined there.
//
//go:noinline
func (r *InternalExecutionRequest) optionsScratch() *InternalResolvedOptions {
	q := r.query
	if q == nil {
		return new(InternalResolvedOptions)
	}
	if q.optionsScratch == nil {
		q.optionsScratch = new(InternalResolvedOptions)
	}
	return q.optionsScratch
}

type ExecutionError = cqlerr.ExecutionError

func newExecutionError(err error, result cql.Result, status cqlerr.ExecutionStatus, attempts []AttemptFailure) *ExecutionError {
	return runtimeerrors.NewExecutionError(err, result, status, attempts)
}
