// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql

import (
	"context"
	"fmt"
	"slices"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/execopt"
	implBinding "github.com/scylladb/gocql/v2/internal/binding"
	implSession "github.com/scylladb/gocql/v2/internal/session"
)

// Query.Batch builds a batch of built writes. Its members are templates, the
// *Write and *WriteReturning[R] that Build returned, and each Execute passes
// the arguments of every member, in the order they were added. Like the other
// builders it is a value, and Build ends it: the built batch is immutable and
// safe for concurrent use, and every Execute sends a batch of its own, so
// batches that run at once share nothing.
//
// What a batch returns follows from its members, as it does for one write. A
// batch of ordinary writes, or of counter updates, returns no rows and is
// built with Build: its Execute returns a cql.Result. A batch with a
// conditional member, a *WriteReturning, reports one [applied] for all its
// members and is built with ReturnsApplied, whose Execute returns the rows of
// the response as CASBatchRows. Build checks that the batch agrees with its
// members, and fails with a cql.ValidationError when a member is conditional
// and ReturnsApplied is missing, when ReturnsApplied has no conditional
// member to report, and when counter updates are mixed with other statements.
// It does not check what the servers disagree on: whether the members touch
// one partition, one table, mixed IF kinds on a row, a timestamp, or an IN.
// The server rejects what it does not accept, and its error is returned
// unchanged.
//
// ScyllaDB and Cassandra answer a conditional batch differently, so read the
// rows through a type that needs neither. ScyllaDB returns one row for each
// member, in the order of the members, with the same [applied] in each, and
// describes the [applied] column when the member is prepared. Cassandra
// returns one [applied] row when the batch applies, and when it does not, a
// row for each row of the partition that failed a condition, not
// necessarily in the order of the members; it describes nothing at prepare
// time, and rejects a row that mixes IF, IF EXISTS and IF NOT EXISTS
// conditions, which ScyllaDB accepts. CASBatchRows.Applied is true only when
// every row says so, on both. A row type R for the existing row is safe only
// when its columns are known: use cql.EmptyRow to read [applied] alone, or
// cql.DynamicRow to read whatever columns come back.

// BatchMember is a built write that a batch takes: a *Write, or a
// *WriteReturning[R] of any R. Its methods are unexported, so only the writes
// of this package are members.
type BatchMember interface {
	// batchInfo returns the member's session and its declared kind: a
	// conditional write, or a counter update. A nil member has no session.
	batchInfo() (session *Session, conditional, counter bool)
	// addMember appends the member with args to b.
	addMember(b *Batch, args []cql.Value) error
}

func (q *Write) batchInfo() (*Session, bool, bool) {
	if q == nil {
		return nil, false, false
	}
	return q.eng.session, false, implBinding.FromPublic(&q.eng.stmt).CounterUpdate
}

func (q *Write) addMember(b *Batch, args []cql.Value) error {
	return engineAddTo(&q.eng, b, args)
}

func (q *WriteReturning[R]) batchInfo() (*Session, bool, bool) {
	if q == nil {
		return nil, false, false
	}
	return q.eng.session, true, false
}

func (q *WriteReturning[R]) addMember(b *Batch, args []cql.Value) error {
	return engineAddTo(&q.eng, b, args)
}

// batchSpec is the immutable state of a batch builder. Its methods return a
// changed copy, never touching the members' slice a caller still holds.
type batchSpec struct {
	session     *Session
	err         error
	members     []BatchMember
	defaults    execopt.Options
	unlogged    bool
	hasDefaults bool
}

func (b batchSpec) add(members []BatchMember) batchSpec {
	b.members = append(slices.Clip(b.members), members...)
	return b
}

func (b batchSpec) withDefaults(defaults execopt.Options) batchSpec {
	defaults.CustomPayload = slices.Clone(defaults.CustomPayload)
	b.defaults, b.hasDefaults = defaults, true
	return b
}

// batchEngine is what a built batch holds, set once at Build.
type batchEngine struct {
	session *Session
	members []BatchMember
	options execopt.CompiledOptions
	kind    cql.BatchKind
}

func errBatch(format string, args ...any) error {
	return &cql.ValidationError{Field: "batch", Err: fmt.Errorf(format, args...)}
}

// build checks the batch against its members and compiles its defaults, once.
// It sends nothing: the members were checked against the server when they were
// built.
func (b batchSpec) build(returnsApplied bool) (batchEngine, error) {
	if b.err != nil {
		return batchEngine{}, b.err
	}
	if b.session == nil {
		return batchEngine{}, errQuerySession()
	}
	if len(b.members) == 0 {
		return batchEngine{}, errBatch("batch has no members: add the writes with Add")
	}
	if len(b.members) > MaxBatchStatements {
		return batchEngine{}, errBatch("batch has %d members, the most is %d", len(b.members), MaxBatchStatements)
	}
	var conditional, counters bool
	for i, m := range b.members {
		session, cond, counter := batchInfoOf(m)
		switch {
		case session == nil:
			return batchEngine{}, errBatch("member %d is not a built write: build it with Build first", i)
		case session != b.session:
			return batchEngine{}, errBatch("member %d belongs to another session", i)
		}
		conditional = conditional || cond
		counters = counters || counter
	}
	counterOnly := counters
	for _, m := range b.members {
		if _, _, counter := batchInfoOf(m); !counter {
			counterOnly = false
		}
	}
	switch {
	case counters && !counterOnly:
		return batchEngine{}, errBatch("counter updates cannot be mixed with other statements in a batch")
	case counters && returnsApplied:
		return batchEngine{}, errBatch("a counter update has no [applied]: remove ReturnsApplied")
	case counters && b.unlogged:
		return batchEngine{}, errBatch("a batch of counter updates is a counter batch: remove Unlogged")
	case conditional && !returnsApplied:
		return batchEngine{}, errBatch("batch contains conditional statements; use ReturnsApplied")
	case !conditional && returnsApplied:
		return batchEngine{}, errBatch("batch is not conditional: it has no member built with ReturnsApplied; remove ReturnsApplied")
	}
	e := batchEngine{session: b.session, members: slices.Clone(b.members)}
	switch {
	case counters:
		e.kind = cql.CounterBatch
	case b.unlogged:
		e.kind = cql.UnloggedBatch
	}
	if b.hasDefaults {
		o, err := b.session.CompileOptions(b.defaults)
		if err != nil {
			return batchEngine{}, err
		}
		e.options = o
	}
	return e, nil
}

// batchInfoOf is m.batchInfo for a nil interface too.
func batchInfoOf(m BatchMember) (*Session, bool, bool) {
	if m == nil {
		return nil, false, false
	}
	return m.batchInfo()
}

// fill builds the batch of one execution into b: every member with its
// arguments, one list for each, in the order of the members.
func (e *batchEngine) fill(b *Batch, args [][]cql.Value) error {
	if len(args) != len(e.members) {
		return errBatch("Execute takes the arguments of each of the %d members, one list each, got %d lists", len(e.members), len(args))
	}
	b.Kind = e.kind
	for i, m := range e.members {
		if err := m.addMember(b, args[i]); err != nil {
			return fmt.Errorf("batch member %d: %w", i, err)
		}
	}
	return nil
}

// Batch starts a batch of built writes; see the notes on Query.Batch above.
// Add the members, then Build it, or declare it conditional with
// ReturnsApplied first.
func (q Query) Batch() BatchBuilder { return BatchBuilder{batchSpec{session: q.session}} }

// BatchBuilder builds a batch of ordinary writes or counter updates. It is a
// value, and each method returns a changed copy. A builder's zero value has no
// session, and its Build fails with a cql.ValidationError.
type BatchBuilder struct{ batchSpec }

// Add appends members, which Build checks to belong to the builder's session.
func (b BatchBuilder) Add(members ...BatchMember) BatchBuilder {
	b.batchSpec = b.add(members)
	return b
}

// Unlogged makes the batch an unlogged one, which skips the batch log. A batch
// is logged otherwise, and a batch of counter updates is a counter batch
// whatever the builder says: Unlogged on it fails Build.
func (b BatchBuilder) Unlogged() BatchBuilder {
	b.unlogged = true
	return b
}

// Options sets the batch's execution defaults, laid over the session's. The
// members' own defaults do not apply to the batch. A BATCH response is one
// page, so the paging options do not apply either.
func (b BatchBuilder) Options(defaults execopt.Options) BatchBuilder {
	b.batchSpec = b.withDefaults(defaults)
	return b
}

// ReturnsApplied declares that the batch has a conditional member and returns
// its rows, with the existing row of each decoded into R, as
// WriteReturningBuilder describes R: cql.EmptyRow to read [applied] alone,
// cql.DynamicRow to read the columns untyped, or a struct whose fields map to
// the columns. The builder keeps its members and defaults.
func (b BatchBuilder) ReturnsApplied[R any]() BatchReturningBuilder[R] {
	return BatchReturningBuilder[R]{b.batchSpec}
}

// Build checks the batch against its members and compiles its defaults,
// once; it sends nothing. A conditional member without ReturnsApplied, and
// counter updates mixed with other statements, fail with a
// cql.ValidationError.
func (b BatchBuilder) Build(ctx context.Context) (*WriteBatch, error) {
	eng, err := b.build(false)
	if err != nil {
		return nil, err
	}
	return &WriteBatch{eng: eng}, nil
}

// WriteBatch is a built batch of ordinary writes or counter updates, which
// returns no rows. It is immutable and safe for concurrent use. The zero
// WriteBatch has no session: every call fails with a cql.ValidationError.
type WriteBatch struct {
	eng batchEngine
}

// Execute sends the batch with the arguments of its members, one list for
// each, in the order they were added, and returns its cql.Result. A batch is
// one request, so it applies in full or not at all as the server's batch
// semantics say; its Result and an error are those of a failed execution, as
// for Write.Execute. The server's refusal of a batch, such as one that spans
// partitions where it may not, is returned unchanged.
func (q *WriteBatch) Execute(ctx context.Context, args ...[]cql.Value) (cql.Result, error) {
	if q == nil || q.eng.session == nil {
		return notSent(errQuerySession())
	}
	var b Batch
	if err := q.eng.fill(&b, args); err != nil {
		return notSent(err)
	}
	return b.Exec(ctx, q.eng.options)
}

// BatchReturningBuilder builds a conditional batch that returns its rows; see
// BatchBuilder.ReturnsApplied. It is a value, and each method returns a
// changed copy. A builder's zero value has no session, and its Build fails
// with a cql.ValidationError.
type BatchReturningBuilder[R any] struct{ batchSpec }

// Add appends members; see BatchBuilder.Add.
func (b BatchReturningBuilder[R]) Add(members ...BatchMember) BatchReturningBuilder[R] {
	b.batchSpec = b.add(members)
	return b
}

// Unlogged makes the batch an unlogged one; see BatchBuilder.Unlogged.
func (b BatchReturningBuilder[R]) Unlogged() BatchReturningBuilder[R] {
	b.unlogged = true
	return b
}

// Options sets the batch's execution defaults; see BatchBuilder.Options.
func (b BatchReturningBuilder[R]) Options(defaults execopt.Options) BatchReturningBuilder[R] {
	b.batchSpec = b.withDefaults(defaults)
	return b
}

// Build checks the batch against its members and compiles its defaults,
// once; it sends nothing. A batch with no conditional member fails with a
// cql.ValidationError whose message says the batch is not conditional, and a
// counter update among the members fails it too.
func (b BatchReturningBuilder[R]) Build(ctx context.Context) (*BatchReturning[R], error) {
	eng, err := b.build(true)
	if err != nil {
		return nil, err
	}
	return &BatchReturning[R]{eng: eng, rows: appliedRows[R]()}, nil
}

// BatchReturning is a built conditional batch that returns its rows. It is
// immutable and safe for concurrent use. The zero BatchReturning has no
// session: every call fails with a cql.ValidationError.
type BatchReturning[R any] struct {
	rows cql.RowDecoder[cql.CASRow[R]]
	eng  batchEngine
}

// Execute sends the batch with the arguments of its members, one list for
// each, in the order they were added, and returns its rows: CASBatchRows
// whose Applied reports whether every row says the batch applied, and whose
// rows each carry the existing row decoded into R, as cql.CASRow describes.
// Which rows come back, and how many, differs between ScyllaDB and Cassandra;
// see the notes on Query.Batch. Close the rows when done: they hold a pooled
// query until then. The Result is that of the execution, and with an error
// that of the failed execution.
func (q *BatchReturning[R]) Execute(ctx context.Context, args ...[]cql.Value) (CASBatchRows[R], cql.Result, error) {
	if q == nil || q.eng.session == nil {
		res, err := notSent(errQuerySession())
		return CASBatchRows[R]{}, res, err
	}
	var b Batch
	if err := q.eng.fill(&b, args); err != nil {
		res, err := notSent(err)
		return CASBatchRows[R]{}, res, err
	}
	rows, err := b.RunConditional(ctx, q.rows, q.eng.options)
	if err != nil {
		return CASBatchRows[R]{}, implSession.InternalExecutionErrorResult(err), err
	}
	return rows, rows.Result(), nil
}
