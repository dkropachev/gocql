// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"slices"
	"strings"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/execopt"
	implBinding "github.com/scylladb/gocql/v2/internal/binding"
	implSession "github.com/scylladb/gocql/v2/internal/session"
)

// Session.Query is the one entry point to queries built from CQL text. Its
// verbs, Select, Insert, Update, Delete, Create, Alter, Drop, Truncate,
// Describe and Raw, each return a builder whose methods return a copy, so a
// builder is an immutable value that a method never changes. Build(ctx) ends a
// builder and is the only place a query touches the session: it scans the text
// once, prepares the statement, checks the declaration against what the
// server reports, and compiles the query's execution defaults. What it
// returns holds nothing that changes afterwards, and needs no lock of its
// own: share it, and call it from many goroutines.
//
// The verb declares what the statement is, so the driver reads its kind from
// the builder, not from the CQL: Select a read; Insert, Update and Delete an
// ordinary write, or with ReturnsApplied a lightweight transaction that
// returns its [applied] row; Update with AsCounterUpdate a counter update;
// Create, Alter, Drop, Truncate,
// Describe and Raw a statement of unknown kind, which the driver sends as it
// sends any statement not known to be ordinary: no client timestamp, no
// speculation, replicas in a fixed order, and not idempotent by the
// session's default. Build scans only the first word of the text, to check it
// against the verb and to refuse USE, and never scans for an IF:
// ReturnsApplied is a declaration, not an inference.
//
// A declaration is checked once at Build wherever the server can confirm it,
// and is the caller's promise where it cannot. A prepared statement that
// ScyllaDB reports as a lightweight transaction, or whose result metadata
// has an [applied] column, must be declared with ReturnsApplied, and one with
// a counter column among its bind markers must be declared a counter update.
// A declared ReturnsApplied that ScyllaDB reports ordinary, or a declared
// counter update with no counter column, fails Build. Cassandra reports
// neither the flag nor the result columns of a lightweight transaction when
// preparing, and an unprepared statement has no metadata at all: a
// lightweight transaction left undeclared there is sent as an ordinary write,
// which the driver notices only afterwards, when the response carries an
// [applied] column and the call returns an error, and a ReturnsApplied on a
// statement that is not conditional fails the same way, on its first
// response. A counter update left undeclared is not recognized.
//
// Arguments are the cql.Value of each bind marker, in order. A query has no
// per-call options and no typed argument lists: a statement that wants typed
// parameters goes through Session.Prepare with cql.ParamsOf.

// Query is the entry point to building queries from CQL text; see
// Session.Query. The zero Query has no session, and every Build of it fails
// with a cql.ValidationError.
type Query struct {
	session *Session
}

// Query returns the entry point to building queries on s. It holds only s,
// and may be copied freely.
func (s *Session) Query() Query { return Query{session: s} }

// spec is the immutable state every builder shares: the session, the text,
// the verbs the text may start with, the mode and the query's execution
// defaults. The first error of a builder chain is kept in err and returned
// by Build.
type spec struct {
	err         error
	session     *Session
	defaults    execopt.Options
	text        string
	verbs       []string
	hasDefaults bool
	unprepared  bool
}

func (q Query) spec(text string, verbs ...string) spec {
	return spec{session: q.session, text: text, verbs: verbs}
}

// withDefaults returns b with defaults replacing its own, copying the payload
// so that the caller may reuse its slice.
func (b spec) withDefaults(defaults execopt.Options) spec {
	defaults.CustomPayload = slices.Clone(defaults.CustomPayload)
	b.defaults, b.hasDefaults = defaults, true
	return b
}

// withPageSize returns b with its defaults' page size set to n, or with the
// error of an n outside 1 to cql.Unpaged, which Build returns.
func (b spec) withPageSize(n int) spec {
	b.defaults.CustomPayload = slices.Clone(b.defaults.CustomPayload)
	b.defaults.PageSize = cql.Some(n)
	b.hasDefaults = true
	if (n < 1 || n > cql.Unpaged) && b.err == nil {
		b.err = &cql.ValidationError{Field: "PageSize", Err: fmt.Errorf("must be 1 to %d (cql.Unpaged), got %d", cql.Unpaged, n)}
	}
	return b
}

// errQuerySession is the error of a query with no session: the zero value of
// a query type, which only Session.Query and Build replace.
func errQuerySession() error {
	return &cql.ValidationError{Field: "session", Err: errors.New("query has no session: make it with Session.Query")}
}

// check is the scan of Build: the text is not empty, it is not USE, which the
// driver does not run, and its first unquoted word is one of the verbs the
// builder takes. It reads the text once, and nothing else of it.
func (b spec) check() error {
	if b.err != nil {
		return b.err
	}
	if b.session == nil {
		return errQuerySession()
	}
	if strings.TrimSpace(b.text) == "" {
		return &cql.ValidationError{Field: "statement", Err: errors.New("empty CQL")}
	}
	first := implBinding.InternalFirstCQLWord(b.text)
	if first == "USE" {
		return cqlerr.ErrUseStmt
	}
	if len(b.verbs) == 0 || slices.Contains(b.verbs, first) {
		return nil
	}
	return &cql.ValidationError{Field: "statement", Err: fmt.Errorf("a %s query takes a %s statement, not %q: use the verb of the statement", b.verbs[0], strings.Join(b.verbs, " or "), first)}
}

// crossCheck is what Build asks of a prepared statement once the server has
// described it.
type crossCheck struct {
	// kind is the declared kind. A server that reports the statement
	// conditional, or with an [applied] result column, contradicts a
	// declaration of ordinary, and one that reports it ordinary contradicts a
	// declaration of conditional.
	kind cql.StatementKind
	// counter reports a declared counter update; checkCounter asks that the
	// bind markers agree with it.
	counter, checkCounter bool
}

// verify checks the declaration of a prepared statement against the server's
// report, once.
func (c crossCheck) verify(p interface {
	ServerKind() cql.StatementKind
	BindMarkers() cql.Columns
	Columns() cql.Columns
}) error {
	server := p.ServerKind()
	switch {
	case c.kind == cql.OrdinaryStatement && (server == cql.ConditionalStatement || returnsApplied(p.Columns())):
		return &cql.ValidationError{Field: "statement", Err: errors.New("statement returns [applied]; use ReturnsApplied")}
	case c.kind == cql.ConditionalStatement && server == cql.OrdinaryStatement:
		return &cql.ValidationError{Field: "statement", Err: errors.New("statement is not conditional: remove ReturnsApplied")}
	}
	if !c.checkCounter {
		return nil
	}
	hasCounter := false
	columns := p.BindMarkers()
	for i := range columns.Len() {
		if column, _ := columns.At(i); column.Type.Kind() == cql.KindCounter {
			hasCounter = true
			break
		}
	}
	switch {
	case c.counter && !hasCounter:
		return &cql.ValidationError{Field: "statement", Err: errors.New("declared AsCounterUpdate, but no bind marker is a counter column: remove AsCounterUpdate()")}
	case !c.counter && hasCounter:
		return &cql.ValidationError{Field: "statement", Err: errors.New("a bind marker is a counter column: build the statement with Update(...).AsCounterUpdate()")}
	}
	return nil
}

// returnsApplied reports whether columns, a prepared statement's result
// columns, lead with the [applied] column of a lightweight transaction.
func returnsApplied(columns cql.Columns) bool {
	first, ok := columns.At(0)
	return ok && first.Name == "[applied]"
}

// explainApplied explains a failed Prepare of a statement declared ordinary:
// a server that lists [applied] among a statement's result columns, as
// ScyllaDB does, makes an ordinary write fail to map them, which says nothing
// of the cause. It prepares text again with a decoder that takes any columns,
// which Build does only after a failure, and returns the error that names
// ReturnsApplied when the result has [applied], or nil when it does not or
// the statement cannot be prepared at all.
func explainApplied(ctx context.Context, b spec, text string) error {
	probe := cql.NewStatement(text, cql.DynamicParams, cql.DynamicRows).WithKind(cql.UnknownStatement)
	p, err := b.session.Prepare(ctx, probe)
	if err != nil || !returnsApplied(p.internal().Columns()) {
		return nil
	}
	return &cql.ValidationError{Field: "statement", Err: errors.New("statement returns [applied]; use ReturnsApplied")}
}

// engine is what a built query holds: the statement, and its prepared handle
// with the query's defaults laid under every call, or, for an unprepared
// query, the compiled defaults. Build sets it once and nothing changes it.
type engine[P, R any] struct {
	session  *Session
	prepared *Prepared[P, R]
	options  execopt.CompiledOptions
	stmt     cql.Statement[P, R]
}

// build is Build: it prepares stmt, checks the declaration against the
// server, and compiles the query's defaults, or, unprepared, only the
// defaults. A failure leaves nothing behind, and Build can run again.
func buildEngine[P, R any](ctx context.Context, b spec, stmt cql.Statement[P, R], check crossCheck) (engine[P, R], error) {
	if err := b.check(); err != nil {
		return engine[P, R]{}, err
	}
	e := engine[P, R]{session: b.session, stmt: stmt}
	if b.unprepared {
		if b.hasDefaults {
			o, err := b.session.CompileOptions(b.defaults)
			if err != nil {
				return engine[P, R]{}, err
			}
			e.options = o
		}
		return e, nil
	}
	p, err := b.session.Prepare(ctx, stmt)
	if err != nil {
		if check.kind == cql.OrdinaryStatement {
			if explained := explainApplied(ctx, b, stmt.CQL); explained != nil {
				return engine[P, R]{}, explained
			}
		}
		return engine[P, R]{}, err
	}
	if err := check.verify(p.internal()); err != nil {
		return engine[P, R]{}, err
	}
	if b.hasDefaults {
		p = p.With(b.defaults)
		if err := p.Err(); err != nil {
			return engine[P, R]{}, err
		}
	}
	e.prepared = p
	return e, nil
}

// notSent returns err as the failure of a call that sent nothing, with its
// result.
func notSent(err error) (cql.Result, error) {
	err = implSession.InternalNotSent(err)
	return implSession.InternalExecutionErrorResult(err), err
}

// ---------------------------------------------------------------- Select

// SelectBuilder builds a read; see Query.Select. It is a value, and each
// method returns a changed copy.
// A builder's zero value has no session, and its Build fails with a
// cql.ValidationError.
type SelectBuilder[R any] struct {
	rows cql.RowDecoder[R]
	spec
}

// Select starts a read with text, a SELECT. The statement is declared
// ordinary and idempotent, which a retry may move to another host and
// speculation may run twice. Its rows are cql.DynamicRow until Returns
// chooses one scalar column.
func (q Query) Select(text string) SelectBuilder[cql.DynamicRow] {
	return SelectBuilder[cql.DynamicRow]{spec: q.spec(text, "SELECT"), rows: cql.DynamicRows}
}

// Unprepared sends the statement as a plain QUERY every time, without
// preparing it, as Session.UnpreparedOne does: argument types come from the
// cql.Value passed, and the declaration is not checked against the server.
func (b SelectBuilder[R]) Unprepared() SelectBuilder[R] {
	b.unprepared = true
	return b
}

// Options sets the query's execution defaults, laid over the session's. It
// replaces the defaults the builder had, PageSize included, so call it before
// PageSize. Policies and hooks in defaults stay shared and must be safe for
// concurrent use. Build compiles them, and returns the error of defaults that
// cannot run the query.
func (b SelectBuilder[R]) Options(defaults execopt.Options) SelectBuilder[R] {
	b.spec = b.withDefaults(defaults)
	return b
}

// PageSize sets the rows per page of the query's defaults, or the whole
// result in one response for cql.Unpaged. An n outside 1 to cql.Unpaged is
// the error Build returns.
func (b SelectBuilder[R]) PageSize(n int) SelectBuilder[R] {
	b.spec = b.withPageSize(n)
	return b
}

// Select is a built read that returns rows of type R, made by
// SelectBuilder.Build. It is immutable and safe for concurrent use. The zero
// Select has no session: every call fails with a cql.ValidationError.
type Select[R any] struct {
	eng engine[[]cql.Value, R]
}

// Build scans the text, prepares the statement unless the builder is
// Unprepared, checks it against the server and compiles the defaults, once,
// and returns the query.
func (b SelectBuilder[R]) Build(ctx context.Context) (*Select[R], error) {
	stmt := cql.Select(b.text, cql.DynamicParams, b.rows).WithKind(cql.OrdinaryStatement)
	eng, err := buildEngine(ctx, b.spec, stmt, crossCheck{kind: cql.OrdinaryStatement})
	if err != nil {
		return nil, err
	}
	return &Select[R]{eng: eng}, nil
}

// One reads the first row, reporting whether one exists. Further rows are
// ignored. The row is detached from the response, and stays valid after the
// call.
func (q *Select[R]) One(ctx context.Context, args ...cql.Value) (R, bool, cql.Result, error) {
	var row R
	found, res, err := q.one(ctx, args, &row)
	if err != nil || !found {
		var zero R
		return zero, false, res, err
	}
	return row, true, res, nil
}

// Status runs the read and returns only its cql.Result: no row is returned.
// It reads the first page, as One does, and decodes its first row into a
// value it discards, so the response is checked against the result metadata
// and a row is not copied out. Use PageSize to bound how many rows the server
// reads; cql.Unpaged asks for the whole result.
func (q *Select[R]) Status(ctx context.Context, args ...cql.Value) (cql.Result, error) {
	_, res, err := q.one(ctx, args, nil)
	return res, err
}

func (q *Select[R]) one(ctx context.Context, args []cql.Value, dst *R) (bool, cql.Result, error) {
	return engineOne(ctx, &q.eng, args, dst)
}

// All iterates every row across all pages. Each row is a new R detached from
// the response, which the loop may keep. An error is yielded once, with the
// zero R; breaking out of the loop releases the execution.
func (q *Select[R]) All(ctx context.Context, args ...cql.Value) iter.Seq2[R, error] {
	return engineAll(ctx, &q.eng, args)
}

// RunPage reads one page, resuming from state, as Prepared.RunPage does: the
// page has the builder's PageSize, where cql.Unpaged requests the whole result,
// and the zero cql.PageState starts at the first row. Keep Page.State, not the
// page, to resume later, from a handler that serves a page at a time or after
// a restart; the state must come from the same statement and arguments. A
// complete state returns an empty page, whose State is complete, without
// sending a request. A failed RunPage returns a page whose Err is its error
// and whose State is state. Page.State resumes after the whole page, so read
// the page to the end, or close it: it holds a query until then. An Unprepared
// query reads the page with a plain QUERY, and still checks its arguments
// before it looks at state. RunPage is safe for concurrent use; each Page is not.
func (q *Select[R]) RunPage(ctx context.Context, state cql.PageState, args ...cql.Value) (Page[R], error) {
	return engineRunPage(ctx, &q.eng, args, state)
}

// Pages iterates the pages from state, each of the builder's PageSize, as
// Prepared.Pages does, for a loop that works or checkpoints page by page; see
// RunPage for the state. A prepared query prefetches the next page while the
// loop body reads the current one, and an Unprepared query reads a page at a
// time, building its throwaway query again for each, and ignoring
// execopt.Options.Prefetch. Each page is closed when the loop body returns for
// it, and its State stays available. A failure is yielded once, with a page
// whose State fetches the failed page again, and ends the iteration. A
// complete state yields no page. Pages is safe for concurrent use; each loop
// is not.
func (q *Select[R]) Pages(ctx context.Context, state cql.PageState, args ...cql.Value) iter.Seq2[Page[R], error] {
	return enginePages(ctx, &q.eng, args, state)
}

// ---------------------------------------------------------------- writes

// InsertBuilder builds an INSERT; see Query.Insert. It has no counter
// marker: a counter table takes no INSERT.
// A builder's zero value has no session, and its Build fails with a
// cql.ValidationError.
type InsertBuilder struct{ spec }

// Insert starts an INSERT with text, declared an ordinary write;
// ReturnsApplied makes it a lightweight transaction (IF NOT EXISTS) that
// returns its [applied] row.
func (q Query) Insert(text string) InsertBuilder { return InsertBuilder{q.spec(text, "INSERT")} }

// ReturnsApplied declares that the statement is a lightweight transaction, and
// that it returns its [applied] row, with the existing row decoded into R:
// whatever the text says, the driver does not scan for an IF. See
// WriteReturningBuilder.
func (b InsertBuilder) ReturnsApplied[R any]() WriteReturningBuilder[R] {
	return WriteReturningBuilder[R]{b.spec}
}

// Unprepared sends the statement as a plain QUERY every time; see
// SelectBuilder.Unprepared.
func (b InsertBuilder) Unprepared() InsertBuilder { b.unprepared = true; return b }

// Options sets the query's execution defaults; see SelectBuilder.Options.
func (b InsertBuilder) Options(defaults execopt.Options) InsertBuilder {
	b.spec = b.withDefaults(defaults)
	return b
}

// Build scans the text, prepares the statement unless the builder is
// Unprepared, checks it against the server and compiles the defaults, once,
// and returns the query.
func (b InsertBuilder) Build(ctx context.Context) (*Write, error) {
	return buildWrite(ctx, b.spec, false)
}

// UpdateBuilder builds an UPDATE; see Query.Update. ReturnsApplied and
// AsCounterUpdate each return a builder without the other: a counter update
// cannot be conditional.
// A builder's zero value has no session, and its Build fails with a
// cql.ValidationError.
type UpdateBuilder struct{ spec }

// Update starts an UPDATE with text, declared an ordinary write.
// ReturnsApplied makes it a lightweight transaction that returns its [applied]
// row; AsCounterUpdate declares an update of a counter column.
func (q Query) Update(text string) UpdateBuilder { return UpdateBuilder{q.spec(text, "UPDATE")} }

// ReturnsApplied declares that the statement is a lightweight transaction, and
// that it returns its [applied] row; see InsertBuilder.ReturnsApplied.
func (b UpdateBuilder) ReturnsApplied[R any]() WriteReturningBuilder[R] {
	return WriteReturningBuilder[R]{b.spec}
}

// AsCounterUpdate declares an update of a counter column, such as
// SET n = n + ?. The driver recognizes one in a prepared statement from the
// counter columns of its bind markers and checks the declaration against them
// at Build; an unprepared statement has none, so the declaration is what tells
// it. A counter update is sent with no client timestamp, is not idempotent by
// the session's default and, as a batch member, belongs in a cql.CounterBatch.
func (b UpdateBuilder) AsCounterUpdate() CounterUpdateBuilder { return CounterUpdateBuilder{b.spec} }

// Unprepared sends the statement as a plain QUERY every time; see
// SelectBuilder.Unprepared.
func (b UpdateBuilder) Unprepared() UpdateBuilder { b.unprepared = true; return b }

// Options sets the query's execution defaults; see SelectBuilder.Options.
func (b UpdateBuilder) Options(defaults execopt.Options) UpdateBuilder {
	b.spec = b.withDefaults(defaults)
	return b
}

// Build scans the text, prepares the statement unless the builder is
// Unprepared, checks it against the server and compiles the defaults, once,
// and returns the query.
func (b UpdateBuilder) Build(ctx context.Context) (*Write, error) {
	return buildWrite(ctx, b.spec, false)
}

// CounterUpdateBuilder builds a counter update; see UpdateBuilder.AsCounterUpdate.
// It has no ReturnsApplied.
// A builder's zero value has no session, and its Build fails with a
// cql.ValidationError.
type CounterUpdateBuilder struct{ spec }

// Unprepared sends the statement as a plain QUERY every time; see
// SelectBuilder.Unprepared.
func (b CounterUpdateBuilder) Unprepared() CounterUpdateBuilder { b.unprepared = true; return b }

// Options sets the query's execution defaults; see SelectBuilder.Options.
func (b CounterUpdateBuilder) Options(defaults execopt.Options) CounterUpdateBuilder {
	b.spec = b.withDefaults(defaults)
	return b
}

// Build scans the text, prepares the statement unless the builder is
// Unprepared, checks that a prepared statement binds a counter column, and
// returns the query.
func (b CounterUpdateBuilder) Build(ctx context.Context) (*Write, error) {
	return buildWrite(ctx, b.spec, true)
}

// DeleteBuilder builds a DELETE; see Query.Delete.
// A builder's zero value has no session, and its Build fails with a
// cql.ValidationError.
type DeleteBuilder struct{ spec }

// Delete starts a DELETE with text, declared an ordinary write; ReturnsApplied
// makes it a lightweight transaction that returns its [applied] row.
func (q Query) Delete(text string) DeleteBuilder { return DeleteBuilder{q.spec(text, "DELETE")} }

// ReturnsApplied declares that the statement is a lightweight transaction, and
// that it returns its [applied] row; see InsertBuilder.ReturnsApplied.
func (b DeleteBuilder) ReturnsApplied[R any]() WriteReturningBuilder[R] {
	return WriteReturningBuilder[R]{b.spec}
}

// Unprepared sends the statement as a plain QUERY every time; see
// SelectBuilder.Unprepared.
func (b DeleteBuilder) Unprepared() DeleteBuilder { b.unprepared = true; return b }

// Options sets the query's execution defaults; see SelectBuilder.Options.
func (b DeleteBuilder) Options(defaults execopt.Options) DeleteBuilder {
	b.spec = b.withDefaults(defaults)
	return b
}

// Build scans the text, prepares the statement unless the builder is
// Unprepared, checks it against the server and compiles the defaults, once,
// and returns the query.
func (b DeleteBuilder) Build(ctx context.Context) (*Write, error) {
	return buildWrite(ctx, b.spec, false)
}

// Write is a built write that returns no rows: an ordinary INSERT, UPDATE or
// DELETE that is not conditional, or a counter update. It has no [applied] to
// read: a conditional statement is built with ReturnsApplied, and Build fails
// for a prepared one the server reports conditional. It is not idempotent
// unless the session's defaults or the query's execopt.Options.Idempotent say
// so, and a counter update never is by default. It is immutable and safe for
// concurrent use. The zero Write has no session: every call fails with a
// cql.ValidationError.
type Write struct {
	eng engine[[]cql.Value, cql.EmptyRow]
}

func buildWrite(ctx context.Context, b spec, counter bool) (*Write, error) {
	stmt := cql.Write(b.text, cql.DynamicParams).WithKind(cql.OrdinaryStatement)
	if counter {
		stmt = stmt.WithCounterUpdate()
	}
	eng, err := buildEngine(ctx, b, stmt, crossCheck{kind: cql.OrdinaryStatement, counter: counter, checkCounter: true})
	if err != nil {
		return nil, err
	}
	return &Write{eng: eng}, nil
}

// Execute sends the write and returns its cql.Result. A failed execution
// returns its Result alongside the error, as Prepared.Exec does.
func (q *Write) Execute(ctx context.Context, args ...cql.Value) (cql.Result, error) {
	return engineExec(ctx, &q.eng, args)
}

// AddTo adds the write with args to batch as a member. A counter update belongs
// in a batch of kind cql.CounterBatch, and any other write in a logged or
// unlogged one; Batch.Exec checks the members against the kind.
func (q *Write) AddTo(batch *Batch, args ...cql.Value) error {
	return engineAddTo(&q.eng, batch, args)
}

// ---------------------------------------------------------------- returns applied

// WriteReturningBuilder builds a lightweight transaction that returns its
// [applied] row, with the existing row decoded into R; see
// InsertBuilder.ReturnsApplied, UpdateBuilder.ReturnsApplied and
// DeleteBuilder.ReturnsApplied. R is cql.EmptyRow to read [applied] alone,
// cql.DynamicRow to read the existing row untyped, or a struct whose fields
// map to its columns. It is a value, and each method returns a changed copy.
// A builder's zero value has no session, and its Build fails with a
// cql.ValidationError.
type WriteReturningBuilder[R any] struct{ spec }

// Unprepared sends the statement as a plain QUERY every time; see
// SelectBuilder.Unprepared.
func (b WriteReturningBuilder[R]) Unprepared() WriteReturningBuilder[R] {
	b.unprepared = true
	return b
}

// Options sets the query's execution defaults; see SelectBuilder.Options. A
// speculation policy fails Build, since a conditional statement cannot
// speculate.
func (b WriteReturningBuilder[R]) Options(defaults execopt.Options) WriteReturningBuilder[R] {
	b.spec = b.withDefaults(defaults)
	return b
}

// WriteReturning is a built lightweight transaction that returns its
// [applied] row. The driver sends it with no client timestamp, tries replicas
// in a fixed order and never speculates it. It is immutable and safe for
// concurrent use. The zero WriteReturning has no session: every call fails
// with a cql.ValidationError.
type WriteReturning[R any] struct {
	eng engine[[]cql.Value, cql.CASRow[R]]
}

// Build scans the text, prepares the statement unless the builder is
// Unprepared, checks that a server that flags lightweight transactions, as
// ScyllaDB does, agrees that it is one, and compiles the defaults, once. A
// prepared statement that is not conditional fails with "statement is not
// conditional".
func (b WriteReturningBuilder[R]) Build(ctx context.Context) (*WriteReturning[R], error) {
	stmt := cql.NewStatement(b.text, cql.DynamicParams, appliedRows[R]()).WithKind(cql.ConditionalStatement)
	eng, err := buildEngine(ctx, b.spec, stmt, crossCheck{kind: cql.ConditionalStatement})
	if err != nil {
		return nil, err
	}
	return &WriteReturning[R]{eng: eng}, nil
}

// Execute sends the statement and returns whether it applied, with the
// existing row the server returned, if any, as cql.CASRow describes: ScyllaDB
// returns the existing row whether or not the statement applied, Cassandra
// only when it did not, so read Previous only when Applied is false. A
// response with no [applied] row, from an unprepared statement that is not
// conditional, is a cql.ValidationError.
func (q *WriteReturning[R]) Execute(ctx context.Context, args ...cql.Value) (cql.CASRow[R], cql.Result, error) {
	return engineCAS(ctx, &q.eng, args)
}

// AddTo adds the statement with args to batch as a member; any conditional member
// makes the batch conditional, which Batch.Apply and Batch.RunConditional send.
// A batch reports one [applied] for all its members, not one for each.
func (q *WriteReturning[R]) AddTo(batch *Batch, args ...cql.Value) error {
	return engineAddTo(&q.eng, batch, args)
}

// ---------------------------------------------------------------- schema

// SchemaBuilder builds a statement that changes the schema or the data
// wholesale: CREATE, ALTER, DROP or TRUNCATE; see Query.Create. It is always
// unprepared, so it has no Unprepared.
// A builder's zero value has no session, and its Build fails with a
// cql.ValidationError.
type SchemaBuilder struct{ spec }

// Create starts a CREATE statement, such as CREATE TABLE, and CREATE ... IF
// NOT EXISTS, which is not a lightweight transaction. DDL is declared of
// unknown kind and not idempotent: execopt.Options.Idempotent in Options
// marks one safe to repeat.
func (q Query) Create(text string) SchemaBuilder { return SchemaBuilder{q.spec(text, "CREATE")} }

// Alter starts an ALTER statement; see Query.Create.
func (q Query) Alter(text string) SchemaBuilder { return SchemaBuilder{q.spec(text, "ALTER")} }

// Drop starts a DROP statement; see Query.Create.
func (q Query) Drop(text string) SchemaBuilder { return SchemaBuilder{q.spec(text, "DROP")} }

// Truncate starts a TRUNCATE statement, which is not a schema change but is
// sent the same way. It can take long: raise execopt.Options.ExecutionTimeout
// and PageTimeout in Options when it does.
func (q Query) Truncate(text string) SchemaBuilder { return SchemaBuilder{q.spec(text, "TRUNCATE")} }

// Options sets the query's execution defaults; see SelectBuilder.Options.
func (b SchemaBuilder) Options(defaults execopt.Options) SchemaBuilder {
	b.spec = b.withDefaults(defaults)
	return b
}

// Schema is a built DDL or TRUNCATE statement. After a statement whose
// response says the schema changed, the session waits for schema agreement and
// refreshes its metadata as configured (config.Builder.WithSchemaChange), as
// it does for any statement; a failure of that wait is a
// *cqlerr.SchemaAgreementError whose Applied is set. It is immutable and safe
// for concurrent use. The zero Schema has no session: Execute fails with a
// cql.ValidationError.
type Schema struct {
	session *Session
	options execopt.CompiledOptions
	stmt    cql.Statement[cql.EmptyParams, cql.EmptyRow]
}

// Build scans the text and compiles the defaults, once, and returns the
// statement. Nothing is prepared, and nothing is sent.
func (b SchemaBuilder) Build(ctx context.Context) (*Schema, error) {
	b.unprepared = true
	if err := b.check(); err != nil {
		return nil, err
	}
	q := &Schema{session: b.session, stmt: cql.Write(b.text, cql.NoParams).WithKind(cql.UnknownStatement)}
	if b.hasDefaults {
		o, err := b.session.CompileOptions(b.defaults)
		if err != nil {
			return nil, err
		}
		q.options = o
	}
	return q, nil
}

// Execute sends the statement and returns its cql.Result. A failed execution
// returns its Result alongside the error, as Session.UnpreparedExec does.
func (q *Schema) Execute(ctx context.Context) (cql.Result, error) {
	if q.session == nil {
		return notSent(errQuerySession())
	}
	return q.session.UnpreparedExec(ctx, q.stmt, cql.NoParams, q.options)
}

// ---------------------------------------------------------------- describe

// DescribeBuilder builds a DESCRIBE statement; see Query.Describe. It is
// always unprepared, so it has no Unprepared.
// A builder's zero value has no session, and its Build fails with a
// cql.ValidationError.
type DescribeBuilder struct{ spec }

// Describe starts a DESCRIBE statement, such as DESCRIBE KEYSPACE ks, which
// returns rows of dynamic columns. Only servers that implement DESCRIBE as a
// statement answer it, and any other fails with the server's error: cqlsh's
// DESCRIBE is not CQL. The statement is declared of unknown kind and
// idempotent. DESC is accepted as the first word too.
func (q Query) Describe(text string) DescribeBuilder {
	return DescribeBuilder{q.spec(text, "DESCRIBE", "DESC")}
}

// Options sets the query's execution defaults; see SelectBuilder.Options.
func (b DescribeBuilder) Options(defaults execopt.Options) DescribeBuilder {
	b.spec = b.withDefaults(defaults)
	return b
}

// PageSize sets the rows per page; see SelectBuilder.PageSize.
func (b DescribeBuilder) PageSize(n int) DescribeBuilder {
	b.spec = b.withPageSize(n)
	return b
}

// Describe is a built DESCRIBE statement. It is immutable and safe for
// concurrent use. The zero Describe has no session: every call fails with a
// cql.ValidationError.
type Describe struct {
	session *Session
	options execopt.CompiledOptions
	stmt    cql.Statement[cql.EmptyParams, cql.DynamicRow]
}

// Build scans the text and compiles the defaults, once, and returns the
// statement. Nothing is prepared, and nothing is sent.
func (b DescribeBuilder) Build(ctx context.Context) (*Describe, error) {
	b.unprepared = true
	if err := b.check(); err != nil {
		return nil, err
	}
	q := &Describe{session: b.session, stmt: cql.NewStatement(b.text, cql.NoParams, cql.DynamicRows).WithKind(cql.UnknownStatement).WithIdempotent(true)}
	if b.hasDefaults {
		o, err := b.session.CompileOptions(b.defaults)
		if err != nil {
			return nil, err
		}
		q.options = o
	}
	return q, nil
}

// One reads the first row, reporting whether one exists. The row is detached
// from the response.
func (q *Describe) One(ctx context.Context) (cql.DynamicRow, bool, cql.Result, error) {
	if q.session == nil {
		res, err := notSent(errQuerySession())
		return cql.DynamicRow{}, false, res, err
	}
	var row cql.DynamicRow
	found, res, err := q.session.UnpreparedOne(ctx, q.stmt, cql.NoParams, &row, q.options)
	if err != nil || !found {
		return cql.DynamicRow{}, false, res, err
	}
	return row, true, res, nil
}

// All iterates every row. Each row is detached from the response, which the
// loop may keep. An error is yielded once, with the zero row.
func (q *Describe) All(ctx context.Context) iter.Seq2[cql.DynamicRow, error] {
	return func(yield func(cql.DynamicRow, error) bool) {
		if q.session == nil {
			yield(cql.DynamicRow{}, implSession.InternalNotSent(errQuerySession()))
			return
		}
		for row, err := range q.session.UnpreparedAll(ctx, q.stmt, cql.NoParams, nil, q.options) {
			if err != nil {
				yield(cql.DynamicRow{}, err)
				return
			}
			if !yield(*row, nil) {
				return
			}
		}
	}
}

// ---------------------------------------------------------------- raw

// RawBuilder builds a statement of any kind; see Query.Raw.
// A builder's zero value has no session, and its Build fails with a
// cql.ValidationError.
type RawBuilder struct{ spec }

// Raw starts a statement of any text but USE, which is refused, with nothing
// declared about it: its kind is unknown, so the driver sends it with no
// client timestamp, no speculation, replicas in a fixed order, and not
// idempotent by the session's default, and its rows are dynamic. It is the way
// out for statements the verbs do not name: a BEGIN BATCH, a GRANT, text a user
// typed. It is the caller's to keep safe: values go in bind markers, never
// into the text. A statement run once is simplest with Query.Do.
func (q Query) Raw(text string) RawBuilder { return RawBuilder{q.spec(text)} }

// Unprepared sends the statement as a plain QUERY every time; see
// SelectBuilder.Unprepared.
func (b RawBuilder) Unprepared() RawBuilder { b.unprepared = true; return b }

// Options sets the query's execution defaults; see SelectBuilder.Options.
func (b RawBuilder) Options(defaults execopt.Options) RawBuilder {
	b.spec = b.withDefaults(defaults)
	return b
}

// PageSize sets the rows per page; see SelectBuilder.PageSize.
func (b RawBuilder) PageSize(n int) RawBuilder {
	b.spec = b.withPageSize(n)
	return b
}

// Raw is a built statement of any kind. It is immutable and safe for
// concurrent use. The zero Raw has no session: Execute fails with a
// cql.ValidationError.
type Raw struct {
	eng engine[[]cql.Value, cql.DynamicRow]
}

// Build scans the text, prepares the statement unless the builder is
// Unprepared, and compiles the defaults, once, and returns the query.
func (b RawBuilder) Build(ctx context.Context) (*Raw, error) {
	stmt := cql.NewStatement(b.text, cql.DynamicParams, cql.DynamicRows).WithKind(cql.UnknownStatement)
	eng, err := buildEngine(ctx, b.spec, stmt, crossCheck{kind: cql.UnknownStatement})
	if err != nil {
		return nil, err
	}
	return &Raw{eng: eng}, nil
}

// Execute sends the statement and returns its Response, whose rows, if it
// returned any, are read from it. Close the Response, also when it has no rows:
// it holds the execution until then.
func (q *Raw) Execute(ctx context.Context, args ...cql.Value) (Response, error) {
	e := &q.eng
	switch {
	case e.session == nil:
		return Response{}, implSession.InternalNotSent(errQuerySession())
	case e.prepared == nil:
		rows, release, err := e.session.internal().UnpreparedRun(ctx, internalStatement(e.stmt), args, implSession.CompiledOptions(e.options))
		if err != nil {
			return Response{}, err
		}
		return Response{rows: Rows[cql.DynamicRow](rows), release: release}, nil
	default:
		rows, err := e.prepared.Run(ctx, args, execopt.Defaults)
		if err != nil {
			rows.Close()
			return Response{}, err
		}
		return Response{rows: rows}, nil
	}
}

// Do runs text once, unprepared, as Raw(text).Unprepared().Build(ctx) and
// Execute do, for a statement whose text is decided at run time. Close the
// Response.
func (q Query) Do(ctx context.Context, text string, args ...cql.Value) (Response, error) {
	raw, err := q.Raw(text).Unprepared().Build(ctx)
	if err != nil {
		return Response{}, err
	}
	return raw.Execute(ctx, args...)
}

// ResponseKind says what a Response carries.
type ResponseKind uint8

// Response kinds, taken from the response: a statement whose result has
// columns returned rows.
const (
	// VoidResponse is a response with no rows: a write, or DDL. A schema
	// change is void here, as the response carries it to the driver, which
	// has already waited for schema agreement when configured to.
	VoidResponse ResponseKind = iota
	// RowsResponse is a response whose result has columns, though it may
	// hold no row.
	RowsResponse
)

// String returns the kind name.
func (k ResponseKind) String() string {
	switch k {
	case VoidResponse:
		return "void"
	case RowsResponse:
		return "rows"
	default:
		return fmt.Sprintf("ResponseKind(%d)", uint8(k))
	}
}

// Response is the outcome of Raw.Execute and Query.Do: the execution's
// Result and, if the statement returned rows, its dynamic rows. It holds the
// execution, a pooled query for a prepared statement or a throwaway one for an
// unprepared statement, until Close releases it; a Response that is not closed
// is released only when the garbage collector finds its rows. It must not be
// used concurrently. The zero Response is void and empty.
type Response struct {
	release func()
	rows    Rows[cql.DynamicRow]
}

// Kind reports what the response carries: RowsResponse when its result has
// columns, else VoidResponse.
func (r Response) Kind() ResponseKind {
	if r.rows.Columns().Len() != 0 {
		return RowsResponse
	}
	return VoidResponse
}

// Columns returns the result's columns, empty for a void response.
func (r Response) Columns() cql.Columns { return r.rows.Columns() }

// Result returns the execution's result so far, as Rows.Result does.
func (r Response) Result() cql.Result { return r.rows.Result() }

// All iterates the rows across all pages. Each row is detached from the
// response, which the loop may keep. An error is yielded once, with the zero
// row. The response is closed when the loop ends, early or not.
func (r Response) All() iter.Seq2[cql.DynamicRow, error] {
	return func(yield func(cql.DynamicRow, error) bool) {
		defer r.Close()
		for row, err := range r.rows.All(nil) {
			if err != nil {
				yield(cql.DynamicRow{}, err)
				return
			}
			if !yield(*row, nil) {
				return
			}
		}
	}
}

// Err returns the terminal error of the response, if any.
func (r Response) Err() error { return r.rows.Err() }

// Close releases the execution. It is idempotent and returns the error that
// ended the rows, if any.
func (r Response) Close() error {
	err := r.rows.Close()
	if r.release != nil {
		r.release()
	}
	return err
}
