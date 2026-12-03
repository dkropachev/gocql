// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql

import (
	"context"
	"iter"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/execopt"
	implSession "github.com/scylladb/gocql/v2/internal/session"
	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/routing"
)

// Prepared is an immutable typed statement prepared on a session. Share it
// between goroutines and call Exec, Apply, One, Each or All for ordinary
// executions, Run, RunFrom or RunPage for a handle the caller closes, or
// ReadPage or Pages to read pages. A Prepared has no Close obligation.
//
// A nil dst, where a call takes one, means the following:
//
//	Call             nil dst
//	One              reports whether a row exists, decoding it into a new R
//	                 that it discards, so a decode error is still returned;
//	                 rejected with a cql.ValidationError on a conditional
//	                 statement
//	Each             decodes each row into a new R that fn may keep
//	All              yields a new R per row that the loop may keep
//	Rows.All         yields a new R per row that the loop may keep
//	Rows.NextInto    ends iteration with a cql.ValidationError, as Rows.Err
//	                 returns it
//
// The new R of a nil dst has its borrowed fields detached; it costs
// allocations that a reused dst avoids.
//
// Each call ends in options ...execopt.CompiledOptions. The variadic is Go's
// form of an optional parameter: omit it for the session defaults, as in
// p.Exec(ctx, v), or for the defaults of a view made by With, or pass
// exactly one value; a second fails the call with a cql.ValidationError
// whose Field is "options", inside a cqlerr.ExecutionError reporting
// NotExecuted for the calls that execute, as every refusal before sending
// is, and bare from Routing, which sends nothing. The
// options are execopt.CompiledOptions rather than execopt.Options because these
// calls are the hot path: Session.CompileOptions validates, copies and
// resolves the settings once at setup, and each call only passes the frozen
// result.
//
// Session.Prepare makes a Prepared. A zero Prepared has no columns, and its
// methods that execute, batch or make a Worker return a cql.ValidationError.
type Prepared[P, R any] implSession.Prepared[P, R]

func (p *Prepared[P, R]) internal() *implSession.Prepared[P, R] {
	return (*implSession.Prepared[P, R])(p)
}

// Exec executes a statement with no result columns. A statement whose
// prepared metadata has result columns, such as a SELECT, is rejected with a
// cql.ValidationError whose Field is "Exec" before it is sent, at any
// consistency: to run a SERIAL or LOCAL_SERIAL read only to complete the
// Paxos rounds in progress on its partition, call One with a nil dst. A
// conditional statement is rejected the same way: use Apply. Exec is safe
// for concurrent use. At most one execopt.CompiledOptions may be passed.
//
// A failed execution returns its Result alongside the error: the one the
// error's cqlerr.ExecutionError carries, whose CQLTraces lists the trace
// sessions of the attempts that failed, or the zero Result for an error
// that is not one.
func (p *Prepared[P, R]) Exec(ctx context.Context, value P, options ...execopt.CompiledOptions) (cql.Result, error) {
	o, ok := oneOption(options)
	if !ok {
		return tooManyOptionsResult()
	}
	return p.internal().Exec(ctx, value, o)
}

// Apply executes a conditional statement, an INSERT, UPDATE or DELETE with
// IF, and reports whether its condition applied, as Batch.Apply does
// for a conditional batch: it reads only the [applied] column of the first
// row, through cql.CASApplied, whatever R is, and releases the response
// before it returns. The Result is that of the execution, and with an error
// that of the failed execution. A statement known not to be conditional is
// rejected with a cql.ValidationError before it is sent; run it with Exec.
// To read the previous values a failed condition returns, decode the row
// with One and a cql.CASRows decoder. Apply is safe for concurrent use. At
// most one execopt.CompiledOptions may be passed.
func (p *Prepared[P, R]) Apply(ctx context.Context, value P, options ...execopt.CompiledOptions) (bool, cql.Result, error) {
	o, ok := oneOption(options)
	if !ok {
		return tooManyOptionsFound()
	}
	return p.internal().Apply(ctx, value, o)
}

// One decodes the first row into dst, reporting whether a row exists. Further
// rows are ignored; if none exists dst is cleared. Borrowed fields are detached
// before return, while built-in owning fields retain reusable destination
// buffers. The result stays valid after the call. With a nil dst, One decodes
// the row into a new R it discards and so only reports whether a row exists; on a
// conditional statement, which always returns a row, a nil dst is rejected with a cql.ValidationError before
// anything is sent: use Apply. On a conditional statement the reported
// found is therefore always true when One returns no error, whether or not
// the statement applied: it says the server returned the [applied] row,
// not that the condition held or that a previous row exists. Decode with
// cql.CASRows and read CASRow.Applied and CASRow.Previous for those.
// One is safe for concurrent use with independent destinations. At most one
// execopt.CompiledOptions may be passed.
func (p *Prepared[P, R]) One(ctx context.Context, value P, dst *R, options ...execopt.CompiledOptions) (bool, cql.Result, error) {
	o, ok := oneOption(options)
	if !ok {
		return tooManyOptionsFound()
	}
	return p.internal().One(ctx, value, dst, o)
}

// Each decodes every row across all pages into dst and calls fn. Borrowed
// fields are valid only until fn returns; clone any values kept beyond that
// point. Returning StopIteration stops successfully; other callback errors stop iteration and are returned. Each is safe for concurrent
// use with independent destinations. At most one execopt.CompiledOptions may be passed.
// dst is decoded into for every row and passed to fn, the same pointer each
// time: copy a row to keep it. A nil dst decodes each row into a new R with
// its borrowed fields detached, which fn may keep. With cql.ReuseBuffers, or a [cql.RowWithReset] reset that keeps slices,
// []byte fields reuse their capacity, so a slice kept from one call of fn
// aliases the next row's data: keep bytes.Clone(row.Field).
// When the rows run out or the execution fails, Each clears dst, as a false
// Rows.NextInto does, unless the decoder preserves it; a callback that stops
// early, or a call refused before it executes, such as for an invalid
// argument, leaves dst as it was, and a
// row left in it has borrowed fields that expired when Each returned.
func (p *Prepared[P, R]) Each(ctx context.Context, value P, dst *R, fn func(*R) error, options ...execopt.CompiledOptions) (cql.Result, error) {
	o, ok := oneOption(options)
	if !ok {
		return tooManyOptionsResult()
	}
	return p.internal().Each(ctx, value, dst, fn, o)
}

// All iterates every row across all pages, decoding each into dst, as
// Worker.All does. Rows stream page by page; they are not loaded into memory.
// The yielded row is dst, reused for every row, whose borrowed fields are
// valid only until the next iteration, or, when dst is nil, a new R for each
// row with its borrowed fields detached, which the loop may keep. An error is
// yielded once as (nil, err); breaking out of the loop releases the execution.
// A successful run's cql.Result, its warnings, CQL trace and achieved
// consistency, is not available; use Each or Run when the Result matters.
// All is safe for concurrent use with independent destinations. At most one
// execopt.CompiledOptions may be passed.
func (p *Prepared[P, R]) All(ctx context.Context, value P, dst *R, options ...execopt.CompiledOptions) iter.Seq2[*R, error] {
	// All stays small enough to inline, so a range loop over it keeps the
	// iterator and what it captures on the stack.
	return func(yield func(*R, error) bool) { preparedAll(p, ctx, value, dst, options, yield) }
}

func preparedAll[P, R any](p *Prepared[P, R], ctx context.Context, value P, dst *R, options []execopt.CompiledOptions, yield func(*R, error) bool) {
	o, ok := oneOption(options)
	if !ok {
		yield(nil, tooManyOptionsUnsent())
		return
	}
	p.internal().All(ctx, value, dst, o)(yield)
}

// Run returns a cursor over every row across all pages, as Worker.Run does,
// for callers that pull rows or pick each row's destination. The rows hold
// one of the statement's pooled queries until they are closed: close them,
// including on early termination. Session.Close stops rows still open, and
// rows dropped without Close release their query once the garbage collector
// finds them. A failed Run returns rows whose Err is its error and whose
// PageStart is the start state, not the zero Rows, whose PageStart is
// complete. Run is safe for concurrent use; each Rows is not. At most one
// execopt.CompiledOptions may be passed.
func (p *Prepared[P, R]) Run(ctx context.Context, value P, options ...execopt.CompiledOptions) (Rows[R], error) {
	o, ok := oneOption(options)
	if !ok {
		return rowsResult(implSession.Rows[R]{}, tooManyOptionsUnsent(), cql.PageState{})
	}
	rows, err := p.internal().Run(ctx, value, o)
	return rowsResult(rows, err, cql.PageState{})
}

// RunFrom returns a cursor over the rows from the page state names on, as
// Run does from the first page: it prefetches the pages after it as Run
// does. It resumes a scan from a state kept from Rows.PageStart or
// Page.State, after an error or a restart; the statement and value must be
// those the state came from. A complete state returns rows that have none,
// whose PageStart is complete, without sending a request. A failed RunFrom
// returns rows whose Err is its error and whose PageStart is state, so a
// scan that checkpoints PageStart after the call resumes from state again. The rows hold one of the
// statement's pooled queries until they are closed, as Run's do. RunFrom is
// safe for concurrent use; each Rows is not. At most one
// execopt.CompiledOptions may be passed.
func (p *Prepared[P, R]) RunFrom(ctx context.Context, value P, state cql.PageState, options ...execopt.CompiledOptions) (Rows[R], error) {
	o, ok := oneOption(options)
	if !ok {
		return rowsResult(implSession.Rows[R]{}, tooManyOptionsUnsent(), state)
	}
	rows, err := p.internal().RunFrom(ctx, value, state, o)
	return rowsResult(rows, err, state)
}

// RunPage executes one page, resuming from state, as Worker.RunPage does with
// pageSize: zero uses the resolved page size and cql.Unpaged requests the
// whole result. ReadPage fills a page that ScyllaDB returned short, and
// Pages iterates pages with prefetch. It serves stateless pagination from concurrent handlers: keep
// Page.State, not the page, or its Cursor string. A complete state returns an
// empty page whose State is complete, without sending a request, so a client
// that sends the last cursor back reads no rows rather than an error. A
// failed RunPage returns a page whose Err is its error and whose State is
// state. Page.State resumes after the whole page, not after the last row read, so
// request the page size you will serve and read the page to the end; rows
// left unread, which Page.Remaining counts, are skipped by the next page. The
// page holds one of the statement's pooled queries until it is closed, as
// Run's rows do. RunPage is safe for concurrent use; each Page is not. At
// most one execopt.CompiledOptions may be passed.
func (p *Prepared[P, R]) RunPage(ctx context.Context, value P, state cql.PageState, pageSize int, options ...execopt.CompiledOptions) (Page[R], error) {
	size, err := pageSize32(pageSize)
	if err != nil {
		return pageResult[R](nil, err, state)
	}
	o, ok := oneOption(options)
	if !ok {
		return pageResult[R](nil, tooManyOptionsUnsent(), state)
	}
	page, err := p.internal().RunPage(ctx, value, state, size, o)
	return pageResult(page, err, state)
}

// ReadPage reads up to pageSize rows from state for a paginated endpoint and
// returns them with the state after the last of them. ScyllaDB can return a
// page shorter than requested, or empty, while more rows remain; ReadPage
// fills the page, fetching again for the rows still missing, until it has
// pageSize rows or the result is complete. The server never returns more rows than a
// request asks for, so next resumes exactly after the last row returned and
// no row is skipped. The rows are owned copies, with borrowed fields
// detached, and there is nothing to close. res adds up the results of every
// fetch. Each page received counts against the session's paging history
// limits, as for Each, so a server that keeps returning pages without
// progress fails the call.
//
// A complete state returns no rows and a complete next without sending a
// request, so a client that sends the last cursor back reads nothing. A
// failure returns the rows of the pages read in full before it and the
// state that fetches the failed page again, so rows and next stay
// consistent. Hand next to the client with NextSealedCursor, which is empty
// once next is complete:
//
//	state, err := cql.OpenPageState(key, r.FormValue("cursor"), uid)
//	items, next, _, err := listItems.ReadPage(ctx, uid, state, 50)
//	cursor := next.NextSealedCursor(key, uid)
//
// Unlike RunPage's, pageSize must be positive, since zero would mean no rows
// and cql.Unpaged is the most it may be; any other pageSize is rejected with a
// cql.ValidationError whose Field is "pageSize". ReadPage is safe for concurrent
// use. At most one execopt.CompiledOptions may be passed.
func (p *Prepared[P, R]) ReadPage(ctx context.Context, value P, state cql.PageState, pageSize int, options ...execopt.CompiledOptions) (rows []R, next cql.PageState, res cql.Result, err error) {
	if pageSize <= 0 || pageSize > cql.Unpaged {
		err = readPageSizeRange()
		return nil, state, implSession.InternalExecutionErrorResult(err), err
	}
	o, ok := oneOption(options)
	if !ok {
		err = tooManyOptionsUnsent()
		return nil, state, implSession.InternalExecutionErrorResult(err), err
	}
	return p.internal().ReadPage(ctx, value, state, int32(pageSize), o)
}

// Pages iterates the pages of the statement from state, each of the page
// size the options resolve to, as RunPage returns them, for a loop that
// works or checkpoints page by page:
//
//	for page, err := range listItems.Pages(ctx, v, state) {
//		if err != nil {
//			return page.State(), err // fetches the failed page again
//		}
//		for item, err := range page.All(nil) { ... }
//		save(page.State())
//	}
//
// Unlike a loop over RunPage, Pages prefetches as Run does: unless
// execopt.Options.Prefetch is false, it requests the next page, on another
// of the statement's pooled queries, while the loop body reads the current
// one. Each page is closed when the loop body returns for it; its State,
// after the whole page, stays available. A failure is yielded once, with a
// page whose State fetches the failed page again, and ends the iteration.
// Each page received counts against the session's paging history limits, as
// for Each. Breaking out of the loop cancels and discards the page fetched
// ahead. A complete state yields no page. Pages is safe for concurrent use;
// each loop is not. At most one execopt.CompiledOptions may be passed.
func (p *Prepared[P, R]) Pages(ctx context.Context, value P, state cql.PageState, options ...execopt.CompiledOptions) iter.Seq2[Page[R], error] {
	return func(yield func(Page[R], error) bool) {
		o, ok := oneOption(options)
		if !ok {
			yield(pageResult[R](nil, tooManyOptionsUnsent(), state))
			return
		}
		for page, err := range p.internal().Pages(ctx, value, state, o) {
			if !yield(Page[R](implSession.InternalPageHandle(page)), err) {
				return
			}
		}
	}
}

// Worker creates a reusable execution of the statement, owned by one
// goroutine. It provides Run and RunPage, which resumes from a page state, but not
// RunFrom, ReadPage or Pages: use Prepared to resume a cursor and for those
// paging helpers.
// Close it when the goroutine is done with it. Its options are the defaults of
// the view, as made by With, or else the session defaults, as they were when
// Worker was called: write
// p.With(options).Worker() for a worker with options of its own. A view
// whose defaults cannot run, such as defaults that speculate a statement
// that cannot, fails Worker with its cql.ValidationError, the error Err
// returns, as With describes.
func (p *Prepared[P, R]) Worker() (*Worker[P, R], error) {
	q, err := p.internal().DefaultsQuery()
	return (*Worker[P, R])(q), err
}

// Routing reports where an execution of the statement with value and
// options would be routed, without executing it: the keyspace, table, token
// and statement kind, and the consistency, serial consistency, host and shard the options
// resolve to. Pass the token to metadata.Snapshot.Replicas for the candidate
// replicas; Plan returns the routes, in order, that the session would try,
// under the policy the execution would use. The policy may shuffle or
// learn, so neither says which replica serves the execution. Routing takes no pooled
// query and is safe for concurrent use. At most one execopt.CompiledOptions may
// be passed. Options an execution would reject before sending, such as
// options another session compiled, return the same cql.ValidationError;
// a closed session returns cqlerr.ErrClosed.
func (p *Prepared[P, R]) Routing(value P, options ...execopt.CompiledOptions) (routing.Info, error) {
	o, ok := oneOption(options)
	if !ok {
		return routing.Info{}, tooManyOptions()
	}
	return p.internal().Routing(value, o)
}

// Plan returns the routes, in order, that an execution of the statement
// with value and options would try, without executing it: routing.RoutesFor
// of what Routing reports, under the routing policy the execution would
// use, the options' execopt.Options.RoutingPolicy, else the view's defaults', else
// the session's, over the session's current metadata.Snapshot. A request
// that options pin to a host (execopt.Options.Target) follows that host
// alone. The policy may shuffle replicas or learn latencies, so the routes
// can differ from one call, and from one execution, to the next. Pass
// routes[0].Target() to execopt.Options.Target to pin an execution to the
// first route, shard included. It fails as Routing does, and with the
// policy's validation error, as the execution would.
func (p *Prepared[P, R]) Plan(value P, options ...execopt.CompiledOptions) ([]metadata.Route, error) {
	o, ok := oneOption(options)
	if !ok {
		return nil, tooManyOptions()
	}
	return p.internal().Plan(value, o)
}

// With returns a view of p whose calls use defaults in place of the session
// defaults: Exec, Apply, One, Each, All, Run, RunFrom, RunPage, ReadPage,
// Pages, Routing, Plan and Worker. With compiles defaults on p's session, as
// Session.CompileOptions does, once, where the view is made; code that
// holds only a Prepared can thus make a view, and a compile error is the
// view's Err. Options passed to a call are laid over defaults field by field,
// as defaults are laid over the session's defaults: each field the call's
// options set wins, and the fields they leave unset keep the view's. A view
// that speculates and a call that adds execopt.Options.CQLTrace thus run
// with both. The order, lowest first, is the session's defaults, the view's
// fields, then the call's. execopt.Options describes when each field is
// set. The zero execopt.Options makes a view with p's defaults, and a zero
// execopt.CompiledOptions passed to a call counts as none.
//
// Laying options over a view's defaults compiles the combination once and
// keeps it on the view, keyed by the call's execopt.CompiledOptions, for the
// last few options the view was passed. A call that passes options the view
// has seen recently allocates nothing, and one execopt.CompiledOptions shared
// by many views stays cached on each of them. A view passed more distinct
// options than it keeps compiles again for the older ones, so compile
// recurring options once, rather than per call. A combination that is not
// valid fails the call before anything is sent with a cqlerr.ExecutionError
// around the error compiling it would return: for call options another
// session compiled, a cql.ValidationError whose Field is "options". A
// Prefetch laid over an unpaged view, or under an unpaged call, is ignored.
//
// Defaults that cannot run the statement make a view whose every call fails
// before anything is sent, whatever options the call passes: defaults
// Session.CompileOptions would reject, defaults that are not valid laid over
// the view's, and defaults whose execopt.Options.SpeculationPolicy names a policy
// for a statement that cannot speculate, a conditional one or one that is
// not idempotent by the defaults' Idempotent, the statement's or the
// session's. The error is the one Session.CompileOptions returns, or a
// cql.ValidationError. Err, Routing and Worker, which send nothing, return
// it as it is; the calls that execute, Exec, Apply, One, Each, All, Run,
// RunFrom, RunPage, ReadPage and Pages, return a cqlerr.ExecutionError around it whose status
// says nothing was sent. Check Err where the view is made, at startup,
// rather than at its first call. Speculation that comes from the session's
// defaults is not checked: each execution reports why it did not speculate
// in cql.Result.SpeculationSkipped.
//
// With on a view lays defaults over the view's own field by field, as a
// call's options are laid over them, so p.With(a).With(b) is a view of a
// with b laid over it; the order, lowest first, is a, then b, then a call's
// options. A view whose Err is set keeps it in every view made from it by
// With, whatever defaults it passes. For defaults that replace a view's
// whole, call With on the Prepared that Session.Prepare returned, whose
// defaults are the session's.
//
// The view shares p's preparation and its pool of queries: making one costs
// compiling defaults and one small allocation, and neither the view nor p
// needs closing. Keep a view per set of defaults, as a statement read at
// QUORUM in one place and at ONE in another, rather than making one per
// call or passing the options on every call.
//
// A view's defaults do not apply to the members it adds to a batch with
// Batch.Add, Idempotent among them: a batch runs with the options passed to
// Batch.Exec, Batch.Apply or Batch.RunConditional.
func (p *Prepared[P, R]) With(defaults execopt.Options) *Prepared[P, R] {
	o, err := internalOptions(defaults)
	return (*Prepared[P, R])(p.internal().WithValues(o, err))
}

// Err returns why the defaults of a view made by With cannot run the
// statement, a cql.ValidationError, or nil. Every call of such a view fails
// with it, as With describes; Err lets a program find out where the view is
// made. A Prepared that Session.Prepare returned has no error.
func (p *Prepared[P, R]) Err() error { return p.internal().DefaultsError() }

// BindMarkers returns the statement's immutable bind-marker metadata, one
// column per marker, as the server reported it when preparing.
func (p *Prepared[P, R]) BindMarkers() cql.Columns { return p.internal().BindMarkers() }

// Columns returns the result metadata last adopted for the statement: the
// metadata of its preparation, replaced when a re-preparation or a response
// after a schema change reports new columns. An execution's own metadata, which a cursor's
// Columns reports, can be newer.
func (p *Prepared[P, R]) Columns() cql.Columns { return p.internal().Columns() }

// Statement returns a copy of the statement p was prepared from, as
// Session.Prepare was given it; a view made by With returns its Prepared's.
// Its Rows is the decoder to pass to Batch.RunConditional for a batch of
// p's members. A zero Prepared returns the zero statement.
func (p *Prepared[P, R]) Statement() cql.Statement[P, R] { return p.internal().Statement() }

// Info returns the statement's preparation information.
func (p *Prepared[P, R]) Info() PreparedInfo { return PreparedInfo(p.internal().Info()) }
