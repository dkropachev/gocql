// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"errors"
	"iter"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/internal/codec"
	"github.com/scylladb/gocql/v2/internal/cqltype"
	"github.com/scylladb/gocql/v2/internal/paging"
	"github.com/scylladb/gocql/v2/internal/transport"
	"github.com/scylladb/gocql/v2/internal/wire"
)

// eachScratch holds the row cursor and reader that a decoder receives by
// pointer. A Query embeds one, so its executions allocate neither.
type eachScratch struct {
	reader cql.RowReader
	cursor wire.Cursor
	// preserves records that the last page's plan keeps the destination
	// when iteration ends (codec.PreservesRowDestination), as Rows do.
	preserves bool
}

// nilEachCallback reports Each's nil callback. It stays out of line: building
// the error inside Query.Each slows its row loop by about 1.4%.
//
//go:noinline
func nilEachCallback() (cql.Result, error) {
	err := notSent(cqltype.TypeValidation("row callback", "nil callback"))
	return InternalExecutionErrorResult(err), err
}

// errStopEach ends Each early without reporting an error.
var errStopEach = errors.New("gocql: stop iteration")

// StopIteration ends an Each callback successfully. It is recognized only as a
// callback result, before request observers and error metrics are notified.
// Returning a wrapped StopIteration has the same effect; joined errors remain
// failures so that stopping cannot hide another cause.
var StopIteration = errors.New("gocql: stop iteration successfully")

func isStopIteration(err error) bool {
	for err != nil {
		if err == StopIteration { //nolint:errorlint // single-error Unwrap chain only: errors.Is would also match inside joined errors
			return true
		}
		wrapper, ok := err.(interface{ Unwrap() error })
		if !ok {
			return false
		}
		err = wrapper.Unwrap()
	}
	return false
}

// each decodes every row into dst, calling fn after each, or stops after the
// first row when fn is nil. A nil dst decodes each row into a new R.
func (rt *InternalSessionRuntime) each[R any](ctx context.Context, b *Bound[R], options CompiledOptions, dst *R, fn func(*R) error, scratch *eachScratch) (bool, cql.Result, error) {
	if b == nil {
		return false, cql.Result{}, notSent(cqltype.TypeValidation("binding", "nil binding"))
	}
	if fn == nil && dst == nil && b.privateStorage.InternalRequest.routing.StatementKind == cql.ConditionalStatement {
		return rt.conditionalExists(&b.privateStorage.InternalRequest)
	}
	runctx, cancel, request, err := rt.admit(ctx, b, options)
	if err != nil {
		return false, InternalExecutionErrorResult(err), err
	}
	if fn == nil {
		onePageSize(request)
	}
	found, result, err := rt.eachPage(runctx, b, request, dst, fn, scratch)
	*scratch = eachScratch{} // drop response references
	cancel()
	request.InternalLogical.InternalFinish(result, err)
	request.InternalLogical.releaseInput()
	return found, result, err
}

// onePageRows is the page size One sends when its options set none: it reads
// one row, so a larger page only makes the server read rows One discards.
const onePageRows = 2

// onePageSize gives the request of One the page size it sends: the one its
// call's or view's options set, or else the resolved page size capped at
// onePageRows, an unpaged one included.
func onePageSize(request *InternalExecutionRequest) {
	size, ok := oneRequestPageSize(request.options)
	if !ok {
		return
	}
	shared := request.options
	own := request.ownOptions()
	own.InternalProfile.PageSize = size
	if own != shared {
		// The copy keeps the parameters blocks encoded for One.
		own.templates, own.oneTemplates = shared.oneTemplates, nil
	} else {
		own.templates, own.oneTemplates = nil, nil
	}
}

// oneRequestPageSize returns the page size One sends with options resolved,
// and false when it is the resolved one.
func oneRequestPageSize(resolved *InternalResolvedOptions) (int32, bool) {
	if resolved.InternalOptions.PageSize != 0 {
		return 0, false
	}
	if size := resolved.InternalProfile.PageSize; size > 0 && size <= onePageRows {
		return 0, false
	}
	return onePageRows, true
}

// conditionalExists rejects One with a nil destination on a conditional
// statement before it is sent: every conditional write returns a row, so
// whether one exists says nothing of whether the write applied. It stays out
// of line, off One's path.
//
//go:noinline
func (rt *InternalSessionRuntime) conditionalExists(request *InternalExecutionRequest) (bool, cql.Result, error) {
	err := notSent(cqltype.TypeValidation("destination", "One with a nil destination on a conditional statement reports a row, not whether it applied; use Apply"))
	rt.describeStatement(err, request)
	return false, InternalExecutionErrorResult(err), err
}

func (rt *InternalSessionRuntime) eachPage[R any](ctx context.Context, b *Bound[R], request *InternalExecutionRequest, dst *R, fn func(*R) error, scratch *eachScratch) (bool, cql.Result, error) {
	plans := b.privateStorage.plans
	if plans == nil {
		plans = &InternalResultPlanCache[R]{}
	}
	// Each and All prefetch as Rows do: while fn reads one page, the next
	// is requested, so at most one page is in flight. One reads one row.
	prefetch := fn != nil && request.options.InternalProfile.Prefetch != 0
	var next *eachFetch
	defer func() {
		if next != nil {
			next.stop()
		}
	}()
	if fn != nil && dst != nil {
		// Rows that run out or fail clear dst, as a false Rows.NextInto
		// does, so that it holds no borrowed field of a released response;
		// a callback that stops early leaves its last row.
		defer endEach(dst, scratch)
	}
	var result cql.Result
	var history paging.InternalPagingHistory
	var inline [paging.InternalInlineHistory]cql.PageState // the history's first tokens
	state := cql.PageState{}
	for first := true; ; first = false {
		var response *transport.InternalResponsePage
		var err error
		if next != nil {
			response, err = next.take()
			next = nil
		} else {
			if !first && request.query != nil {
				// The previous page was released before this request, so the
				// query's response storage is free for every continuation page.
				request.responseDest = &request.query.response
				request.pinned = request.served
			}
			response, err = rt.executePage(ctx, request, state)
		}
		if err != nil {
			if first {
				return false, InternalExecutionErrorResult(err), err
			}
			codec.MergeResult(&result, InternalExecutionErrorResult(err))
			return false, result, err
		}
		if first {
			result = response.Result
		} else {
			codec.MergeResult(&result, response.Result)
		}
		state = response.State
		var historyErr error
		if state.More() {
			if first {
				history = paging.InternalPagingHistory{InternalMaxCount: rt.config.Limits.MaxPagingStates, InternalMaxBytes: rt.config.Limits.MaxPagingStateBytes, InternalInline: &inline}
			}
			historyErr = history.InternalAdd(state)
			if historyErr == nil && prefetch {
				// This page may hold the query's response storage, so the
				// next one gets storage of its own.
				request.responseDest = nil
				request.pinned = request.served
				next = rt.fetchEachPage(ctx, request, state)
			}
		}
		err = rt.decodeEach(ctx, response, b.privateStorage.InternalRows, plans, dst, fn, scratch)
		response.Owner.Release()
		if errors.Is(err, errStopEach) {
			scratch.preserves = true // stopped early: dst keeps the last row
			return true, result, nil
		}
		if err != nil {
			return false, result, err
		}
		if !state.More() {
			return fn != nil, result, nil
		}
		if historyErr != nil {
			return false, result, historyErr
		}
	}
}

// endEach ends the rows of an Each or All decoding into dst: it clears dst
// unless the last page's plan preserves it or the callback stopped early.
func endEach[R any](dst *R, scratch *eachScratch) {
	if !scratch.preserves {
		clearDestination(dst)
	}
}

// eachFetch is a page Each requests while its callback reads the previous
// one.
type eachFetch struct {
	cancel   context.CancelFunc
	done     chan struct{}
	response *transport.InternalResponsePage
	err      error
}

// fetchEachPage requests the page of request at state in the background.
// The caller takes or stops the fetch before it uses the request again, so
// the fetch never outlives the execution.
func (rt *InternalSessionRuntime) fetchEachPage(ctx context.Context, request *InternalExecutionRequest, state cql.PageState) *eachFetch {
	perfAdd(4, 1)
	ctx, cancel := context.WithCancel(ctx)
	f := &eachFetch{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(f.done)
		f.response, f.err = rt.executePage(ctx, request, state)
	}()
	return f
}

// take waits for the page and returns it.
func (f *eachFetch) take() (*transport.InternalResponsePage, error) {
	<-f.done
	f.cancel()
	return f.response, f.err
}

// stop cancels a page no longer wanted, waits for its request to end, so
// that the request is the caller's again, and releases its response.
func (f *eachFetch) stop() {
	f.cancel()
	<-f.done
	if f.response != nil {
		f.response.Owner.Release()
	}
}

// decodeEach decodes one page, calling fn after each row; a nil fn stops after
// the first row with errStopEach. The caller releases the response.
func (rt *InternalSessionRuntime) decodeEach[R any](ctx context.Context, response *transport.InternalResponsePage, decoder cql.RowDecoder[R], plans *InternalResultPlanCache[R], dst *R, fn func(*R) error, scratch *eachScratch) error {
	plan, err := plans.InternalSelectPlan(response, decoder)
	if err != nil {
		return err
	}
	if response.RowCount < 0 {
		return &cql.ProtocolError{Stage: "rows", Err: errors.New("negative row count")}
	}
	// Built-in plans clear the destination themselves; only an application
	// plan needs it cleared here.
	manages := codec.ManagesRowDestination(plan)
	scratch.preserves = codec.PreservesRowDestination(plan)
	scratch.cursor = wire.CursorOver(response.Rows)
	reader := &scratch.reader
	for i := int32(0); i < response.RowCount; i++ {
		*reader = codec.RowReaderFromCursor(response.Columns, &scratch.cursor, response.Owner)
		row := dst
		if row == nil {
			row = new(R)
		} else if !manages {
			clearDestination(row)
		}
		if err := plan.DecodeInto(reader, row); err != nil {
			return err
		}
		if err := codec.FinishRowReader(reader); err != nil {
			return err
		}
		if err := transport.ContextError(ctx); err != nil {
			return err
		}
		if rt.Closed() {
			return cqlerr.ErrClosed
		}
		if fn == nil {
			codec.DetachRow(plan, decoder, row)
			return errStopEach
		}
		if dst == nil {
			// A new R for each row is the caller's to keep, so it must not
			// borrow the response.
			codec.DetachRow(plan, decoder, row)
		}
		if err := fn(row); err != nil {
			if isStopIteration(err) {
				return errStopEach
			}
			return err
		}
	}
	if err := scratch.cursor.RequireEnd(); err != nil {
		return &cql.ProtocolError{Stage: "rows", Err: err}
	}
	return nil
}

// Each executes the query with value and decodes every row, across all
// pages, into dst, calling fn after each row. Values that borrow response
// storage are valid only until fn returns. A non-nil error from fn stops the
// iteration and is returned. The query is ready for its next execution when
// Each returns. The Result reports the coordinator, attempts, latency, row
// count and any warnings, trace IDs or custom payload.
func (q *Query[P, R]) Each(ctx context.Context, value P, dst *R, fn func(*R) error) (cql.Result, error) {
	if fn == nil {
		return nilEachCallback()
	}
	if err := q.capture(ctx, value); err != nil {
		return InternalExecutionErrorResult(err), err
	}
	defer q.state.owner.InternalRelease()
	_, result, err := q.state.runtime.each(ctx, &q.bound, q.options, dst, fn, &q.scratch)
	return result, err
}

// One executes the query with value and decodes its first row into dst,
// reporting whether a row existed; without one, dst is cleared. Borrowed fields
// are detached, so the result stays valid after One returns. The query is ready
// for its next execution when One returns.
func (q *Query[P, R]) One(ctx context.Context, value P, dst *R) (bool, cql.Result, error) {
	if err := q.capture(ctx, value); err != nil {
		return false, InternalExecutionErrorResult(err), err
	}
	defer q.state.owner.InternalRelease()
	found, result, err := q.state.runtime.each(ctx, &q.bound, q.options, dst, nil, &q.scratch)
	if !found && err == nil {
		clearDestination(dst)
	}
	return found, result, err
}

// All executes the query with value and returns an iterator over every row,
// across all pages, each decoded into dst. Rows stream page by page; they are
// not loaded into memory. The yielded row is dst and stays valid, borrowed
// fields included, until the next iteration. An error is yielded once, as
// (nil, err), and ends the iteration; stopping the loop early releases the
// execution. All runs Each, so it decodes, pages and releases exactly as
// Each does; the query is busy while the loop runs.
func (q *Query[P, R]) All(ctx context.Context, value P, dst *R) iter.Seq2[*R, error] {
	return func(yield func(*R, error) bool) {
		if _, err := q.Each(ctx, value, dst, yieldRow(yield)); err != nil {
			yield(nil, err)
		}
	}
}

// yieldRow adapts a range-over-func yield to an Each callback: the loop
// stopping becomes StopIteration, which ends Each successfully.
func yieldRow[R any](yield func(*R, error) bool) func(*R) error {
	return func(row *R) error {
		if !yield(row, nil) {
			return StopIteration
		}
		return nil
	}
}
