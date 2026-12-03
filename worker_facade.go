// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql

import (
	"context"
	"iter"

	"github.com/scylladb/gocql/v2/cql"
	implSession "github.com/scylladb/gocql/v2/internal/session"
)

// Worker owns reusable parameters and execution state for one goroutine. It
// permits one active execution and must not be copied. Its options are the
// defaults of the Prepared view it was made from, as they were when it was
// created. Close the worker when done, including when execution fails.
// A Worker has Run and RunPage, which resumes from a page state, but no
// RunFrom, ReadPage or Pages: use Prepared to resume a cursor and for the
// paging helpers.
// Prepared.Exec, One, Each and All manage their own state and are convenient
// for concurrent request handlers.
//
// Prepared.Worker makes a Worker. A zero Worker's executions return a
// cql.ValidationError, and its Close does nothing.
type Worker[P, R any] implSession.Query[P, R]

func (w *Worker[P, R]) internal() *implSession.Query[P, R] { return (*implSession.Query[P, R])(w) }

// Exec executes a statement with no result columns, capturing value once for
// routing, retries and paging. A statement whose prepared metadata has
// result columns, or that is conditional, is rejected before it is sent, as
// for Prepared.Exec. Overlapping calls return cqlerr.ErrBusy.
func (w *Worker[P, R]) Exec(ctx context.Context, value P) (cql.Result, error) {
	return w.internal().Exec(ctx, value)
}

// Apply executes a conditional statement and reports whether its condition
// applied, as Prepared.Apply does. Overlapping calls return cqlerr.ErrBusy.
func (w *Worker[P, R]) Apply(ctx context.Context, value P) (bool, cql.Result, error) {
	return w.internal().Apply(ctx, value)
}

// One decodes the first row into dst, ignoring further rows. It reports whether
// a row exists and clears dst when none exists. Borrowed fields are detached
// before return; built-in owning fields keep their destination buffers. With
// a nil dst, One only reports whether a row exists; on a conditional
// statement it is rejected before sending, as for Prepared.One: use Apply.
// On a conditional statement found is always true, as for Prepared.One.
func (w *Worker[P, R]) One(ctx context.Context, value P, dst *R) (bool, cql.Result, error) {
	return w.internal().One(ctx, value, dst)
}

// Each visits every row across all pages, decoding into dst and calling fn.
// Borrowed fields expire when fn returns. Return StopIteration to stop
// successfully; any other callback error stops iteration and is returned. There is no execution cursor to close.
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
func (w *Worker[P, R]) Each(ctx context.Context, value P, dst *R, fn func(*R) error) (cql.Result, error) {
	return w.internal().Each(ctx, value, dst, fn)
}

// All iterates every row across all pages, decoding each into dst:
//
//	for row, err := range w.All(ctx, value, &dst) {
//		if err != nil {
//			return err
//		}
//		use(row)
//	}
//
// Rows stream page by page; they are not loaded into memory. The yielded row
// is dst, the same pointer every iteration, so append(rows, *row) keeps a
// copy while append(ptrs, row) keeps one row many times; its borrowed fields
// are valid only until the next iteration. With a nil dst, each row is
// decoded into a new R with its borrowed fields detached, which the loop may
// keep. An error is yielded once as
// (nil, err) and ends the loop. Breaking out of the loop releases the
// execution. There is no cursor to close. A successful run's cql.Result, its warnings, CQL trace and achieved
// consistency, is not available; use Each or Run when the Result matters. dst is decoded into as
// for Each.
func (w *Worker[P, R]) All(ctx context.Context, value P, dst *R) iter.Seq2[*R, error] {
	return w.internal().All(ctx, value, dst)
}

// Run returns a cursor that fetches continuation pages as needed. Close the
// cursor before reusing the worker. Borrowed fields expire on advancement or
// Close unless a retained PageLease pins their page. A failed Run returns
// rows whose Err is its error and whose PageStart is the start state.
func (w *Worker[P, R]) Run(ctx context.Context, value P) (Rows[R], error) {
	rows, err := w.internal().Run(ctx, value)
	return rowsResult(rows, err, cql.PageState{})
}

// RunPage executes one page, resuming from state. The zero cql.PageState
// begins the first page, and a complete state returns an empty page whose State is complete,
// without encoding value or sending a request. Page.State remains available
// after Close; close the page before reusing w. State resumes after the whole
// page, so read it to the end, as Prepared.RunPage describes. A failed
// RunPage returns a page whose Err is its error and whose State is state.
// pageSize is this page's size: zero uses the worker's resolved page size, so
// a page size that changes per request needs no new options. With
// cql.Unpaged the page is the whole result: the response is bounded by the
// server and by the configured frame and decompression limits. A negative
// pageSize, or one above cql.Unpaged, is rejected with a cql.ValidationError.
func (w *Worker[P, R]) RunPage(ctx context.Context, value P, state cql.PageState, pageSize int) (Page[R], error) {
	size, err := pageSize32(pageSize)
	if err != nil {
		return pageResult[R](nil, err, state)
	}
	page, err := w.internal().RunPage(ctx, value, state, size)
	return pageResult(page, err, state)
}

// Close stops the worker permanently and returns at once. It may be called
// from any goroutine: a call running at that moment is cancelled and returns
// an error matching context.Canceled, with cqlerr.ExecutionStatusOf reporting
// whether the request may have reached the server; open Rows or a Page report
// cqlerr.ErrClosed, and later calls return cqlerr.ErrClosed. Accepted writes and observer callbacks drain
// in the background; Wait joins them, and so does Session.Wait after
// Session.Close.
// A worker dropped without Close is closed when the garbage collector finds it
// unreachable, but call Close: collection timing is unspecified. Close
// returns nil: a failure of the drain is reported to the call that started
// it, and Wait reports a drain still under way. The error result makes the
// Worker an io.Closer, like every other handle the driver returns.
func (w *Worker[P, R]) Close() error {
	w.internal().Close()
	return nil
}

// Wait waits until the worker's last execution has drained: accepted writes,
// attempts in flight and observer callbacks. It returns ctx.Err() if ctx ends
// first. Unlike Session.Wait, which is meaningful only after Close and
// returns nil at once before it, Wait waits for the worker's executions
// whether or not Close was called. Wait after Close when code that follows
// must not race those callbacks, for example before tearing down state an
// observe.Hooks uses.
func (w *Worker[P, R]) Wait(ctx context.Context) error { return w.internal().Wait(ctx) }

// StreamWorker owns reusable state for streaming into caller storage, which
// each row reuses, growing it within execopt.StreamOptions.MaxGrowBytes.
// Close it when done and close each Run cursor before starting another run.
// Page buffering is the default; execopt.StreamOptions.Incremental reserves a connection
// for bounded incremental receive. It must not be copied or used concurrently.
//
// PreparedStream.Worker makes a StreamWorker. A zero StreamWorker's Run returns a
// cql.ValidationError, and its Close does nothing.
type StreamWorker[P, R any] implSession.StreamQuery[P, R]

// Run starts a stream. Only successful NextInto calls publish complete rows.
// Output belongs to the caller and survives cursor Close; reusing a destination
// overwrites its contents. Close the returned cursor on early termination.
func (w *StreamWorker[P, R]) Run(ctx context.Context, value P) (*RowStream[R], error) {
	stream, err := (*implSession.StreamQuery[P, R])(w).Run(ctx, value)
	return (*RowStream[R])(stream), err
}

// Close stops the worker permanently and returns at once, as Worker.Close
// does, and returns nil. An open RowStream reports cqlerr.ErrClosed.
func (w *StreamWorker[P, R]) Close() error {
	(*implSession.StreamQuery[P, R])(w).Close()
	return nil
}

// Wait waits until the worker's last execution has drained, as Worker.Wait
// does.
func (w *StreamWorker[P, R]) Wait(ctx context.Context) error {
	return (*implSession.StreamQuery[P, R])(w).Wait(ctx)
}
