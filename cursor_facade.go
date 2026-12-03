// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql

import (
	"errors"
	"iter"
	"unsafe"

	"github.com/scylladb/gocql/v2/cql"
	implSession "github.com/scylladb/gocql/v2/internal/session"
)

// PageLease pins response storage independently of cursor advancement and
// session shutdown. Close it once all borrowed views it protects are unused.
// Do not copy a lease or access protected views concurrently with its final Close.
//
// Rows.Retain, Page.Retain and CASBatchRows.Retain make leases; Close on a zero
// PageLease does nothing.
type PageLease implSession.PageLease

// Close releases the retained page. It is idempotent, accepts a nil receiver
// and returns nil: the error result makes PageLease an io.Closer, like every
// other handle the driver returns.
func (l *PageLease) Close() error {
	(*implSession.PageLease)(l).Close()
	return nil
}

// Rows iterates one execution across automatically fetched pages. Close it on
// early termination and check Err after iteration. Borrowed fields expire on
// advancement or Close unless Retain pins the page. A stale handle cannot affect
// a later execution and reports cqlerr.ErrStaleRows. A call that fails
// returns Rows with no rows whose Err and Close return its error and whose
// PageStart is the state the call took. The zero Rows is empty, and its
// PageStart is complete. Rows must not be used concurrently.
type Rows[R any] implSession.Rows[R]

// Retain keeps the current row's physical page alive until the lease closes.
// With no current row it returns cqlerr.ErrNoCurrentRow.
func (r Rows[R]) Retain() (*PageLease, error) {
	lease, err := (implSession.Rows[R])(r).Retain()
	return (*PageLease)(lease), err
}

// NextInto decodes the next row into dst, reporting whether one exists.
// When it returns false, because the rows ran out or iteration failed (see
// Err), it clears dst, so that dst holds no field borrowed from a released
// page, unless the decoder preserves it between rows (cql.ReuseBuffers, or a
// cql.RowWithReset reset), which keeps the last row. Each and All of a
// statement, which decode into a dst the same way, follow the same rule. A
// nil dst ends iteration with a cql.ValidationError for "destination", which
// Err returns; All, unlike NextInto, accepts a nil dst. A stale handle
// returns false and leaves dst as it is.
func (r Rows[R]) NextInto(dst *R) bool { return (implSession.Rows[R])(r).NextInto(dst) }

// All returns an iterator over the remaining rows, fetching pages as
// NextInto does. Each row is decoded into dst, and the yielded pointer is dst
// itself, reused for the next row: copy the row to keep it. Its borrowed
// fields stay valid until the next iteration. With a nil dst, each yielded
// row is a new R holding an owned copy of the row, as CloneRow returns it, with
// borrowed fields such as cql.Text, cql.Bytes and cql.DynamicRow values
// detached, so the caller may keep it after the rows close; the copy costs
// allocations that a reused dst avoids. An error is yielded once, as
// (nil, err), and ends the iteration. The rows are closed when the loop
// ends, early or not, so breaking out of the loop, or a panic in its body,
// releases the execution.
func (r Rows[R]) All(dst *R) iter.Seq2[*R, error] { return (implSession.Rows[R])(r).All(dst) }

// Err returns the terminal iteration error, if any.
func (r Rows[R]) Err() error { return (implSession.Rows[R])(r).Err() }

// Close stops iteration and releases this execution. It is idempotent and
// returns the same error each time: the error that ended iteration, if any,
// or cqlerr.ErrClosed when Worker.Close or Session.Close stopped the execution
// first.
func (r Rows[R]) Close() error { return (implSession.Rows[R])(r).Close() }

// Columns returns the current page's actual immutable result metadata.
func (r Rows[R]) Columns() cql.Columns { return (implSession.Rows[R])(r).Columns() }

// CloneRow returns an owned copy of the current row, recursively detaching views.
// With no current row it returns cqlerr.ErrNoCurrentRow.
func (r Rows[R]) CloneRow() (R, error) { return (implSession.Rows[R])(r).Clone() }

// Result returns the execution's result so far: its attempts, the rows
// fetched and the host that answered, as the one-shot calls return it.
func (r Rows[R]) Result() cql.Result { return (implSession.Rows[R])(r).Info() }

// PageStart returns the paging state at the start of the page being read,
// which Prepared.RunFrom or Prepared.RunPage resumes from. Rows prefetch
// whole pages, so it is the state of the page a row came from, not of the
// row: resuming from it reads again the rows of that page already returned.
// It is the opposite end of the page from Page.State, which resumes after
// its page. It is the start state while the first page is read, or the state
// passed to RunFrom, and complete once every row was read. It stays valid
// after an error and after Close, so a scan that fails or stops can
// checkpoint it and resume where it was, skipping no row. Rows that Run or
// RunFrom returned with an error report that call's state, the start state
// for Run, so a checkpoint taken after a failed call resumes there. The zero
// Rows, which no call returns, reports a complete state.
//
// A scan that checkpoints once per page compares it with the state it saved
// last, with cql.PageState.Equal.
func (r Rows[R]) PageStart() cql.PageState { return (implSession.Rows[R])(r).PageStart() }

// CASBatchRows are the rows of a conditional batch sent with
// Batch.RunConditional. Each row reports whether the batch applied, and
// Applied reports it over all of them, which is the same rule on Cassandra and
// ScyllaDB. Which rows the server returns differs: on ScyllaDB row i belongs
// to statement i, and its Previous comes from the row the server found for
// that statement, while on Cassandra rows belong to rows of the partition;
// see the server differences documentation. Ownership and staleness are as
// for Rows, except that Applied keeps answering on a stale handle.
// CASBatchRows must not be used concurrently.
//
// The zero CASBatchRows has no rows, and its Applied returns a
// cql.ValidationError.
type CASBatchRows[X any] implSession.CASBatchRows[X]

// All returns an iterator over the remaining rows, as Rows.All does: with a
// nil dst, each yielded row is an owned copy. Applied reports the outcome
// before, during and after the loop, including after a break.
func (r CASBatchRows[X]) All(dst *cql.CASRow[X]) iter.Seq2[*cql.CASRow[X], error] {
	return (implSession.CASBatchRows[X])(r).All(dst)
}

// NextInto decodes the next row into dst, reporting whether one exists. A
// false NextInto clears dst and a nil dst ends iteration with a
// cql.ValidationError, as for Rows.NextInto.
func (r CASBatchRows[X]) NextInto(dst *cql.CASRow[X]) bool {
	return (implSession.CASBatchRows[X])(r).NextInto(dst)
}

// Applied reports whether the batch applied: whether every row reports it.
// A BATCH response is a single page, so the [applied] column of every row is
// counted once when the response arrives, decoding no other column. Applied
// therefore reads nothing and uses up no rows: it gives the same answer
// before, during and after iteration, after a break out of All, after Close,
// and on a stale handle. It returns an error instead when the result had no
// rows, which no conditional batch returns, when an [applied] value is
// malformed, and for the zero CASBatchRows. An error while decoding the rows
// is reported by Err, not Applied.
func (r CASBatchRows[X]) Applied() (bool, error) {
	return (implSession.CASBatchRows[X])(r).Applied()
}

// Err returns the terminal iteration error, if any.
func (r CASBatchRows[X]) Err() error { return (implSession.CASBatchRows[X])(r).Err() }

// Close stops iteration and releases this execution. It is idempotent and
// returns the same error each time: the error that ended iteration, if any,
// or cqlerr.ErrClosed when Session.Close stopped the execution first.
func (r CASBatchRows[X]) Close() error { return (implSession.CASBatchRows[X])(r).Close() }

// Columns returns the actual immutable result metadata.
func (r CASBatchRows[X]) Columns() cql.Columns { return (implSession.CASBatchRows[X])(r).Columns() }

// Retain keeps the current row's physical page alive until the lease closes.
// With no current row it returns cqlerr.ErrNoCurrentRow.
func (r CASBatchRows[X]) Retain() (*PageLease, error) {
	lease, err := (implSession.CASBatchRows[X])(r).Retain()
	return (*PageLease)(lease), err
}

// CloneRow returns an owned copy of the current row, recursively detaching views.
// With no current row it returns cqlerr.ErrNoCurrentRow.
func (r CASBatchRows[X]) CloneRow() (cql.CASRow[X], error) {
	return (implSession.CASBatchRows[X])(r).Clone()
}

// Result returns the execution's result so far, as Rows.Result does.
func (r CASBatchRows[X]) Result() cql.Result { return (implSession.CASBatchRows[X])(r).Info() }

// Page iterates exactly one response page. Borrowed fields expire on
// advancement or Close unless Retain pins the page. State remains available
// after Close to resume explicit paging.
//
// State resumes after the whole page, not after the last row read: rows the
// caller leaves unread are skipped by the next page. Request the page size
// you will serve and read the page to the end; Remaining says how many rows
// are left.
//
// Page is a small value, as Rows is: copies share the page. Each RunPage
// returns a page of its own, which the driver never reuses, so a Page cannot
// go stale. A Page must not be used concurrently.
//
// A RunPage that fails returns a Page with no rows whose Err and Close return
// its error and whose State is the state the call took, so resuming from it
// fetches the failed page again. The zero Page has no rows, and its State is
// complete.
type Page[R any] implSession.PageHandle[R]

// Retain keeps the current row's physical page alive until the lease closes.
// With no current row it returns cqlerr.ErrNoCurrentRow.
func (r Page[R]) Retain() (*PageLease, error) {
	lease, err := (implSession.PageHandle[R])(r).Retain()
	return (*PageLease)(lease), err
}

// NextInto decodes the next row into dst, reporting whether one exists. A
// false NextInto clears dst, unless the decoder preserves it, and a nil dst
// ends iteration with a cql.ValidationError, as for Rows.NextInto.
func (r Page[R]) NextInto(dst *R) bool { return (implSession.PageHandle[R])(r).NextInto(dst) }

// All returns an iterator over the page's remaining rows, as Rows.All does:
// dst is reused for every row, and with a nil dst each yielded row is an
// owned copy, as CloneRow returns it, which the caller may keep after the page
// closes. The page is closed when the loop ends; State remains available to
// resume from. State resumes after the whole page, so a loop that breaks
// early skips the rows it left, which Remaining counts.
func (r Page[R]) All(dst *R) iter.Seq2[*R, error] { return (implSession.PageHandle[R])(r).All(dst) }

// Err returns the terminal iteration error, if any.
func (r Page[R]) Err() error { return (implSession.PageHandle[R])(r).Err() }

// Close stops iteration and releases this execution. It is idempotent and
// returns the same error each time: the error that ended iteration, if any,
// or cqlerr.ErrClosed when Worker.Close or Session.Close stopped the execution
// first.
func (r Page[R]) Close() error { return (implSession.PageHandle[R])(r).Close() }

// Columns returns the current page's actual immutable result metadata.
func (r Page[R]) Columns() cql.Columns { return (implSession.PageHandle[R])(r).Columns() }

// CloneRow returns an owned copy of the current row, recursively detaching views.
// With no current row it returns cqlerr.ErrNoCurrentRow.
func (r Page[R]) CloneRow() (R, error) { return (implSession.PageHandle[R])(r).Clone() }

// Result returns the page's execution result, as Rows.Result does.
func (r Page[R]) Result() cql.Result { return (implSession.PageHandle[R])(r).Info() }

// State returns the paging state after the whole page, which remains
// available after Close. Resuming from it starts at the next page, whether
// or not every row of this one was read: the opposite end of the page from
// Rows.PageStart. A failed RunPage's page returns the state the call took.
func (r Page[R]) State() cql.PageState {
	return cql.PageState((implSession.PageHandle[R])(r).State())
}

// Remaining returns how many rows of the page NextInto has not yet returned:
// the rows that resuming from State would skip. It keeps its value after
// Close, and is zero for the zero Page.
func (r Page[R]) Remaining() int { return (implSession.PageHandle[R])(r).Remaining() }

// RowStream decodes into caller-owned storage. Only a true NextInto
// publishes a complete row; errors can leave partial destination contents.
// Each row reuses the destination's storage, growing it within
// execopt.StreamOptions.MaxGrowBytes. Output survives Close and is
// overwritten when its destination is reused. Concurrent NextInto is rejected.
//
// The ExecutionTimeout, none by default, bounds the whole stream, the time
// the caller spends between rows included; PageTimeout, 30s by default,
// bounds each page. See execopt.StreamOptions for what a page covers.
//
// The zero RowStream has no rows.
type RowStream[R any] implSession.RowStream[R]

// NextInto decodes the next row into dst, reporting whether one exists.
// Unlike Rows.NextInto, a false NextInto leaves dst as it is: a stream's
// rows own their storage, so the last row stays valid, as does any partial
// row an error left. A nil dst ends iteration with a cql.ValidationError for
// "stream destination", which Err returns; All accepts a nil dst.
func (r *RowStream[R]) NextInto(dst *R) bool { return (*implSession.RowStream[R])(r).NextInto(dst) }

// All returns an iterator over the stream's rows, decoding each into dst as
// NextInto does: the yielded pointer is dst itself, overwritten by the next
// row. A nil dst makes All allocate one R and decode every row into it, so
// the yielded pointer is the same for every row and its storage, grown
// within execopt.StreamOptions.MaxGrowBytes, is reused; unlike Rows.All(nil),
// whose rows are owned copies, copy what must outlive the iteration. With
// MaxGrowBytes cql.Some(0) that R has no capacity, and the first row
// that needs some fails with a cql.StreamCapacityError. An error is yielded
// once, as (nil, err), and ends the iteration. The stream is closed when
// the loop ends, early or not, so breaking out of the loop, or a panic in
// its body, releases the execution and any reserved connection.
func (r *RowStream[R]) All(dst *R) iter.Seq2[*R, error] {
	return func(yield func(*R, error) bool) {
		s := (*implSession.RowStream[R])(r)
		// Close is idempotent: the deferred call releases the stream when
		// the loop breaks or its body panics.
		defer func() { _ = s.Close() }()
		if dst == nil {
			dst = new(R)
		}
		for s.NextInto(dst) {
			if !yield(dst, nil) {
				return
			}
		}
		if err := s.Close(); err != nil {
			yield(nil, err)
		}
	}
}

// Err returns the terminal iteration error, if any.
func (r *RowStream[R]) Err() error { return (*implSession.RowStream[R])(r).Err() }

// Close stops iteration and releases this execution. It is idempotent and
// returns the same error each time: the error that ended iteration, if any,
// or cqlerr.ErrClosed when StreamWorker.Close or Session.Close stopped the
// execution first. It cancels and joins any in-progress destination access
// before returning.
func (r *RowStream[R]) Close() error { return (*implSession.RowStream[R])(r).Close() }

// Columns returns the current page's actual immutable result metadata.
func (r *RowStream[R]) Columns() cql.Columns { return (*implSession.RowStream[R])(r).Columns() }

// Result returns the execution's result so far, as Rows.Result does. Its
// FetchedRows counts the rows of every page received, which can exceed the
// rows NextInto delivered.
func (r *RowStream[R]) Result() cql.Result { return (*implSession.RowStream[R])(r).Info().Result }

// OutputStarted reports whether a row has been written to the caller's
// storage, so that a failed stream may have left a partial row there. A
// stream that failed before OutputStarted reports true wrote nothing, and
// can be run again into the same storage. The zero RowStream reports false.
func (r *RowStream[R]) OutputStarted() bool {
	return (*implSession.RowStream[R])(r).OutputStarted()
}

// Collect reads every row seq yields into a slice, as slices.Collect does for
// an iter.Seq, and stops at the first error, returning the rows read before
// it with the error. seq is the All of a call or a handle, such as
// Prepared.All, Rows.All or Page.All, and its execution is released when
// Collect returns.
//
// WARNING: pass a nil dst to that All. With a non-nil dst, every row is
// decoded into dst, the same pointer each time, and its borrowed fields, such
// as cql.Text and cql.Bytes values, and slices it reused, alias the response
// or the next row, so collected rows would share storage. Collect detects a
// row yielded through the same pointer as the row before it and stops there
// with a cql.ValidationError for "dst". It returns only the rows before that
// one, so a result of two rows with a dst yields one row and the error, and
// even that row's borrowed fields may already have been overwritten by the
// row that triggered the error. A result of one row has no row before it to
// compare, so there the shared dst is not detected: the one collected row
// still aliases the response, which the call releases when Collect returns.
//
// Collect does not apply to RowStream.All, which always decodes into the
// caller's storage: copy what each row needs inside the loop instead.
//
//	users, err := gocql.Collect(listUsers.All(ctx, cql.NoParams, nil))
func Collect[R any](seq iter.Seq2[*R, error]) ([]R, error) {
	var rows []R
	var last *R
	// Distinct values of a zero-size type, such as cql.EmptyRow, may share
	// an address, so only a sized row can tell a reused destination.
	sized := unsafe.Sizeof(*new(R)) != 0
	for row, err := range seq {
		if err != nil {
			return rows, err
		}
		if row == last && sized && row != nil {
			return rows, collectSharedDestination()
		}
		last = row
		rows = append(rows, *row)
	}
	return rows, nil
}

// collectSharedDestination is the error of Collect given rows yielded
// through one destination.
//
//go:noinline
func collectSharedDestination() error {
	return &cql.ValidationError{Field: "dst", Err: errors.New("Collect needs the All of a nil dst: rows decoded into one destination would alias each other")}
}

// rowsResult returns rows, or with err the failed Rows of a call that took
// state: no rows, Err err and PageStart state.
func rowsResult[R any](rows implSession.Rows[R], err error, state cql.PageState) (Rows[R], error) {
	if err != nil {
		return Rows[R](implSession.InternalFailedRows[R](err, state)), err
	}
	return Rows[R](rows), nil
}

// pageResult returns page's handle, or with err the failed Page of a call
// that took state: no rows, Err err and State state.
func pageResult[R any](page *implSession.Page[R], err error, state cql.PageState) (Page[R], error) {
	if err != nil {
		page = implSession.InternalFailedPage[R](err, state)
	}
	return Page[R](implSession.InternalPageHandle(page)), err
}
