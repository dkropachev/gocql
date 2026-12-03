// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"iter"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/internal/cqltype"
)

var ErrStaleRows = cqlerr.ErrStaleRows

// Rows iterates the rows of one execution across its pages.
//
// Rows is a small value. A reusable Query keeps the iterator's storage and
// reuses it for its next execution, which can begin only after these rows
// are closed or the execution is stopped. A handle kept from an earlier
// execution is stale: it reports no rows, Err returns ErrStaleRows, and
// Close does nothing. The zero Rows has no rows.
//
// Rows is not safe for concurrent use.
type Rows[R any] struct {
	impl *rowsImpl[R]
	gen  uint64
}

// newRowsHandle returns a handle for impl's current generation.
func newRowsHandle[R any](impl *rowsImpl[R]) Rows[R] {
	return Rows[R]{impl: impl, gen: impl.gen.Load()}
}

// live returns the iterator if the handle belongs to its current execution.
func (r Rows[R]) live() *rowsImpl[R] {
	if r.impl != nil && r.impl.gen.Load() == r.gen {
		return r.impl
	}
	return nil
}

func (r Rows[R]) stale() bool { return r.impl != nil && r.impl.gen.Load() != r.gen }

// NextInto decodes the next row into dst, fetching continuation pages as
// needed, and reports whether there was one.
func (r Rows[R]) NextInto(dst *R) bool {
	if impl := r.live(); impl != nil {
		return impl.NextInto(dst)
	}
	if r.impl == nil {
		clearDestination(dst)
	}
	return false
}

// Err returns the error that ended iteration, if any.
func (r Rows[R]) Err() error {
	if impl := r.live(); impl != nil {
		return impl.Err()
	}
	if r.stale() {
		return ErrStaleRows
	}
	return nil
}

// Close stops iteration and releases the execution. It is idempotent, and
// does nothing for a stale handle.
func (r Rows[R]) Close() error {
	if impl := r.live(); impl != nil {
		return impl.Close()
	}
	return nil
}

// Retain keeps the current row's page alive past advancement.
func (r Rows[R]) Retain() (*PageLease, error) {
	if impl := r.live(); impl != nil {
		return impl.Retain()
	}
	return nil, cqlerr.ErrNoCurrentRow
}

// Clone returns an owned copy of the row the last NextInto decoded.
func (r Rows[R]) Clone() (R, error) {
	if impl := r.live(); impl != nil {
		return impl.Clone()
	}
	var zero R
	return zero, cqlerr.ErrNoCurrentRow
}

// Info returns the execution's result information so far.
func (r Rows[R]) Info() cql.Result {
	if impl := r.live(); impl != nil {
		return impl.Info()
	}
	return cql.Result{}
}

// InternalFailedRows returns the handle a call that took state returns with
// err: it has no rows, Err and Close return err, Info returns err's result,
// and PageStart returns state, so a scan that checkpoints it resumes where
// the failed call would have started rather than treating the scan as
// complete.
func InternalFailedRows[R any](err error, state cql.PageState) Rows[R] {
	impl := new(rowsImpl[R])
	impl.privateStorage.err = err
	impl.privateStorage.pageState = state
	impl.privateStorage.info = InternalExecutionErrorResult(err)
	impl.privateStorage.closed = true
	return newRowsHandle(impl)
}

// PageStart returns the paging state at the start of the page being read,
// which resumes the execution at that page: the start state, or the state
// passed to RunFrom, while the first page is read, and complete once every
// row was read. It stays valid after an error and after Close. The zero Rows
// returns a complete state; a stale handle returns the start state.
func (r Rows[R]) PageStart() cql.PageState {
	if impl := r.live(); impl != nil {
		return impl.State()
	}
	if r.stale() {
		return cql.PageState{}
	}
	return cqltype.CompletePageState()
}

// Columns returns the current page's actual physical result metadata.
func (r Rows[R]) Columns() cql.Columns {
	if impl := r.live(); impl != nil {
		return impl.Columns()
	}
	return cql.Columns{}
}

// rowsHolder is a Rows iterator with its first page, allocated together. A
// reusable query embeds one.
type rowsHolder[R any] struct {
	page Page[R]
	rows rowsImpl[R]
}

// All iterates the remaining rows, decoding each into dst, or, when dst is
// nil, yielding an owned copy of each row, detached from the response. An
// error is yielded once, as (nil, err), and ends the iteration. The rows are
// closed when the loop ends, also when its body panics.
func (r Rows[R]) All(dst *R) iter.Seq2[*R, error] {
	return allRows(dst, r.NextInto, r.Clone, r.Close)
}

// allRows iterates the rows next decodes, as Rows.All describes, and calls
// close when the loop ends, also when its body panics. With a nil dst, each
// row is decoded into scratch and the iterator yields a new R holding
// clone's owned copy of it, so the caller may keep it after the rows close.
// close's error, the one that ended the rows, is yielded once when the loop
// ran to the end.
func allRows[R any](dst *R, next func(*R) bool, clone func() (R, error), close func() error) iter.Seq2[*R, error] {
	return func(yield func(*R, error) bool) {
		// close is idempotent: the deferred call releases the rows when the
		// loop breaks or its body panics.
		defer func() { _ = close() }()
		var scratch R
		for {
			row := dst
			if row == nil {
				row = &scratch
			}
			if !next(row) {
				break
			}
			if dst == nil {
				owned, err := clone()
				if err != nil {
					yield(nil, err)
					return
				}
				row = &owned
			}
			if !yield(row, nil) {
				return
			}
		}
		if err := close(); err != nil {
			yield(nil, err)
		}
	}
}
