// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"iter"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/transport"
)

// InternalFailedPage returns the page a call that took state returns with
// err: it has no rows, Err and Close return err, Info returns err's result,
// and State returns state, so resuming from it fetches again the page the
// call failed to read.
func InternalFailedPage[R any](err error, state cql.PageState) *Page[R] {
	response := new(transport.InternalResponsePage)
	response.State = state
	response.Result = InternalExecutionErrorResult(err)
	page := new(Page[R])
	page.privateStorage.response = response
	page.privateStorage.err = err
	page.privateStorage.closed = true
	page.privateStorage.exhausted = true
	return page
}

// PageHandle is the value form of a single Page that RunPage returns, as Rows
// is the value form of a rows iterator. Copies share the page. RunPage
// allocates each page and never reuses it, so a handle cannot go stale and,
// unlike Rows, carries no generation. The zero PageHandle has no rows, and
// its state is complete.
type PageHandle[R any] struct {
	page *Page[R]
}

// InternalPageHandle returns the handle of page, the zero handle for nil.
func InternalPageHandle[R any](page *Page[R]) PageHandle[R] { return PageHandle[R]{page: page} }

// InternalPage returns the page h refers to, nil for the zero handle.
func (h PageHandle[R]) InternalPage() *Page[R] { return h.page }

// NextInto decodes the next row into dst, reporting whether there was one.
func (h PageHandle[R]) NextInto(dst *R) bool { return h.page.NextInto(dst) }

// All iterates the page's remaining rows as Rows.All does.
func (h PageHandle[R]) All(dst *R) iter.Seq2[*R, error] { return h.page.All(dst) }

// Err returns the error that ended iteration, if any.
func (h PageHandle[R]) Err() error { return h.page.Err() }

// Close releases the page. It is idempotent.
func (h PageHandle[R]) Close() error { return h.page.Close() }

// Retain keeps the current row's page alive past Close.
func (h PageHandle[R]) Retain() (*PageLease, error) { return h.page.Retain() }

// Clone returns an owned copy of the row the last NextInto decoded.
func (h PageHandle[R]) Clone() (R, error) { return h.page.Clone() }

// State returns the paging state after the page.
func (h PageHandle[R]) State() cql.PageState { return h.page.State() }

// Info returns the page's execution result.
func (h PageHandle[R]) Info() cql.Result { return h.page.Info() }

// Columns returns the page's result metadata.
func (h PageHandle[R]) Columns() cql.Columns { return h.page.Columns() }

// Remaining returns how many rows of the page NextInto has not returned. It
// keeps its value after Close.
func (h PageHandle[R]) Remaining() int { return h.page.Remaining() }
