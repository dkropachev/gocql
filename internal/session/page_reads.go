// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"iter"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/codec"
	"github.com/scylladb/gocql/v2/internal/paging"
)

// ReadPage reads up to the page size options resolve to rows of the statement
// from state, fetching pages of that size less the rows already read until it
// has them or the result is complete, so that the short and empty pages
// ScyllaDB returns are filled. An unpaged resolved page size reads the whole
// remaining result in one response.
// The rows are owned copies. next resumes after the last row returned. A
// failure returns the rows of the pages read in full before it, with the
// state that fetches the failed page again, so that rows and next stay
// consistent. Each page received is checked against the session's paging
// history limits, as Each checks it.
func (p *Prepared[P, R]) ReadPage(ctx context.Context, value P, state cql.PageState, options CompiledOptions) (rows []R, next cql.PageState, res cql.Result, err error) {
	pageSize, err := p.resolvedPageSize(options)
	if err != nil {
		return nil, state, InternalExecutionErrorResult(err), err
	}
	var history paging.InternalPagingHistory
	first, tracked := true, false
	for {
		request := int32(cql.Unpaged)
		if pageSize != cql.Unpaged {
			request = pageSize - int32(len(rows))
		}
		page, err := p.RunPage(ctx, value, state, request, options)
		if err != nil {
			mergeReadResult(&res, InternalExecutionErrorResult(err), first)
			return rows, state, res, err
		}
		mergeReadResult(&res, page.Info(), first)
		first = false
		before := len(rows)
		for row, err := range page.All(nil) {
			if err != nil {
				// The page's rows read so far would be read again from
				// state, so they are left out.
				clear(rows[before:])
				rows = rows[:before]
				return rows, state, res, err
			}
			rows = append(rows, *row)
		}
		next = page.State()
		if !next.More() || len(rows) >= int(pageSize) {
			return rows, next, res, nil
		}
		if !tracked {
			tracked = true
			limits := runtimeOf(p.privateStorage.InternalState.InternalSession).config.Limits
			history = paging.InternalPagingHistory{InternalMaxCount: limits.MaxPagingStates, InternalMaxBytes: limits.MaxPagingStateBytes}
		}
		if err := history.InternalAdd(next); err != nil {
			return rows, next, res, err
		}
		state = next
	}
}

// resolvedPageSize returns the page size options resolve to for p's session
// with p's defaults laid under them: the rows ReadPage fills, or cql.Unpaged
// when the resolved size sends none.
func (p *Prepared[P, R]) resolvedPageSize(options CompiledOptions) (int32, error) {
	options, err := p.callOptions(options)
	if err != nil {
		return 0, err
	}
	rt := runtimeOf(p.privateStorage.InternalState.InternalSession)
	var scratch InternalResolvedOptions
	size := options.resolve(rt, &scratch).InternalProfile.PageSize
	if size <= 0 {
		return cql.Unpaged, nil
	}
	return size, nil
}

// mergeReadResult adds src, the result of one page, to dst, which it
// replaces for the first page.
func mergeReadResult(dst *cql.Result, src cql.Result, first bool) {
	if first {
		*dst = src
		return
	}
	codec.MergeResult(dst, src)
}

// pageFetch is the outcome of a page fetched ahead of the loop that reads it.
type pageFetch[R any] struct {
	page *Page[R]
	err  error
}

// Pages iterates the pages of the statement from state, each of the page size
// options resolve to, as RunPage returns them. With prefetch enabled, the
// default, the next page is requested while the loop body reads the current
// one, on another pooled query. Each page is closed when the loop body
// returns for it. A failure is yielded once, with the failed page whose State
// fetches the page again, and ends the iteration; so does a paging history
// limit. A complete state yields no page.
func (p *Prepared[P, R]) Pages(ctx context.Context, value P, from cql.PageState, options CompiledOptions) iter.Seq2[*Page[R], error] {
	return func(yield func(*Page[R], error) bool) {
		if from.Complete() {
			return
		}
		state := from
		page, err := p.RunPage(ctx, value, state, 0, options)
		cancel := context.CancelFunc(func() {})
		// pending delivers the page fetched ahead, whose context
		// pendingCancel cancels.
		var pending chan pageFetch[R]
		var pendingCancel context.CancelFunc
		defer func() {
			// Runs when the loop breaks or its body panics, too: the
			// page fetched ahead is no longer wanted.
			if pending != nil {
				pendingCancel()
				f := <-pending
				_ = f.page.Close()
			}
			_ = page.Close()
			cancel()
		}()
		var history paging.InternalPagingHistory
		var prefetch bool
		first := true
		for {
			if err != nil {
				yield(InternalFailedPage[R](err, state), err)
				return
			}
			next := page.State()
			if next.More() {
				if first {
					prefetch = p.prefetchPages(options)
					limits := runtimeOf(p.privateStorage.InternalState.InternalSession).config.Limits
					history = paging.InternalPagingHistory{InternalMaxCount: limits.MaxPagingStates, InternalMaxBytes: limits.MaxPagingStateBytes}
				}
				err = history.InternalAdd(next)
				if err == nil && prefetch {
					// The context is cancelled once the page is closed,
					// or when it is no longer wanted.
					fctx, fcancel := context.WithCancel(ctx)
					pending, pendingCancel = make(chan pageFetch[R], 1), fcancel
					go func(ch chan<- pageFetch[R]) {
						page, err := p.RunPage(fctx, value, next, 0, options)
						ch <- pageFetch[R]{page: page, err: err}
					}(pending)
				}
			}
			first = false
			ok := yield(page, nil)
			_ = page.Close()
			cancel()
			if !ok || !next.More() {
				return
			}
			state = next
			if err != nil {
				continue // a paging history limit
			}
			if pending != nil {
				f := <-pending
				pending = nil
				page, err, cancel = f.page, f.err, pendingCancel
			} else {
				page, err = p.RunPage(ctx, value, state, 0, options)
				cancel = func() {}
			}
		}
	}
}

// prefetchPages reports whether options, laid over p's defaults, request
// prefetching on p's session.
func (p *Prepared[P, R]) prefetchPages(options CompiledOptions) bool {
	options, err := p.callOptions(options)
	if err != nil {
		return false
	}
	rt := runtimeOf(p.privateStorage.InternalState.InternalSession)
	if rt == nil || options.sessionError(rt) != nil {
		return false
	}
	var scratch InternalResolvedOptions
	return options.resolve(rt, &scratch).InternalProfile.Prefetch != 0
}
