// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"strings"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/internal/binding"
	"github.com/scylladb/gocql/v2/internal/codec"
	"github.com/scylladb/gocql/v2/internal/cqltype"
	"github.com/scylladb/gocql/v2/internal/paging"
)

// UnpreparedExec executes one CQL text command and owns its query's cleanup.
func (s *Session) UnpreparedExec[P any](ctx context.Context, statement binding.Statement[P, cql.EmptyRow], value P, options ...CompiledOptions) (cql.Result, error) {
	q, inferred, err := unpreparedCall(s, statement, value, options)
	if err != nil {
		return InternalExecutionErrorResult(err), err
	}
	defer q.state.close()
	result, err := q.Exec(ctx, value)
	return result, inferredMarkersError(err, inferred)
}

// UnpreparedOne reads one owned row and owns its query's cleanup.
func (s *Session) UnpreparedOne[P, R any](ctx context.Context, statement binding.Statement[P, R], value P, dst *R, options ...CompiledOptions) (bool, cql.Result, error) {
	q, inferred, err := unpreparedCall(s, statement, value, options)
	if err != nil {
		return false, InternalExecutionErrorResult(err), err
	}
	defer q.state.close()
	found, result, err := q.One(ctx, value, dst)
	return found, result, inferredMarkersError(err, inferred)
}

// UnpreparedApply runs a conditional statement once, reporting whether its
// condition applied, as Query.Apply does, and owns its query's cleanup.
func (s *Session) UnpreparedApply[P, R any](ctx context.Context, statement binding.Statement[P, R], value P, options ...CompiledOptions) (bool, cql.Result, error) {
	q, inferred, err := unpreparedCall(s, statement, value, options)
	if err != nil {
		return false, InternalExecutionErrorResult(err), err
	}
	defer q.state.close()
	applied, result, err := q.Apply(ctx, value)
	return applied, result, inferredMarkersError(err, inferred)
}

// UnpreparedEach visits rows synchronously and owns its query's cleanup.
func (s *Session) UnpreparedEach[P, R any](ctx context.Context, statement binding.Statement[P, R], value P, dst *R, fn func(*R) error, options ...CompiledOptions) (cql.Result, error) {
	if fn == nil {
		return nilEachCallback()
	}
	q, inferred, err := unpreparedCall(s, statement, value, options)
	if err != nil {
		return InternalExecutionErrorResult(err), err
	}
	defer q.state.close()
	result, err := q.Each(ctx, value, dst, fn)
	return result, inferredMarkersError(err, inferred)
}

// UnpreparedAll iterates rows as Query.All does and owns its query's cleanup:
// the query is closed when the iteration ends.
func (s *Session) UnpreparedAll[P, R any](ctx context.Context, statement binding.Statement[P, R], value P, dst *R, options ...CompiledOptions) iter.Seq2[*R, error] {
	return func(yield func(*R, error) bool) {
		q, inferred, err := unpreparedCall(s, statement, value, options)
		if err != nil {
			yield(nil, err)
			return
		}
		defer q.state.close()
		if _, err := q.Each(ctx, value, dst, yieldRow(yield)); err != nil {
			yield(nil, inferredMarkersError(err, inferred))
		}
	}
}

// UnpreparedRun executes one statement and returns an iterator over its rows
// with the function that releases its throwaway query. Close the rows first,
// then call release; both are safe to call again. A failure releases the query
// itself and returns no release function.
func (s *Session) UnpreparedRun[P, R any](ctx context.Context, statement binding.Statement[P, R], value P, options ...CompiledOptions) (Rows[R], func(), error) {
	q, inferred, err := unpreparedCall(s, statement, value, options)
	if err != nil {
		return Rows[R]{}, nil, err
	}
	rows, err := q.Run(ctx, value)
	if err != nil {
		q.state.close()
		return Rows[R]{}, nil, inferredMarkersError(err, inferred)
	}
	return rows, q.state.close, nil
}

// unpreparedCall builds the query that runs a throwaway call with its
// compiled options, used as they are. inferred holds the bind markers the
// driver inferred, and is empty when the statement had its own.
func unpreparedCall[P, R any](s *Session, statement binding.Statement[P, R], value P, options []CompiledOptions) (q *Query[P, R], inferred cql.Columns, err error) {
	given := statement.BindMarkers.Len() != 0
	names, err := unpreparedMarkers(&statement, value, true)
	if err != nil {
		return nil, cql.Columns{}, notSent(err)
	}
	if !given {
		inferred = statement.BindMarkers
	}
	var o CompiledOptions
	switch len(options) {
	case 0:
	case 1:
		o = options[0]
	default:
		return nil, cql.Columns{}, notSent(cqltype.TypeValidation("options", "at most one CompiledOptions"))
	}
	q, err = newUnpreparedQuery(s.Core(), statement, o, names)
	return q, inferred, notSent(err)
}

// inferredMarkersError adds the bind marker types the driver inferred to
// err when the server rejected the request as invalid: only the server
// checks an inferred type against its column, and a Go type of the wrong
// width, an int64 for an int column, fails there with a message about
// value sizes that does not say where the type came from.
func inferredMarkersError(err error, inferred cql.Columns) error {
	if err == nil || inferred.Len() == 0 {
		return err
	}
	server, ok := errors.AsType[cqlerr.ServerError](err)
	if !ok || server.Code() != cqlerr.CodeInvalid {
		return err
	}
	failure, ok := errors.AsType[*ExecutionError](err)
	if !ok {
		return err
	}
	types := make([]string, inferred.Len())
	for i := range types {
		column, _ := inferred.At(i)
		types[i] = column.Type.String()
	}
	failure.Err = fmt.Errorf("%w (bind markers inferred as (%s); set BindMarkers with WithBindMarkers, or prepare the statement)", failure.Err, strings.Join(types, ", "))
	return err
}

// unpreparedMarkers completes statement's BindMarkers for an unprepared
// execution with value. Without them, cql.DynamicParams takes its markers'
// types from the values, and a built-in positional mapping (cql.OneParam,
// cql.OneParamOf, cql.Params of cql.ParamAt fields) from the default CQL types
// of its fields' Go types. With byName, for a QUERY, which can name its
// values, a built-in mapping by name (cql.Param, cql.ParamsOf) takes one
// marker per field, named after it, and names returns the names the request
// sends its values with; a BATCH cannot name them. Any other statement with
// parameters, P other than cql.EmptyParams, is rejected, since its encoder
// would bind nothing.
func unpreparedMarkers[P, R any](statement *binding.Statement[P, R], value P, byName bool) (names []string, err error) {
	if statement.BindMarkers.Len() != 0 {
		return nil, nil
	}
	switch v := any(value).(type) {
	case cql.EmptyParams:
		return nil, nil
	case []cql.Value:
		if codec.DynamicParams(statement.Params) {
			specs := make([]cql.ColumnSpec, len(v))
			for i := range v {
				typ := v[i].Type()
				if typ.Equal(cql.DataType{}) {
					// cql.NullValue and cql.UnsetValue have no type; a
					// QUERY sends no marker types, and either is written
					// the same for any type, so blob stands in.
					typ = codec.BlobType
				}
				specs[i] = cql.ColumnSpec{Type: typ}
			}
			statement.BindMarkers = cql.NewColumns(specs...)
			return nil, nil
		}
	}
	markers, ok, err := codec.InferBindMarkers(statement.Params, byName)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, cqltype.TypeValidation("bind markers", "a statement with parameters executed without preparation needs BindMarkers")
	}
	statement.BindMarkers = markers
	if first, ok := markers.At(0); !ok || first.Name == "" {
		return nil, nil
	}
	names = make([]string, markers.Len())
	for i := range names {
		column, _ := markers.At(i)
		names[i] = column.Name
	}
	return names, nil
}

// UnpreparedRunPage executes one page of an unprepared statement, resuming
// from state, as Prepared.RunPage does with pageSize. The page holds its
// throwaway query until it is closed, which closes the query. A complete state
// returns an empty, complete page, and a failure returns none, with the query
// already closed.
func (s *Session) UnpreparedRunPage[P, R any](ctx context.Context, statement binding.Statement[P, R], value P, state cql.PageState, pageSize int32, options ...CompiledOptions) (*Page[R], error) {
	q, inferred, err := unpreparedCall(s, statement, value, options)
	if err != nil {
		return nil, err
	}
	page, err := q.RunPage(ctx, value, state, pageSize)
	if err != nil || state.Complete() {
		q.state.close()
		return page, inferredMarkersError(err, inferred)
	}
	// Closing the query closes the pages it ran, so it waits for this one. The
	// page's own release, which finishes the request, runs first: closing the
	// query first would end the execution as closed.
	release := page.privateStorage.release
	page.privateStorage.release = func() {
		if release != nil {
			release()
		}
		q.state.close()
	}
	return page, nil
}

// UnpreparedPages iterates the pages of an unprepared statement from state,
// as Prepared.Pages does, one request after another: it does not prefetch.
// Each page is closed when the loop body returns for it. A failure, or a
// paging history limit, is yielded once with a page whose State fetches the
// failed page again, and ends the iteration. A complete state yields no page.
func (s *Session) UnpreparedPages[P, R any](ctx context.Context, statement binding.Statement[P, R], value P, from cql.PageState, options ...CompiledOptions) iter.Seq2[*Page[R], error] {
	return func(yield func(*Page[R], error) bool) {
		if from.Complete() {
			return
		}
		var history paging.InternalPagingHistory
		if rt := runtimeOf(s.Core()); rt != nil {
			limits := rt.config.Limits
			history = paging.InternalPagingHistory{InternalMaxCount: limits.MaxPagingStates, InternalMaxBytes: limits.MaxPagingStateBytes}
		}
		state := from
		for {
			page, err := s.UnpreparedRunPage(ctx, statement, value, state, 0, options...)
			if err != nil {
				yield(InternalFailedPage[R](err, state), err)
				return
			}
			next := page.State()
			var limit error
			if next.More() {
				limit = history.InternalAdd(next)
			}
			ok := yieldPage(yield, page)
			if !ok || !next.More() {
				return
			}
			state = next
			if limit != nil {
				yield(InternalFailedPage[R](limit, state), limit)
				return
			}
		}
	}
}

// yieldPage yields page and closes it when the loop body returns, or panics,
// as Prepared.Pages does, so that its throwaway query is not left open.
func yieldPage[R any](yield func(*Page[R], error) bool, page *Page[R]) bool {
	defer func() { _ = page.Close() }()
	return yield(page, nil)
}
