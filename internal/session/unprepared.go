// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"iter"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/binding"
	"github.com/scylladb/gocql/v2/internal/codec"
	"github.com/scylladb/gocql/v2/internal/cqltype"
)

// UnpreparedExec executes one CQL text command and owns its query's cleanup.
func (s *Session) UnpreparedExec[P any](ctx context.Context, statement binding.Statement[P, cql.EmptyRow], value P, options ...CompiledOptions) (cql.Result, error) {
	q, err := unpreparedCall(s, statement, value, options)
	if err != nil {
		return InternalExecutionErrorResult(err), err
	}
	defer q.state.close()
	return q.Exec(ctx, value)
}

// UnpreparedOne reads one owned row and owns its query's cleanup.
func (s *Session) UnpreparedOne[P, R any](ctx context.Context, statement binding.Statement[P, R], value P, dst *R, options ...CompiledOptions) (bool, cql.Result, error) {
	q, err := unpreparedCall(s, statement, value, options)
	if err != nil {
		return false, InternalExecutionErrorResult(err), err
	}
	defer q.state.close()
	return q.One(ctx, value, dst)
}

// UnpreparedApply runs a conditional statement once, reporting whether its
// condition applied, as Query.Apply does, and owns its query's cleanup.
func (s *Session) UnpreparedApply[P, R any](ctx context.Context, statement binding.Statement[P, R], value P, options ...CompiledOptions) (bool, cql.Result, error) {
	q, err := unpreparedCall(s, statement, value, options)
	if err != nil {
		return false, InternalExecutionErrorResult(err), err
	}
	defer q.state.close()
	return q.Apply(ctx, value)
}

// UnpreparedEach visits rows synchronously and owns its query's cleanup.
func (s *Session) UnpreparedEach[P, R any](ctx context.Context, statement binding.Statement[P, R], value P, dst *R, fn func(*R) error, options ...CompiledOptions) (cql.Result, error) {
	if fn == nil {
		return nilEachCallback()
	}
	q, err := unpreparedCall(s, statement, value, options)
	if err != nil {
		return InternalExecutionErrorResult(err), err
	}
	defer q.state.close()
	return q.Each(ctx, value, dst, fn)
}

// UnpreparedAll iterates rows as Query.All does and owns its query's cleanup:
// the query is closed when the iteration ends.
func (s *Session) UnpreparedAll[P, R any](ctx context.Context, statement binding.Statement[P, R], value P, dst *R, options ...CompiledOptions) iter.Seq2[*R, error] {
	return func(yield func(*R, error) bool) {
		q, err := unpreparedCall(s, statement, value, options)
		if err != nil {
			yield(nil, err)
			return
		}
		defer q.state.close()
		if _, err := q.Each(ctx, value, dst, yieldRow(yield)); err != nil {
			yield(nil, err)
		}
	}
}

// unpreparedCall builds the query that runs a throwaway call with its
// compiled options, used as they are.
func unpreparedCall[P, R any](s *Session, statement binding.Statement[P, R], value P, options []CompiledOptions) (*Query[P, R], error) {
	names, err := unpreparedMarkers(&statement, value, true)
	if err != nil {
		return nil, notSent(err)
	}
	var o CompiledOptions
	switch len(options) {
	case 0:
	case 1:
		o = options[0]
	default:
		return nil, notSent(cqltype.TypeValidation("options", "at most one CompiledOptions"))
	}
	q, err := newUnpreparedQuery(s.Core(), statement, o, names)
	return q, notSent(err)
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
