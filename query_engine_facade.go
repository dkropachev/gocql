// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql

//go:generate go run ./internal/gen/queryargs/cmd

import (
	"context"
	"errors"
	"fmt"
	"iter"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/execopt"
	"github.com/scylladb/gocql/v2/internal/codec"
	implSession "github.com/scylladb/gocql/v2/internal/session"
)

// The verbs of the built queries run on an engine, whatever the type of the
// parameter value: the untyped queries pass their []cql.Value, and the typed
// ones, Select1 to WriteReturning4, the nested cql.Pair of their arguments, built
// on the caller's stack.

// engineOne reads the first row for value into dst, which may be nil.
func engineOne[P, R any](ctx context.Context, e *engine[P, R], value P, dst *R) (bool, cql.Result, error) {
	switch {
	case e.session == nil:
		res, err := notSent(errQuerySession())
		return false, res, err
	case e.prepared == nil:
		return e.session.UnpreparedOne(ctx, e.stmt, value, dst, e.options)
	default:
		return e.prepared.One(ctx, value, dst, execopt.CompiledOptions{})
	}
}

// engineAll iterates every row for value, each a new R detached from the
// response.
func engineAll[P, R any](ctx context.Context, e *engine[P, R], value P) iter.Seq2[R, error] {
	return func(yield func(R, error) bool) {
		var seq iter.Seq2[*R, error]
		switch {
		case e.session == nil:
			var zero R
			yield(zero, implSession.InternalNotSent(errQuerySession()))
			return
		case e.prepared == nil:
			seq = e.session.UnpreparedAll(ctx, e.stmt, value, nil, e.options)
		default:
			seq = e.prepared.All(ctx, value, nil, execopt.CompiledOptions{})
		}
		for row, err := range seq {
			if err != nil {
				var zero R
				yield(zero, err)
				return
			}
			if !yield(*row, nil) {
				return
			}
		}
	}
}

// engineExec sends the write for value.
func engineExec[P any](ctx context.Context, e *engine[P, cql.EmptyRow], value P) (cql.Result, error) {
	switch {
	case e.session == nil:
		return notSent(errQuerySession())
	case e.prepared == nil:
		return e.session.UnpreparedExec(ctx, e.stmt, value, e.options)
	default:
		return e.prepared.Exec(ctx, value, execopt.CompiledOptions{})
	}
}

// engineCAS sends the lightweight transaction for value and returns its
// [applied] row with the existing one. A conditional statement's response
// always has a row, so none means the statement is not conditional; the check
// is one comparison after the call.
func engineCAS[P, R any](ctx context.Context, e *engine[P, cql.CASRow[R]], value P) (cql.CASRow[R], cql.Result, error) {
	var row cql.CASRow[R]
	var res cql.Result
	var err error
	found := true
	switch {
	case e.session == nil:
		res, err = notSent(errQuerySession())
	case e.prepared == nil:
		found, res, err = e.session.UnpreparedOne(ctx, e.stmt, value, &row, e.options)
	default:
		found, res, err = e.prepared.One(ctx, value, &row, execopt.CompiledOptions{})
	}
	if err != nil {
		return cql.CASRow[R]{}, res, err
	}
	if !found {
		return cql.CASRow[R]{}, res, errNotConditional()
	}
	return row, res, nil
}

// errNotConditional is the error of a ReturnsApplied statement whose response
// has no [applied] row.
func errNotConditional() error {
	return &cql.ValidationError{Field: "statement", Err: errors.New("statement is not conditional: its response has no [applied] row; remove ReturnsApplied")}
}

// engineAddTo adds the statement with value to b as a member.
func engineAddTo[P, R any](e *engine[P, R], b *Batch, value P) error {
	switch {
	case e.session == nil:
		return errQuerySession()
	case e.prepared == nil:
		return b.AddUnprepared(e.session, e.stmt, value)
	default:
		return b.Add(e.prepared, value)
	}
}

// buildTypedEngine is buildEngine for a statement of arity positional typed
// arguments. It fails at Build, once, where an untyped query fails at its
// first call: an unprepared statement whose types have no default CQL type is
// refused here, as UnpreparedExec would at the call, and a prepared one whose
// bind markers are not arity in number is refused with the count the server
// reports.
func buildTypedEngine[P, R any](ctx context.Context, b spec, stmt cql.Statement[P, R], check crossCheck, arity int) (engine[P, R], error) {
	if err := b.check(); err != nil {
		return engine[P, R]{}, err
	}
	if b.unprepared {
		// A statement with parameters sent unprepared takes their types from
		// the Go types, which Build checks once.
		if _, ok, err := codec.InferBindMarkers(stmt.Params, false); err != nil {
			return engine[P, R]{}, err
		} else if !ok {
			return engine[P, R]{}, &cql.ValidationError{Field: "statement", Err: fmt.Errorf("the %d argument types have no default CQL type for an unprepared query", arity)}
		}
	}
	e, err := buildEngine(ctx, b, stmt, check)
	if err == nil || b.unprepared {
		return e, err
	}
	if count, ok := markerCount(ctx, b, stmt.CQL, check.kind); ok && count != arity {
		return engine[P, R]{}, &cql.ValidationError{Field: "statement", Err: argumentCountError(count, arity)}
	}
	return engine[P, R]{}, err
}

// markerCount asks the server how many bind markers text has, by preparing it
// with an encoder that takes any number, which Build does only to explain a
// failure.
func markerCount(ctx context.Context, b spec, text string, kind cql.StatementKind) (int, bool) {
	probe := cql.NewStatement(text, cql.DynamicParams, cql.DynamicRows).WithKind(kind)
	p, err := b.session.Prepare(ctx, probe)
	if err != nil {
		return 0, false
	}
	return p.internal().BindMarkers().Len(), true
}

func argumentCountError(markers, arity int) error {
	switch {
	case markers == 0:
		return fmt.Errorf("the statement has no bind markers, but Args%d declares %d arguments: leave out Args%d", arity, arity, arity)
	case markers <= 4:
		return fmt.Errorf("the statement has %d bind markers, but Args%d declares %d arguments: use Args%d", markers, arity, arity, markers)
	default:
		return fmt.Errorf("the statement has %d bind markers, but Args%d declares %d arguments: typed arguments go up to 4, pass the rest as cql.Value without Args", markers, arity, arity)
	}
}
