// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql

import (
	"context"
	"errors"
	"iter"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/execopt"
	implSession "github.com/scylladb/gocql/v2/internal/session"
)

// The verbs of the built queries run on an engine; the parameter value of every
// one is the []cql.Value of the call.

// engineOne reads the first row for value into dst, which may be nil.
func engineOne[P, R any](ctx context.Context, e *engine[P, R], value P, dst *R) (bool, cql.Result, error) {
	switch {
	case e.session == nil:
		res, err := notSent(errQuerySession())
		return false, res, err
	case e.prepared == nil:
		return e.session.UnpreparedOne(ctx, e.stmt, value, dst, e.options)
	default:
		return e.prepared.One(ctx, value, dst, execopt.Defaults)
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
			seq = e.prepared.All(ctx, value, nil, execopt.Defaults)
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
		return e.prepared.Exec(ctx, value, execopt.Defaults)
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
		found, res, err = e.prepared.One(ctx, value, &row, execopt.Defaults)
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
