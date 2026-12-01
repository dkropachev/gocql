// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/binding"
	implCluster "github.com/scylladb/gocql/v2/internal/cluster"
	"github.com/scylladb/gocql/v2/internal/cqltype"
	"github.com/scylladb/gocql/v2/internal/link"
)

// StreamStatement pairs CQL and its parameters with a streaming result decoder.
type StreamStatement[P, R any] struct {
	CQL         string
	Params      cql.ParamEncoder[P]
	Rows        cql.StreamRowDecoder[R]
	BindMarkers cql.Columns
	Kind        cql.StatementKind
	Idempotent  bool
	// SelectBuilt marks a statement cql.StreamSelect built; PrepareStream
	// rejects one that is not a SELECT (binding.CheckSelectBuilt).
	SelectBuilt bool
}

// publicStreamStatement mirrors the layout of cql.StreamStatement
// (TestPublicStreamStatementLayout).
type publicStreamStatement[P, R any] struct { //nolint:govet // mirrors cql.StreamStatement field for field
	CQL         string
	Params      cql.ParamEncoder[P]
	Rows        cql.StreamRowDecoder[R]
	Idempotent  bool
	selectBuilt bool
}

// FromPublicStream returns the engine's form of the public statement s.
func FromPublicStream[P, R any](s *cql.StreamStatement[P, R]) StreamStatement[P, R] {
	m := link.Mirror[publicStreamStatement[P, R]](s)
	return StreamStatement[P, R]{CQL: m.CQL, Params: m.Params, Rows: m.Rows, Idempotent: m.Idempotent, SelectBuilt: m.selectBuilt}
}

// PreparedStream is immutable and shareable. Each worker creates its own Query.
// Its initial plan is immutable; each query revalidates changed result metadata.
type PreparedStream[P, R any] struct {
	prepared *Prepared[P, cql.EmptyRow]
	defaults CompiledOptions
	// defaultsErr is why defaults could not be laid over the defaults of
	// the view With was called on; Worker fails with it.
	defaultsErr error
	decoder     cql.StreamRowDecoder[R]
	plan        cql.CompiledStreamRow[R]
	columns     cql.Columns
}

// With returns a copy of p whose workers use defaults laid over p's own
// defaults field by field, sharing p's preparation.
func (p *PreparedStream[P, R]) With(defaults CompiledOptions) *PreparedStream[P, R] {
	if p == nil {
		return nil
	}
	v := *p
	if p.defaultsErr == nil {
		v.defaults, v.defaultsErr = composeOptions(p.defaults, defaults)
	}
	return &v
}

// DefaultsError returns why the defaults given to With cannot be used, an
// error Worker fails with, or nil.
func (p *PreparedStream[P, R]) DefaultsError() error {
	if p == nil {
		return nil
	}
	return p.defaultsErr
}

// Defaults returns the options With set, or the zero CompiledOptions.
func (p *PreparedStream[P, R]) Defaults() CompiledOptions {
	if p == nil {
		return CompiledOptions{}
	}
	return p.defaults
}

func (s *Session) PrepareStream[P, R any](ctx context.Context, statement StreamStatement[P, R], options PrepareOptions) (*PreparedStream[P, R], error) {
	return PrepareStream(ctx, s.Core(), statement, options)
}

func PrepareStream[P, R any](ctx context.Context, session *implCluster.Core, statement StreamStatement[P, R], options PrepareOptions) (*PreparedStream[P, R], error) {
	if statement.Rows == nil {
		return nil, cqltype.TypeValidation("stream decoder", "nil decoder")
	}
	base := binding.Statement[P, cql.EmptyRow]{CQL: statement.CQL, Params: statement.Params, Kind: statement.Kind, Idempotent: statement.Idempotent, SelectBuilt: statement.SelectBuilt, Rows: execRowsDecoder{}}
	prepared, err := prepareStatement(ctx, session, &base, options)
	if err != nil {
		return nil, err
	}
	var plan cql.CompiledStreamRow[R]
	// Conditional PREPARE responses can omit result metadata. In that case
	// the first actual response validates the stream decoder before any output.
	if prepared.columns.Len() != 0 || prepared.kind == cql.OrdinaryStatement {
		plan, err = statement.Rows.Compile(prepared.columns)
		if err != nil {
			return nil, err
		}
		if plan == nil {
			return nil, cqltype.TypeValidation("stream plan", "decoder returned nil plan")
		}
	}
	p := &Prepared[P, cql.EmptyRow]{privateStorage: PreparedStorage[P, cql.EmptyRow]{InternalState: prepared.state, kind: prepared.kind, idempotent: prepared.idempotent, params: prepared.params, rows: execRowsDecoder{}}}
	return &PreparedStream[P, R]{prepared: p, decoder: statement.Rows, columns: prepared.columns, plan: plan}, nil
}

// Query creates independent worker-owned execution state with fixed options.
func (p *PreparedStream[P, R]) Query(options StreamOptions) (*StreamQuery[P, R], error) {
	if p == nil || p.prepared == nil {
		return nil, cqltype.TypeValidation("prepared stream", "nil handle")
	}
	q, err := newStreamQuery(p.prepared, p.decoder, options)
	if err != nil {
		return nil, err
	}
	q.plans.columns, q.plans.plan = p.columns, p.plan
	return q, nil
}

// DefaultsQuery returns a reusable stream query of p with p's defaults, the
// options of a worker of a view, used as they are compiled: options.Options
// is ignored. It fails with the error the view's defaults could not be laid
// with.
func (p *PreparedStream[P, R]) DefaultsQuery(options StreamOptions) (*StreamQuery[P, R], error) {
	if p != nil && p.defaultsErr != nil {
		return nil, p.defaultsErr
	}
	if p == nil || p.prepared == nil {
		return nil, cqltype.TypeValidation("prepared stream", "nil handle")
	}
	q, err := newStreamQueryCompiled(p.prepared, p.decoder, options, p.defaults)
	if err != nil {
		return nil, err
	}
	q.plans.columns, q.plans.plan = p.columns, p.plan
	return q, nil
}

func (p *PreparedStream[P, R]) BindMarkers() cql.Columns {
	if p == nil {
		return cql.Columns{}
	}
	return p.prepared.BindMarkers()
}
func (p *PreparedStream[P, R]) Columns() cql.Columns {
	if p == nil {
		return cql.Columns{}
	}
	return p.prepared.Columns()
}
func (p *PreparedStream[P, R]) Info() PreparedInfo {
	if p == nil {
		return PreparedInfo{}
	}
	return p.prepared.Info()
}
