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
	"github.com/scylladb/gocql/v2/metadata"
	routing2 "github.com/scylladb/gocql/v2/routing"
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

// ToPublicStream returns the public form of s, the inverse of
// FromPublicStream.
func ToPublicStream[P, R any](s *StreamStatement[P, R]) cql.StreamStatement[P, R] {
	var out cql.StreamStatement[P, R]
	*link.Mirror[publicStreamStatement[P, R]](&out) = publicStreamStatement[P, R]{CQL: s.CQL, Params: s.Params, Rows: s.Rows, Idempotent: s.Idempotent, selectBuilt: s.SelectBuilt}
	return out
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
	// statement is the statement as PrepareStream was given it.
	statement StreamStatement[P, R]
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

// WithValues returns p.With of values compiled on p's session, as
// Prepared.WithValues does.
func (p *PreparedStream[P, R]) WithValues(values Options, err error) *PreparedStream[P, R] {
	if p == nil {
		return nil
	}
	var compiled CompiledOptions
	if err == nil && p.defaultsErr == nil {
		var state *InternalPreparedState
		if p.prepared != nil {
			state = p.prepared.privateStorage.InternalState
		}
		compiled, err = compileValues(state, values)
	}
	if err == nil {
		return p.With(compiled)
	}
	v := *p
	if v.defaultsErr == nil {
		v.defaultsErr = err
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
	p := &Prepared[P, cql.EmptyRow]{privateStorage: PreparedStorage[P, cql.EmptyRow]{InternalState: prepared.state, kind: prepared.kind, idempotent: prepared.idempotent, counterUpdate: prepared.counterUpdate, params: prepared.params, rows: execRowsDecoder{}}}
	return &PreparedStream[P, R]{prepared: p, decoder: statement.Rows, columns: prepared.columns, plan: plan, statement: statement}, nil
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

// Routing returns the routing information of an execution of the statement
// with value and options laid over p's defaults, as Prepared.Routing does.
// It sends nothing, so its errors are returned as they are.
func (p *PreparedStream[P, R]) Routing(value P, options CompiledOptions) (routing2.Info, error) {
	if p == nil || p.prepared == nil {
		return routing2.Info{}, cqltype.TypeValidation("prepared stream", "nil handle")
	}
	if p.defaultsErr != nil {
		return routing2.Info{}, p.defaultsErr
	}
	o, err := composeOptions(p.defaults, options)
	if err != nil {
		return routing2.Info{}, err
	}
	return p.prepared.Routing(value, o)
}

// Plan returns the routes of an execution of the statement with value and
// options laid over p's defaults, as Prepared.Plan does.
func (p *PreparedStream[P, R]) Plan(value P, options CompiledOptions) ([]metadata.Route, error) {
	if p == nil || p.prepared == nil {
		return nil, cqltype.TypeValidation("prepared stream", "nil handle")
	}
	if p.defaultsErr != nil {
		return nil, p.defaultsErr
	}
	o, err := composeOptions(p.defaults, options)
	if err != nil {
		return nil, err
	}
	return p.prepared.Plan(value, o)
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

// Statement returns a copy of the statement p was prepared from, or the zero
// statement for a nil p.
func (p *PreparedStream[P, R]) Statement() cql.StreamStatement[P, R] {
	if p == nil {
		return cql.StreamStatement[P, R]{}
	}
	return ToPublicStream(&p.statement)
}

func (p *PreparedStream[P, R]) Info() PreparedInfo {
	if p == nil {
		return PreparedInfo{}
	}
	return p.prepared.Info()
}
