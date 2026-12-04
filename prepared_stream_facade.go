// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql

import (
	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/execopt"
	implSession "github.com/scylladb/gocql/v2/internal/session"
	implTransport "github.com/scylladb/gocql/v2/internal/transport"
	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/routing"
)

// PreparedStream is an immutable statement prepared for caller-storage decoding.
// Share it between goroutines and create one StreamWorker per goroutine. It needs no Close.
// PrepareStream validates the streaming decoder against known result metadata;
// execution revalidates it whenever the actual result metadata changes.
//
// Session.PrepareStream makes a PreparedStream. A zero PreparedStream has no
// columns, and its Worker returns a cql.ValidationError.
type PreparedStream[P, R any] implSession.PreparedStream[P, R]

// Worker creates a reusable stream execution with fixed options. Close the
// worker when its goroutine finishes, and close each execution cursor before
// reusing it. At most one execopt.StreamOptions may be passed; omitting it
// buffers one page. Execution overrides are the defaults of a view made by
// With, or else the session defaults. A view whose defaults With could not
// compile, or lay over those of the view it was called on, fails Worker
// with the error Err returns.
func (p *PreparedStream[P, R]) Worker(options ...execopt.StreamOptions) (*StreamWorker[P, R], error) {
	var o execopt.StreamOptions
	switch len(options) {
	case 0:
	case 1:
		o = options[0]
	default:
		return nil, tooManyStreamWorkerOptions()
	}
	q, err := (*implSession.PreparedStream[P, R])(p).DefaultsQuery(implSession.StreamOptions{Limits: streamLimits(o), Incremental: o.Incremental.Enabled})
	return (*StreamWorker[P, R])(q), err
}

// With returns a view of p whose workers and Routing use defaults instead
// of the session defaults, as Prepared.With does. With compiles defaults on
// p's session, as Session.CompileOptions does; a compile error is the
// view's Err. The view shares p's preparation; making one costs compiling
// defaults and one small allocation, and neither needs closing. With on a
// view lays defaults over the view's own field by field, as a call's options
// are laid over a Prepared view's; for a clean replacement, call With on the
// PreparedStream that Session.PrepareStream returned.
func (p *PreparedStream[P, R]) With(defaults execopt.Options) *PreparedStream[P, R] {
	o, err := internalOptions(defaults)
	return (*PreparedStream[P, R])((*implSession.PreparedStream[P, R])(p).WithValues(o, err))
}

// Err returns why With could not compile the defaults of a view or lay them
// over those of the view it was called on, the error Worker fails with, or
// nil.
// A view whose Err is set keeps it in every view made from it by With. A
// PreparedStream that Session.PrepareStream returned has no error.
func (p *PreparedStream[P, R]) Err() error {
	return (*implSession.PreparedStream[P, R])(p).DefaultsError()
}

// Routing reports where an execution of the statement with value and
// options would be routed, without executing it, as Prepared.Routing does:
// the keyspace, table, token and statement kind, and the consistency, serial
// consistency, host and shard the options resolve to. The options are laid
// over the defaults of a view made by With, as a worker's are. Pass the
// token to metadata.Snapshot.Replicas, or call Plan for the routes, to pick
// a replica for execopt.Options.Target. Routing
// takes no pooled query and is safe for concurrent use. At most one
// execopt.CompiledOptions may be passed. A view whose Err is set returns
// that error, and options another session compiled their
// cql.ValidationError, as they are; a closed session returns
// cqlerr.ErrClosed.
func (p *PreparedStream[P, R]) Routing(value P, options ...execopt.CompiledOptions) (routing.Info, error) {
	o, ok := oneOption(options)
	if !ok {
		return routing.Info{}, tooManyOptions()
	}
	return (*implSession.PreparedStream[P, R])(p).Routing(value, o)
}

// Plan returns the routes, in order, that an execution of the statement
// with value and options would try, as Prepared.Plan does, with the options
// laid over the defaults of a view made by With.
func (p *PreparedStream[P, R]) Plan(value P, options ...execopt.CompiledOptions) ([]metadata.Route, error) {
	o, ok := oneOption(options)
	if !ok {
		return nil, tooManyOptions()
	}
	return (*implSession.PreparedStream[P, R])(p).Plan(value, o)
}

// BindMarkers returns the immutable bind-marker metadata, one column per
// marker, as the server reported it when preparing.
func (p *PreparedStream[P, R]) BindMarkers() cql.Columns {
	return (*implSession.PreparedStream[P, R])(p).BindMarkers()
}

// Columns returns the result metadata last adopted for the statement: the
// metadata of its preparation, replaced when a re-preparation or a response
// after a schema change reports new columns. A worker's own metadata can be newer.
func (p *PreparedStream[P, R]) Columns() cql.Columns {
	return (*implSession.PreparedStream[P, R])(p).Columns()
}

// Statement returns a copy of the statement p was prepared from, as
// Session.PrepareStream was given it; a view made by With returns its
// PreparedStream's. A zero PreparedStream returns the zero statement.
func (p *PreparedStream[P, R]) Statement() cql.StreamStatement[P, R] {
	return (*implSession.PreparedStream[P, R])(p).Statement()
}

// Info returns preparation information.
func (p *PreparedStream[P, R]) Info() PreparedInfo {
	return PreparedInfo((*implSession.PreparedStream[P, R])(p).Info())
}

// defaultMaxGrowBytes is the per-row growth an unset
// execopt.StreamOptions.MaxGrowBytes allows.
const defaultMaxGrowBytes = 1 << 20

// streamLimits is the internal form of the limits of o, with an unset
// MaxGrowBytes taking its default; only an incremental stream has the
// receive limits of IncrementalLimits.
func streamLimits(o execopt.StreamOptions) implTransport.StreamLimits {
	grow := int64(defaultMaxGrowBytes)
	if o.MaxGrowBytes.Set {
		grow = int64(o.MaxGrowBytes.Value)
	}
	var l execopt.IncrementalLimits
	if o.Incremental.Enabled {
		l = o.Incremental
	}
	return implTransport.StreamLimits{
		MaxMetadataBytes: int64(l.MaxMetadataBytes), ReadAheadBytes: l.ReadAheadBytes,
		DiscardBytes: o.DiscardBytes, MaxTransformBytes: int64(l.MaxTransformBytes),
		MaxGrowBytes: grow,
	}
}
