// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/observe"
)

// TestRequestStartPreparedIdempotent checks that the Request hook learns
// whether the request runs a prepared statement and whether it is
// idempotent, as the statement or the options decide.
func TestRequestStartPreparedIdempotent(t *testing.T) {
	s, _, _ := runtimeTestSession(t, 1)
	defer s.Close()
	prepared := func(t *testing.T) *Bound[cql.Bytes] {
		columns := cql.NewColumns(cql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "value", Type: cql.BlobType})
		state, _ := preparedState(t, s, columns)
		handle := new(Prepared[cql.EmptyParams, cql.Bytes])
		storage := PreparedData(handle)
		storage.InternalState = state
		storage.params = codecTestMust(cql.NoParams.Compile(cql.NewColumns()))
		storage.rows = cql.OneColumn(cql.BytesViewCodec)
		b := codecTestMust(BindBorrowed(handle, cql.EmptyParams{}))
		t.Cleanup(b.Close)
		return b
	}
	unprepared := func(t *testing.T) *Bound[cql.Bytes] {
		b := runtimeQuery(t)
		t.Cleanup(b.Close)
		return b
	}
	for _, tc := range []struct {
		name                         string
		bound                        func(*testing.T) *Bound[cql.Bytes]
		idempotent                   cql.Option[bool]
		wantPrepared, wantIdempotent bool
	}{
		{"unprepared", unprepared, cql.Option[bool]{}, false, false},
		{"unprepared idempotent", unprepared, cql.Some(true), false, true},
		{"prepared", prepared, cql.Option[bool]{}, true, false},
		{"prepared idempotent", prepared, cql.Some(true), true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var got observe.RequestStart
			hooks := observe.Hooks{Request: func(ctx context.Context, start observe.RequestStart) (context.Context, func(observe.RequestEvent)) {
				got = start
				return ctx, nil
			}}
			options, err := NewCompiledOptions(s, Options{Observer: hooks, Idempotent: tc.idempotent})
			if err != nil {
				t.Fatal(err)
			}
			_, cancel, request, err := InternalAdmitExecution(context.Background(), s, tc.bound(t), options)
			if err != nil {
				t.Fatal(err)
			}
			cancel()
			request.InternalLogical.InternalFinish(cql.Result{}, context.Canceled)
			request.InternalLogical.releaseInput()
			if got.Prepared != tc.wantPrepared || got.Idempotent != tc.wantIdempotent {
				t.Fatalf("Prepared, Idempotent = %v, %v; want %v, %v", got.Prepared, got.Idempotent, tc.wantPrepared, tc.wantIdempotent)
			}
		})
	}
}
