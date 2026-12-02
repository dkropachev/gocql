// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/internal/binding"
)

// TestInferredMarkersInvalidQuery checks that a server InvalidQuery error on
// an unprepared statement whose bind markers the driver inferred names the
// inferred types, still matches the server error, and that a statement with
// its own BindMarkers, or another server error, is left as it was.
func TestInferredMarkersInvalidQuery(t *testing.T) {
	serve := func(t *testing.T, code cqlerr.ErrorCode) *Session {
		s, _, peers := runtimeTestSession(t, 1)
		t.Cleanup(func() { _ = peers[0].Close() })
		go func() {
			for {
				_, stream, _, err := readRequest(peers[0])
				if err != nil {
					return
				}
				if _, err := peers[0].Write(errorResponse(t, stream, code, nil)); err != nil {
					return
				}
			}
		}()
		return InternalWrapSession(s)
	}
	statement := binding.Statement[int64, cql.EmptyRow]{Kind: cql.OrdinaryStatement, CQL: "UPDATE ks.tbl SET v = 1 WHERE k = ?", Params: cql.OneParamOf[int64](), Rows: cql.Row[cql.EmptyRow]()}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	const hint = "bind markers inferred as (bigint)"

	s := serve(t, cqlerr.CodeInvalid)
	_, err := s.UnpreparedExec(ctx, statement, 1)
	if err == nil || !strings.Contains(err.Error(), hint) || !strings.Contains(err.Error(), "WithBindMarkers") {
		t.Fatalf("UnpreparedExec = %v, want the inferred types", err)
	}
	if server, ok := errors.AsType[cqlerr.ServerError](err); !ok || server.Code() != cqlerr.CodeInvalid {
		t.Fatalf("err = %v no longer matches the server error", err)
	}
	if _, _, err := s.UnpreparedOne(ctx, statement, 1, nil); err == nil || !strings.Contains(err.Error(), hint) {
		t.Fatalf("UnpreparedOne = %v, want the inferred types", err)
	}
	for _, err := range s.UnpreparedAll(ctx, statement, 1, nil) {
		if err == nil || !strings.Contains(err.Error(), hint) {
			t.Fatalf("UnpreparedAll = %v, want the inferred types", err)
		}
	}

	given := statement
	given.BindMarkers = cql.NewColumns(cql.ColumnSpec{Name: "k", Type: cql.BigIntType})
	if _, err := s.UnpreparedExec(ctx, given, 1); err == nil || strings.Contains(err.Error(), "inferred") {
		t.Fatalf("UnpreparedExec with BindMarkers = %v, want the server error alone", err)
	}

	other := serve(t, cqlerr.CodeSyntax)
	if _, err := other.UnpreparedExec(ctx, statement, 1); err == nil || strings.Contains(err.Error(), "inferred") {
		t.Fatalf("UnpreparedExec on a syntax error = %v, want the server error alone", err)
	}
}
