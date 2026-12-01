// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/execopt"
)

// TestUnpreparedCompiledOptions checks that the Unprepared calls take
// execopt.CompiledOptions and apply them, and that invalid values never reach a
// call: Session.CompileOptions rejects them. Options another session
// compiled fail with a ValidationError of "options" before anything is
// sent, while the zero CompiledOptions works on every session.
func TestUnpreparedCompiledOptions(t *testing.T) {
	s, _, peers := runtimeTestSession(t, 1)
	srv := newGridServer(t, peers[0], gridPages(t))
	defer srv.stop(t, peers[0])
	defer func() { _ = s.Close() }()
	if _, err := s.CompileOptions(execopt.Options{ExecutionTimeout: cql.Some(-time.Second)}); !hasValidation(err) {
		t.Fatalf("CompileOptions of a negative timeout = %v, want a ValidationError", err)
	}
	options, err := s.CompileOptions(gridOptions)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var dst []byte
	if _, _, err := s.UnpreparedOne(ctx, gridSelect(), gridKey, &dst, options); err != nil {
		t.Fatalf("UnpreparedOne: %v", err)
	}
	if sent := srv.sent(); len(sent) != 1 || sent[0].consistency != cql.ConsistencyThree {
		t.Fatalf("sent %+v, want one request at THREE", sent)
	}
	other, _, _ := runtimeTestSession(t, 0)
	defer func() { _ = other.Close() }()
	foreign := other.MustCompileOptions(gridOptions)
	if _, _, err := s.UnpreparedOne(ctx, gridSelect(), gridKey, &dst, foreign); !isValidationField(err, "options") {
		t.Fatalf("UnpreparedOne with another session's options = %v, want a ValidationError of options", err)
	}
	if _, _, err := s.UnpreparedOne(ctx, gridSelect(), gridKey, &dst, execopt.CompiledOptions{}); err != nil {
		t.Fatalf("UnpreparedOne with the zero options: %v", err)
	}
	if sent := srv.sent(); len(sent) != 2 {
		t.Fatalf("sent %d requests, want the zero options' only", len(sent))
	}
}

func hasValidation(err error) bool {
	_, ok := errors.AsType[*cql.ValidationError](err)
	return ok
}
