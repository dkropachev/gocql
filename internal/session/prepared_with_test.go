// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"errors"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
)

// TestPreparedWithSharesPool checks that a view made by With runs on the
// pool of the Prepared it was made from, also through a view of a view, and
// builds none of its own.
func TestPreparedWithSharesPool(t *testing.T) {
	s, _, peers := runtimeTestSession(t, 1)
	defer s.Close()
	defer peers[0].Close()
	requests := make(chan oneShotRequest, 1)
	p := oneShotPrepare(t, s, peers[0], requests)
	view := p.With(CompiledOptions{}).With(CompiledOptions{})
	done := make(chan error, 1)
	go func() {
		var dst []byte
		_, _, err := view.One(context.Background(), 1, &dst, CompiledOptions{})
		done <- err
	}()
	r := <-requests
	if _, err := peers[0].Write(typedTestResponse(t, 4, r.stream, runtimeRowsBody(nil, "row"))); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	waitIdle(t, p, 1)
	if view.privateStorage.pool != nil || view.privateStorage.root != p {
		t.Fatal("the view built a pool of its own instead of sharing p's")
	}
}

// TestPreparedWithBrokenView checks that With on a view whose defaults did
// not combine keeps that view's error, rather than starting from zero
// defaults that would run the statement.
func TestPreparedWithBrokenView(t *testing.T) {
	p := new(Prepared[int32, []byte])
	unpaged, foreign := foreignOptions(t, Options{PageSize: cql.Some(cql.Unpaged)}, Options{Prefetch: cql.Some(1)})
	bad := p.With(unpaged).With(foreign)
	want := bad.DefaultsError()
	if want == nil {
		t.Fatal("another session's options over a view have no DefaultsError")
	}
	view := bad.With(testOptions(Options{Consistency: cql.Some(cql.ConsistencyOne)}))
	if err := view.DefaultsError(); !errors.Is(err, want) {
		t.Fatalf("With on a broken view: DefaultsError = %v, want %v", err, want)
	}
	if v := view.Defaults().Values(); v.PageSize.Set || v.Prefetch.Set || v.Consistency.Set {
		t.Fatalf("With on a broken view laid its defaults over the broken ones: %+v", v)
	}
}
