// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package connectivity

import (
	"errors"
	"fmt"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
)

// TestSupersededIsTransient checks that an opening the topology superseded,
// as the pool and client routes report it, is a transient connection error
// a connect retries, not a cql.ValidationError of the caller's.
func TestSupersededIsTransient(t *testing.T) {
	err := fmt.Errorf("open: %w", Superseded("pool generation", "opening attempt belongs to superseded sharder"))
	if _, ok := errors.AsType[*cql.ValidationError](err); ok {
		t.Fatalf("%v is a ValidationError", err)
	}
	if !errors.Is(err, cqlerr.ErrConnectionClosed) {
		t.Fatalf("%v does not match ErrConnectionClosed", err)
	}
	if k := cqlerr.KindOf(err); k != cqlerr.KindConnection || !k.Transient() {
		t.Fatalf("KindOf(%v) = %v, want a transient KindConnection", err, k)
	}
	if got, want := err.Error(), "open: gocql: pool generation: opening attempt belongs to superseded sharder"; got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
}
