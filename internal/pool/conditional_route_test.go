// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package pool

import (
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/routing"
)

// TestConditionalRoute checks that a SERIAL or LOCAL_SERIAL read, whose
// routing.Info keeps its own ordinary kind, keeps the strict shard pin of a
// conditional statement.
func TestConditionalRoute(t *testing.T) {
	for _, tc := range []struct {
		kind        cql.StatementKind
		consistency cql.Consistency
		want        bool
	}{
		{cql.OrdinaryStatement, cql.ConsistencyQuorum, false},
		{cql.OrdinaryStatement, cql.ConsistencySerial, true},
		{cql.OrdinaryStatement, cql.ConsistencyLocalSerial, true},
		{cql.ConditionalStatement, cql.ConsistencyQuorum, true},
		{cql.UnknownStatement, cql.ConsistencyOne, true},
	} {
		if got := ConditionalRoute(routing.Info{StatementKind: tc.kind, Consistency: tc.consistency}); got != tc.want {
			t.Errorf("ConditionalRoute(%v at %v) = %t, want %t", tc.kind, tc.consistency, got, tc.want)
		}
	}
}
