// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cqlerr

import (
	"strings"
	"testing"
)

// TestSchemaChangedError checks that the message names the reason and never
// the statement, which ExecutionError names under WithErrorStatementText.
func TestSchemaChangedError(t *testing.T) {
	t.Parallel()
	for reason, want := range map[SchemaChangedReason]string{
		0:                          "schema changed",
		SchemaChangedParameters:    "bound parameters changed",
		SchemaChangedRouting:       "partition key, table or partitioner changed",
		SchemaChangedStatementKind: "statement kind changed",
		SchemaChangedDependency:    "a table or type it depends on changed during a row stream",
		99:                         "SchemaChangedReason(99)",
	} {
		if got := reason.String(); got != want {
			t.Errorf("%d: String() = %q, want %q", reason, got, want)
		}
		err := &SchemaChangedError{Statement: "SELECT hidden FROM t", Reason: reason}
		if msg := err.Error(); !strings.Contains(msg, want) || strings.Contains(msg, "hidden") || !strings.HasSuffix(msg, "; prepare it again") {
			t.Errorf("%d: Error() = %q", reason, msg)
		}
	}
}
