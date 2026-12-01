// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql

import (
	"testing"

	"github.com/scylladb/gocql/v2/execopt"
)

// TestCompileOptionsRequiresSession checks that options cannot be compiled
// without a session.
func TestCompileOptionsRequiresSession(t *testing.T) {
	var s *testSession
	if _, err := s.CompileOptions(execopt.Options{}); err == nil {
		t.Fatal("options bound without a session")
	}
}
