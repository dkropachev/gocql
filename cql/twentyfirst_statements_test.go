// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"errors"
	"testing"
)

// TestMustParseBatchKind checks that MustParseBatchKind parses as
// ParseBatchKind does and panics with its error, as MustParseConsistency
// does for ParseConsistency.
func TestMustParseBatchKind(t *testing.T) {
	for _, kind := range []BatchKind{LoggedBatch, UnloggedBatch, CounterBatch} {
		if got := MustParseBatchKind(kind.String()); got != kind {
			t.Errorf("MustParseBatchKind(%q) = %v", kind.String(), got)
		}
	}
	defer func() {
		err, _ := recover().(error)
		if !errors.As(err, new(*ValidationError)) {
			t.Errorf("MustParseBatchKind(bad) panicked with %v, want a ValidationError", err)
		}
	}()
	MustParseBatchKind("bad")
}
