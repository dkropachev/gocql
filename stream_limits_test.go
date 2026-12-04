// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql

import (
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/execopt"
)

// TestStreamLimitsMaxGrowBytes checks that an unset MaxGrowBytes lets a
// row grow 1 MiB, that Some(0) allows no growth, and that DiscardBytes
// passes through unchanged.
func TestStreamLimitsMaxGrowBytes(t *testing.T) {
	for _, test := range []struct {
		grow cql.Option[int]
		want int64
	}{
		{cql.Option[int]{}, 1 << 20},
		{cql.Some(0), 0},
		{cql.Some(4096), 4096},
		{cql.Some(-1), -1}, // rejected when the stream starts
	} {
		got := streamLimits(execopt.StreamOptions{MaxGrowBytes: test.grow, DiscardBytes: 7})
		if got.MaxGrowBytes != test.want || got.DiscardBytes != 7 {
			t.Errorf("%+v: got %+v", test.grow, got)
		}
	}
}

// TestStreamOptionsIncremental checks that only an enabled Incremental carries
// the receive limits of IncrementalLimits, so that a buffered stream cannot
// be given them, and that its zero value takes every default.
func TestStreamOptionsIncremental(t *testing.T) {
	limits := execopt.IncrementalLimits{Enabled: true, MaxMetadataBytes: 9, ReadAheadBytes: 10, MaxTransformBytes: 11}
	got := streamLimits(execopt.StreamOptions{Incremental: limits, DiscardBytes: 7})
	if got.MaxMetadataBytes != 9 || got.ReadAheadBytes != 10 || got.MaxTransformBytes != 11 || got.DiscardBytes != 7 {
		t.Fatalf("incremental limits = %+v", got)
	}
	disabled := limits
	disabled.Enabled = false
	got = streamLimits(execopt.StreamOptions{Incremental: disabled})
	if got.MaxMetadataBytes != 0 || got.ReadAheadBytes != 0 || got.MaxTransformBytes != 0 {
		t.Fatalf("a disabled Incremental passed its limits: %+v", got)
	}
	got = streamLimits(execopt.StreamOptions{Incremental: execopt.IncrementalLimits{Enabled: true}})
	if got.MaxMetadataBytes != 0 || got.ReadAheadBytes != 0 || got.MaxTransformBytes != 0 || got.DiscardBytes != 0 {
		t.Fatalf("default incremental limits = %+v, want zero fields that take defaults", got)
	}
}
