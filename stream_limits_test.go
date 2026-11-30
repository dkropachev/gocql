// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql

import (
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/execopt"
)

// TestStreamLimitsMaxGrowBytes checks that an unset MaxGrowBytes lets a
// row grow 1 MiB, that Some(0) allows no growth, and that the other limits
// pass through unchanged.
func TestStreamLimitsMaxGrowBytes(t *testing.T) {
	for _, test := range []struct {
		grow cql.Option[int64]
		want int64
	}{
		{cql.Option[int64]{}, 1 << 20},
		{cql.Some(int64(0)), 0},
		{cql.Some(int64(4096)), 4096},
		{cql.Some(int64(-1)), -1}, // rejected when the stream starts
	} {
		got := streamLimits(execopt.StreamLimits{MaxGrowBytes: test.grow, DiscardBytes: 7, MaxMetadataBytes: 9})
		if got.MaxGrowBytes != test.want || got.DiscardBytes != 7 || got.MaxMetadataBytes != 9 {
			t.Errorf("%+v: got %+v", test.grow, got)
		}
	}
}
