// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package metadata_test

import (
	"math"
	"testing"

	"github.com/scylladb/gocql/v2/metadata"
)

// TestTokenRangeContains checks that Contains holds the tokens greater than
// Start and at most End, and none of a range that does not move forward.
func TestTokenRangeContains(t *testing.T) {
	t.Parallel()
	cases := []struct {
		r     metadata.TokenRange
		token int64
		want  bool
	}{
		{metadata.TokenRange{Start: -10, End: 10}, -10, false},
		{metadata.TokenRange{Start: -10, End: 10}, -9, true},
		{metadata.TokenRange{Start: -10, End: 10}, 10, true},
		{metadata.TokenRange{Start: -10, End: 10}, 11, false},
		{metadata.TokenRange{Start: math.MinInt64, End: math.MaxInt64}, math.MinInt64, false},
		{metadata.TokenRange{Start: math.MinInt64, End: math.MaxInt64}, math.MaxInt64, true},
		{metadata.TokenRange{Start: 10, End: -10}, 20, false},
		{metadata.TokenRange{}, 0, false},
	}
	for _, c := range cases {
		if got := c.r.Contains(c.token); got != c.want {
			t.Errorf("(%d, %d].Contains(%d) = %v, want %v", c.r.Start, c.r.End, c.token, got, c.want)
		}
	}
}
