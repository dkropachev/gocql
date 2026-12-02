// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package routing

import (
	"math"
	"testing"

	"github.com/scylladb/gocql/v2/metadata"
)

// TestUnwrapRing checks that UnwrapRing splits the range that wraps around
// the ring into its two non-wrapping parts, leaves an empty part out and
// keeps a ring that does not wrap as it is.
func TestUnwrapRing(t *testing.T) {
	t.Parallel()
	type bounds [2]int64
	cases := []struct {
		name string
		ring []bounds
		want []bounds
	}{
		{"none", nil, nil},
		{"wrapping", []bounds{{100, -100}, {-100, 100}}, []bounds{{math.MinInt64, -100}, {-100, 100}, {100, math.MaxInt64}}},
		{"one token", []bounds{{7, 7}}, []bounds{{math.MinInt64, 7}, {7, math.MaxInt64}}},
		{"token at MinInt64", []bounds{{math.MinInt64, math.MinInt64}}, []bounds{{math.MinInt64, math.MaxInt64}}},
		{"token at MaxInt64", []bounds{{math.MaxInt64, math.MaxInt64}}, []bounds{{math.MinInt64, math.MaxInt64}}},
		{"split already", []bounds{{math.MinInt64, 0}, {0, math.MaxInt64}}, []bounds{{math.MinInt64, 0}, {0, math.MaxInt64}}},
	}
	for _, c := range cases {
		var ring []metadata.TokenRange
		for _, b := range c.ring {
			ring = append(ring, metadata.TokenRange{Start: b[0], End: b[1], Replicas: []metadata.Replica{{}}})
		}
		got := UnwrapRing(ring)
		if len(got) != len(c.want) {
			t.Fatalf("%s: UnwrapRing = %+v, want %v", c.name, got, c.want)
		}
		for i, w := range c.want {
			if got[i].Start != w[0] || got[i].End != w[1] || len(got[i].Replicas) != 1 {
				t.Errorf("%s: range %d = (%d, %d] with %d replicas, want (%d, %d] with 1", c.name, i, got[i].Start, got[i].End, len(got[i].Replicas), w[0], w[1])
			}
		}
	}
}

// TestSnapshotLoads checks that Loads follows the mode and the keyspace
// filter, whether or not the snapshot holds the keyspace, and that the
// placement clone keeps the filter.
func TestSnapshotLoads(t *testing.T) {
	t.Parallel()
	all := NewMetadataSnapshot(SnapshotState{InternalMode: metadata.ModeReplication})
	filtered := NewMetadataSnapshot(SnapshotState{InternalKeyspaceFilter: []string{"app"}})
	none := NewMetadataSnapshot(SnapshotState{InternalMode: metadata.ModeNone, InternalKeyspaceFilter: []string{"app"}})
	cases := []struct {
		m        *MetadataSnapshot
		keyspace string
		want     bool
	}{
		{all, "anything", true},
		{filtered, "app", true},
		{filtered, "other", false},
		{InternalClonePlacementSnapshot(filtered), "other", false},
		{none, "app", false},
		{nil, "app", false},
	}
	for i, c := range cases {
		if got := c.m.Loads(c.keyspace); got != c.want {
			t.Errorf("case %d: Loads(%q) = %v, want %v", i, c.keyspace, got, c.want)
		}
		if got := c.m.Public().Loads(c.keyspace); got != c.want {
			t.Errorf("case %d: Snapshot.Loads(%q) = %v, want %v", i, c.keyspace, got, c.want)
		}
	}
}
