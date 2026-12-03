// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package metrics_test

import (
	"sync/atomic"
	"testing"

	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/internal/link"
	"github.com/scylladb/gocql/v2/metrics"
)

func TestSnapshotErrorsOf(t *testing.T) {
	var s metrics.Snapshot
	metrics.SetSnapshotErrors(&s, cqlerr.KindTimeout, 3)
	if got := s.ErrorsOf(cqlerr.KindTimeout); got != 3 {
		t.Fatalf("ErrorsOf(KindTimeout) = %d, want 3", got)
	}
	if got := s.ErrorsOf(cqlerr.KindOverloaded); got != 0 {
		t.Fatalf("ErrorsOf(KindOverloaded) = %d, want 0", got)
	}
	if got := (metrics.Snapshot{}).ErrorsOf(cqlerr.KindTimeout); got != 0 {
		t.Fatalf("zero Snapshot: ErrorsOf = %d, want 0", got)
	}
	for _, kind := range []cqlerr.Kind{32, 200} {
		if got := s.ErrorsOf(kind); got != 0 {
			t.Fatalf("ErrorsOf(%d) = %d, want 0", kind, got)
		}
	}
}

func TestHostErrorsOf(t *testing.T) {
	var h metrics.Host
	metrics.SetHostErrors(&h, cqlerr.KindOverloaded, 5)
	if got := h.ErrorsOf(cqlerr.KindOverloaded); got != 5 {
		t.Fatalf("ErrorsOf(KindOverloaded) = %d, want 5", got)
	}
	if got := h.ErrorsOf(cqlerr.KindTimeout); got != 0 {
		t.Fatalf("ErrorsOf(KindTimeout) = %d, want 0", got)
	}
	if got := h.ErrorsOf(200); got != 0 {
		t.Fatalf("ErrorsOf(200) = %d, want 0", got)
	}
}

// TestErrorCountsLink checks the slots the session fills a Snapshot's and a
// Host's error counts through: they cover every kind cqlerr.Kinds yields,
// and ignore counts past them.
func TestErrorCountsLink(t *testing.T) {
	counts := make([]atomic.Uint64, 300)
	for kind := range counts {
		counts[kind].Store(uint64(kind) + 1)
	}
	s := link.Get[func(metrics.Snapshot, []atomic.Uint64) metrics.Snapshot](link.SnapshotErrorCounts)(metrics.Snapshot{Errors: 9}, counts)
	var h metrics.Host
	link.Get[func(*metrics.Host, []atomic.Uint64)](link.HostErrorCounts)(&h, counts)
	if s.Errors != 9 {
		t.Fatalf("filling ErrorsOf changed Errors to %d", s.Errors)
	}
	for kind := range cqlerr.Kinds() {
		if want := uint64(kind) + 1; s.ErrorsOf(kind) != want || h.ErrorsOf(kind) != want {
			t.Fatalf("ErrorsOf(%v) = %d, %d; want %d", kind, s.ErrorsOf(kind), h.ErrorsOf(kind), want)
		}
	}
	// Fewer counts than kinds leave the rest zero.
	s = link.Get[func(metrics.Snapshot, []atomic.Uint64) metrics.Snapshot](link.SnapshotErrorCounts)(metrics.Snapshot{}, counts[:1])
	if s.ErrorsOf(cqlerr.KindUnknown) != 1 || s.ErrorsOf(cqlerr.KindTimeout) != 0 {
		t.Fatalf("short counts: %d, %d", s.ErrorsOf(cqlerr.KindUnknown), s.ErrorsOf(cqlerr.KindTimeout))
	}
}
