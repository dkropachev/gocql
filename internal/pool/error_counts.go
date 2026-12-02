// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package pool

import (
	"sync/atomic"

	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/internal/link"
	"github.com/scylladb/gocql/v2/metrics"
)

// errorKindCount bounds the cqlerr.Kind values ErrorCounts counts; a later
// kind past it counts as cqlerr.KindUnknown.
const errorKindCount = 32

// ErrorCounts counts errors by cqlerr.KindOf, for metrics.Snapshot.ErrorsOf
// and metrics.Host.ErrorsOf. The zero ErrorCounts counts nothing.
type ErrorCounts [errorKindCount]atomic.Uint64

// Add counts one error of err's kind.
func (c *ErrorCounts) Add(err error) {
	kind := cqlerr.KindOf(err)
	if int(kind) >= len(c) {
		kind = cqlerr.KindUnknown
	}
	c[kind].Add(1)
}

// FillSnapshot returns s with c's counts as its ErrorsOf.
func (c *ErrorCounts) FillSnapshot(s metrics.Snapshot) metrics.Snapshot {
	return link.Get[func(metrics.Snapshot, []atomic.Uint64) metrics.Snapshot](link.SnapshotErrorCounts)(s, c[:])
}

// fillHost loads c's counts into h's ErrorsOf.
func (c *ErrorCounts) fillHost(h *metrics.Host) {
	link.Get[func(*metrics.Host, []atomic.Uint64)](link.HostErrorCounts)(h, c[:])
}
