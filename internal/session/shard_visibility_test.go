// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	implCluster "github.com/scylladb/gocql/v2/internal/cluster"
	"github.com/scylladb/gocql/v2/internal/model"
	"github.com/scylladb/gocql/v2/internal/pool"
	"github.com/scylladb/gocql/v2/internal/transport"
)

// TestShardAndTabletCounters checks that an attempt to another shard than
// its route's counts in its host's OffShardAttempts, and a response that
// carried a tablet routing hint in its TabletHints and its
// AttemptEvent.TabletHint.
func TestShardAndTabletCounters(t *testing.T) {
	counters := new(pool.HostCounters)
	conn := &transport.Conn{InternalErrorHandler: &pool.InternalHostConnPool{InternalCounters: counters}}
	rt := &InternalSessionRuntime{Core: new(implCluster.Core)}
	request := &InternalExecutionRequest{}
	rt.countAttempt(request, conn, false)
	rt.countAttempt(request, conn, true)
	if counters.Attempts.Load() != 2 || counters.OffShardAttempts.Load() != 1 {
		t.Fatalf("attempts %d, off-shard %d; want 2 and 1", counters.Attempts.Load(), counters.OffShardAttempts.Load())
	}
	rt.countTabletHint(request, conn)
	if counters.TabletHints.Load() != 1 {
		t.Fatalf("tablet hints %d, want 1", counters.TabletHints.Load())
	}
	page := func(keys ...string) *transport.InternalResponsePage {
		var entries []cql.PayloadEntry
		for _, k := range keys {
			entries = append(entries, cql.PayloadEntry{Key: k, Value: []byte{0}})
		}
		return &transport.InternalResponsePage{ResponseData: model.ResponseData{Extras: &model.ResponseExtras{Payload: entries}}}
	}
	for _, tc := range []struct {
		response *transport.InternalResponsePage
		name     string
		hint     bool
	}{
		{name: "no response"},
		{name: "no extras", response: &transport.InternalResponsePage{}},
		{name: "other payload", response: page("app")},
		{name: "v1", response: page("app", implCluster.TabletHintKeyV1), hint: true},
		{name: "v2", response: page(implCluster.TabletHintKeyV2), hint: true},
	} {
		if got := responseTabletHint(tc.response); got != tc.hint {
			t.Errorf("%s: responseTabletHint = %v, want %v", tc.name, got, tc.hint)
		}
	}
}
