// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cluster

import (
	"testing"

	implEndpoint "github.com/scylladb/gocql/v2/internal/endpoint"
	implRouting "github.com/scylladb/gocql/v2/internal/routing"
	"github.com/scylladb/gocql/v2/internal/transport"
)

// TestShardMissed checks that a connection misses only a shard it was
// routed to on a shard-aware host.
func TestShardMissed(t *testing.T) {
	conn := func(shard, shards int) *transport.Conn {
		var features implEndpoint.ScyllaConnectionFeatures
		implEndpoint.ScyllaHostFeaturesData(&features.ScyllaHostFeatures).InternalNrShards = shards
		implEndpoint.ScyllaConnectionFeaturesData(&features).InternalShard = shard
		return &transport.Conn{InternalScyllaSupported: features}
	}
	for _, tc := range []struct {
		conn   *transport.Conn
		name   string
		wanted int32
		miss   bool
	}{
		{name: "same shard", conn: conn(2, 4), wanted: 2},
		{name: "other shard", conn: conn(1, 4), wanted: 2, miss: true},
		{name: "any shard", conn: conn(1, 4), wanted: implRouting.AnyShard},
		{name: "not shard-aware", conn: conn(0, 0), wanted: 2},
	} {
		if got := ShardMissed(tc.conn, tc.wanted); got != tc.miss {
			t.Errorf("%s: ShardMissed = %v, want %v", tc.name, got, tc.miss)
		}
	}
}

// TestHookPanicMessage checks that each hook's panic has a message of its
// own, so that the log rate limit, keyed by message, keeps them apart.
func TestHookPanicMessage(t *testing.T) {
	seen := map[string]bool{}
	for _, hook := range []string{HookRequest, HookRequestEnd, HookAttempt, HookAttemptEnd, HookPrepare, HookPrepareEnd, HookRetry, HookLearn, HookCQLTraceSampler} {
		msg := hookPanicMessage(hook)
		if msg != hook+" hook panicked" || seen[msg] {
			t.Errorf("hook %s: message %q", hook, msg)
		}
		seen[msg] = true
	}
	if hookPanicMessage("other") != "hook panicked" {
		t.Error("an unknown hook's message")
	}
}
