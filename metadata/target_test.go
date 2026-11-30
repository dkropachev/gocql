// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package metadata_test

import (
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/metadata"
)

func TestTargetString(t *testing.T) {
	host := cql.MustParseUUID("8f2a6c34-5b1e-4c7d-9a0b-1c2d3e4f5a6b")
	for _, tc := range []struct {
		target metadata.Target
		want   string
	}{
		{metadata.Target{HostID: host}, host.String()},
		{metadata.Target{HostID: host, ShardID: cql.Some(uint32(3))}, host.String() + "/shard3"},
		{metadata.Target{HostID: host, ShardID: cql.Some(uint32(0)), AnyShardFallback: true}, host.String() + "/shard0"},
	} {
		if got := tc.target.String(); got != tc.want {
			t.Errorf("%+v: String() = %q, want %q", tc.target, got, tc.want)
		}
	}
}
