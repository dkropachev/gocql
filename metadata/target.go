// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package metadata

import (
	"strconv"

	"github.com/scylladb/gocql/v2/cql"
)

// Target pins a request to a host, and optionally to a shard of it, through
// routing.SingleTarget or execopt.Options.Target. Placement lookups describe replicas as Replica, whose
// Target method makes one.
//
// The zero Target names no host; a request that routing.SingleTarget sends to
// it fails with a cql.ValidationError.
type Target struct {
	// HostID names the host.
	HostID cql.UUID
	// ShardID names the shard, if set. A request for it goes to that shard
	// only, unless AnyShardFallback is set.
	ShardID cql.Option[uint32]
	// AnyShardFallback lets a request for ShardID use another shard of the
	// host when ShardID has no connection or the host has no such shard. It
	// requires ShardID. The zero value keeps the request on ShardID, for a
	// routing.SingleTarget policy and an execopt.Options.Target pin alike. A
	// conditional request, or one with SERIAL or LOCAL_SERIAL consistency,
	// stays on ShardID regardless.
	AnyShardFallback bool
}

// String returns the host ID, followed by "/shard" and the shard when ShardID
// is set, as in "<host ID>/shard3", the form error messages name an
// attempt's shard in. AnyShardFallback is not shown.
func (t Target) String() string {
	if !t.ShardID.Set {
		return t.HostID.String()
	}
	return t.HostID.String() + "/shard" + strconv.FormatUint(uint64(t.ShardID.Value), 10)
}
