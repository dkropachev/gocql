// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package metadata

import (
	"net/netip"

	"github.com/scylladb/gocql/v2/cql"
)

// HostSnapshot is what a session knows about a host: its address, place in
// the cluster, sharding and state. Snapshot.HostTokens returns its tokens.
//
// The driver fills it; its zero value is empty.
type HostSnapshot struct {
	// Address is the address and port the driver connects to, or the zero
	// AddrPort for a host reached over a Unix socket.
	Address netip.AddrPort
	// Datacenter and Rack are the host's location, as it advertises it.
	Datacenter, Rack string
	// ReleaseVersion is the server version the host reports in the
	// release_version column of system.local or system.peers, such as
	// "3.0.8" for ScyllaDB, which reports a Cassandra-compatible version
	// there. It is empty when not known.
	ReleaseVersion string
	// Shards is the host's ScyllaDB shard count, or zero when it is not known
	// or the host is not sharded.
	Shards uint32
	// ShardingIgnoreMSB is how many most significant token bits the host
	// ignores when mapping a token to a shard.
	ShardingIgnoreMSB uint8
	// HostID is the host's ID, as its system.local and system.peers rows
	// name it.
	HostID cql.UUID
	// SchemaVersion is the schema version the host reported when the
	// session last read the cluster's topology, and the zero UUID when not
	// known. It can lag behind a schema change: Session.AwaitSchemaAgreement
	// asks each host for its current version.
	SchemaVersion cql.UUID
	// Enabled reports that the session's host filter accepts the host,
	// Connected that its pool has at least one connection, and Up that the
	// driver considers the host up.
	Enabled, Connected, Up bool
}
