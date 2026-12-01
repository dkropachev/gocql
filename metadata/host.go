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
	// Address is the address and port the driver connects to, after
	// config.ConfigBuilder.WithAddressTranslator and client routes, or the
	// zero AddrPort for a host reached over a Unix socket.
	Address netip.AddrPort
	// RPCAddress is the address and port the host advertises for CQL
	// clients, as system.local and system.peers report them, before any
	// translation. Topology and status events name a host by this address:
	// event.Event.Address carries it. It equals Address when nothing
	// translates the host's address.
	RPCAddress netip.AddrPort
	// BroadcastAddress is the address the host advertises to other nodes,
	// the broadcast_address of system.local or the peer of system.peers.
	// system_traces records a coordinator and the nodes it reached by this
	// address. It is the zero Addr when not known.
	BroadcastAddress netip.Addr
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
	// known. It is stale: a schema change does not update it, nor does a
	// schema refresh, only the next topology read, so after DDL it still
	// holds the version before it and two hosts can show different versions
	// though they agree. Do not wait for agreement on it:
	// Session.AwaitSchemaAgreement asks each host for its current version and
	// returns the one they agreed on.
	SchemaVersion cql.UUID
	// Enabled reports that the session's host filter accepts the host,
	// Connected that its pool has at least one connection, and Up that the
	// driver considers the host up.
	Enabled, Connected, Up bool
}
