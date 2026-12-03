// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package metadata

import "fmt"

// Mode selects how much schema a session loads. Topology (hosts, tokens and
// tablets) loads in every mode. The zero Mode is ModeFull, the default.
// Later releases may add values, so a switch over them needs a default
// case.
//
// Mode and Coverage share their three names but not their order: the zero
// Mode loads the most (ModeFull) and the zero Coverage the least
// (CoverageNone), so that the zero Mode is the default and the zero
// Coverage, the one a nil Snapshot reports, claims nothing. Compare them by name, never by number: ModeFull < ModeNone, but
// CoverageNone < CoverageFull.
type Mode uint8

// The metadata modes.
const (
	// ModeFull loads keyspaces with everything in them, which token- and
	// tablet-aware routing use fully. It is the default.
	ModeFull Mode = iota
	// ModeReplication loads keyspaces (replication, durable writes and
	// ScyllaDB keyspace options) without their tables, views, types,
	// functions or aggregates. A vnode keyspace's tables route by the
	// keyspace's token ring, to the replica and shard that own the token.
	// A tablet keyspace's tables are not routed to their replicas, since
	// tablet placement is kept per table, and Snapshot.Replicas,
	// Snapshot.Token and Snapshot.TokenRanges need the table's schema.
	ModeReplication
	// ModeNone loads no schema. Without keyspace replication the session
	// knows no replicas, so routing is neither token- nor tablet-aware: the
	// built-in policy routes to hosts by locality only, and
	// Snapshot.Replicas, Snapshot.Token and routing.ReplicaPlan find
	// nothing.
	ModeNone
)

// String returns the metadata mode name, or Mode(n) for a value it does not
// define.
func (m Mode) String() string {
	switch m {
	case ModeNone:
		return "none"
	case ModeReplication:
		return "replication"
	case ModeFull:
		return "full"
	default:
		return fmt.Sprintf("Mode(%d)", uint8(m))
	}
}

// Coverage is how much of a keyspace a session loads, as Snapshot.Coverage
// reports it, whether or not the keyspace exists. The zero Coverage is
// CoverageNone, so its values run in the opposite order to Mode's, as Mode
// describes. Later releases may add values, so a switch over them needs
// a default case.
type Coverage uint8

// The coverages.
const (
	// CoverageNone loads nothing of the keyspace: the session runs under
	// ModeNone, or config.Metadata.Keyspaces leaves the keyspace out. No
	// lookup tells whether the keyspace or anything in it exists.
	CoverageNone Coverage = iota
	// CoverageReplication loads the keyspace's options, under ModeReplication:
	// Snapshot.Replication reports whether it exists, and no lookup tells
	// whether an object in it exists.
	CoverageReplication
	// CoverageFull loads the keyspace with everything in it, under
	// ModeFull: Snapshot.Replication reports whether the keyspace exists,
	// and a lookup of an object in a keyspace that exists reports whether
	// the object does.
	CoverageFull
)

// String returns "none", "replication" or "full", or Coverage(n) for a value
// it does not define.
func (c Coverage) String() string {
	switch c {
	case CoverageNone:
		return "none"
	case CoverageReplication:
		return "replication"
	case CoverageFull:
		return "full"
	default:
		return fmt.Sprintf("Coverage(%d)", uint8(c))
	}
}
