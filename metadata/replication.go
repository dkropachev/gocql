// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package metadata

import (
	"math"
	"strconv"
	"strings"

	"github.com/scylladb/gocql/v2/cql"
)

// Replication is how a keyspace places its replicas: its replication
// strategy and options, and on ScyllaDB its tablets. Keyspace.Replication
// holds it, and Snapshot.Replication returns it without copying the
// keyspace's schema.
//
// The zero Replication names no strategy, has no replication factor, and
// does not know its consistency.
type Replication struct {
	// Options holds the replication options other than the class, such as
	// replication factors by datacenter.
	Options map[string]string
	// Class is the replication strategy class, such as
	// "org.apache.cassandra.locator.NetworkTopologyStrategy".
	Class string
	// Consistency is the keyspace's consistency option: ConsistencyGlobal
	// for a ScyllaDB tablet keyspace created with consistency = 'global'
	// (a strongly consistent keyspace), and ConsistencyEventual for an
	// eventually consistent one. It is set only when the session read the
	// option, which it does when its connections negotiate
	// TABLETS_ROUTING_V2_EXPERIMENTAL, the extension that reports tablet
	// leaders; unset means the session does not know, as for a keyspace of
	// a server that offers no such extension, Cassandra included.
	Consistency cql.Option[ConsistencyMode]
	// InitialTablets is the tablet count a tablet keyspace was created with.
	// Zero lets the server choose.
	InitialTablets int
	// TabletBased reports a ScyllaDB keyspace that distributes its data in
	// tablets rather than vnodes.
	TabletBased bool
}

// Equal reports whether r and other are the same replication: class,
// options, Consistency, InitialTablets and TabletBased. A nil Options
// equals an empty one.
func (r Replication) Equal(other Replication) bool {
	return r.sameReplication(other, true)
}

// sameReplication compares r and other as Equal does; with strict unset,
// as Keyspace.SameSchema compares them, Consistency counts only when both
// set it.
func (r Replication) sameReplication(other Replication, strict bool) bool {
	return r.Class == other.Class &&
		compareStringMaps(r.Options, other.Options) &&
		r.InitialTablets == other.InitialTablets &&
		r.TabletBased == other.TabletBased &&
		(r.Consistency == other.Consistency || !strict && (!r.Consistency.Set || !other.Consistency.Set))
}

// Factor returns the number of replicas the keyspace keeps in datacenter dc,
// and reports whether the strategy and its options state it:
//
//   - NetworkTopologyStrategy: the factor of dc, which is zero, and reported,
//     for a datacenter the options do not name.
//   - SimpleStrategy: the replication_factor option, for any dc: the
//     strategy places that many replicas in the whole cluster, regardless of
//     datacenters.
//   - LocalStrategy: one, the local node's copy, for any dc.
//
// It reports false for EverywhereStrategy, whose factor is the number of
// hosts in dc, which Snapshot.Hosts lists, for an option that is not a
// non-negative integer, and for another strategy.
func (r Replication) Factor(dc string) (int, bool) {
	switch {
	case strings.HasSuffix(r.Class, "NetworkTopologyStrategy"):
		v, ok := r.Options[dc]
		if !ok {
			return 0, dc != "" && dc != "class"
		}
		return parseFactor(v)
	case strings.HasSuffix(r.Class, "SimpleStrategy"):
		return parseFactor(r.Options["replication_factor"])
	case strings.HasSuffix(r.Class, "LocalStrategy"):
		return 1, true
	default:
		return 0, false
	}
}

// parseFactor parses a replication factor option.
func parseFactor(v string) (int, bool) {
	n, err := strconv.ParseUint(v, 10, 64)
	if err != nil {
		return 0, false
	}
	return int(min(n, math.MaxInt32)), true
}
