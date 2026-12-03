// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

// Package routingtest builds metadata snapshots for the tests of a
// routing.Policy, without a session or a cluster.
//
// A routing.Info describes the request a policy routes. Its zero
// StatementKind is cql.UnknownStatement, which the built-in policies route as
// possibly conditional: in replica order, without shuffling or Pick, and to a
// replica's shard only. Set StatementKind to cql.OrdinaryStatement, as a
// session does for a statement known not to be conditional, to test the
// usual plan; Request returns such an Info.
//
// A program that imports it links the engine behind the built-in policies,
// so a routing.NewPolicy or routing.SingleTarget policy routes over its
// snapshots as it would in a session, and so do routing.HostPlan,
// routing.ReplicaPlan and routing.ReplicaRoutes, and routing.RoutesFor
// returns the routes a session would try for a request under a policy.
//
// A snapshot's routes have no connection pool. Their metadata.Route.Usable
// reports the HostSnapshot.Up && Connected their host had when the snapshot
// was built; SetUsable changes it afterwards, as a pool does in a session.
package routingtest

import (
	"cmp"
	"fmt"
	"maps"
	"math"
	"slices"

	"github.com/scylladb/gocql/v2/cql"
	implRouting "github.com/scylladb/gocql/v2/internal/routing"
	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/routing"
)

// Cluster describes the cluster a snapshot shows.
//
// The zero Cluster has no hosts and no schema.
type Cluster struct {
	// Keyspaces holds the schema by keyspace name. A keyspace that
	// TokenRanges or Tablets names and Keyspaces lacks is added without
	// tables: a vnode keyspace for TokenRanges, a
	// Replication.TabletBased one for Tablets. A vnode keyspace's
	// replicas, and so routing by a token, need only its TokenRanges, for
	// any table name; a tablet table's need its Tablets.
	Keyspaces map[string]*metadata.Keyspace
	// Tables lists tables to add to Keyspaces without columns, for
	// metadata.Snapshot.Table and the token of a key; a missing keyspace is
	// added too, a vnode one unless Tablets names it. A table Keyspaces
	// already holds is kept as it is, and Keyspaces itself is not modified.
	Tables []Table
	// TokenRanges holds the token ranges of each keyspace with their
	// replicas, as a token ring places them; Ring builds them. Each range
	// starts where the range before it in token order ends. The ranges
	// cover the whole ring in one of two forms: as Ring and
	// metadata.Snapshot.TokenRanges return them, the first starting at
	// math.MinInt64 and the last ending at math.MaxInt64, or with the first
	// wrapping around from the last, its Start the last range's End, so
	// that a single range whose Start equals its End, such as the zero
	// TokenRange, is the whole ring. Of each replica, only Host.HostID and
	// ShardID are read: a snapshot's replicas carry the host as Hosts lists
	// it.
	TokenRanges map[string][]metadata.TokenRange
	// Tablets holds the tablets of each tablet table with their replicas. A
	// table listed here is placed by its tablets alone: a token outside them
	// has no replicas. The table and its keyspace, Replication.TabletBased,
	// are added when Keyspaces lacks them; a keyspace in Keyspaces must have
	// Replication.TabletBased set, as a session learns tablets only of a
	// tablet keyspace.
	Tablets map[Table][]metadata.TokenRange
	// LocalDatacenter and LocalRack are the session's locality, as
	// config.Builder.WithLocalDatacenter and WithLocalRack set them,
	// which metadata.Snapshot.Locality returns. A built-in policy without a
	// datacenter of its own prefers them.
	LocalDatacenter, LocalRack string
	// Partitioners holds token partitioners by partitioner class name, next
	// to the built-in Murmur3 and CDC ones, as
	// config.Builder.WithPartitioner registers them; a built-in name
	// is replaced. A table whose Options.Partitioner names one computes its
	// tokens with it.
	Partitioners map[string]routing.TokenPartitioner
	// Hosts lists the cluster's hosts, in any order: the snapshot sorts
	// them by the text of their HostID, as metadata.Snapshot.Hosts promises.
	Hosts []metadata.HostSnapshot
	// Generation is the snapshot's generation.
	Generation uint64
	// Mode is the metadata.Mode the snapshot reports and loads, as
	// config.Metadata.Mode sets it for a session; the zero Mode is
	// metadata.ModeFull. Under metadata.ModeReplication the snapshot holds
	// the keyspaces of Keyspaces and Tables without their tables, views,
	// types, functions, aggregates and indexes, and without Tablets, as a
	// session does, so a vnode keyspace's tables are placed by its
	// TokenRanges and a tablet keyspace's are not placed. Under
	// metadata.ModeNone it holds no keyspace and no placement.
	// metadata.Snapshot.Coverage reports the coverage the Mode implies for
	// every keyspace, named or not (CoverageFull, CoverageReplication or, under
	// metadata.ModeNone, CoverageNone), as for a session whose
	// config.Metadata.Keyspaces is empty.
	Mode metadata.Mode
}

// Table names a table.
//
// The zero Table names no table.
type Table struct {
	// Keyspace and Name are the table's keyspace and name.
	Keyspace, Name string
}

// NewSnapshot returns a snapshot of c. Its keyspaces' tables use the
// Murmur3 partitioner unless their options name the CDC one or one of
// c.Partitioners. A host's tokens, which metadata.Snapshot.HostTokens
// returns, are the End of each range of c.TokenRanges, of any keyspace,
// whose first replica it is, as a token ring places a token's range on its
// owner first; a host that is the first replica of no range has none. The
// range ending at math.MaxInt64 of a ring whose first range starts at
// math.MinInt64 with the same replicas is the wrapped tail of that range, as
// Ring splits it, and its End is no token. Each
// route's Usable reports its host's Up && Connected until SetUsable changes
// it. The snapshot shares c's keyspaces, which the caller must not modify
// afterwards.
//
// It fails with a cql.ValidationError when c is not a cluster a session
// could see: two hosts with one HostID, a replica whose HostID no host has,
// two token ranges of a keyspace with one End, a token range whose Start is
// not the End of the range before it in token order, ranges that do not
// cover the ring in either form Cluster.TokenRanges takes, a tablet that is empty or
// overlaps another tablet of its table, a tablet whose keyspace in Keyspaces
// is not Replication.TabletBased, or an empty name or nil partitioner in
// Partitioners.
func NewSnapshot(c Cluster) (*metadata.Snapshot, error) {
	if err := c.validate(); err != nil {
		return nil, err
	}
	hosts := slices.Clone(c.Hosts)
	slices.SortFunc(hosts, func(a, b metadata.HostSnapshot) int { return cmp.Compare(a.HostID.String(), b.HostID.String()) })
	index := implRouting.InternalBuildDetachedHostIndex(hosts)
	index.InternalSetLocal(c.LocalDatacenter, c.LocalRack)
	state := implRouting.SnapshotState{
		InternalGeneration:   c.Generation,
		InternalMode:         c.Mode,
		InternalHosts:        hosts,
		InternalHostTokens:   c.hostTokens(),
		InternalHostIndex:    index,
		InternalKeyspaces:    maps.Clone(c.Keyspaces),
		InternalRanges:       make(map[string][]implRouting.Span, len(c.TokenRanges)),
		InternalTablets:      make(map[implRouting.InternalMetadataTable][]implRouting.Span, len(c.Tablets)),
		InternalPartitioner:  murmur3,
		InternalPartitioners: partitioners,
	}
	if len(c.Partitioners) > 0 {
		state.InternalPartitioners = maps.Clone(partitioners)
		maps.Copy(state.InternalPartitioners, c.Partitioners)
	}
	if state.InternalKeyspaces == nil {
		state.InternalKeyspaces = make(map[string]*metadata.Keyspace)
	}
	// The keyspaces TokenRanges and Tablets imply, and the tables of
	// Tablets, so that their placement routes.
	tables := slices.Clone(c.Tables)
	for t := range c.Tablets {
		if state.InternalKeyspaces[t.Keyspace] == nil {
			state.InternalKeyspaces[t.Keyspace] = &metadata.Keyspace{Name: t.Keyspace, Replication: metadata.Replication{TabletBased: true}}
		}
		tables = append(tables, t)
	}
	for ks := range c.TokenRanges {
		if state.InternalKeyspaces[ks] == nil {
			state.InternalKeyspaces[ks] = &metadata.Keyspace{Name: ks}
		}
	}
	for _, t := range tables {
		ks := state.InternalKeyspaces[t.Keyspace]
		if ks == nil {
			ks = &metadata.Keyspace{Name: t.Keyspace}
		} else if ks.Tables[t.Name] != nil || ks.Views[t.Name] != nil {
			continue
		} else {
			// The caller's keyspace is shared; add the table to a copy.
			clone := *ks
			ks = &clone
		}
		ks.Tables = maps.Clone(ks.Tables)
		if ks.Tables == nil {
			ks.Tables = make(map[string]*metadata.Table)
		}
		ks.Tables[t.Name] = &metadata.Table{Keyspace: t.Keyspace, Name: t.Name}
		state.InternalKeyspaces[t.Keyspace] = ks
	}
	switch c.Mode {
	case metadata.ModeFull:
		for t, r := range c.Tablets {
			state.InternalTablets[implRouting.InternalMetadataTable{InternalKeyspace: t.Keyspace, InternalTable: t.Name}] = spans(r)
		}
	case metadata.ModeReplication:
		// A session under ModeReplication loads keyspaces without what is
		// in them.
		for name, ks := range state.InternalKeyspaces {
			state.InternalKeyspaces[name] = &metadata.Keyspace{Name: ks.Name, Replication: ks.Replication, DurableWrites: ks.DurableWrites}
		}
	default:
		// Without keyspaces a session knows no replication, so no
		// placement.
		clear(state.InternalKeyspaces)
		return implRouting.NewMetadataSnapshot(state).Public(), nil
	}
	for ks, r := range c.TokenRanges {
		state.InternalRanges[ks] = spans(r)
	}
	return implRouting.NewMetadataSnapshot(state).Public(), nil
}

// validate checks that c is a cluster a session could see.
func (c *Cluster) validate() error {
	invalid := func(field, format string, args ...any) error {
		return &cql.ValidationError{Field: "Cluster." + field, Err: fmt.Errorf(format, args...)}
	}
	for name, p := range c.Partitioners {
		if name == "" || p == nil {
			return invalid("Partitioners", "partitioner %q: empty name or nil partitioner", name)
		}
	}
	hosts := make(map[cql.UUID]bool, len(c.Hosts))
	for _, h := range c.Hosts {
		if hosts[h.HostID] {
			return invalid("Hosts", "host %s is listed twice", h.HostID)
		}
		hosts[h.HostID] = true
	}
	replicas := func(field, where string, r metadata.TokenRange) error {
		for _, t := range r.Replicas {
			if !hosts[t.Host.HostID] {
				return invalid(field, "%s range (%d, %d]: replica %s is not a host of the cluster", where, r.Start, r.End, t.Host.HostID)
			}
		}
		return nil
	}
	for ks, ranges := range c.TokenRanges {
		ring := sorted(ranges)
		split := len(ring) > 0 && ring[0].Start == math.MinInt64 && ring[len(ring)-1].End == math.MaxInt64
		for i, r := range ring {
			if i > 0 && r.End == ring[i-1].End {
				return invalid("TokenRanges", "keyspace %s: two token ranges end at %d", ks, r.End)
			}
			prev := ring[(i+len(ring)-1)%len(ring)]
			if i == 0 && split {
				prev.End = math.MinInt64
			}
			if r.Start != prev.End {
				return invalid("TokenRanges", "keyspace %s: token range (%d, %d] does not start at %d, where the range before it ends", ks, r.Start, r.End, prev.End)
			}
			if err := replicas("TokenRanges", "keyspace "+ks, r); err != nil {
				return err
			}
		}
	}
	for t, ranges := range c.Tablets {
		if ks := c.Keyspaces[t.Keyspace]; ks != nil && !ks.Replication.TabletBased {
			return invalid("Tablets", "tablets of %s.%s: keyspace %s is not TabletBased in Keyspaces", t.Keyspace, t.Name, t.Keyspace)
		}
		for i, r := range sorted(ranges) {
			if r.Start >= r.End {
				return invalid("Tablets", "%s.%s: tablet (%d, %d] is empty", t.Keyspace, t.Name, r.Start, r.End)
			}
			if i > 0 && r.Start < sorted(ranges)[i-1].End {
				return invalid("Tablets", "%s.%s: tablet (%d, %d] overlaps another", t.Keyspace, t.Name, r.Start, r.End)
			}
			if err := replicas("Tablets", t.Keyspace+"."+t.Name, r); err != nil {
				return err
			}
		}
	}
	return nil
}

// hostTokens returns the tokens of each host: the End of every range of
// TokenRanges whose first replica it is, sorted and each once.
func (c *Cluster) hostTokens() map[cql.UUID][]int64 {
	var out map[cql.UUID][]int64
	for _, ranges := range c.TokenRanges {
		ring := sorted(ranges)
		for i, r := range ring {
			if len(r.Replicas) == 0 || i > 0 && i == len(ring)-1 && wrappedTail(ring[0], r) {
				continue
			}
			if out == nil {
				out = make(map[cql.UUID][]int64)
			}
			id := r.Replicas[0].Host.HostID
			out[id] = append(out[id], r.End)
		}
	}
	for id, tokens := range out {
		slices.Sort(tokens)
		out[id] = slices.Compact(tokens)
	}
	return out
}

// wrappedTail reports whether last, the last range of a ring whose first is
// first, is the part of first that Ring splits off at the end of the ring.
func wrappedTail(first, last metadata.TokenRange) bool {
	return first.Start == math.MinInt64 && last.End == math.MaxInt64 && slices.EqualFunc(first.Replicas, last.Replicas, func(a, b metadata.Replica) bool { return a.Target() == b.Target() })
}

// Request returns the routing.Info of an ordinary, not conditional, request
// for the partition of token in keyspace's table, at a session's default
// consistency levels: StatementKind is cql.OrdinaryStatement, so a built-in
// policy routes it with its usual plan, Consistency is
// cql.ConsistencyLocalQuorum, which keeps it in the local datacenter unless
// routing.RemoteOptions.Fallback is routing.RemoteAll, and SerialConsistency is
// cql.ConsistencyLocalSerial. Change them to test other levels.
func Request(keyspace, table string, token int64) routing.Info {
	return routing.Info{Keyspace: keyspace, Table: table, Token: cql.Some(token), Consistency: cql.ConsistencyLocalQuorum, SerialConsistency: cql.ConsistencyLocalSerial, StatementKind: cql.OrdinaryStatement}
}

// Ring returns the token ranges of a vnode ring for Cluster.TokenRanges:
// tokens maps each token of the ring to the host that owns it. The ranges
// come in token order, as metadata.Snapshot.TokenRanges returns them: each
// (Start, End] ends at a token and starts at the token before it, except
// that the range that wraps around the ring, from the last token to the
// first, is split in two with the same replicas, (math.MinInt64, first]
// first and (last, math.MaxInt64] last, so that every range has
// Start < End. A ring of one token has those two ranges around it. A
// range's replicas are placed as
// SimpleStrategy places them: the owner of its End, then the owners of the
// following tokens, wrapping around, each host once, until there are
// replicationFactor of them or no other host. It returns nil for no
// tokens; a replicationFactor below one places no replicas. For
// NetworkTopologyStrategy's per-datacenter placement, list the ranges by
// hand.
func Ring(replicationFactor int, tokens map[int64]metadata.HostSnapshot) []metadata.TokenRange {
	if len(tokens) == 0 {
		return nil
	}
	ends := slices.Sorted(maps.Keys(tokens))
	out := make([]metadata.TokenRange, len(ends))
	for i, end := range ends {
		out[i] = metadata.TokenRange{Start: ends[(i+len(ends)-1)%len(ends)], End: end}
		for j := range ends {
			if len(out[i].Replicas) >= replicationFactor {
				break
			}
			h := tokens[ends[(i+j)%len(ends)]]
			if !slices.ContainsFunc(out[i].Replicas, func(r metadata.Replica) bool { return r.Host.HostID == h.HostID }) {
				out[i].Replicas = append(out[i].Replicas, metadata.Replica{Host: h})
			}
		}
	}
	return implRouting.UnwrapRing(out)
}

// Host returns a host of the cluster with id, in datacenter and rack, that
// is enabled, up and connected, as a host a session routes to is: its
// HostSnapshot fields say so, and a snapshot NewSnapshot builds gives it
// routes whose Usable is true.
func Host(id cql.UUID, datacenter, rack string) metadata.HostSnapshot {
	return metadata.HostSnapshot{HostID: id, Datacenter: datacenter, Rack: rack, Enabled: true, Up: true, Connected: true}
}

// SetUsable sets what metadata.Route.Usable reports for the routes of the
// host with id in m, a snapshot NewSnapshot built, as a session's
// connection pool changes it when the host goes down or loses its
// connections. The snapshot's HostSnapshot stays as it was, so a test can
// reproduce a route whose Usable differs from the snapshot's Up and
// Connected. Every route of the host, from m or taken before the call,
// reports the new value. It reports false when m has no such host or is
// not a snapshot NewSnapshot built.
func SetUsable(m *metadata.Snapshot, id cql.UUID, usable bool) bool {
	return implRouting.SetDetachedUsable(m, id, usable)
}

// PartitionKey returns routing.NewPartitionKey(components...), for a test
// that hands keys to a routing.TokenPartitioner without checking errors. It
// panics where NewPartitionKey fails: when a component of a composite key
// exceeds 65535 bytes, which no request can bind.
func PartitionKey(components ...[]byte) routing.PartitionKey {
	k, err := routing.NewPartitionKey(components...)
	if err != nil {
		panic(err)
	}
	return k
}

const murmur3 = "org.apache.cassandra.dht.Murmur3Partitioner"

var partitioners = map[string]routing.TokenPartitioner{
	murmur3:                           routing.Murmur3Partitioner(),
	"Murmur3Partitioner":              routing.Murmur3Partitioner(),
	"com.scylladb.dht.CDCPartitioner": routing.CDCPartitioner(),
	"CDCPartitioner":                  routing.CDCPartitioner(),
}

// sorted returns a copy of ranges in token order.
func sorted(ranges []metadata.TokenRange) []metadata.TokenRange {
	out := slices.Clone(ranges)
	slices.SortFunc(out, func(a, b metadata.TokenRange) int { return cmp.Compare(a.End, b.End) })
	return out
}

// spans returns ranges in token order as a snapshot stores them.
func spans(ranges []metadata.TokenRange) []implRouting.Span {
	out := make([]implRouting.Span, 0, len(ranges))
	for _, r := range sorted(ranges) {
		span := implRouting.Span{Start: r.Start, End: r.End, Replicas: make([]metadata.Target, len(r.Replicas))}
		for i, replica := range r.Replicas {
			span.Replicas[i] = replica.Target()
		}
		out = append(out, span)
	}
	return out
}
