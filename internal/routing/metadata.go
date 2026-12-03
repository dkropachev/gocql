// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package routing

import (
	"fmt"
	"maps"
	"math"
	"net/netip"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/internal/cqltype"
	"github.com/scylladb/gocql/v2/internal/link"
	implMetadata "github.com/scylladb/gocql/v2/internal/metadata"
	model "github.com/scylladb/gocql/v2/internal/model"
	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/routing"
)

type MetadataSnapshot struct {
	// public is the handle package metadata exposes for the snapshot.
	public *metadata.Snapshot
	state  SnapshotState
	// id is unique among the snapshots of the process, so a cache can key
	// what it found in a snapshot by id without keeping the snapshot alive.
	id uint64
}

// snapshotIDs numbers snapshots for MetadataSnapshot.id.
var snapshotIDs atomic.Uint64

type InternalMetadataTable = model.TableKey

func (m *MetadataSnapshot) Generation() uint64 {
	if m == nil {
		return 0
	}
	return SnapshotData(m).InternalGeneration
}
func (m *MetadataSnapshot) Hosts() []HostSnapshot {
	if m == nil {
		return nil
	}
	return append([]HostSnapshot(nil), SnapshotData(m).InternalHosts...)
}
func (m *MetadataSnapshot) Keyspace(name string) (*metadata.Keyspace, bool) {
	if m == nil {
		return nil, false
	}
	ks, ok := SnapshotData(m).InternalKeyspaces[name]
	if !ok {
		return nil, false
	}
	return implMetadata.InternalCloneV2Keyspace(ks), true
}

// Replication returns the replication of keyspace name, without its schema.
func (m *MetadataSnapshot) Replication(name string) (metadata.Replication, bool) {
	if m == nil {
		return metadata.Replication{}, false
	}
	ks := SnapshotData(m).InternalKeyspaces[name]
	if ks == nil {
		return metadata.Replication{}, false
	}
	r := ks.Replication
	r.Options = maps.Clone(r.Options)
	return r, true
}

// ClusterName returns the cluster's name, as its hosts report it in
// system.local, or "" when not known.
func (m *MetadataSnapshot) ClusterName() string {
	if m == nil {
		return ""
	}
	return SnapshotData(m).InternalClusterName
}

// Mode returns the metadata mode the snapshot was built under.
func (m *MetadataSnapshot) Mode() metadata.Mode {
	if m == nil {
		return metadata.ModeNone
	}
	return SnapshotData(m).InternalMode
}

// Coverage reports how much of keyspace the session loads: nothing under
// ModeNone or for a keyspace the keyspace filter leaves out, the keyspace
// alone under ModeReplication, and all of it under ModeFull.
func (m *MetadataSnapshot) Coverage(keyspace string) metadata.Coverage {
	if m == nil {
		return metadata.CoverageNone
	}
	filter := SnapshotData(m).InternalKeyspaceFilter
	if len(filter) != 0 && !slices.Contains(filter, keyspace) {
		return metadata.CoverageNone
	}
	switch SnapshotData(m).InternalMode {
	case metadata.ModeFull:
		return metadata.CoverageFull
	case metadata.ModeReplication:
		return metadata.CoverageReplication
	default:
		return metadata.CoverageNone
	}
}

// ViewNames returns the names of the materialized views of keyspace, sorted.
func (m *MetadataSnapshot) ViewNames(keyspace string) []string {
	if m == nil {
		return nil
	}
	ks := SnapshotData(m).InternalKeyspaces[keyspace]
	if ks == nil || len(ks.Views) == 0 {
		return nil
	}
	return slices.Sorted(maps.Keys(ks.Views))
}

// TypeNames returns the names of the user-defined types of keyspace, sorted.
func (m *MetadataSnapshot) TypeNames(keyspace string) []string {
	return sortedSchemaKeys(m, keyspace, func(ks *metadata.Keyspace) []string { return slices.Collect(maps.Keys(ks.Types)) })
}

// FunctionSignatures returns the keys of the user-defined functions of
// keyspace, sorted.
func (m *MetadataSnapshot) FunctionSignatures(keyspace string) []string {
	return sortedSchemaKeys(m, keyspace, func(ks *metadata.Keyspace) []string { return slices.Collect(maps.Keys(ks.Functions)) })
}

// AggregateSignatures returns the keys of the user-defined aggregates of
// keyspace, sorted.
func (m *MetadataSnapshot) AggregateSignatures(keyspace string) []string {
	return sortedSchemaKeys(m, keyspace, func(ks *metadata.Keyspace) []string { return slices.Collect(maps.Keys(ks.Aggregates)) })
}

// IndexNames returns the names of the secondary indexes of keyspace, sorted.
func (m *MetadataSnapshot) IndexNames(keyspace string) []string {
	return sortedSchemaKeys(m, keyspace, func(ks *metadata.Keyspace) []string { return slices.Collect(maps.Keys(ks.Indexes)) })
}

// sortedSchemaKeys returns the keys keys reads from keyspace, sorted, and
// nil for a keyspace the snapshot does not hold or with no such keys.
func sortedSchemaKeys(m *MetadataSnapshot, keyspace string, keys func(*metadata.Keyspace) []string) []string {
	if m == nil {
		return nil
	}
	ks := SnapshotData(m).InternalKeyspaces[keyspace]
	if ks == nil {
		return nil
	}
	out := keys(ks)
	if len(out) == 0 {
		return nil
	}
	slices.Sort(out)
	return out
}

// TableIndexes returns copies of the secondary indexes of keyspace.table,
// sorted by name.
func (m *MetadataSnapshot) TableIndexes(keyspace, table string) []*metadata.Index {
	if m == nil {
		return nil
	}
	ks := SnapshotData(m).InternalKeyspaces[keyspace]
	if ks == nil {
		return nil
	}
	var out []*metadata.Index
	for _, name := range slices.Sorted(maps.Keys(ks.Indexes)) {
		if ix := ks.Indexes[name]; ix != nil && ix.Table == table {
			out = append(out, implMetadata.InternalCloneV2Index(ix))
		}
	}
	return out
}

// TableViews returns copies of the materialized views of keyspace whose
// base table is table, sorted by name.
func (m *MetadataSnapshot) TableViews(keyspace, table string) []*metadata.View {
	if m == nil {
		return nil
	}
	ks := SnapshotData(m).InternalKeyspaces[keyspace]
	if ks == nil {
		return nil
	}
	var out []*metadata.View
	for _, name := range slices.Sorted(maps.Keys(ks.Views)) {
		if v := ks.Views[name]; v != nil && v.BaseTable == table {
			out = append(out, implMetadata.InternalCloneV2View(v))
		}
	}
	return out
}

// Index returns a copy of the secondary index keyspace.name.
func (m *MetadataSnapshot) Index(keyspace, name string) (*metadata.Index, bool) {
	if m == nil {
		return nil, false
	}
	ks := SnapshotData(m).InternalKeyspaces[keyspace]
	if ks == nil || ks.Indexes[name] == nil {
		return nil, false
	}
	return implMetadata.InternalCloneV2Index(ks.Indexes[name]), true
}

// KeyspaceNames returns the names of the keyspaces the snapshot holds, sorted.
func (m *MetadataSnapshot) KeyspaceNames() []string {
	if m == nil {
		return nil
	}
	return slices.Sorted(maps.Keys(SnapshotData(m).InternalKeyspaces))
}

// Table returns a copy of the schema of keyspace.table.
func (m *MetadataSnapshot) Table(keyspace, table string) (*metadata.Table, bool) {
	if m == nil {
		return nil, false
	}
	ks := SnapshotData(m).InternalKeyspaces[keyspace]
	if ks == nil {
		return nil, false
	}
	t := ks.Tables[table]
	if t == nil {
		return nil, false
	}
	return implMetadata.InternalCloneV2Table(t), true
}

// View returns a copy of the schema of the materialized view keyspace.view.
func (m *MetadataSnapshot) View(keyspace, view string) (*metadata.View, bool) {
	if m == nil {
		return nil, false
	}
	ks := SnapshotData(m).InternalKeyspaces[keyspace]
	if ks == nil || ks.Views[view] == nil {
		return nil, false
	}
	return implMetadata.InternalCloneV2View(ks.Views[view]), true
}

// Type returns a copy of the user-defined type keyspace.name.
func (m *MetadataSnapshot) Type(keyspace, name string) (*metadata.Type, bool) {
	if m == nil {
		return nil, false
	}
	ks := SnapshotData(m).InternalKeyspaces[keyspace]
	if ks == nil || ks.Types[name] == nil {
		return nil, false
	}
	return implMetadata.InternalCloneV2Type(ks.Types[name]), true
}

// Function returns a copy of the user-defined function keyspace.name(args).
func (m *MetadataSnapshot) Function(keyspace, name string, args ...string) (*metadata.Function, bool) {
	if m == nil {
		return nil, false
	}
	f, ok := SnapshotData(m).InternalKeyspaces[keyspace].Function(name, args...)
	if !ok {
		return nil, false
	}
	return implMetadata.InternalCloneV2Function(f), true
}

// Aggregate returns a copy of the user-defined aggregate
// keyspace.name(args).
func (m *MetadataSnapshot) Aggregate(keyspace, name string, args ...string) (*metadata.Aggregate, bool) {
	if m == nil {
		return nil, false
	}
	a, ok := SnapshotData(m).InternalKeyspaces[keyspace].Aggregate(name, args...)
	if !ok {
		return nil, false
	}
	return implMetadata.InternalCloneV2Aggregate(a), true
}

// FunctionsNamed returns copies of the overloads of the user-defined
// function keyspace.name, sorted by signature.
func (m *MetadataSnapshot) FunctionsNamed(keyspace, name string) []*metadata.Function {
	if m == nil {
		return nil
	}
	out := SnapshotData(m).InternalKeyspaces[keyspace].FunctionsNamed(name)
	for i, f := range out {
		out[i] = implMetadata.InternalCloneV2Function(f)
	}
	return out
}

// AggregatesNamed returns copies of the overloads of the user-defined
// aggregate keyspace.name, sorted by signature.
func (m *MetadataSnapshot) AggregatesNamed(keyspace, name string) []*metadata.Aggregate {
	if m == nil {
		return nil
	}
	out := SnapshotData(m).InternalKeyspaces[keyspace].AggregatesNamed(name)
	for i, a := range out {
		out[i] = implMetadata.InternalCloneV2Aggregate(a)
	}
	return out
}

// FunctionBySignature returns a copy of the user-defined function of
// keyspace keyed sig, the key the driver gives it.
func (m *MetadataSnapshot) FunctionBySignature(keyspace, sig string) (*metadata.Function, bool) {
	if m == nil {
		return nil, false
	}
	ks := SnapshotData(m).InternalKeyspaces[keyspace]
	if ks == nil || ks.Functions[sig] == nil {
		return nil, false
	}
	return implMetadata.InternalCloneV2Function(ks.Functions[sig]), true
}

// AggregateBySignature returns a copy of the user-defined aggregate of
// keyspace keyed sig, the key the driver gives it.
func (m *MetadataSnapshot) AggregateBySignature(keyspace, sig string) (*metadata.Aggregate, bool) {
	if m == nil {
		return nil, false
	}
	ks := SnapshotData(m).InternalKeyspaces[keyspace]
	if ks == nil || ks.Aggregates[sig] == nil {
		return nil, false
	}
	return implMetadata.InternalCloneV2Aggregate(ks.Aggregates[sig]), true
}

// TableNames returns the names of the tables of keyspace, sorted.
func (m *MetadataSnapshot) TableNames(keyspace string) []string {
	if m == nil {
		return nil
	}
	ks := SnapshotData(m).InternalKeyspaces[keyspace]
	if ks == nil {
		return nil
	}
	return slices.Sorted(maps.Keys(ks.Tables))
}

// Host returns a copy of the host with id.
func (m *MetadataSnapshot) Host(id cql.UUID) (HostSnapshot, bool) {
	i := m.hostPosition(id)
	if i < 0 {
		return HostSnapshot{}, false
	}
	return SnapshotData(m).InternalHosts[i], true
}

// HostByAddr returns a copy of the host at addr, as HostByAddr finds it.
func (m *MetadataSnapshot) HostByAddr(addr netip.AddrPort) (HostSnapshot, bool) {
	if m == nil {
		return HostSnapshot{}, false
	}
	return HostByAddr(SnapshotData(m).InternalHosts, addr)
}

// HostByAddr returns the host of hosts whose AddrPort, RPCAddress or
// BroadcastAddress matches addr, preferring them in that order. With a
// non-zero port, an AddrPort or RPCAddress matches when its IP and port do,
// and BroadcastAddress, which has no port, never does; with port zero, any
// of them matches by IP alone. IPs compare with IPv4-mapped IPv6 addresses
// unmapped.
func HostByAddr(hosts []HostSnapshot, addr netip.AddrPort) (HostSnapshot, bool) {
	ip, port := addr.Addr().Unmap(), addr.Port()
	if !ip.IsValid() {
		return HostSnapshot{}, false
	}
	matches := func(a netip.AddrPort) bool {
		return a.Addr().Unmap() == ip && (port == 0 || a.Port() == port)
	}
	for _, match := range [...]func(*HostSnapshot) bool{
		func(h *HostSnapshot) bool { return matches(h.AddrPort) },
		func(h *HostSnapshot) bool { return matches(h.RPCAddress) },
		func(h *HostSnapshot) bool { return port == 0 && h.BroadcastAddress.Unmap() == ip },
	} {
		for i := range hosts {
			if match(&hosts[i]) {
				return hosts[i], true
			}
		}
	}
	return HostSnapshot{}, false
}

// HostTokens returns a copy of the tokens of the host with id.
func (m *MetadataSnapshot) HostTokens(id cql.UUID) ([]int64, bool) {
	if m.hostPosition(id) < 0 {
		return nil, false
	}
	return slices.Clone(SnapshotData(m).InternalHostTokens[id]), true
}

// hostPosition returns the position of the host with id, or -1.
func (m *MetadataSnapshot) hostPosition(id cql.UUID) int {
	if m == nil {
		return -1
	}
	hosts := SnapshotData(m).InternalHosts
	i, ok := -1, false
	if idx := SnapshotData(m).InternalHostIndex; idx != nil {
		i, ok = idx.host(id)
	}
	if !ok || i >= len(hosts) || hosts[i].HostID != id {
		i = slices.IndexFunc(hosts, func(h HostSnapshot) bool { return h.HostID == id })
	}
	return i
}

// Replicas returns the replicas of token in keyspace.table from the
// snapshot's own placement, as AppendReplicaRoutes finds them: a vnode
// keyspace's ring places a table the snapshot does not hold, and a vnode
// replica's shard is the one owning token on its host when the host's
// sharding is known. A token of a tablet table that no tablet the snapshot
// holds covers is cqlerr.ErrPlacementUnknown.
func (m *MetadataSnapshot) Replicas(keyspace, table string, token int64) ([]metadata.Replica, error) {
	if m == nil {
		return nil, cqlerr.ErrNoKeyspace
	}
	if _, _, err := publicRanges(m, keyspace, table); err != nil {
		return nil, err
	}
	r, tablet := m.placementReplicas(keyspace, table, token)
	if len(r) == 0 && tablet {
		return nil, fmt.Errorf("%s.%s token %d: %w", keyspace, table, token, cqlerr.ErrPlacementUnknown)
	}
	out := m.replicas(r)
	for i := range out {
		if h := &out[i].Host; !out[i].ShardID.Set && h.Shards > 0 {
			out[i].ShardID = cql.Option[uint32]{Value: uint32(shardOf(token, h.Shards, h.ShardingIgnoreMSB)), Set: true}
		}
	}
	return out, nil
}

// replicas returns targets as replicas, each with its host as the snapshot
// holds it, or only its HostID for a host the snapshot does not hold.
func (m *MetadataSnapshot) replicas(targets []Target) []metadata.Replica {
	if len(targets) == 0 {
		return nil
	}
	out := make([]metadata.Replica, len(targets))
	hosts := SnapshotData(m).InternalHosts
	for i, t := range targets {
		out[i] = metadata.Replica{Host: HostSnapshot{HostID: t.HostID}, ShardID: t.ShardID}
		if j := m.hostPosition(t.HostID); j >= 0 {
			out[i].Host = hosts[j]
		}
	}
	return out
}

// Token returns the token of the partition whose partition-key columns hold
// key, in column order, for keyspace.table (a table or a materialized view).
// Each value is encoded as the column's schema type, exactly as a prepared
// statement's routing key is, and hashed with the table's partitioner. It
// needs loaded schema metadata; a key of the wrong arity or type, or a null
// component, is a validation error.
func (m *MetadataSnapshot) Token(keyspace, table string, key ...cql.Value) (int64, error) {
	if m == nil {
		return 0, cqlerr.ErrNoKeyspace
	}
	data := SnapshotData(m)
	ks := data.InternalKeyspaces[keyspace]
	if ks == nil {
		return 0, keyspaceNotLoaded(keyspace)
	}
	var columns []*metadata.Column
	partitioner := data.InternalPartitioner
	if t := ks.Tables[table]; t != nil {
		columns = t.PartitionKey
		if t.Options.Partitioner != "" {
			partitioner = t.Options.Partitioner
		}
	} else if v := ks.Views[table]; v != nil {
		columns = v.PartitionKey
		if v.Options.Partitioner != "" {
			partitioner = v.Options.Partitioner
		}
	} else {
		return 0, tableNotLoaded(keyspace, table)
	}
	if len(columns) == 0 {
		return 0, cqltype.TypeValidation("partition key", "%s.%s has no partition-key metadata", keyspace, table)
	}
	if len(key) != len(columns) {
		return 0, cqltype.TypeValidation("partition key", "%s.%s takes %d components, got %d", keyspace, table, len(columns), len(key))
	}
	p := LookupPartitioner(data.InternalPartitioners, partitioner)
	if p == nil {
		return 0, cqltype.TypeValidation("partitioner", "no configured partitioner for %q", partitioner)
	}
	cells := make([]model.EncodedCell, len(key))
	indexes := make([]int, len(key))
	for i, column := range columns {
		typ, err := implMetadata.InternalSchemaDataType(ks, column.Type)
		if err != nil {
			return 0, fmt.Errorf("partition key column %q: %w", column.Name, err)
		}
		if key[i].State() != cql.CellPresent {
			return 0, cqltype.TypeValidation("partition key", "column %q must have a value", column.Name)
		}
		body, state, err := link.Get[func(cql.DataType, cql.Value) (cql.Bytes, cql.CellState, error)](link.EncodeDynamicBorrowed)(typ, key[i])
		if err != nil {
			return 0, fmt.Errorf("partition key column %q: %w", column.Name, err)
		}
		cells[i] = model.EncodedCell{Typ: typ, Body: cqltype.BytesChain(body), State: state}
		indexes[i] = i
	}
	token, err := InternalComputeRoutingToken(cells, indexes, p)
	if err != nil {
		return 0, err
	}
	if !token.Set {
		return 0, cqltype.TypeValidation("partition key", "no token for %s.%s", keyspace, table)
	}
	return token.Value, nil
}

// ColumnType returns the DataType of column of keyspace.table (a table or a
// materialized view), parsed from its schema type with the keyspace's user
// types, without copying the keyspace.
func (m *MetadataSnapshot) ColumnType(keyspace, table, column string) (cql.DataType, error) {
	if m == nil {
		return cql.DataType{}, cqlerr.ErrNoKeyspace
	}
	ks := SnapshotData(m).InternalKeyspaces[keyspace]
	if ks == nil {
		return cql.DataType{}, keyspaceNotLoaded(keyspace)
	}
	var columns map[string]*metadata.Column
	if t := ks.Tables[table]; t != nil {
		columns = t.Columns
	} else if v := ks.Views[table]; v != nil {
		columns = v.Columns
	} else {
		return cql.DataType{}, tableNotLoaded(keyspace, table)
	}
	c := columns[column]
	if c == nil {
		return cql.DataType{}, cqltype.TypeValidation("column", "%s.%s has no column %q", keyspace, table, column)
	}
	typ, err := implMetadata.InternalSchemaDataType(ks, c.Type)
	if err != nil {
		return cql.DataType{}, fmt.Errorf("column %q: %w", column, err)
	}
	return typ, nil
}

// ParseType returns the DataType of schemaType, a CQL type as the schema of
// keyspace spells it, with the keyspace's user types, without copying the
// keyspace.
func (m *MetadataSnapshot) ParseType(keyspace, schemaType string) (cql.DataType, error) {
	if m == nil {
		return cql.DataType{}, cqlerr.ErrNoKeyspace
	}
	ks := SnapshotData(m).InternalKeyspaces[keyspace]
	if ks == nil {
		return cql.DataType{}, keyspaceNotLoaded(keyspace)
	}
	return implMetadata.InternalSchemaDataType(ks, schemaType)
}

// TokenRanges returns the token ranges of keyspace.table with their
// replicas, from the snapshot's own placement, as Replicas finds them, and
// whether they cover the whole ring: a token ring does once it has a range,
// a tablet table only once the snapshot holds every one of its tablets.
func (m *MetadataSnapshot) TokenRanges(keyspace, table string) ([]metadata.TokenRange, bool, error) {
	r, tablet, e := publicRanges(m, keyspace, table)
	if e != nil {
		return nil, false, e
	}
	var out []metadata.TokenRange
	if root, ok := snapshotTabletRoot(m, InternalMetadataTable{InternalKeyspace: keyspace, InternalTable: table}); ok {
		tablet = true
		for _, r := range root.All() {
			out = append(out, metadata.TokenRange{Start: r.InternalSpan.Start, End: r.InternalSpan.End, Replicas: m.replicas(r.InternalSpan.Replicas)})
		}
	} else {
		out = make([]metadata.TokenRange, len(r), len(r)+1)
		for i, span := range r {
			out[i] = metadata.TokenRange{Start: span.Start, End: span.End, Replicas: m.replicas(span.Replicas)}
		}
		out = UnwrapRing(out)
	}
	if !tablet {
		return out, len(out) > 0, nil
	}
	return out, tabletsComplete(out), nil
}

// UnwrapRing splits the range of a token ring, in token order, that wraps
// around it, the first one, whose Start is the last range's End, into the
// range from math.MinInt64 to its End, first, and the range from its Start
// to math.MaxInt64, last, both with its replicas. A ring of one token, whose
// one range starts where it ends, becomes those two ranges around its
// token. A part that would be empty, for a ring token at math.MinInt64 or
// math.MaxInt64, is left out. Every range then holds the tokens greater than its Start and at
// most its End, with Start < End, as tablets do.
func UnwrapRing(ring []metadata.TokenRange) []metadata.TokenRange {
	if len(ring) == 0 || ring[0].Start < ring[0].End {
		return ring
	}
	wrap := ring[0]
	if wrap.End == math.MinInt64 {
		// The head would be empty: no token is below math.MinInt64.
		ring = ring[1:]
	} else {
		ring[0].Start = math.MinInt64
	}
	if wrap.Start == math.MaxInt64 {
		return ring
	}
	return append(ring, metadata.TokenRange{Start: wrap.Start, End: math.MaxInt64, Replicas: wrap.Replicas})
}

// tabletsComplete reports whether tablets, in token order, cover the whole
// ring, (math.MinInt64, math.MaxInt64], without a gap.
func tabletsComplete(tablets []metadata.TokenRange) bool {
	next := int64(math.MinInt64)
	for _, t := range tablets {
		if t.Start != next {
			return false
		}
		next = t.End
	}
	return len(tablets) > 0 && next == math.MaxInt64
}

// publicRanges is routingRanges for the public lookups, Replicas and
// TokenRanges, which take an empty table for a keyspace's token ring. A
// tablet keyspace has no such ring: its tables each have their own
// placement, so an empty table there is a cql.ValidationError that wraps
// cqlerr.ErrNoTable.
func publicRanges(m *MetadataSnapshot, keyspace, table string) ([]Span, bool, error) {
	if m == nil {
		return nil, false, cqlerr.ErrNoKeyspace
	}
	if table == "" {
		ks := SnapshotData(m).InternalKeyspaces[keyspace]
		if ks == nil {
			return nil, false, keyspaceNotLoaded(keyspace)
		}
		if ks.Replication.TabletBased {
			return nil, false, cqltype.TypeValidation("table", "%s is a tablet keyspace, whose tables each have their own placement, so a lookup must name a table: %w", keyspace, cqlerr.ErrNoTable)
		}
	}
	return routingRanges(m, keyspace, table)
}

func InternalMetadataSnapshotLookupRanges(m *MetadataSnapshot, keyspace, table string) ([]Span, bool, error) {
	if m == nil {
		return nil, false, cqlerr.ErrNoKeyspace
	}
	ks, ok := SnapshotData(m).InternalKeyspaces[keyspace]
	if !ok {
		return nil, false, keyspaceNotLoaded(keyspace)
	}
	if table != "" {
		if _, ok := ks.Tables[table]; !ok {
			if _, ok := ks.Views[table]; !ok {
				return nil, false, tableNotLoaded(keyspace, table)
			}
		}
		if r, ok := SnapshotData(m).InternalTablets[InternalMetadataTable{InternalKeyspace: keyspace, InternalTable: table}]; ok {
			return r, true, nil
		}
	}
	return SnapshotData(m).InternalRanges[keyspace], false, nil
}

// keyspaceNotLoaded is the error for a keyspace the snapshot's metadata does
// not hold: a cql.ValidationError that wraps cqlerr.ErrNoKeyspace. The
// keyspace may exist on the cluster but be outside what the session loads.
func keyspaceNotLoaded(keyspace string) error {
	return cqltype.TypeValidation("keyspace", "%q is not loaded in this metadata snapshot: %w", keyspace, cqlerr.ErrNoKeyspace)
}

// tableNotLoaded is keyspaceNotLoaded for a table or materialized view of a
// loaded keyspace; it wraps cqlerr.ErrNoTable.
func tableNotLoaded(keyspace, table string) error {
	return cqltype.TypeValidation("table", "%s.%s is not loaded in this metadata snapshot: %w", keyspace, table, cqlerr.ErrNoTable)
}

// Diagnostics reports routing/metadata omissions without substituting fabricated tokens.
func (m *MetadataSnapshot) Diagnostics() []error {
	if m == nil {
		return nil
	}
	return append([]error(nil), SnapshotData(m).InternalDiagnostics...)
}

// Locality returns the session's local datacenter and rack, as its host
// index records them, empty when unset.
func (m *MetadataSnapshot) Locality() (datacenter, rack string) {
	if m == nil || SnapshotData(m).InternalHostIndex == nil {
		return "", ""
	}
	l := SnapshotData(m).InternalHostIndex.local
	return l.dc, l.rack
}

type SnapshotState struct {
	// InternalPartitioners is the session's partitioner registry, by name,
	// for Token. It is shared and never mutated.
	InternalPartitioners    map[string]routing.TokenPartitioner
	InternalHostIndex       *InternalRoutingHostIndex
	InternalPlacementSignal *atomic.Uint64
	InternalKeyspaces       map[string]*metadata.Keyspace
	InternalSchemaSources   map[string]*metadata.Keyspace
	InternalRanges          map[string][]Span
	InternalTablets         map[InternalMetadataTable][]Span
	// InternalHostTokens holds the vnode tokens of InternalHosts by HostID.
	InternalHostTokens  map[cql.UUID][]int64
	InternalPlacements  *tabletPlacementTree
	InternalPartitioner string
	// InternalClusterName is the cluster_name the hosts report.
	InternalClusterName string
	InternalHosts       []HostSnapshot
	InternalDiagnostics []error
	// InternalKeyspaceFilter is config.Metadata.Keyspaces, the keyspaces the
	// session loads the schema of, or empty for all. It is shared and never
	// mutated.
	InternalKeyspaceFilter []string
	InternalPlacementEpoch uint64
	InternalGeneration     uint64
	// InternalMode is the metadata mode the snapshot was built under. Its
	// zero value is metadata.ModeFull: an empty snapshot sets ModeNone.
	InternalMode metadata.Mode
}

type HostSnapshot = metadata.HostSnapshot

// Span is a range of the token ring, (Start, End], with its replicas'
// targets in placement order, as a snapshot stores its token ring and
// tablets. MetadataSnapshot.TokenRanges and Replicas turn the targets into
// metadata.Replica, with their hosts.
type Span struct {
	Replicas   []Target
	Start, End int64
}

// LookupPartitioner returns the partitioner of registry for the class name a
// table or system.local.partitioner names: the one registered under the full
// name, else the one registered under its last dot-separated segment, so
// "Custom" also serves "com.example.Custom". It returns nil when neither is
// registered.
func LookupPartitioner(registry map[string]routing.TokenPartitioner, name string) routing.TokenPartitioner {
	if p := registry[name]; p != nil {
		return p
	}
	if i := strings.LastIndexByte(name, '.'); i >= 0 {
		return registry[name[i+1:]]
	}
	return nil
}
