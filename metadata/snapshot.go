// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package metadata

import (
	"errors"
	"net/netip"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/link"
)

// Snapshot is an immutable view of cluster topology and schema. A session
// publishes a new one when either changes; Session.Metadata returns the
// current one. A Snapshot is safe for concurrent use. Every host and schema
// value it returns is the caller's private copy: changing it does not change
// the snapshot. A nil or zero Snapshot knows no cluster: it reports no hosts
// or schema, its lookups that report a bool report false, and those that
// return an error, such as Replicas and ColumnType, fail with a
// cql.ValidationError.
//
// Lookups take the server's internal names of keyspaces, tables, views and
// types, as system_schema stores them: an unquoted CQL identifier is folded
// to lower case, a quoted one keeps its case. Name converts a CQL identifier
// to its internal name.
//
// A schema lookup that reports false cannot by itself tell an object that
// does not exist from one the snapshot does not load: Coverage tells them
// apart. Under CoverageFull, a keyspace whose Replication reports true holds
// every object of the keyspace, so a lookup that reports false means the
// object did not exist when the snapshot was taken, and a Replication that
// reports false means the keyspace did not. Under CoverageReplication only
// Replication answers, and under CoverageNone nothing does.
type Snapshot struct{ src snapshotSource }

// snapshotSource is the session's snapshot behind a Snapshot.
type snapshotSource interface {
	Generation() uint64
	Hosts() []HostSnapshot
	Host(id cql.UUID) (HostSnapshot, bool)
	HostByAddr(addr netip.AddrPort) (HostSnapshot, bool)
	HostTokens(id cql.UUID) ([]int64, bool)
	ClusterName() string
	Mode() Mode
	Coverage(keyspace string) Coverage
	KeyspaceNames() []string
	TableNames(keyspace string) []string
	ViewNames(keyspace string) []string
	TypeNames(keyspace string) []string
	FunctionSignatures(keyspace string) []string
	AggregateSignatures(keyspace string) []string
	IndexNames(keyspace string) []string
	TableIndexes(keyspace, table string) []*Index
	TableViews(keyspace, table string) []*View
	Keyspace(name string) (*Keyspace, bool)
	Replication(keyspace string) (Replication, bool)
	Index(keyspace, name string) (*Index, bool)
	Table(keyspace, name string) (*Table, bool)
	View(keyspace, name string) (*View, bool)
	Type(keyspace, name string) (*Type, bool)
	Function(keyspace, name string, args ...string) (*Function, bool)
	Aggregate(keyspace, name string, args ...string) (*Aggregate, bool)
	FunctionsNamed(keyspace, name string) []*Function
	AggregatesNamed(keyspace, name string) []*Aggregate
	FunctionBySignature(keyspace, signature string) (*Function, bool)
	AggregateBySignature(keyspace, signature string) (*Aggregate, bool)
	Replicas(keyspace, table string, token int64) ([]Replica, error)
	Token(keyspace, table string, key ...cql.Value) (int64, error)
	ColumnType(keyspace, table, column string) (cql.DataType, error)
	ParseType(keyspace, schemaType string) (cql.DataType, error)
	TokenRanges(keyspace, table string) ([]TokenRange, bool, error)
	Locality() (datacenter, rack string)
}

// The engine wraps its snapshots, and unwraps them again, through
// internal/link.
func init() {
	link.Set(link.NewSnapshot, func(src any) *Snapshot { return &Snapshot{src: src.(snapshotSource)} })
	link.Set(link.SnapshotSource, func(s *Snapshot) any {
		if s == nil {
			return nil
		}
		return s.src
	})
}

// Generation identifies the snapshot: a later snapshot of the same session
// has a greater generation.
func (s *Snapshot) Generation() uint64 {
	if s.empty() {
		return 0
	}
	return s.src.Generation()
}

// Hosts returns the hosts of the cluster the session knows of, sorted by the
// text of their HostID. Host looks up one host without copying the others.
func (s *Snapshot) Hosts() []HostSnapshot {
	if s.empty() {
		return nil
	}
	return s.src.Hosts()
}

// Host returns the host with id.
func (s *Snapshot) Host(id cql.UUID) (HostSnapshot, bool) {
	if s.empty() {
		return HostSnapshot{}, false
	}
	return s.src.Host(id)
}

// HostByAddr returns the host at addr: the host whose Address, RPCAddress or
// BroadcastAddress matches it, checked in that order across all hosts, so a
// host the driver connects to at addr wins over one that only advertises
// it. With a non-zero port, addr matches an Address or RPCAddress of that
// IP and port; BroadcastAddress has no port, so it never matches then.
// With port zero, as for the IP of a trace, which records
// BroadcastAddress, addr matches any of the three by IP alone. IPs are
// compared with IPv4-mapped IPv6 addresses unmapped, on both sides. An
// event.Event names its host by HostID, which Host looks up; its Address
// is for an event whose host the snapshot does not hold.
func (s *Snapshot) HostByAddr(addr netip.AddrPort) (HostSnapshot, bool) {
	if s.empty() || !addr.Addr().IsValid() {
		return HostSnapshot{}, false
	}
	return s.src.HostByAddr(netip.AddrPortFrom(addr.Addr().Unmap(), addr.Port()))
}

// HostTokens returns the vnode tokens of the host with id, sorted, and
// reports whether the snapshot holds the host. A host the snapshot holds may
// have no tokens: a zero-token node, or one whose tokens the session has not
// read yet. Tokens are int64, as the Murmur3 partitioner makes them: the
// driver does not open sessions to clusters whose partitioner has wider
// tokens (RandomPartitioner, ByteOrderedPartitioner).
func (s *Snapshot) HostTokens(id cql.UUID) ([]int64, bool) {
	if s.empty() {
		return nil, false
	}
	return s.src.HostTokens(id)
}

// ClusterName returns the name of the cluster, as its nodes report it in
// the cluster_name column of system.local, or "" when the snapshot knows no
// host that reported one.
func (s *Snapshot) ClusterName() string {
	if s.empty() {
		return ""
	}
	return s.src.ClusterName()
}

// Mode returns how much schema the snapshot holds: the session's
// config.Metadata.Mode. Under ModeNone it holds no keyspace,
// under ModeReplication keyspaces without what is in them, and under ModeFull
// keyspaces with their tables, views, types, functions, aggregates and
// indexes. config.Metadata.Keyspaces limits ModeReplication
// and ModeFull to the keyspaces it names. The nil or zero Snapshot reports
// ModeNone, since it holds no schema.
func (s *Snapshot) Mode() Mode {
	if s.empty() {
		return ModeNone
	}
	return s.src.Mode()
}

// Coverage reports how much of keyspace the session loads, whether or not
// the keyspace exists: CoverageNone under ModeNone and for a keyspace
// config.Metadata.Keyspaces leaves out, CoverageReplication under
// ModeReplication, and CoverageFull under ModeFull. Replication reports
// whether the keyspace exists, under CoverageReplication and CoverageFull:
//
//	switch m.Coverage(ks) {
//	case metadata.CoverageNone:
//		// not loaded: ask the server
//	default:
//		if _, ok := m.Replication(ks); !ok {
//			// no such keyspace
//		} else if t, ok := m.Table(ks, name); ok {
//			// use t
//		} else if m.Coverage(ks) == metadata.CoverageFull {
//			// no such table
//		}
//	}
//
// A nil or zero Snapshot covers nothing.
func (s *Snapshot) Coverage(keyspace string) Coverage {
	if s.empty() {
		return CoverageNone
	}
	return s.src.Coverage(keyspace)
}

// KeyspaceNames returns the names of the keyspaces whose schema the snapshot
// holds, sorted. Which keyspaces those are depends on Mode.
func (s *Snapshot) KeyspaceNames() []string {
	if s.empty() {
		return nil
	}
	return s.src.KeyspaceNames()
}

// TableNames returns the names of the tables of keyspace that the snapshot
// holds, sorted, without copying their schema. It lists no materialized
// views, and returns nil for a keyspace the snapshot does not hold.
func (s *Snapshot) TableNames(keyspace string) []string {
	if s.empty() {
		return nil
	}
	return s.src.TableNames(keyspace)
}

// ViewNames returns the names of the materialized views of keyspace that the
// snapshot holds, sorted, without copying their schema. It lists no tables
// and no view that backs a secondary index, and returns nil for a keyspace
// the snapshot does not hold.
func (s *Snapshot) ViewNames(keyspace string) []string {
	if s.empty() {
		return nil
	}
	return s.src.ViewNames(keyspace)
}

// TypeNames returns the names of the user-defined types of keyspace that the
// snapshot holds, sorted, without copying their fields, and nil for a
// keyspace the snapshot does not hold.
func (s *Snapshot) TypeNames(keyspace string) []string {
	if s.empty() {
		return nil
	}
	return s.src.TypeNames(keyspace)
}

// FunctionSignatures returns the signatures of the user-defined functions of
// keyspace that the snapshot holds, sorted, as Keyspace.Functions keys them,
// such as "add(int,int)", without copying the functions, and nil for a
// keyspace the snapshot does not hold. A function has overloads, so its name
// alone does not identify it; FunctionsNamed returns the overloads of one
// name.
func (s *Snapshot) FunctionSignatures(keyspace string) []string {
	if s.empty() {
		return nil
	}
	return s.src.FunctionSignatures(keyspace)
}

// FunctionsNamed returns the overloads of the user-defined function
// keyspace.name, sorted by signature, as far as Mode loads them, copying
// only them, as Keyspace.FunctionsNamed returns them, and nil when there
// are none.
func (s *Snapshot) FunctionsNamed(keyspace, name string) []*Function {
	if s.empty() {
		return nil
	}
	return s.src.FunctionsNamed(keyspace, name)
}

// AggregatesNamed returns the overloads of the user-defined aggregate
// keyspace.name, sorted by signature, as far as Mode loads them, copying
// only them, and nil when there are none.
func (s *Snapshot) AggregatesNamed(keyspace, name string) []*Aggregate {
	if s.empty() {
		return nil
	}
	return s.src.AggregatesNamed(keyspace, name)
}

// AggregateSignatures returns the signatures of the user-defined aggregates
// of keyspace that the snapshot holds, sorted and keyed as
// FunctionSignatures returns those of functions, and nil for a keyspace the
// snapshot does not hold.
func (s *Snapshot) AggregateSignatures(keyspace string) []string {
	if s.empty() {
		return nil
	}
	return s.src.AggregateSignatures(keyspace)
}

// IndexNames returns the names of the secondary indexes of keyspace that the
// snapshot holds, sorted, without copying them or their backing views, and
// nil for a keyspace the snapshot does not hold. TableIndexes returns the
// indexes of one table.
func (s *Snapshot) IndexNames(keyspace string) []string {
	if s.empty() {
		return nil
	}
	return s.src.IndexNames(keyspace)
}

// TableIndexes returns the secondary indexes of keyspace.table, sorted by
// name, copying only them: each with its BackingView, as Index returns it.
// It returns nil for a table without indexes or that the snapshot does not
// hold; Coverage tells which.
func (s *Snapshot) TableIndexes(keyspace, table string) []*Index {
	if s.empty() {
		return nil
	}
	return s.src.TableIndexes(keyspace, table)
}

// TableViews returns the materialized views whose base table is
// keyspace.table, sorted by name, copying only them, as View returns each.
// It lists no view that backs a secondary index, which TableIndexes returns
// with its index, and returns nil for a table without views or that the
// snapshot does not hold; Coverage tells which.
func (s *Snapshot) TableViews(keyspace, table string) []*View {
	if s.empty() {
		return nil
	}
	return s.src.TableViews(keyspace, table)
}

// Keyspace returns the schema of the named keyspace, as far as Mode loads it.
// It copies the whole keyspace; Table copies one table, and Replication only
// the keyspace's replication. It reports false under ModeNone, for a
// keyspace outside config.Metadata.Keyspaces, and for one that does not
// exist. Coverage tells the first two, CoverageNone, from the third.
func (s *Snapshot) Keyspace(name string) (*Keyspace, bool) {
	if s.empty() {
		return nil, false
	}
	return s.src.Keyspace(name)
}

// Replication returns the replication of keyspace, without copying the
// schema in it, and reports whether the snapshot holds the keyspace, which it
// does under ModeReplication and ModeFull.
func (s *Snapshot) Replication(keyspace string) (Replication, bool) {
	if s.empty() {
		return Replication{}, false
	}
	return s.src.Replication(keyspace)
}

// Table returns the schema of keyspace.name, a table (not a materialized
// view), as far as Mode loads it. When it reports false, Coverage tells a
// table that does not exist from one the snapshot does not load, as the
// Snapshot doc describes.
func (s *Snapshot) Table(keyspace, name string) (*Table, bool) {
	if s.empty() {
		return nil, false
	}
	return s.src.Table(keyspace, name)
}

// View returns the schema of the materialized view keyspace.name, as far as
// Mode loads it. A view that backs a secondary index is not a View; see
// Keyspace.Indexes. When it reports false, Coverage(keyspace) tells a
// view that does not exist from one not loaded.
func (s *Snapshot) View(keyspace, name string) (*View, bool) {
	if s.empty() {
		return nil, false
	}
	return s.src.View(keyspace, name)
}

// Type returns the user-defined type keyspace.name, as far as Mode loads it.
// When it reports false, Coverage(keyspace) tells a type that does not
// exist from one not loaded.
func (s *Snapshot) Type(keyspace, name string) (*Type, bool) {
	if s.empty() {
		return nil, false
	}
	return s.src.Type(keyspace, name)
}

// Function returns the user-defined function keyspace.name(args), as far as
// Mode loads it, without copying the rest of the keyspace. args are the
// argument types as the server writes them, as Keyspace.Function takes
// them. When it reports false, Coverage(keyspace) tells a function that
// does not exist from one not loaded.
func (s *Snapshot) Function(keyspace, name string, args ...string) (*Function, bool) {
	if s.empty() {
		return nil, false
	}
	return s.src.Function(keyspace, name, args...)
}

// Aggregate returns the user-defined aggregate keyspace.name(args), as far
// as Mode loads it, without copying the rest of the keyspace; args are as
// Function takes them. When it reports false, Coverage(keyspace) tells
// an aggregate that does not exist from one not loaded.
func (s *Snapshot) Aggregate(keyspace, name string, args ...string) (*Aggregate, bool) {
	if s.empty() {
		return nil, false
	}
	return s.src.Aggregate(keyspace, name, args...)
}

// FunctionBySignature returns the user-defined function of keyspace whose
// signature is sig, as FunctionSignatures lists it and Signature builds it,
// such as "merge(map<text,int>,int)", as far as Mode loads it, without
// copying the rest of the keyspace. sig is matched as it is, so a type
// spaced otherwise, as in "map<text, int>", finds nothing: build it with
// Signature, which removes those spaces, as from a function Schema event's
// Object and ArgumentTypes. When it reports false, Coverage(keyspace)
// tells a function that does not exist from one not loaded.
func (s *Snapshot) FunctionBySignature(keyspace, sig string) (*Function, bool) {
	if s.empty() {
		return nil, false
	}
	return s.src.FunctionBySignature(keyspace, sig)
}

// AggregateBySignature returns the user-defined aggregate of keyspace whose
// signature is sig, as AggregateSignatures lists it and Signature builds
// it, matched as FunctionBySignature matches a function's.
func (s *Snapshot) AggregateBySignature(keyspace, sig string) (*Aggregate, bool) {
	if s.empty() {
		return nil, false
	}
	return s.src.AggregateBySignature(keyspace, sig)
}

// Index returns the secondary index keyspace.name, as far as Mode loads it,
// without copying the rest of the keyspace. Index.Table names the table it
// indexes; Keyspace.Indexes holds every index of a keyspace, and TableIndexes
// those of a table. When it reports false, Coverage(keyspace) tells an
// index that does not exist from one not loaded.
func (s *Snapshot) Index(keyspace, name string) (*Index, bool) {
	if s.empty() {
		return nil, false
	}
	return s.src.Index(keyspace, name)
}

// Replicas returns the replicas of token in keyspace.table, in placement
// order, from the snapshot's own token ring or, for a tablet table, its own
// tablets, as routing.ReplicaPlan finds them. A tablet replica's ShardID
// is its tablet's, and a vnode replica's the shard that owns token on the
// host when HostSnapshot.Shards is known. Replica.Target pins a request to a
// replica.
//
// An empty table names the keyspace's token ring, which places every table
// of a vnode keyspace. A keyspace the snapshot does not hold, because it does
// not exist or is not loaded, is a cql.ValidationError that wraps
// cqlerr.ErrNoKeyspace. A table it does not hold is placed by its
// keyspace's token ring, as routing does under ModeReplication, except in a
// tablet keyspace, whose tables have their own placement: there a table the
// snapshot does not hold, or an empty table, is a cql.ValidationError that
// wraps cqlerr.ErrNoTable. A token of a tablet table that no tablet the
// snapshot holds covers is an error that wraps cqlerr.ErrPlacementUnknown.
// TokenRanges finds the same placement.
func (s *Snapshot) Replicas(keyspace, table string, token int64) ([]Replica, error) {
	if s.empty() {
		return nil, errNoSnapshot
	}
	return s.src.Replicas(keyspace, table, token)
}

// PartitionReplicas returns the replicas of the partition whose
// partition-key columns hold key, in column order, in keyspace.table: Token
// and then Replicas. It fails as Token and Replicas do.
func (s *Snapshot) PartitionReplicas(keyspace, table string, key ...cql.Value) ([]Replica, error) {
	token, err := s.Token(keyspace, table, key...)
	if err != nil {
		return nil, err
	}
	return s.Replicas(keyspace, table, token)
}

// Token returns the token of the partition whose partition-key columns hold
// key, in column order, for keyspace.table (a table or a materialized view).
// Each value is encoded as the column's schema type, exactly as a prepared
// statement's routing key is, and hashed with the table's partitioner. It
// needs loaded schema metadata: a keyspace or table the snapshot does not
// hold is a validation error that wraps cqlerr.ErrNoKeyspace or
// cqlerr.ErrNoTable, and so is a key of the wrong arity or type, or a null
// component. Tokens are int64: the built-in partitioners are Murmur3 and
// ScyllaDB's CDC partitioner, and config.ConfigBuilder.WithPartitioner adds
// others with int64 tokens.
func (s *Snapshot) Token(keyspace, table string, key ...cql.Value) (int64, error) {
	if s.empty() {
		return 0, errNoSnapshot
	}
	return s.src.Token(keyspace, table, key...)
}

// ColumnType returns the cql.DataType of column of keyspace.table (a table
// or a materialized view), parsed from its Column.Type as
// Keyspace.ParseType parses it, user-defined types resolved, without
// copying the keyspace. It needs loaded schema metadata: a keyspace or table
// the snapshot does not hold is a cql.ValidationError that wraps
// cqlerr.ErrNoKeyspace or cqlerr.ErrNoTable, and a column the table does not
// have, or a type ParseType rejects, is a cql.ValidationError.
func (s *Snapshot) ColumnType(keyspace, table, column string) (cql.DataType, error) {
	if s.empty() {
		return cql.DataType{}, errNoSnapshot
	}
	return s.src.ColumnType(keyspace, table, column)
}

// ParseType returns the cql.DataType of schemaType, a CQL type as the
// schema of keyspace spells it, such as a field type of a Type, an argument
// or return type of a Function or Aggregate, or a Column.Type, parsed as
// Keyspace.ParseType parses it, user-defined types of keyspace resolved,
// without copying the keyspace. A keyspace the snapshot does not hold is a
// cql.ValidationError that wraps cqlerr.ErrNoKeyspace, and a type
// Keyspace.ParseType rejects is a cql.ValidationError.
func (s *Snapshot) ParseType(keyspace, schemaType string) (cql.DataType, error) {
	if s.empty() {
		return cql.DataType{}, errNoSnapshot
	}
	return s.src.ParseType(keyspace, schemaType)
}

// TokenRanges returns the token ranges of keyspace.table with their
// replicas, in token order, from the snapshot's own token ring or tablets,
// and reports whether they cover the whole ring. A token ring does once the
// snapshot has one. A tablet table does only once the snapshot holds every
// one of its tablets, which the session learns from the responses to its
// requests, so a tablet table's ranges are often incomplete: a token outside
// them has no known replicas. gocql.Session.LoadPlacement loads them all.
//
// No range wraps around the ring: each has Start < End, and the range of a
// token ring that would wrap from its last token to its first comes as two,
// (math.MinInt64, first] first and (last, math.MaxInt64] last, with the same
// replicas; a ring of one token has those two ranges around it. A complete
// list therefore covers (math.MinInt64, math.MaxInt64] in order, and each
// range bounds a "token(pk) > Start AND token(pk) <= End" scan as it is, so
// the ranges of a full table scan are these.
//
// It finds the placement Replicas finds: an empty table names the token
// ring of a vnode keyspace, and a table the snapshot does not hold has its
// vnode keyspace's ring. A keyspace the snapshot does not hold is a
// cql.ValidationError that wraps cqlerr.ErrNoKeyspace; in a tablet keyspace,
// a table the snapshot does not hold, or an empty table, is one that wraps
// cqlerr.ErrNoTable.
func (s *Snapshot) TokenRanges(keyspace, table string) (ranges []TokenRange, complete bool, err error) {
	if s.empty() {
		return nil, false, errNoSnapshot
	}
	return s.src.TokenRanges(keyspace, table)
}

// Locality returns the session's local datacenter and rack, each empty when
// the session has none: as config.ConfigBuilder.WithLocalDatacenter and
// WithLocalRack set them; else the routing.Options.Datacenter and Rack of
// the session's default routing policy, a routing.NewPolicy given as is or
// wrapped; else the datacenter Connect inferred from the contact points or
// the cluster's only datacenter, with WithLocalRack's rack. A policy that prefers or avoids the local datacenter
// or rack reads them here instead of being given them again, so the two
// cannot drift apart; compare them with Route.Datacenter and Route.Rack.
func (s *Snapshot) Locality() (datacenter, rack string) {
	if s.empty() {
		return "", ""
	}
	return s.src.Locality()
}

// errNoSnapshot is the error of a nil or zero Snapshot, which knows no
// cluster.
var errNoSnapshot = &cql.ValidationError{Field: "metadata", Err: errors.New("empty snapshot")}

// empty reports whether s is nil or the zero Snapshot, which a session never
// returns.
func (s *Snapshot) empty() bool { return s == nil || s.src == nil }
