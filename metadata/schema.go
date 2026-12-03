// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package metadata

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/link"
)

// Keyspace is the schema of a keyspace: its replication and the tables,
// views, types, functions, aggregates and indexes in it, as far as Mode
// loads them.
//
// The driver fills it; its zero value is empty.
type Keyspace struct {
	// Tables holds the keyspace's tables by name.
	Tables map[string]*Table
	// Functions holds the user-defined functions by signature: the name
	// and the argument types as the server writes them, comma-separated,
	// with every space removed except within a double-quoted name, such as
	// "add(int,int)", "merge(map<text,int>,tuple<int,text>)" or "now()",
	// as Function.Signature returns it. Function and FunctionsNamed look
	// them up.
	Functions map[string]*Function
	// Aggregates holds the user-defined aggregates by signature, keyed like
	// Functions. Aggregate and AggregatesNamed look them up.
	Aggregates map[string]*Aggregate
	// Types holds the user-defined types by name.
	Types map[string]*Type
	// Indexes holds the secondary indexes by name.
	Indexes map[string]*Index
	// Views holds the materialized views by name. A view that backs a
	// secondary index is listed in Indexes instead.
	Views map[string]*View
	// Name is the keyspace's name.
	Name  string
	state keyspaceState
	// Replication is how the keyspace places its replicas: its strategy
	// class and options, and its tablets. Replication.Factor reads a
	// datacenter's replication factor.
	Replication Replication
	// DurableWrites reports whether writes go through the commit log.
	DurableWrites bool
}

// ConsistencyMode is the consistency option of a ScyllaDB keyspace, as
// system_schema.scylla_keyspaces stores it, in lower case;
// Replication.Consistency holds it. The zero ConsistencyMode is empty and
// names no mode. Later releases may add values, so a switch over them needs
// a default case.
type ConsistencyMode string

// The consistency modes.
const (
	// ConsistencyEventual is an eventually consistent keyspace, as every
	// vnode keyspace and every Cassandra keyspace is: a keyspace
	// created without a consistency option, or with consistency =
	// 'eventual'.
	ConsistencyEventual ConsistencyMode = "eventual"
	// ConsistencyGlobal is a strongly consistent tablet keyspace, created
	// with consistency = 'global', whose requests go to each tablet's leader.
	ConsistencyGlobal ConsistencyMode = "global"
)

// ParseType returns the cql.DataType of schemaType, a CQL type as the schema
// spells it, such as Column.Type, Function.ReturnType or a field type of a
// Type: "frozen<map<text, int>>", "vector<float, 3>" or the name of a
// user-defined type of ks, whose fields it resolves from ks.Types. It is the
// type result metadata decodes for a column of that type. A user-defined
// type ks does not hold, a type of another keyspace, a custom type (a quoted
// Java class name) and malformed text are a cql.ValidationError, and so is
// any type in a program that links no session.
func (ks *Keyspace) ParseType(schemaType string) (cql.DataType, error) {
	if ks == nil {
		return cql.DataType{}, &cql.ValidationError{Field: "schema type", Err: errors.New("nil keyspace")}
	}
	parse, ok := link.Lookup[func(*Keyspace, string) (cql.DataType, error)](link.SchemaDataType)
	if !ok {
		return cql.DataType{}, &cql.ValidationError{Field: "schema type", Err: errors.New("parsing a schema type needs a session")}
	}
	return parse(ks, schemaType)
}

// Function returns the user-defined function name(args), where args are
// the argument types as the server writes them, such as "int" or
// "frozen<list<text>>". Spaces in a type, except within a double-quoted
// name, do not matter: "map<text, int>" and "map<text,int>" find the same
// function. A Functions map keyed some other way, such as one built by
// hand, is scanned for the function whose Signature matches.
func (ks *Keyspace) Function(name string, args ...string) (*Function, bool) {
	if ks == nil {
		return nil, false
	}
	return lookupSignature(ks.Functions, signature(name, args), (*Function).Signature)
}

// FunctionsNamed returns the overloads of the user-defined function name,
// sorted by signature, or nil when there are none.
func (ks *Keyspace) FunctionsNamed(name string) []*Function {
	if ks == nil {
		return nil
	}
	return named(ks.Functions, name, func(f *Function) string { return f.Name })
}

// Aggregate returns the user-defined aggregate name(args), where args are
// the argument types, as for Function.
func (ks *Keyspace) Aggregate(name string, args ...string) (*Aggregate, bool) {
	if ks == nil {
		return nil, false
	}
	return lookupSignature(ks.Aggregates, signature(name, args), (*Aggregate).Signature)
}

// lookupSignature returns the entry of m whose signature is sig: the entry
// keyed sig, or else the first entry, in key order, whose Signature is sig.
func lookupSignature[T any](m map[string]*T, sig string, signatureOf func(*T) string) (*T, bool) {
	if v := m[sig]; v != nil {
		return v, true
	}
	for _, k := range slices.Sorted(maps.Keys(m)) {
		if v := m[k]; v != nil && signatureOf(v) == sig {
			return v, true
		}
	}
	return nil, false
}

// AggregatesNamed returns the overloads of the user-defined aggregate name,
// sorted by signature, or nil when there are none.
func (ks *Keyspace) AggregatesNamed(name string) []*Aggregate {
	if ks == nil {
		return nil
	}
	return named(ks.Aggregates, name, func(a *Aggregate) string { return a.Name })
}

// Signature returns the signature of the user-defined function or aggregate
// name(argTypes), the key the driver gives it in Keyspace.Functions or
// Keyspace.Aggregates and the form Snapshot.FunctionSignatures lists:
// name, then the argument types in parentheses, comma-separated, each
// without the spaces outside double-quoted names, such as
// "merge(map<text,int>,int)" for Signature("merge", "map<text, int>",
// "int"). It builds the key of a function or aggregate Schema event from
// its Object and ArgumentTypes, for Snapshot.FunctionBySignature.
func Signature(name string, argTypes ...string) string {
	return signature(name, argTypes)
}

// signature is the key of a function or aggregate in its Keyspace map:
// name(args), the arguments comma-separated and each without the spaces
// outside double-quoted names, so that the server's "map<text, int>" and a
// caller's "map<text,int>" give the same key. The schema loader keys the
// maps with it through link.FunctionSignature.
func signature(name string, args []string) string {
	var b strings.Builder
	b.WriteString(name)
	b.WriteByte('(')
	for i, arg := range args {
		if i > 0 {
			b.WriteByte(',')
		}
		quoted := false
		for _, r := range arg {
			switch {
			case r == '"':
				quoted = !quoted
			case !quoted && unicode.IsSpace(r):
				continue
			}
			b.WriteRune(r)
		}
	}
	b.WriteByte(')')
	return b.String()
}

func init() {
	link.Set(link.FunctionSignature, signature)
}

// sameType reports whether the CQL type texts a and b are the same type:
// equal but for spaces outside double-quoted names and single-quoted custom
// type classes, as the server's "map<text, int>" and a hand-written
// "map<text,int>" are.
func sameType(a, b string) bool {
	if a == b {
		return true
	}
	i, j := 0, 0
	var quote byte
	for {
		if quote == 0 {
			for i < len(a) && isTypeSpace(a[i]) {
				i++
			}
			for j < len(b) && isTypeSpace(b[j]) {
				j++
			}
		}
		if i == len(a) || j == len(b) {
			return i == len(a) && j == len(b)
		}
		if a[i] != b[j] {
			return false
		}
		switch {
		case quote == 0 && (a[i] == '"' || a[i] == '\''):
			quote = a[i]
		case quote != 0 && a[i] == quote:
			quote = 0
		}
		i++
		j++
	}
}

// isTypeSpace reports the spaces sameType ignores.
func isTypeSpace(c byte) bool { return c == ' ' || c == '\t' || c == '\n' || c == '\r' }

// sameTypes compares two lists of CQL type texts with sameType.
func sameTypes(a, b []string) bool { return slices.EqualFunc(a, b, sameType) }

// named returns the values of m called name, sorted by key.
func named[T any](m map[string]*T, name string, nameOf func(*T) string) []*T {
	var out []*T
	for _, k := range slices.Sorted(maps.Keys(m)) {
		if v := m[k]; v != nil && nameOf(v) == name {
			out = append(out, v)
		}
	}
	return out
}

// Table is the schema of a table (a column family).
//
// The driver fills it; its zero value is empty.
type Table struct {
	// Columns holds the table's columns by name.
	Columns map[string]*Column
	// Extensions holds the table's schema extensions by name, as raw bytes.
	Extensions map[string][]byte
	// Keyspace is the name of the table's keyspace.
	Keyspace string
	// Name is the table's name.
	Name string
	// PartitionKey lists the partition key columns, in key order.
	PartitionKey []*Column
	// ClusteringColumns lists the clustering columns, in key order.
	ClusteringColumns []*Column
	// OrderedColumns lists the columns: the partition key, then the
	// clustering columns, then the others.
	OrderedColumns []*Column
	// Options holds the table's options.
	Options TableOptions
	// ID is the table's UUID.
	ID cql.UUID
	// Version is ScyllaDB's schema version UUID of the table, which changes
	// with every ALTER; it is the zero UUID on Cassandra. Equal compares it,
	// SameSchema does not.
	Version cql.UUID
	// Flags holds the table's flags. The loader sets TableCompound on every
	// table created without COMPACT STORAGE; the zero Flags, as a table
	// built by hand leaves it, is such a table too. See TableFlags.
	Flags TableFlags
}

// TableFlags is the set of flags the server reports for a table in
// system_schema.tables. The zero TableFlags is the empty set, which ToCQL
// reads as a table created without COMPACT STORAGE.
//
// A table has compact storage when it is dense, or when it has flags but
// is not compound. Table.ToCQL writes WITH COMPACT STORAGE for a dense
// table, and returns an error for a super column family and for a compact
// table that is not dense, whose schema columns no CREATE TABLE statement
// recreates. A static compact table without counters reports no flags at
// all, so it loads as the zero TableFlags and ToCQL cannot tell it apart.
//
// Table.Equal, Table.SameSchema and Diff compare flags after setting
// TableCompound on flags that do not describe compact storage, so a table
// with the zero Flags equals the same table with TableCompound.
type TableFlags uint8

const (
	// TableCompound is the "compound" flag: the table has a composite
	// clustering key layout, as every table created without COMPACT
	// STORAGE has.
	TableCompound TableFlags = 1 << iota
	// TableDense is the "dense" flag: the table has COMPACT STORAGE and
	// clustering columns.
	TableDense
	// TableSuper is the "super" flag: the table is a Thrift super column
	// family.
	TableSuper
	// TableCounter is the "counter" flag: the table holds counter columns.
	TableCounter
)

// tableFlagNames are the server spellings of the flags, in bit order.
var tableFlagNames = [...]string{"compound", "dense", "super", "counter"}

// Has reports whether f holds every flag in flag.
func (f TableFlags) Has(flag TableFlags) bool { return f&flag == flag }

// String returns the server spellings of the flags joined with "|", such
// as "compound|counter", "none" for the empty set, and the remaining
// unknown bits in hexadecimal.
func (f TableFlags) String() string {
	if f == 0 {
		return "none"
	}
	var names []string
	for i, n := range tableFlagNames {
		if bit := TableFlags(1) << i; f&bit != 0 {
			names = append(names, n)
			f &^= bit
		}
	}
	if f != 0 {
		names = append(names, fmt.Sprintf("%#x", uint8(f)))
	}
	return strings.Join(names, "|")
}

// compact reports whether the flags describe a table with COMPACT STORAGE.
func (f TableFlags) compact() bool {
	return f.Has(TableDense) || (f != 0 && !f.Has(TableCompound))
}

// normalized returns f with TableCompound set when the flags do not describe
// compact storage, so the zero flags of a table built by hand equal the
// TableCompound the loader sets on a table without COMPACT STORAGE.
func (f TableFlags) normalized() TableFlags {
	if !f.compact() {
		f |= TableCompound
	}
	return f
}

// TableOptions are the options a table was created with.
//
// The driver fills it; its zero value is empty.
type TableOptions struct {
	// Caching holds the caching options; ToCQL leaves them out when the
	// map is empty, for the server default.
	Caching map[string]string
	// Compaction holds the compaction options, the class included; ToCQL
	// leaves them out when the map is empty, for the server default.
	Compaction map[string]string
	// Compression holds the compression options. ToCQL leaves them out when
	// the map is nil, for the server default, and writes an empty non-nil
	// map as compression = {}, which ScyllaDB reads as no compression and
	// stores that way; the loader always sets the map.
	Compression map[string]string
	// CDC holds ScyllaDB's change data capture options; it is empty on
	// Cassandra.
	CDC map[string]string
	// TombstoneGC holds ScyllaDB's tombstone_gc options, such as
	// {"mode": "repair"}, and is nil when the schema does not state them, as
	// on Cassandra. ScyllaDB stores them in the tombstone_gc schema
	// extension, which Table.Extensions also holds as raw bytes.
	TombstoneGC map[string]string
	// PerPartitionRateLimit holds ScyllaDB's per_partition_rate_limit
	// options, such as {"max_writes_per_second": "100"}, and is nil when the
	// table has none. ScyllaDB stores them in the per_partition_rate_limit
	// schema extension.
	PerPartitionRateLimit map[string]string
	// Other holds the table options the driver does not name, by option
	// name, each as the CQL literal ToCQL writes after "name = ", such as
	// ScyllaDB's scylla_encryption_options as a map literal. The loader
	// fills it from the schema extensions whose format it knows; an
	// extension it cannot read stays only in Table.Extensions.
	Other map[string]string
	// SpeculativeRetry is the server-side speculative retry setting, such as
	// "99.0PERCENTILE"; ToCQL leaves it out when it is empty.
	SpeculativeRetry string
	// Comment is the table's comment.
	Comment string
	// Partitioner is the table's partitioner class on ScyllaDB, and empty
	// when the table uses the cluster's partitioner or on Cassandra.
	Partitioner string
	// PaxosGrace is how long ScyllaDB keeps the Paxos state of lightweight
	// transactions, the paxos_grace_seconds option, and is unset when the
	// schema does not state it, as on Cassandra. ToCQL writes it in whole
	// seconds.
	PaxosGrace cql.Option[time.Duration]
	// GCGrace is how long tombstones are kept, the gc_grace_seconds option,
	// and is unset to leave the server default (ten days). ToCQL writes it
	// in whole seconds, and nothing when it is unset: zero is a valid
	// setting that keeps no tombstones, not the default.
	GCGrace cql.Option[time.Duration]
	// MaxIndexInterval is the maximum gap between partition index samples,
	// and is unset to leave the server default (2048).
	MaxIndexInterval cql.Option[int]
	// MinIndexInterval is the minimum gap between partition index samples,
	// and is unset to leave the server default (128).
	MinIndexInterval cql.Option[int]
	// ReadRepairChance is the read repair probability, and is unset on
	// servers that no longer have the option. ToCQL does not write it.
	ReadRepairChance cql.Option[float64]
	// BloomFilterFPChance is the bloom filter's false positive probability,
	// and is unset to leave the server default, which depends on the
	// compaction strategy.
	BloomFilterFPChance cql.Option[float64]
	// DCLocalReadRepairChance is the datacenter-local read repair
	// probability, and is unset on servers that no longer have the option.
	// ToCQL does not write it.
	DCLocalReadRepairChance cql.Option[float64]
	// CRCCheckChance is the probability of checking checksums of compressed
	// data on read, and is unset to leave the server default (1.0).
	CRCCheckChance cql.Option[float64]
	// MemtableFlushPeriod is the forced memtable flush period, the
	// memtable_flush_period_in_ms option; zero, the server default, disables
	// it. ToCQL writes it in whole milliseconds.
	MemtableFlushPeriod time.Duration
	// DefaultTTL is the default time to live of written data, the
	// default_time_to_live option; zero, the server default, means none.
	// ToCQL writes it in whole seconds.
	DefaultTTL time.Duration
	// InMemory reports ScyllaDB's in_memory option; it is false on
	// Cassandra.
	InMemory bool
}

// Equal reports whether t and other hold equal options. Options hold no
// identity, so the options of the same table on two clusters are Equal. A
// nil map equals an empty one, except Compression, TombstoneGC and
// PerPartitionRateLimit, where nil means the options are not stated. An
// unset Option differs from every set one, the zero included.
func (t TableOptions) Equal(other TableOptions) bool {
	return t.sameOptions(&other)
}

func (t *TableOptions) sameOptions(other *TableOptions) bool {
	return t.BloomFilterFPChance == other.BloomFilterFPChance &&
		t.Comment == other.Comment &&
		t.CRCCheckChance == other.CRCCheckChance &&
		t.DCLocalReadRepairChance == other.DCLocalReadRepairChance &&
		t.DefaultTTL == other.DefaultTTL &&
		t.GCGrace == other.GCGrace &&
		t.MaxIndexInterval == other.MaxIndexInterval &&
		t.MemtableFlushPeriod == other.MemtableFlushPeriod &&
		t.MinIndexInterval == other.MinIndexInterval &&
		t.ReadRepairChance == other.ReadRepairChance &&
		t.SpeculativeRetry == other.SpeculativeRetry &&
		t.InMemory == other.InMemory &&
		t.Partitioner == other.Partitioner &&
		t.PaxosGrace == other.PaxosGrace &&
		compareStringMaps(t.Caching, other.Caching) &&
		compareStringMaps(t.Compaction, other.Compaction) &&
		maps.Equal(t.Compression, other.Compression) && (t.Compression == nil) == (other.Compression == nil) &&
		compareStringMaps(t.CDC, other.CDC) &&
		maps.Equal(t.TombstoneGC, other.TombstoneGC) && (t.TombstoneGC == nil) == (other.TombstoneGC == nil) &&
		maps.Equal(t.PerPartitionRateLimit, other.PerPartitionRateLimit) && (t.PerPartitionRateLimit == nil) == (other.PerPartitionRateLimit == nil) &&
		compareStringMaps(t.Other, other.Other)
}

// View is the schema of a materialized view.
//
// The driver fills it; its zero value is empty.
type View struct {
	// Columns holds the view's columns by name.
	Columns map[string]*Column
	// Extensions holds the view's schema extensions by name, as raw bytes.
	Extensions map[string][]byte
	// WhereClause is the view's WHERE clause.
	WhereClause string
	// BaseTable is the name of the table the view selects from.
	BaseTable string
	// Keyspace is the name of the view's keyspace.
	Keyspace string
	// Name is the view's name.
	Name string
	// OrderedColumns lists the columns in Table.OrderedColumns order.
	OrderedColumns []*Column
	// PartitionKey lists the partition key columns, in key order.
	PartitionKey []*Column
	// ClusteringColumns lists the clustering columns, in key order.
	ClusteringColumns []*Column
	// Options holds the view's options.
	Options TableOptions
	// ID is the view's UUID.
	ID cql.UUID
	// BaseTableID is the UUID of the table the view selects from.
	BaseTableID cql.UUID
	// Version is ScyllaDB's schema version UUID of the view, which changes
	// with every ALTER; it is the zero UUID on Cassandra. Equal compares it,
	// SameSchema does not.
	Version cql.UUID
	// SynchronousUpdates is ScyllaDB's synchronous_updates option, unset
	// when the schema does not state it, as on Cassandra. ScyllaDB stores it
	// as a tag of the scylla_tags schema extension.
	SynchronousUpdates cql.Option[bool]
	// IncludeAllColumns reports a view that selects every column of the base
	// table.
	IncludeAllColumns bool
}

// Column is the schema of a column of a table or view.
//
// The driver fills it; its zero value is empty.
type Column struct {
	// Keyspace is the name of the column's keyspace.
	Keyspace string
	// Table is the name of the column's table or view.
	Table string
	// Name is the column's name.
	Name string
	// Type is the column's CQL type, as the schema spells it.
	// Snapshot.ColumnType and Keyspace.ParseType turn it into a
	// cql.DataType. Equal compares it as the function keys of
	// Keyspace.Functions do, ignoring spaces outside quoted names, so
	// "map<text, int>" and "map<text,int>" are the same type.
	Type           string
	privateStorage columnStorage
	// Kind is the column's role in the table.
	Kind ColumnKind
	// ClusteringOrder is the order of a clustering column, and
	// ColumnOrderNone for any other column.
	ClusteringOrder ColumnOrder
}

// Equal reports whether c and other describe the same column. Two nil
// columns are equal, and nil never equals non-nil.
func (c *Column) Equal(other *Column) bool {
	return c.sameColumn(other, true)
}

// SameSchema reports whether c and other describe the same column, as
// Equal does, but for Column.Keyspace, the name of the keyspace that holds
// the column's table, which it ignores, so that a column matches the same
// column of a table in a keyspace of another name. Two nil columns are the
// same, and nil never matches non-nil.
func (c *Column) SameSchema(other *Column) bool {
	return c.sameColumn(other, false)
}

// sameColumn compares c and other as Equal does, leaving out their
// keyspaces' names unless keyspace is set.
func (c *Column) sameColumn(other *Column, keyspace bool) bool {
	if c == nil || other == nil {
		return c == other
	}
	return (!keyspace || c.Keyspace == other.Keyspace) &&
		c.Table == other.Table &&
		c.Name == other.Name &&
		c.Kind == other.Kind &&
		sameType(c.Type, other.Type) &&
		c.ClusteringOrder == other.ClusteringOrder
}

// Function is a user-defined function.
//
// The driver fills it; its zero value is empty.
type Function struct {
	// Keyspace is the name of the function's keyspace.
	Keyspace string
	// Name is the function's name.
	Name string
	// Body is the function's source code.
	Body string
	// Language is the language of Body, such as "lua" or "java".
	Language string
	// ReturnType is the CQL type the function returns.
	ReturnType string
	// ArgumentTypes lists the CQL types of the arguments, in order.
	ArgumentTypes []string
	// ArgumentNames lists the names of the arguments, in order.
	ArgumentNames []string
	// CalledOnNullInput reports whether the function is called when an
	// argument is null, rather than returning null.
	CalledOnNullInput bool
}

// Signature returns f's signature, the key the driver gives f in
// Keyspace.Functions: its name and argument types, comma-separated, with
// the spaces outside double-quoted names removed, such as "add(int,int)".
// A nil Function has an empty signature.
func (f *Function) Signature() string {
	if f == nil {
		return ""
	}
	return signature(f.Name, f.ArgumentTypes)
}

// Aggregate is a user-defined aggregate.
//
// The driver fills it; its zero value is empty.
type Aggregate struct {
	privateStorage aggregateStorage
	// Keyspace is the name of the aggregate's keyspace.
	Keyspace string
	// Name is the aggregate's name.
	Name string
	// InitCond is the initial state, as CQL literal text, or empty.
	InitCond string
	// ReturnType is the CQL type the aggregate returns.
	ReturnType string
	// StateType is the CQL type of the aggregate's state.
	StateType string
	// ArgumentTypes lists the CQL types of the arguments, in order.
	ArgumentTypes []string
	// FinalFunc is the final function, unset when the aggregate has none.
	// The driver rejects a schema whose aggregate names a final function
	// the keyspace does not hold, so an aggregate a snapshot holds has it
	// whenever the aggregate names one.
	FinalFunc cql.Option[Function]
	// StateFunc is the state function. An aggregate a snapshot holds always
	// has it: the driver rejects a schema whose aggregate names a state
	// function the keyspace does not hold. It is unset only on a value built
	// by hand, which ToCQL rejects.
	StateFunc cql.Option[Function]
}

// Signature returns a's signature, the key the driver gives a in
// Keyspace.Aggregates, formed as Function.Signature forms it. A nil
// Aggregate has an empty signature.
func (a *Aggregate) Signature() string {
	if a == nil {
		return ""
	}
	return signature(a.Name, a.ArgumentTypes)
}

// Type is a user-defined type: its fields' names and types, in order.
//
// The driver fills it; its zero value is empty.
type Type struct {
	// Keyspace is the name of the type's keyspace.
	Keyspace string
	// Name is the type's name.
	Name string
	// FieldNames lists the names of the fields, in order.
	FieldNames []string
	// FieldTypes lists the CQL types of the fields, in FieldNames order.
	FieldTypes []string
}

// Index is a secondary index.
//
// The driver fills it; its zero value is empty.
type Index struct {
	// Options holds the index's options, such as "target".
	Options map[string]string
	// BackingView is, on ScyllaDB, the materialized view that stores the
	// index, named after it with an "_index" suffix, and nil on Cassandra or
	// when the snapshot does not hold the view. Keyspace.Views does not list
	// it.
	BackingView *View
	// Name is the index's name.
	Name string
	// Keyspace is the name of the index's keyspace.
	Keyspace string
	// Table is the name of the indexed table.
	Table string
	// Kind is the kind of index.
	Kind IndexKind
	// Target is the internal name of the indexed column, as the "target"
	// option names it, unquoted. It is empty when the option names no single
	// column, as a ScyllaDB local index on several columns does; Options
	// then holds the server's text.
	Target string
	// TargetKind is what of Target the index indexes: a collection's keys,
	// values or entries, a frozen collection as a whole, or the column's
	// value. It is IndexTargetUnknown when Target is empty.
	TargetKind IndexTargetKind
}

// IndexTargetKind is what of its target column a secondary index indexes, as
// the function in its "target" option names it. The zero IndexTargetKind is
// IndexTargetUnknown. Later releases may add values, so a switch over them
// needs a default case.
type IndexTargetKind uint8

// The kinds of index targets.
const (
	// IndexTargetUnknown is an index whose target the driver does not parse.
	IndexTargetUnknown IndexTargetKind = iota
	// IndexTargetColumn indexes the value of a column that is not a
	// collection: the target names the column alone.
	IndexTargetColumn
	// IndexTargetKeys indexes the keys of a map: keys(column).
	IndexTargetKeys
	// IndexTargetValues indexes the values of a collection: values(column).
	IndexTargetValues
	// IndexTargetEntries indexes the entries of a map: entries(column).
	IndexTargetEntries
	// IndexTargetFull indexes a frozen collection as a whole: full(column).
	IndexTargetFull
)

// String returns "column", or the target function name ("keys", "values",
// "entries", "full"), or "unknown", or IndexTargetKind(n) for a value it does
// not define.
func (k IndexTargetKind) String() string {
	switch k {
	case IndexTargetUnknown:
		return "unknown"
	case IndexTargetColumn:
		return "column"
	case IndexTargetKeys:
		return "keys"
	case IndexTargetValues:
		return "values"
	case IndexTargetEntries:
		return "entries"
	case IndexTargetFull:
		return "full"
	default:
		return fmt.Sprintf("IndexTargetKind(%d)", uint8(k))
	}
}

// Equal reports whether t and other are the same table at the same schema
// version: it compares identity, the ID and Version, as well as the
// keyspace, name, columns, options, flags and extensions. A table dropped and
// created again with the same columns has another ID, so it is not Equal;
// SameSchema compares the structure alone. Two nil tables are equal, and nil
// never equals non-nil.
func (t *Table) Equal(other *Table) bool {
	if t == nil || other == nil {
		return t == other
	}
	return t.ID == other.ID && t.Version == other.Version && t.sameSchema(other, true)
}

// SameSchema reports whether t and other describe the same table structure:
// name, columns, options, flags and extensions. Unlike Equal, it ignores the
// ID and Version, which differ between clusters and when a table is created
// again, and the name of the keyspace that holds the table, in Table.Keyspace
// and Column.Keyspace, so it tells whether a table matches an expected
// schema, such as the same table in a keyspace of another name. Diff lists
// what differs. Two nil tables are the same, and nil never matches non-nil.
func (t *Table) SameSchema(other *Table) bool {
	if t == nil || other == nil {
		return t == other
	}
	return t.sameSchema(other, false)
}

// sameSchema compares the structure of t and other, and with keyspace set
// the names of their keyspaces too.
func (t *Table) sameSchema(other *Table, keyspace bool) bool {
	return (!keyspace || t.Keyspace == other.Keyspace) && t.Name == other.Name &&
		compareColumnSlices(t.PartitionKey, other.PartitionKey, keyspace) &&
		compareColumnSlices(t.ClusteringColumns, other.ClusteringColumns, keyspace) &&
		compareColumnsMap(t.Columns, other.Columns, keyspace) &&
		compareColumnSlices(t.OrderedColumns, other.OrderedColumns, keyspace) &&
		t.Options.sameOptions(&other.Options) &&
		t.Flags.normalized() == other.Flags.normalized() &&
		maps.EqualFunc(t.Extensions, other.Extensions, bytes.Equal)
}

// compareColumnSlices compares two column lists with sameColumn.
func compareColumnSlices(a, b []*Column, keyspace bool) bool {
	return slices.EqualFunc(a, b, func(x, y *Column) bool { return x.sameColumn(y, keyspace) })
}

// compareColumnsMap compares two column maps with sameColumn.
func compareColumnsMap(a, b map[string]*Column, keyspace bool) bool {
	return maps.EqualFunc(a, b, func(x, y *Column) bool { return x.sameColumn(y, keyspace) })
}

func compareStringMaps(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if otherValue, exists := b[k]; !exists || v != otherValue {
			return false
		}
	}
	return true
}

// IndexKind is the kind of a secondary index, as system_schema.indexes
// stores it; a kind the driver does not name keeps the server's text. The
// zero IndexKind is empty and names no kind. Later releases may add values,
// so a switch over them needs a default case.
type IndexKind string

// The kinds of secondary indexes.
const (
	IndexKindKeys       IndexKind = "KEYS"
	IndexKindComposites IndexKind = "COMPOSITES"
	IndexKindCustom     IndexKind = "CUSTOM"
)

// ColumnOrder is the order of a clustering column, as the CLUSTERING ORDER BY
// clause states it. The zero ColumnOrder is ColumnOrderNone, the order of a
// column that is not a clustering column. Later releases may add values, so a
// switch over them needs a default case.
type ColumnOrder uint8

// The orders of columns.
const (
	ColumnOrderNone ColumnOrder = iota
	ColumnOrderAsc
	ColumnOrderDesc
)

// String returns "none", "asc" or "desc", the server's spelling, or
// ColumnOrder(n) for a value it does not define.
func (o ColumnOrder) String() string {
	switch o {
	case ColumnOrderNone:
		return "none"
	case ColumnOrderAsc:
		return "asc"
	case ColumnOrderDesc:
		return "desc"
	default:
		return fmt.Sprintf("ColumnOrder(%d)", uint8(o))
	}
}

// ColumnKind is the role of a column in its table. The zero ColumnKind is
// ColumnKindUnknown. Later releases may add values, so a switch over them needs
// a default case.
type ColumnKind uint8

// The kinds of columns.
const (
	ColumnKindUnknown ColumnKind = iota
	ColumnKindPartitionKey
	ColumnKindClusteringKey
	ColumnKindRegular
	ColumnKindCompact
	ColumnKindStatic
)

// String returns the kind name, or ColumnKind(n) for a value it does not
// define.
func (c ColumnKind) String() string {
	switch c {
	case ColumnKindUnknown:
		return "unknown"
	case ColumnKindPartitionKey:
		return "partition_key"
	case ColumnKindClusteringKey:
		return "clustering_key"
	case ColumnKindRegular:
		return "regular"
	case ColumnKindCompact:
		return "compact"
	case ColumnKindStatic:
		return "static"
	default:
		return fmt.Sprintf("ColumnKind(%d)", uint8(c))
	}
}

type keyspaceState struct {
	InternalTablesInvalidated map[string]struct{}
	ServerCQL                 string
	TabletsOption             bool
}
