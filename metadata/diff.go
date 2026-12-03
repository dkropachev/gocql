// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package metadata

import (
	"bytes"
	"maps"
	"slices"
)

// ObjectKind is the kind of schema object a SchemaDiff concerns, or that
// the Schema event of event.Event.ObjectKind changed. Its values are the
// server's names, as a SCHEMA_CHANGE event carries them, but for ObjectView,
// which the driver names when it knows the table is a view, and ObjectIndex,
// which only a SchemaDiff names: the server reports an index change as a
// change of its table. The zero ObjectKind is empty. Later releases may add
// values, so a switch over them needs a default case.
type ObjectKind string

// The kinds of schema objects.
const (
	ObjectKeyspace  ObjectKind = "KEYSPACE"
	ObjectTable     ObjectKind = "TABLE"
	ObjectView      ObjectKind = "VIEW"
	ObjectIndex     ObjectKind = "INDEX"
	ObjectType      ObjectKind = "TYPE"
	ObjectFunction  ObjectKind = "FUNCTION"
	ObjectAggregate ObjectKind = "AGGREGATE"
)

// DiffOp is what a SchemaDiff reports happened to its object between the
// two keyspaces Diff compares. Its values are those of the event.Change of a
// Schema event: CREATED, DROPPED and, for an object whose schema differs,
// CHANGED. The zero DiffOp is empty. Later releases may add values, so a
// switch over them needs a default case.
type DiffOp string

// The diff operations.
const (
	// DiffCreated is an object the second keyspace holds and the first
	// does not.
	DiffCreated DiffOp = "CREATED"
	// DiffDropped is an object the first keyspace holds and the second does
	// not.
	DiffDropped DiffOp = "DROPPED"
	// DiffChanged is an object both hold, differently; SchemaDiff.Fields
	// names what differs.
	DiffChanged DiffOp = "CHANGED"
)

// DiffOptions selects what Diff leaves out of the comparison. The zero
// DiffOptions compares everything Keyspace.SameSchema compares.
type DiffOptions struct {
	// IgnoreKeyspaceName leaves out the names of the keyspaces, so that a
	// keyspace compares with one of another name, such as a staging copy.
	// The objects' Keyspace fields are never compared: each names the
	// keyspace that holds the object.
	IgnoreKeyspaceName bool
	// IgnoreOptions leaves out the options of tables and views, which a
	// server or an operator may change without changing their structure.
	IgnoreOptions bool
	// IgnoreExtensions leaves out the raw schema extensions of tables and
	// views, which differ between server versions.
	IgnoreExtensions bool
}

// SchemaDiff is one difference Diff found.
//
// Diff fills it; its zero value names no object.
type SchemaDiff struct {
	// ObjectKind is the kind of object, as event.Event.ObjectKind names it.
	ObjectKind ObjectKind
	// Object names the object, as event.Event.Object does: the keyspace's
	// name for ObjectKeyspace, the object's name for a table, view, index
	// or type, and its Signature for a function or aggregate.
	Object string
	// Op is what happened to it.
	Op DiffOp
	// Fields names what differs of a DiffChanged object, by the Go field
	// name of its type, such as "Replication", "Options" or "FieldTypes". A
	// column that differs, or that one of the two tables or views lacks,
	// is named "Columns[name]"; a change of the key or of the order of the
	// columns is named "PartitionKey", "ClusteringColumns" or
	// "OrderedColumns". It is nil for DiffCreated and DiffDropped.
	Fields []string
}

// Diff lists what differs between a, the earlier or expected keyspace, and
// b: the objects b holds and a does not (DiffCreated), those a holds and b
// does not (DiffDropped), and those both hold, differently (DiffChanged). It
// compares the structure, as Keyspace.SameSchema does: it ignores table and
// view IDs and schema versions, so a table dropped and created again with
// the same schema is no difference, and it never compares the objects'
// Keyspace fields. opts leaves out more.
//
// The keyspace itself comes first, when it differs, then the types, tables,
// views, indexes, functions and aggregates, each sorted by Object. A nil a
// gives one DiffCreated of b's keyspace, and a nil b one DiffDropped of a's;
// two nil keyspaces, and two the comparison finds the same, give nil.
//
// It finds what a Schema event of event.ChangeSchemaRefreshed changed:
// compare the keyspace of a snapshot before the event with that of a
// snapshot of the event's Generation or later.
func Diff(a, b *Keyspace, opts DiffOptions) []SchemaDiff {
	switch {
	case a == nil && b == nil:
		return nil
	case a == nil:
		return []SchemaDiff{{ObjectKind: ObjectKeyspace, Object: b.Name, Op: DiffCreated}}
	case b == nil:
		return []SchemaDiff{{ObjectKind: ObjectKeyspace, Object: a.Name, Op: DiffDropped}}
	}
	var out []SchemaDiff
	var fields []string
	if !opts.IgnoreKeyspaceName && a.Name != b.Name {
		fields = append(fields, "Name")
	}
	if !a.Replication.sameReplication(b.Replication, false) {
		fields = append(fields, "Replication")
	}
	if a.DurableWrites != b.DurableWrites {
		fields = append(fields, "DurableWrites")
	}
	if fields != nil {
		out = append(out, SchemaDiff{ObjectKind: ObjectKeyspace, Object: b.Name, Op: DiffChanged, Fields: fields})
	}
	out = diffMaps(out, ObjectType, a.Types, b.Types, diffType)
	out = diffMaps(out, ObjectTable, a.Tables, b.Tables, func(x, y *Table) []string { return diffTable(x, y, opts) })
	out = diffMaps(out, ObjectView, a.Views, b.Views, func(x, y *View) []string { return diffView(x, y, opts) })
	out = diffMaps(out, ObjectIndex, a.Indexes, b.Indexes, func(x, y *Index) []string { return diffIndex(x, y, opts) })
	out = diffMaps(out, ObjectFunction, bySignature(a.Functions, (*Function).Signature), bySignature(b.Functions, (*Function).Signature), diffFunction)
	out = diffMaps(out, ObjectAggregate, bySignature(a.Aggregates, (*Aggregate).Signature), bySignature(b.Aggregates, (*Aggregate).Signature), diffAggregate)
	return out
}

// bySignature rekeys a function or aggregate map by Signature, so that maps
// keyed otherwise, such as by hand, match.
func bySignature[T any](m map[string]*T, signatureOf func(*T) string) map[string]*T {
	out := make(map[string]*T, len(m))
	for k, v := range m {
		if v != nil {
			k = signatureOf(v)
		}
		out[k] = v
	}
	return out
}

// diffMaps appends the differences between the objects of a and b, matched
// by key and sorted by it, to out.
func diffMaps[T any](out []SchemaDiff, kind ObjectKind, a, b map[string]*T, fieldsOf func(x, y *T) []string) []SchemaDiff {
	names := slices.Sorted(maps.Keys(a))
	for name := range b {
		if _, ok := a[name]; !ok {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	for _, name := range names {
		x, inA := a[name]
		y, inB := b[name]
		switch {
		case !inB:
			out = append(out, SchemaDiff{ObjectKind: kind, Object: name, Op: DiffDropped})
		case !inA:
			out = append(out, SchemaDiff{ObjectKind: kind, Object: name, Op: DiffCreated})
		case x == nil || y == nil:
			if x != y {
				out = append(out, SchemaDiff{ObjectKind: kind, Object: name, Op: DiffChanged, Fields: []string{"nil"}})
			}
		default:
			if fields := fieldsOf(x, y); fields != nil {
				out = append(out, SchemaDiff{ObjectKind: kind, Object: name, Op: DiffChanged, Fields: fields})
			}
		}
	}
	return out
}

// fieldDiff collects the names of the fields that differ.
type fieldDiff []string

func (f *fieldDiff) add(name string, same bool) {
	if !same {
		*f = append(*f, name)
	}
}

// columns adds the columns of two column maps that differ or that one
// lacks, and the three column lists, when they differ.
func (f *fieldDiff) columns(a, b map[string]*Column, aPK, bPK, aCK, bCK, aAll, bAll []*Column) {
	names := slices.Sorted(maps.Keys(a))
	for name := range b {
		if _, ok := a[name]; !ok {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	for _, name := range names {
		x, inA := a[name]
		y, inB := b[name]
		f.add("Columns["+name+"]", inA && inB && x.sameColumn(y, false))
	}
	f.add("PartitionKey", compareColumnSlices(aPK, bPK, false))
	f.add("ClusteringColumns", compareColumnSlices(aCK, bCK, false))
	f.add("OrderedColumns", compareColumnSlices(aAll, bAll, false))
}

func diffTable(a, b *Table, opts DiffOptions) []string {
	var f fieldDiff
	f.columns(a.Columns, b.Columns, a.PartitionKey, b.PartitionKey, a.ClusteringColumns, b.ClusteringColumns, a.OrderedColumns, b.OrderedColumns)
	f.add("Flags", a.Flags.normalized() == b.Flags.normalized())
	f.add("Options", opts.IgnoreOptions || a.Options.sameOptions(&b.Options))
	f.add("Extensions", opts.IgnoreExtensions || maps.EqualFunc(a.Extensions, b.Extensions, bytes.Equal))
	return f
}

func diffView(a, b *View, opts DiffOptions) []string {
	var f fieldDiff
	f.add("BaseTable", a.BaseTable == b.BaseTable)
	f.add("WhereClause", a.WhereClause == b.WhereClause)
	f.add("IncludeAllColumns", a.IncludeAllColumns == b.IncludeAllColumns)
	f.columns(a.Columns, b.Columns, a.PartitionKey, b.PartitionKey, a.ClusteringColumns, b.ClusteringColumns, a.OrderedColumns, b.OrderedColumns)
	f.add("SynchronousUpdates", opts.IgnoreOptions || a.SynchronousUpdates == b.SynchronousUpdates)
	f.add("Options", opts.IgnoreOptions || a.Options.sameOptions(&b.Options))
	f.add("Extensions", opts.IgnoreExtensions || maps.EqualFunc(a.Extensions, b.Extensions, bytes.Equal))
	return f
}

func diffIndex(a, b *Index, opts DiffOptions) []string {
	var f fieldDiff
	f.add("Table", a.Table == b.Table)
	f.add("Kind", a.Kind == b.Kind)
	f.add("Target", a.Target == b.Target)
	f.add("TargetKind", a.TargetKind == b.TargetKind)
	f.add("Options", compareStringMaps(a.Options, b.Options))
	f.add("BackingView", (a.BackingView == nil) == (b.BackingView == nil) &&
		(a.BackingView == nil || diffView(a.BackingView, b.BackingView, opts) == nil && a.BackingView.Name == b.BackingView.Name))
	return f
}

func diffType(a, b *Type) []string {
	var f fieldDiff
	f.add("FieldNames", slices.Equal(a.FieldNames, b.FieldNames))
	f.add("FieldTypes", sameTypes(a.FieldTypes, b.FieldTypes))
	return f
}

func diffFunction(a, b *Function) []string {
	var f fieldDiff
	f.add("ArgumentNames", slices.Equal(a.ArgumentNames, b.ArgumentNames))
	f.add("ReturnType", sameType(a.ReturnType, b.ReturnType))
	f.add("Language", a.Language == b.Language)
	f.add("Body", a.Body == b.Body)
	f.add("CalledOnNullInput", a.CalledOnNullInput == b.CalledOnNullInput)
	return f
}

func diffAggregate(a, b *Aggregate) []string {
	var f fieldDiff
	f.add("ReturnType", sameType(a.ReturnType, b.ReturnType))
	f.add("StateType", sameType(a.StateType, b.StateType))
	f.add("InitCond", a.InitCond == b.InitCond)
	f.add("StateFunc", a.StateFunc.Set == b.StateFunc.Set && a.StateFunc.Value.sameFunction(&b.StateFunc.Value, false))
	f.add("FinalFunc", a.FinalFunc.Set == b.FinalFunc.Set && a.FinalFunc.Value.sameFunction(&b.FinalFunc.Value, false))
	return f
}
