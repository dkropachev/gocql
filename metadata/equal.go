// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package metadata

import (
	"bytes"
	"maps"
	"slices"
)

// Equal reports whether ks and other hold the same keyspace: its name,
// replication, options and every table, view, type, function, aggregate and
// index in it, compared with their Equal methods, so that tables and views
// compare their IDs and schema versions too. Functions and aggregates are
// matched by their Signature, not their map key, so a keyspace built by
// hand under other keys can equal one the driver loaded. ServerCQL is not
// compared.
// SameSchema ignores the IDs and versions. Two nil keyspaces are equal, and
// nil never equals non-nil.
func (ks *Keyspace) Equal(other *Keyspace) bool {
	if ks == nil || other == nil {
		return ks == other
	}
	return ks.Name == other.Name && ks.sameOptions(other, true) &&
		maps.EqualFunc(ks.Tables, other.Tables, (*Table).Equal) &&
		maps.EqualFunc(ks.Views, other.Views, (*View).Equal) &&
		maps.EqualFunc(ks.Indexes, other.Indexes, (*Index).Equal)
}

// SameSchema reports whether ks and other describe the same keyspace schema:
// as Equal, but tables, views and the views backing indexes are compared
// with SameSchema, which ignores their IDs and schema versions, and no
// object's Keyspace field is compared: each names the keyspace that holds
// it, whose own Name SameSchema compares. It tells whether a keyspace
// matches an expected schema, such as one on another cluster; Diff lists
// what differs, and compares keyspaces of other names with
// DiffOptions.IgnoreKeyspaceName. Replication.Consistency is compared only when both keyspaces set
// it: a session reads it only when its connections negotiate the extension
// that reports it, so a keyspace loaded without it matches one loaded with
// it. Equal compares it always. Two nil keyspaces are the same, and nil
// never matches non-nil.
func (ks *Keyspace) SameSchema(other *Keyspace) bool {
	if ks == nil || other == nil {
		return ks == other
	}
	return ks.Name == other.Name && ks.sameOptions(other, false) &&
		maps.EqualFunc(ks.Tables, other.Tables, (*Table).SameSchema) &&
		maps.EqualFunc(ks.Views, other.Views, (*View).SameSchema) &&
		maps.EqualFunc(ks.Indexes, other.Indexes, (*Index).SameSchema)
}

// sameOptions compares what Equal and SameSchema compare alike, but the
// name: the replication and options, and the types, functions and
// aggregates. With strict set, as for Equal, Replication.Consistency
// counts always, and so do the objects' Keyspace fields; unset, as for
// SameSchema, Consistency counts only when both set it, and no Keyspace
// field counts.
func (ks *Keyspace) sameOptions(other *Keyspace, strict bool) bool {
	return ks.Replication.sameReplication(other.Replication, strict) &&
		ks.DurableWrites == other.DurableWrites &&
		maps.EqualFunc(ks.Types, other.Types, func(a, b *Type) bool { return a.sameType(b, strict) }) &&
		sameBySignature(ks.Functions, other.Functions, (*Function).Signature, func(a, b *Function) bool { return a.sameFunction(b, strict) }) &&
		sameBySignature(ks.Aggregates, other.Aggregates, (*Aggregate).Signature, func(a, b *Aggregate) bool { return a.sameAggregate(b, strict) })
}

// sameBySignature reports whether the function or aggregate maps a and b
// hold equal entries, matched by their Signature rather than their map key,
// so that a map built by hand under other keys, such as "add(int, int)" or
// "add", matches the map the driver keys by signature. A nil entry is
// matched by its key.
func sameBySignature[T any](a, b map[string]*T, signatureOf func(*T) string, equal func(*T, *T) bool) bool {
	if maps.EqualFunc(a, b, equal) {
		return true
	}
	bySignature := func(m map[string]*T) (map[string]*T, bool) {
		out := make(map[string]*T, len(m))
		for k, v := range m {
			if v != nil {
				k = signatureOf(v)
			}
			if _, dup := out[k]; dup {
				return nil, false
			}
			out[k] = v
		}
		return out, true
	}
	as, okA := bySignature(a)
	bs, okB := bySignature(b)
	return okA && okB && maps.EqualFunc(as, bs, equal)
}

// Equal reports whether v and other are the same materialized view at the
// same schema version: it compares identity, the ID, BaseTableID and
// Version, as well as the names, base table, WHERE clause, columns,
// options and extensions. SameSchema compares the structure alone. Two nil
// views are equal, and nil never equals non-nil.
func (v *View) Equal(other *View) bool {
	if v == nil || other == nil {
		return v == other
	}
	return v.ID == other.ID &&
		v.BaseTableID == other.BaseTableID &&
		v.Version == other.Version &&
		v.sameSchema(other, true)
}

// SameSchema reports whether v and other describe the same materialized
// view structure: as Equal, ignoring the ID, BaseTableID and Version, and
// the name of the keyspace that holds the view, in View.Keyspace and
// Column.Keyspace, as Table.SameSchema does. Two nil views are the same,
// and nil never matches non-nil.
func (v *View) SameSchema(other *View) bool {
	if v == nil || other == nil {
		return v == other
	}
	return v.sameSchema(other, false)
}

// sameSchema compares the structure of v and other, and with keyspace set
// the names of their keyspaces too.
func (v *View) sameSchema(other *View, keyspace bool) bool {
	return (!keyspace || v.Keyspace == other.Keyspace) &&
		v.Name == other.Name &&
		v.BaseTable == other.BaseTable &&
		v.WhereClause == other.WhereClause &&
		v.IncludeAllColumns == other.IncludeAllColumns &&
		v.SynchronousUpdates == other.SynchronousUpdates &&
		compareColumnsMap(v.Columns, other.Columns, keyspace) &&
		compareColumnSlices(v.PartitionKey, other.PartitionKey, keyspace) &&
		compareColumnSlices(v.ClusteringColumns, other.ClusteringColumns, keyspace) &&
		compareColumnSlices(v.OrderedColumns, other.OrderedColumns, keyspace) &&
		v.Options.sameOptions(&other.Options) &&
		maps.EqualFunc(v.Extensions, other.Extensions, bytes.Equal)
}

// Equal reports whether i and other describe the same secondary index:
// names, kind, target, options and backing view, compared with View.Equal.
// Two nil indexes are equal, and nil never equals non-nil.
func (i *Index) Equal(other *Index) bool {
	if i == nil || other == nil {
		return i == other
	}
	return i.sameIndex(other, true) && i.BackingView.Equal(other.BackingView)
}

// SameSchema reports whether i and other describe the same secondary index
// structure: as Equal, but their backing views are compared with
// View.SameSchema, which ignores their IDs and schema versions, as
// Keyspace.SameSchema compares indexes, and Index.Keyspace, the name of the
// keyspace that holds the index, is not compared. Two nil indexes are the
// same, and nil never matches non-nil.
func (i *Index) SameSchema(other *Index) bool {
	if i == nil || other == nil {
		return i == other
	}
	return i.sameIndex(other, false) && i.BackingView.SameSchema(other.BackingView)
}

// sameIndex compares i and other but their backing views, and with
// keyspace set the names of their keyspaces too.
func (i *Index) sameIndex(other *Index, keyspace bool) bool {
	return i.Name == other.Name &&
		(!keyspace || i.Keyspace == other.Keyspace) &&
		i.Table == other.Table &&
		i.Kind == other.Kind &&
		i.Target == other.Target &&
		i.TargetKind == other.TargetKind &&
		compareStringMaps(i.Options, other.Options)
}

// Equal reports whether t and other describe the same user-defined type:
// names and fields, in order. Field types compare as Column.Equal compares
// a column's type, ignoring spaces outside quoted names. Two nil types are equal, and nil never equals
// non-nil.
func (t *Type) Equal(other *Type) bool {
	return t.sameType(other, true)
}

// SameSchema reports whether t and other describe the same user-defined
// type structure, as Equal does, but for Type.Keyspace, the name of the
// keyspace that holds the type, which it ignores, so that a type matches
// the same type in a keyspace of another name, such as a staging copy. Two
// nil types are the same, and nil never matches non-nil.
func (t *Type) SameSchema(other *Type) bool {
	return t.sameType(other, false)
}

// sameType compares t and other as Equal does, leaving out their keyspaces'
// names unless keyspace is set.
func (t *Type) sameType(other *Type, keyspace bool) bool {
	if t == nil || other == nil {
		return t == other
	}
	return (!keyspace || t.Keyspace == other.Keyspace) &&
		t.Name == other.Name &&
		slices.Equal(t.FieldNames, other.FieldNames) &&
		sameTypes(t.FieldTypes, other.FieldTypes)
}

// Equal reports whether f and other describe the same user-defined function:
// names, arguments, return type, language, body and null handling. Types
// compare as Column.Equal compares a column's type, ignoring spaces outside
// quoted names. Two nil
// functions are equal, and nil never equals non-nil.
func (f *Function) Equal(other *Function) bool {
	return f.sameFunction(other, true)
}

// SameSchema reports whether f and other describe the same user-defined
// function, as Equal does, but for Function.Keyspace, the name of the
// keyspace that holds the function, which it ignores, so that a function
// matches the same function in a keyspace of another name. Two nil
// functions are the same, and nil never matches non-nil.
func (f *Function) SameSchema(other *Function) bool {
	return f.sameFunction(other, false)
}

// sameFunction compares f and other as Equal does, leaving out their
// keyspaces' names unless keyspace is set.
func (f *Function) sameFunction(other *Function, keyspace bool) bool {
	if f == nil || other == nil {
		return f == other
	}
	return (!keyspace || f.Keyspace == other.Keyspace) &&
		f.Name == other.Name &&
		f.Body == other.Body &&
		f.Language == other.Language &&
		sameType(f.ReturnType, other.ReturnType) &&
		sameTypes(f.ArgumentTypes, other.ArgumentTypes) &&
		slices.Equal(f.ArgumentNames, other.ArgumentNames) &&
		f.CalledOnNullInput == other.CalledOnNullInput
}

// Equal reports whether a and other describe the same user-defined
// aggregate: names, arguments, state and return types, initial condition,
// and the state and final functions, compared with Function.Equal, each set
// or unset alike. Types compare as Column.Equal compares a column's type,
// ignoring spaces outside quoted names. Two nil aggregates are equal, and nil never equals
// non-nil.
func (a *Aggregate) Equal(other *Aggregate) bool {
	return a.sameAggregate(other, true)
}

// SameSchema reports whether a and other describe the same user-defined
// aggregate, as Equal does, but for the names of the keyspaces that hold
// the aggregate and its state and final functions, which it ignores, so
// that an aggregate matches the same aggregate in a keyspace of another
// name. Two nil aggregates are the same, and nil never matches non-nil.
func (a *Aggregate) SameSchema(other *Aggregate) bool {
	return a.sameAggregate(other, false)
}

// sameAggregate compares a and other as Equal does, leaving out their
// keyspaces' names, theirs and their functions', unless keyspace is set.
func (a *Aggregate) sameAggregate(other *Aggregate, keyspace bool) bool {
	if a == nil || other == nil {
		return a == other
	}
	return (!keyspace || a.Keyspace == other.Keyspace) &&
		a.Name == other.Name &&
		a.InitCond == other.InitCond &&
		sameType(a.ReturnType, other.ReturnType) &&
		sameType(a.StateType, other.StateType) &&
		sameTypes(a.ArgumentTypes, other.ArgumentTypes) &&
		a.FinalFunc.Set == other.FinalFunc.Set && a.FinalFunc.Value.sameFunction(&other.FinalFunc.Value, keyspace) &&
		a.StateFunc.Set == other.StateFunc.Set && a.StateFunc.Value.sameFunction(&other.StateFunc.Value, keyspace)
}
