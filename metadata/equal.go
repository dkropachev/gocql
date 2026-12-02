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
	return ks.sameOptions(other, true) &&
		maps.EqualFunc(ks.Tables, other.Tables, (*Table).Equal) &&
		maps.EqualFunc(ks.Views, other.Views, (*View).Equal) &&
		maps.EqualFunc(ks.Indexes, other.Indexes, (*Index).Equal)
}

// SameSchema reports whether ks and other describe the same keyspace schema:
// as Equal, but tables, views and the views backing indexes are compared
// with SameSchema, which ignores their IDs and schema versions. It tells
// whether a keyspace matches an expected schema, such as one on another
// cluster. Replication.Consistency is compared only when both keyspaces set
// it: a session reads it only when its connections negotiate the extension
// that reports it, so a keyspace loaded without it matches one loaded with
// it. Equal compares it always. Two nil keyspaces are the same, and nil
// never matches non-nil.
func (ks *Keyspace) SameSchema(other *Keyspace) bool {
	if ks == nil || other == nil {
		return ks == other
	}
	return ks.sameOptions(other, false) &&
		maps.EqualFunc(ks.Tables, other.Tables, (*Table).SameSchema) &&
		maps.EqualFunc(ks.Views, other.Views, (*View).SameSchema) &&
		maps.EqualFunc(ks.Indexes, other.Indexes, (*Index).SameSchema)
}

// sameOptions compares what Equal and SameSchema compare alike: the name,
// replication and options, and the types, functions and aggregates. With
// strict unset, Replication.Consistency counts only when both set it.
func (ks *Keyspace) sameOptions(other *Keyspace, strict bool) bool {
	return ks.Name == other.Name &&
		ks.Replication.Class == other.Replication.Class &&
		compareStringMaps(ks.Replication.Options, other.Replication.Options) &&
		ks.Replication.InitialTablets == other.Replication.InitialTablets &&
		ks.Replication.TabletBased == other.Replication.TabletBased &&
		(ks.Replication.Consistency == other.Replication.Consistency || !strict && (!ks.Replication.Consistency.Set || !other.Replication.Consistency.Set)) &&
		ks.DurableWrites == other.DurableWrites &&
		maps.EqualFunc(ks.Types, other.Types, (*Type).Equal) &&
		sameBySignature(ks.Functions, other.Functions, (*Function).Signature, (*Function).Equal) &&
		sameBySignature(ks.Aggregates, other.Aggregates, (*Aggregate).Signature, (*Aggregate).Equal)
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
		v.sameSchema(other)
}

// SameSchema reports whether v and other describe the same materialized
// view structure: as Equal, ignoring the ID, BaseTableID and
// Version. Two nil views are the same, and nil never matches non-nil.
func (v *View) SameSchema(other *View) bool {
	if v == nil || other == nil {
		return v == other
	}
	return v.sameSchema(other)
}

func (v *View) sameSchema(other *View) bool {
	return v.Keyspace == other.Keyspace &&
		v.Name == other.Name &&
		v.BaseTable == other.BaseTable &&
		v.WhereClause == other.WhereClause &&
		v.IncludeAllColumns == other.IncludeAllColumns &&
		v.SynchronousUpdates == other.SynchronousUpdates &&
		columnsEqual(v.Columns, other.Columns, v.PartitionKey, other.PartitionKey, v.ClusteringColumns, other.ClusteringColumns, v.OrderedColumns, other.OrderedColumns) &&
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
	return i.sameIndex(other) && i.BackingView.Equal(other.BackingView)
}

// SameSchema reports whether i and other describe the same secondary index
// structure: as Equal, but their backing views are compared with
// View.SameSchema, which ignores their IDs and schema versions, as
// Keyspace.SameSchema compares indexes. Two nil indexes are the same, and
// nil never matches non-nil.
func (i *Index) SameSchema(other *Index) bool {
	if i == nil || other == nil {
		return i == other
	}
	return i.sameIndex(other) && i.BackingView.SameSchema(other.BackingView)
}

func (i *Index) sameIndex(other *Index) bool {
	return i.Name == other.Name &&
		i.Keyspace == other.Keyspace &&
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
	if t == nil || other == nil {
		return t == other
	}
	return t.Keyspace == other.Keyspace &&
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
	if f == nil || other == nil {
		return f == other
	}
	return f.Keyspace == other.Keyspace &&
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
	if a == nil || other == nil {
		return a == other
	}
	return a.Keyspace == other.Keyspace &&
		a.Name == other.Name &&
		a.InitCond == other.InitCond &&
		sameType(a.ReturnType, other.ReturnType) &&
		sameType(a.StateType, other.StateType) &&
		sameTypes(a.ArgumentTypes, other.ArgumentTypes) &&
		a.FinalFunc.Set == other.FinalFunc.Set && a.FinalFunc.Value.Equal(&other.FinalFunc.Value) &&
		a.StateFunc.Set == other.StateFunc.Set && a.StateFunc.Value.Equal(&other.StateFunc.Value)
}

// columnsEqual compares the columns of two views: the map and the
// three lists.
func columnsEqual(a, b map[string]*Column, aPK, bPK, aCK, bCK, aAll, bAll []*Column) bool {
	return maps.EqualFunc(a, b, (*Column).Equal) &&
		slices.EqualFunc(aPK, bPK, (*Column).Equal) &&
		slices.EqualFunc(aCK, bCK, (*Column).Equal) &&
		slices.EqualFunc(aAll, bAll, (*Column).Equal)
}
