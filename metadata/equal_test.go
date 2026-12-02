// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package metadata_test

import (
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/metadata"
)

func populatedFunction() *metadata.Function {
	return &metadata.Function{
		Keyspace: "ks", Name: "fn", Body: "return a;", Language: "lua", ReturnType: "int",
		ArgumentTypes: []string{"int"}, ArgumentNames: []string{"a"}, CalledOnNullInput: true,
	}
}

func populatedType() *metadata.Type {
	return &metadata.Type{Keyspace: "ks", Name: "addr", FieldNames: []string{"street"}, FieldTypes: []string{"text"}}
}

func populatedView() *metadata.View {
	t := populatedTableMetadata()
	return &metadata.View{
		Columns: t.Columns, Extensions: t.Extensions, WhereClause: "pk IS NOT NULL", BaseTable: "tbl",
		Keyspace: "ks", Name: "v", OrderedColumns: t.OrderedColumns, PartitionKey: t.PartitionKey,
		ClusteringColumns: t.ClusteringColumns, Options: t.Options, ID: cql.UUID{1}, BaseTableID: cql.UUID{2}, Version: cql.UUID{4},
		IncludeAllColumns: true,
	}
}

func populatedIndex() *metadata.Index {
	return &metadata.Index{
		Name: "ix", Keyspace: "ks", Table: "tbl", Kind: metadata.IndexKindComposites,
		Options: map[string]string{"target": "ck"}, Target: "ck", TargetKind: metadata.IndexTargetColumn,
		BackingView: populatedView(),
	}
}

func populatedAggregate() *metadata.Aggregate {
	final := populatedFunction()
	final.Name = "final"
	return &metadata.Aggregate{
		Keyspace: "ks", Name: "agg", InitCond: "0", ReturnType: "int", StateType: "int", ArgumentTypes: []string{"int"},
		StateFunc: cql.Some(*populatedFunction()), FinalFunc: cql.Some(*final),
	}
}

func populatedKeyspace() *metadata.Keyspace {
	return &metadata.Keyspace{
		Replication: metadata.Replication{Class: "NetworkTopologyStrategy", Options: map[string]string{"dc1": "3"}, InitialTablets: 8, TabletBased: true, Consistency: cql.Some(metadata.ConsistencyGlobal)},
		Tables:      map[string]*metadata.Table{"tbl": populatedTableMetadata()},
		Functions:   map[string]*metadata.Function{"fn(int)": populatedFunction()},
		Aggregates: map[string]*metadata.Aggregate{"agg(int)": {
			Keyspace: "ks", Name: "agg", StateType: "int", ArgumentTypes: []string{"int"},
			StateFunc: cql.Some(*populatedFunction()),
		}},
		Types:         map[string]*metadata.Type{"addr": populatedType()},
		Indexes:       map[string]*metadata.Index{"ix": populatedIndex()},
		Views:         map[string]*metadata.View{"v": populatedView()},
		Name:          "ks",
		DurableWrites: true,
	}
}

// TestSchemaEqual checks that the Equal methods of Keyspace, View, Index,
// Type, Function and Aggregate compare every field, and handle nil as
// Table.Equal does.
func TestSchemaEqual(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		populated func() any
		equal     func(a, b any) bool
		nilEqual  func() (bool, bool)
	}{
		"Keyspace": {func() any { return populatedKeyspace() }, func(a, b any) bool { return a.(*metadata.Keyspace).Equal(b.(*metadata.Keyspace)) },
			func() (bool, bool) { var n *metadata.Keyspace; return n.Equal(nil), n.Equal(populatedKeyspace()) }},
		"View": {func() any { return populatedView() }, func(a, b any) bool { return a.(*metadata.View).Equal(b.(*metadata.View)) },
			func() (bool, bool) { var n *metadata.View; return n.Equal(nil), n.Equal(populatedView()) }},
		"Index": {func() any { return populatedIndex() }, func(a, b any) bool { return a.(*metadata.Index).Equal(b.(*metadata.Index)) },
			func() (bool, bool) { var n *metadata.Index; return n.Equal(nil), n.Equal(populatedIndex()) }},
		"Type": {func() any { return populatedType() }, func(a, b any) bool { return a.(*metadata.Type).Equal(b.(*metadata.Type)) },
			func() (bool, bool) { var n *metadata.Type; return n.Equal(nil), n.Equal(populatedType()) }},
		"Function": {func() any { return populatedFunction() }, func(a, b any) bool { return a.(*metadata.Function).Equal(b.(*metadata.Function)) },
			func() (bool, bool) { var n *metadata.Function; return n.Equal(nil), n.Equal(populatedFunction()) }},
		"Aggregate": {func() any { return populatedAggregate() }, func(a, b any) bool { return a.(*metadata.Aggregate).Equal(b.(*metadata.Aggregate)) },
			func() (bool, bool) { var n *metadata.Aggregate; return n.Equal(nil), n.Equal(populatedAggregate()) }},
	} {
		t.Run(name, func(t *testing.T) {
			if !c.equal(c.populated(), c.populated()) {
				t.Fatal("Equal() = false for two identically populated values")
			}
			if both, one := c.nilEqual(); !both || one {
				t.Fatalf("nil handling: nil.Equal(nil) = %v, nil.Equal(non-nil) = %v", both, one)
			}
			assertEveryFieldCompared(t, c.populated(), c.equal)
		})
	}
}

// TestEqualCanonicalTypes checks that Equal compares CQL type text ignoring
// spaces outside quoted names, in columns, types, functions and aggregates,
// and still tells different types apart.
func TestEqualCanonicalTypes(t *testing.T) {
	t.Parallel()
	same := [][2]string{
		{"map<text, int>", "map<text,int>"},
		{"frozen< list<int> >", "frozen<list<int>>"},
		{"tuple<int, \"My Type\">", "tuple<int,\"My Type\">"},
	}
	different := [][2]string{
		{"map<text, int>", "map<text, bigint>"},
		{"\"My Type\"", "\"MyType\""},
		{"'a b'", "'ab'"},
		{"list<int>", "list<int"},
	}
	for _, c := range same {
		if !(&metadata.Column{Type: c[0]}).Equal(&metadata.Column{Type: c[1]}) {
			t.Errorf("Column types %q and %q differ", c[0], c[1])
		}
		if !(&metadata.Type{FieldTypes: []string{c[0]}}).Equal(&metadata.Type{FieldTypes: []string{c[1]}}) {
			t.Errorf("Type field types %q and %q differ", c[0], c[1])
		}
		if !(&metadata.Function{ReturnType: c[0], ArgumentTypes: []string{c[1]}}).Equal(&metadata.Function{ReturnType: c[1], ArgumentTypes: []string{c[0]}}) {
			t.Errorf("Function types %q and %q differ", c[0], c[1])
		}
		if !(&metadata.Aggregate{StateType: c[0], ReturnType: c[1], ArgumentTypes: []string{c[0]}}).Equal(&metadata.Aggregate{StateType: c[1], ReturnType: c[0], ArgumentTypes: []string{c[1]}}) {
			t.Errorf("Aggregate types %q and %q differ", c[0], c[1])
		}
	}
	for _, c := range different {
		if (&metadata.Column{Type: c[0]}).Equal(&metadata.Column{Type: c[1]}) {
			t.Errorf("Column types %q and %q are Equal", c[0], c[1])
		}
	}
}

// TestSameSchema checks that SameSchema ignores the identity Equal compares,
// IDs and schema versions, and still compares the structure.
func TestSameSchema(t *testing.T) {
	t.Parallel()
	table, other := populatedTableMetadata(), populatedTableMetadata()
	other.ID, other.Version = cql.UUID{9}, cql.UUID{8}
	if table.Equal(other) || !table.SameSchema(other) {
		t.Errorf("tables differing in ID and version: Equal %v, SameSchema %v", table.Equal(other), table.SameSchema(other))
	}
	other.Options.Comment = "changed"
	if table.SameSchema(other) {
		t.Error("Table.SameSchema ignored a changed option")
	}
	var nilTable *metadata.Table
	if !nilTable.SameSchema(nil) || nilTable.SameSchema(table) {
		t.Error("Table.SameSchema nil handling")
	}

	view, otherView := populatedView(), populatedView()
	otherView.ID, otherView.BaseTableID, otherView.Version = cql.UUID{7}, cql.UUID{6}, cql.UUID{5}
	if view.Equal(otherView) || !view.SameSchema(otherView) {
		t.Errorf("views differing in IDs and version: Equal %v, SameSchema %v", view.Equal(otherView), view.SameSchema(otherView))
	}
	otherView.SynchronousUpdates = cql.Some(true)
	if view.SameSchema(otherView) {
		t.Error("View.SameSchema ignored SynchronousUpdates")
	}

	index, otherIndex := populatedIndex(), populatedIndex()
	otherIndex.BackingView.ID = cql.UUID{5}
	if index.Equal(otherIndex) || !index.SameSchema(otherIndex) {
		t.Errorf("indexes whose backing views differ in ID: Equal %v, SameSchema %v", index.Equal(otherIndex), index.SameSchema(otherIndex))
	}
	otherIndex.Target = "other"
	if index.SameSchema(otherIndex) {
		t.Error("Index.SameSchema ignored the target")
	}
	var nilIndex *metadata.Index
	if !nilIndex.SameSchema(nil) || nilIndex.SameSchema(index) {
		t.Error("Index.SameSchema nil handling")
	}

	ks, otherKS := populatedKeyspace(), populatedKeyspace()
	otherKS.Tables["tbl"].ID = cql.UUID{4}
	otherKS.Views["v"].ID = cql.UUID{3}
	otherKS.Indexes["ix"].BackingView.BaseTableID = cql.UUID{2}
	if ks.Equal(otherKS) || !ks.SameSchema(otherKS) {
		t.Errorf("keyspaces differing in IDs: Equal %v, SameSchema %v", ks.Equal(otherKS), ks.SameSchema(otherKS))
	}
	// A keyspace loaded without the consistency option matches one loaded
	// with it; two that both know it must agree.
	unknown := populatedKeyspace()
	unknown.Replication.Consistency = cql.Option[metadata.ConsistencyMode]{}
	if !ks.SameSchema(unknown) || !unknown.SameSchema(ks) || ks.Equal(unknown) {
		t.Errorf("keyspaces one of which lacks Consistency: SameSchema %v/%v, Equal %v", ks.SameSchema(unknown), unknown.SameSchema(ks), ks.Equal(unknown))
	}
	eventual := populatedKeyspace()
	eventual.Replication.Consistency = cql.Some(metadata.ConsistencyEventual)
	if ks.SameSchema(eventual) {
		t.Error("Keyspace.SameSchema ignored differing Consistency values")
	}
	otherKS.Replication.InitialTablets = 16
	if ks.SameSchema(otherKS) {
		t.Error("Keyspace.SameSchema ignored the replication")
	}
	var nilKS *metadata.Keyspace
	if !nilKS.SameSchema(nil) || nilKS.SameSchema(ks) {
		t.Error("Keyspace.SameSchema nil handling")
	}
}
