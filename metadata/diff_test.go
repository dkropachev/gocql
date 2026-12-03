// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package metadata_test

import (
	"reflect"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/metadata"
)

// diffKeyspace builds a keyspace named name whose objects name it in their
// Keyspace fields, as a loaded keyspace's do.
func diffKeyspace(name string) *metadata.Keyspace {
	id := &metadata.Column{Keyspace: name, Table: "events", Name: "id", Type: "int", Kind: metadata.ColumnKindPartitionKey}
	body := &metadata.Column{Keyspace: name, Table: "events", Name: "body", Type: "text", Kind: metadata.ColumnKindRegular}
	add := &metadata.Function{Keyspace: name, Name: "add", ArgumentTypes: []string{"int", "int"}, ReturnType: "int", Language: "lua", Body: "return a+b"}
	return &metadata.Keyspace{
		Name:          name,
		DurableWrites: true,
		Replication:   metadata.Replication{Class: "NetworkTopologyStrategy", Options: map[string]string{"dc1": "3"}},
		Tables: map[string]*metadata.Table{"events": {
			Keyspace: name, Name: "events", ID: cql.UUID{1},
			Columns:      map[string]*metadata.Column{"id": id, "body": body},
			PartitionKey: []*metadata.Column{id}, OrderedColumns: []*metadata.Column{id, body},
			Options:    metadata.TableOptions{Comment: "c"},
			Extensions: map[string][]byte{"x": {1}},
		}},
		Types:      map[string]*metadata.Type{"addr": {Keyspace: name, Name: "addr", FieldNames: []string{"zip"}, FieldTypes: []string{"int"}}},
		Functions:  map[string]*metadata.Function{"add(int,int)": add},
		Aggregates: map[string]*metadata.Aggregate{"total(int)": {Keyspace: name, Name: "total", ArgumentTypes: []string{"int"}, StateType: "int", StateFunc: cql.Some(*add)}},
		Indexes:    map[string]*metadata.Index{"by_body": {Keyspace: name, Name: "by_body", Table: "events", Target: "body", Kind: metadata.IndexKindComposites}},
		Views:      map[string]*metadata.View{"mv": {Keyspace: name, Name: "mv", BaseTable: "events", Columns: map[string]*metadata.Column{"id": {Keyspace: name, Table: "mv", Name: "id", Type: "int"}}}},
	}
}

// TestSameSchemaIgnoresContainingKeyspace checks that SameSchema matches the
// same objects in keyspaces of other names, which Equal tells apart, and
// that Keyspace.SameSchema still compares the keyspace's own name.
func TestSameSchemaIgnoresContainingKeyspace(t *testing.T) {
	t.Parallel()
	app, staging := diffKeyspace("app"), diffKeyspace("staging")
	if !app.Tables["events"].SameSchema(staging.Tables["events"]) || app.Tables["events"].Equal(staging.Tables["events"]) {
		t.Error("Table: SameSchema must ignore the keyspace name, Equal compare it")
	}
	if !app.Views["mv"].SameSchema(staging.Views["mv"]) || app.Views["mv"].Equal(staging.Views["mv"]) {
		t.Error("View: SameSchema must ignore the keyspace name, Equal compare it")
	}
	if !app.Indexes["by_body"].SameSchema(staging.Indexes["by_body"]) || app.Indexes["by_body"].Equal(staging.Indexes["by_body"]) {
		t.Error("Index: SameSchema must ignore the keyspace name, Equal compare it")
	}
	if app.SameSchema(staging) {
		t.Error("Keyspace.SameSchema matched keyspaces of other names")
	}
	staging.Name = "app"
	if !app.SameSchema(staging) || app.Equal(staging) {
		t.Error("Keyspace: SameSchema must ignore the objects' Keyspace fields, Equal compare them")
	}
}

// TestReplicationEqual checks Replication.Equal, which compares every field
// and treats nil options as empty.
func TestReplicationEqual(t *testing.T) {
	t.Parallel()
	r := metadata.Replication{Class: "SimpleStrategy", Options: map[string]string{"replication_factor": "3"}, InitialTablets: 4, TabletBased: true, Consistency: cql.Some(metadata.ConsistencyGlobal)}
	if !r.Equal(r) || !(metadata.Replication{}).Equal(metadata.Replication{Options: map[string]string{}}) {
		t.Fatal("Equal rejected equal replications")
	}
	for name, mutate := range map[string]func(*metadata.Replication){
		"Class":          func(r *metadata.Replication) { r.Class = "x" },
		"Options":        func(r *metadata.Replication) { r.Options = map[string]string{"replication_factor": "1"} },
		"InitialTablets": func(r *metadata.Replication) { r.InitialTablets = 8 },
		"TabletBased":    func(r *metadata.Replication) { r.TabletBased = false },
		"Consistency":    func(r *metadata.Replication) { r.Consistency = cql.Option[metadata.ConsistencyMode]{} },
	} {
		other := r
		mutate(&other)
		if r.Equal(other) {
			t.Errorf("Equal ignored %s", name)
		}
	}
}

// TestDiff checks that Diff reports created, dropped and changed objects in
// order, with the fields that differ, and that its options leave out the
// keyspace name, options and extensions.
func TestDiff(t *testing.T) {
	t.Parallel()
	a := diffKeyspace("app")
	if got := metadata.Diff(a, diffKeyspace("app"), metadata.DiffOptions{}); got != nil {
		t.Fatalf("Diff of equal keyspaces = %+v", got)
	}
	if got := metadata.Diff(nil, nil, metadata.DiffOptions{}); got != nil {
		t.Fatalf("Diff(nil, nil) = %+v", got)
	}
	if got := metadata.Diff(nil, a, metadata.DiffOptions{}); !reflect.DeepEqual(got, []metadata.SchemaDiff{{ObjectKind: metadata.ObjectKeyspace, Object: "app", Op: metadata.DiffCreated}}) {
		t.Fatalf("Diff(nil, a) = %+v", got)
	}
	if got := metadata.Diff(a, nil, metadata.DiffOptions{}); !reflect.DeepEqual(got, []metadata.SchemaDiff{{ObjectKind: metadata.ObjectKeyspace, Object: "app", Op: metadata.DiffDropped}}) {
		t.Fatalf("Diff(a, nil) = %+v", got)
	}

	staging := diffKeyspace("staging")
	if got := metadata.Diff(a, staging, metadata.DiffOptions{IgnoreKeyspaceName: true}); got != nil {
		t.Fatalf("Diff ignoring the keyspace name = %+v", got)
	}
	if got := metadata.Diff(a, staging, metadata.DiffOptions{}); !reflect.DeepEqual(got, []metadata.SchemaDiff{{ObjectKind: metadata.ObjectKeyspace, Object: "staging", Op: metadata.DiffChanged, Fields: []string{"Name"}}}) {
		t.Fatalf("Diff of keyspaces of other names = %+v", got)
	}

	b := diffKeyspace("app")
	b.Replication.Options = map[string]string{"dc1": "1"}
	b.DurableWrites = false
	events := b.Tables["events"]
	events.ID = cql.UUID{9} // identity is not compared
	events.Columns["body"] = &metadata.Column{Keyspace: "app", Table: "events", Name: "body", Type: "blob", Kind: metadata.ColumnKindRegular}
	events.Columns["extra"] = &metadata.Column{Keyspace: "app", Table: "events", Name: "extra", Type: "int", Kind: metadata.ColumnKindRegular}
	events.OrderedColumns = []*metadata.Column{events.PartitionKey[0], events.Columns["body"], events.Columns["extra"]}
	events.Options.Comment = "d"
	events.Extensions = nil
	b.Types["addr"].FieldTypes = []string{"text"}
	delete(b.Views, "mv")
	b.Tables["new"] = &metadata.Table{Name: "new"}
	b.Indexes["by_body"].Target = "id"
	b.Functions = map[string]*metadata.Function{"add": {Keyspace: "app", Name: "add", ArgumentTypes: []string{"int", "int"}, ReturnType: "bigint", Language: "lua", Body: "return a+b"}}
	b.Aggregates["total(int)"].InitCond = "0"
	want := []metadata.SchemaDiff{
		{ObjectKind: metadata.ObjectKeyspace, Object: "app", Op: metadata.DiffChanged, Fields: []string{"Replication", "DurableWrites"}},
		{ObjectKind: metadata.ObjectType, Object: "addr", Op: metadata.DiffChanged, Fields: []string{"FieldTypes"}},
		{ObjectKind: metadata.ObjectTable, Object: "events", Op: metadata.DiffChanged, Fields: []string{"Columns[body]", "Columns[extra]", "OrderedColumns", "Options", "Extensions"}},
		{ObjectKind: metadata.ObjectTable, Object: "new", Op: metadata.DiffCreated},
		{ObjectKind: metadata.ObjectView, Object: "mv", Op: metadata.DiffDropped},
		{ObjectKind: metadata.ObjectIndex, Object: "by_body", Op: metadata.DiffChanged, Fields: []string{"Target"}},
		{ObjectKind: metadata.ObjectFunction, Object: "add(int,int)", Op: metadata.DiffChanged, Fields: []string{"ReturnType"}},
		{ObjectKind: metadata.ObjectAggregate, Object: "total(int)", Op: metadata.DiffChanged, Fields: []string{"InitCond"}},
	}
	if got := metadata.Diff(a, b, metadata.DiffOptions{}); !reflect.DeepEqual(got, want) {
		t.Fatalf("Diff =\n%+v\nwant\n%+v", got, want)
	}
	want[2].Fields = []string{"Columns[body]", "Columns[extra]", "OrderedColumns"}
	if got := metadata.Diff(a, b, metadata.DiffOptions{IgnoreOptions: true, IgnoreExtensions: true}); !reflect.DeepEqual(got, want) {
		t.Fatalf("Diff ignoring options and extensions =\n%+v\nwant\n%+v", got, want)
	}
}

// TestTableOptionsEqualValue checks that TableOptions.Equal takes values.
func TestTableOptionsEqualValue(t *testing.T) {
	t.Parallel()
	a := metadata.TableOptions{Comment: "c", Caching: map[string]string{}}
	if !a.Equal(metadata.TableOptions{Comment: "c"}) || a.Equal(metadata.TableOptions{}) {
		t.Error("TableOptions.Equal compared wrongly")
	}
}

// TestTableFlagsNormalized checks that a table built by hand with the zero
// Flags equals one the loader marked TableCompound, while real compact
// storage still differs.
func TestTableFlagsNormalized(t *testing.T) {
	zero := diffKeyspace("ks")
	compound := diffKeyspace("ks")
	compound.Tables["events"].Flags = metadata.TableCompound
	if !zero.Tables["events"].Equal(compound.Tables["events"]) || !compound.Tables["events"].Equal(zero.Tables["events"]) {
		t.Error("zero-Flags table is not Equal to a compound one")
	}
	if !zero.Tables["events"].SameSchema(compound.Tables["events"]) {
		t.Error("zero-Flags table does not have the SameSchema of a compound one")
	}
	if d := metadata.Diff(zero, compound, metadata.DiffOptions{}); len(d) != 0 {
		t.Errorf("Diff of zero and compound flags = %v, want none", d)
	}

	for _, flags := range []metadata.TableFlags{metadata.TableDense, metadata.TableDense | metadata.TableCompound, metadata.TableCounter} {
		other := diffKeyspace("ks")
		other.Tables["events"].Flags = flags
		if zero.Tables["events"].Equal(other.Tables["events"]) {
			t.Errorf("zero Flags Equal to %v", flags)
		}
		if d := metadata.Diff(zero, other, metadata.DiffOptions{}); len(d) == 0 {
			t.Errorf("Diff of zero and %v reports nothing", flags)
		}
	}
	dense := diffKeyspace("ks")
	dense.Tables["events"].Flags = metadata.TableDense
	denseCompound := diffKeyspace("ks")
	denseCompound.Tables["events"].Flags = metadata.TableDense | metadata.TableCompound
	if dense.Tables["events"].Equal(denseCompound.Tables["events"]) {
		t.Error("dense and dense|compound compare Equal")
	}
}

// TestTableFlagsNormalizedAllCombinations checks Equal, SameSchema and Diff
// over every pair of flag values against an independent oracle: two flag
// sets compare equal when they are identical, or when neither describes
// compact storage and they differ at most in TableCompound.
func TestTableFlagsNormalizedAllCombinations(t *testing.T) {
	const all = 1 << 8
	noCompact := func(f metadata.TableFlags) bool {
		return f == 0 || (f.Has(metadata.TableCompound) && !f.Has(metadata.TableDense))
	}
	for a := 0; a < all; a++ {
		for b := 0; b < all; b++ {
			fa, fb := metadata.TableFlags(a), metadata.TableFlags(b)
			want := fa == fb || (noCompact(fa) && noCompact(fb) && fa|metadata.TableCompound == fb|metadata.TableCompound)
			x, y := diffKeyspace("ks"), diffKeyspace("ks")
			x.Tables["events"].Flags, y.Tables["events"].Flags = fa, fb
			if got := x.Tables["events"].Equal(y.Tables["events"]); got != want {
				t.Fatalf("Equal(%v, %v) = %v, want %v", fa, fb, got, want)
			}
			if got := x.Tables["events"].SameSchema(y.Tables["events"]); got != want {
				t.Fatalf("SameSchema(%v, %v) = %v, want %v", fa, fb, got, want)
			}
			if got := len(metadata.Diff(x, y, metadata.DiffOptions{})) == 0; got != want {
				t.Fatalf("Diff(%v, %v) empty = %v, want %v", fa, fb, got, want)
			}
		}
	}
}
