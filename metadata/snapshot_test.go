// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package metadata_test

import (
	"errors"
	"net/netip"
	"slices"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/routing/routingtest"
)

func TestEmptySnapshot(t *testing.T) {
	for name, s := range map[string]*metadata.Snapshot{"nil": nil, "zero": {}} {
		if s.Generation() != 0 || s.Hosts() != nil {
			t.Errorf("%s: reports a cluster", name)
		}
		if _, ok := s.Keyspace("ks"); ok {
			t.Errorf("%s: Keyspace found a keyspace", name)
		}
		if s.KeyspaceNames() != nil {
			t.Errorf("%s: KeyspaceNames lists keyspaces", name)
		}
		if _, ok := s.Replication("ks"); ok {
			t.Errorf("%s: Replication found a keyspace", name)
		}
		if _, ok := s.Index("ks", "ix"); ok {
			t.Errorf("%s: Index found an index", name)
		}
		if _, ok := s.HostTokens(cql.UUID{1}); ok {
			t.Errorf("%s: HostTokens found a host", name)
		}
		if _, ok := s.Table("ks", "t"); ok {
			t.Errorf("%s: Table found a table", name)
		}
		if _, ok := s.View("ks", "v"); ok {
			t.Errorf("%s: View found a view", name)
		}
		if _, ok := s.Type("ks", "u"); ok {
			t.Errorf("%s: Type found a type", name)
		}
		if _, ok := s.Function("ks", "f"); ok {
			t.Errorf("%s: Function found a function", name)
		}
		if _, ok := s.Aggregate("ks", "a"); ok {
			t.Errorf("%s: Aggregate found an aggregate", name)
		}
		if s.Coverage("ks") != metadata.CoverageNone {
			t.Errorf("%s: Coverage reports a keyspace", name)
		}
		if s.FunctionsNamed("ks", "f") != nil || s.AggregatesNamed("ks", "a") != nil {
			t.Errorf("%s: FunctionsNamed or AggregatesNamed found an overload", name)
		}
		if _, err := s.ParseType("ks", "int"); err == nil {
			t.Errorf("%s: ParseType succeeded", name)
		}
		if _, ok := s.FunctionBySignature("ks", "f()"); ok {
			t.Errorf("%s: FunctionBySignature found a function", name)
		}
		if _, ok := s.AggregateBySignature("ks", "a()"); ok {
			t.Errorf("%s: AggregateBySignature found an aggregate", name)
		}
		if _, ok := s.HostByAddr(netip.MustParseAddrPort("127.0.0.1:9042")); ok {
			t.Errorf("%s: HostByAddr found a host", name)
		}
		if _, ok := s.Host(cql.UUID{1}); ok {
			t.Errorf("%s: Host found a host", name)
		}
		if _, err := s.Replicas("ks", "t", 0); err == nil {
			t.Errorf("%s: Replicas succeeded", name)
		}
		if _, err := s.Token("ks", "t"); err == nil {
			t.Errorf("%s: Token succeeded", name)
		}
		if _, _, err := s.TokenRanges("ks", "t"); err == nil {
			t.Errorf("%s: TokenRanges succeeded", name)
		}
	}
}

// TestSnapshotLookups checks KeyspaceNames, Table, View, Type, Index,
// Replication and Host, and that what they return is a copy.
func TestSnapshotLookups(t *testing.T) {
	column := &metadata.Column{Name: "id", Kind: metadata.ColumnKindPartitionKey, Type: "int"}
	table := &metadata.Table{Name: "t", Columns: map[string]*metadata.Column{"id": column}, PartitionKey: []*metadata.Column{column}}
	hosts := []metadata.HostSnapshot{{HostID: cql.UUID{1}}, {HostID: cql.UUID{2}, Datacenter: "dc"}}
	s, err := routingtest.NewSnapshot(routingtest.Cluster{
		Hosts: hosts,
		Keyspaces: map[string]*metadata.Keyspace{
			"b": {
				Name: "b", Tables: map[string]*metadata.Table{"t": table},
				Views:   map[string]*metadata.View{"v": {Name: "v", OrderedColumns: []*metadata.Column{{Name: "id"}}}},
				Types:   map[string]*metadata.Type{"u": {Name: "u", FieldNames: []string{"f"}, FieldTypes: []string{"int"}}},
				Indexes: map[string]*metadata.Index{"ix": {Name: "ix", Table: "t", Target: "id", TargetKind: metadata.IndexTargetColumn, Options: map[string]string{"target": "id"}}}, Replication: metadata.Replication{Class: "org.apache.cassandra.locator.NetworkTopologyStrategy", Options: map[string]string{"dc": "3"}},
			},
			"a": {Name: "a"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := s.KeyspaceNames(); !slices.Equal(got, []string{"a", "b"}) {
		t.Errorf("KeyspaceNames() = %v", got)
	}
	r, ok := s.Replication("b")
	if n, known := r.Factor("dc"); !ok || !known || n != 3 || r.Class == "" {
		t.Fatalf("Replication(b) = %+v, %v; Factor(dc) = %d, %v", r, ok, n, known)
	}
	r.Options["dc"] = "1"
	if again, _ := s.Replication("b"); again.Options["dc"] != "3" {
		t.Error("Replication returned the snapshot's options, not a copy")
	}
	ix, ok := s.Index("b", "ix")
	if !ok || ix.Table != "t" || ix.Target != "id" || ix.TargetKind != metadata.IndexTargetColumn {
		t.Fatalf("Index(b, ix) = %+v, %v", ix, ok)
	}
	ix.Options["target"] = "changed"
	if again, _ := s.Index("b", "ix"); again.Options["target"] != "id" {
		t.Error("Index returned the snapshot's index, not a copy")
	}
	if _, ok := s.Index("a", "ix"); ok {
		t.Error("Index found an index of another keyspace")
	}
	got, ok := s.Table("b", "t")
	if !ok || got.Name != "t" || got.PartitionKey[0].Name != "id" {
		t.Fatalf("Table(b, t) = %+v, %v", got, ok)
	}
	if got.Columns["id"] != got.PartitionKey[0] {
		t.Error("Table copied a column once per list: the map and the partition key hold different copies")
	}
	got.PartitionKey[0].Name = "changed"
	got.Columns["id"].Name = "changed"
	if again, _ := s.Table("b", "t"); again.PartitionKey[0].Name != "id" || again.Columns["id"].Name != "id" {
		t.Error("Table returned the snapshot's table, not a copy")
	}
	for _, miss := range [][2]string{{"a", "t"}, {"b", "v"}, {"c", "t"}} {
		if _, ok := s.Table(miss[0], miss[1]); ok {
			t.Errorf("Table(%s, %s) found a table", miss[0], miss[1])
		}
	}
	view, ok := s.View("b", "v")
	if !ok || view.Name != "v" || view.OrderedColumns[0].Name != "id" {
		t.Fatalf("View(b, v) = %+v, %v", view, ok)
	}
	view.OrderedColumns[0].Name = "changed"
	if again, _ := s.View("b", "v"); again.OrderedColumns[0].Name != "id" {
		t.Error("View returned the snapshot's view, not a copy")
	}
	typ, ok := s.Type("b", "u")
	if !ok || typ.Name != "u" || !slices.Equal(typ.FieldNames, []string{"f"}) {
		t.Fatalf("Type(b, u) = %+v, %v", typ, ok)
	}
	typ.FieldNames[0] = "changed"
	if again, _ := s.Type("b", "u"); again.FieldNames[0] != "f" {
		t.Error("Type returned the snapshot's type, not a copy")
	}
	for _, miss := range [][2]string{{"b", "t"}, {"a", "v"}, {"c", "v"}} {
		if _, ok := s.View(miss[0], miss[1]); ok {
			t.Errorf("View(%s, %s) found a view", miss[0], miss[1])
		}
		if _, ok := s.Type(miss[0], miss[1]); ok {
			t.Errorf("Type(%s, %s) found a type", miss[0], miss[1])
		}
	}
	h, ok := s.Host(cql.UUID{2})
	if !ok || h != hosts[1] {
		t.Fatalf("Host(2) = %+v, %v", h, ok)
	}
	if _, ok := s.Host(cql.UUID{3}); ok {
		t.Error("Host found an unknown host")
	}
}

// TestSnapshotFunctionAggregate checks Function and Aggregate: a lookup by
// signature that copies only the object it returns.
func TestSnapshotFunctionAggregate(t *testing.T) {
	add := &metadata.Function{Keyspace: "ks", Name: "add", ArgumentNames: []string{"a", "b"}, ArgumentTypes: []string{"int", "int"}, ReturnType: "int"}
	now := &metadata.Function{Keyspace: "ks", Name: "add", ReturnType: "int"}
	total := &metadata.Aggregate{Keyspace: "ks", Name: "total", ArgumentTypes: []string{"int"}, StateType: "int", StateFunc: cql.Some(metadata.Function{Name: "add", ArgumentTypes: []string{"int", "int"}})}
	s, err := routingtest.NewSnapshot(routingtest.Cluster{
		Keyspaces: map[string]*metadata.Keyspace{"ks": {
			Name:       "ks",
			Functions:  map[string]*metadata.Function{"add(int,int)": add, "add()": now},
			Aggregates: map[string]*metadata.Aggregate{"total(int)": total},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	f, ok := s.Function("ks", "add", "int", "int")
	if !ok || f.Name != "add" || len(f.ArgumentTypes) != 2 {
		t.Fatalf("Function(ks, add, int, int) = %+v, %v", f, ok)
	}
	f.ArgumentTypes[0] = "changed"
	if again, _ := s.Function("ks", "add", "int", "int"); again.ArgumentTypes[0] != "int" {
		t.Error("Function returned the snapshot's function, not a copy")
	}
	if f, ok := s.Function("ks", "add"); !ok || len(f.ArgumentTypes) != 0 {
		t.Errorf("Function(ks, add) = %+v, %v; want the overload without arguments", f, ok)
	}
	for _, miss := range [][]string{{"ks", "add", "int"}, {"other", "add"}, {"ks", "total", "int"}} {
		if _, ok := s.Function(miss[0], miss[1], miss[2:]...); ok {
			t.Errorf("Function(%v) found a function", miss)
		}
	}
	a, ok := s.Aggregate("ks", "total", "int")
	if !ok || a.StateFunc.Value.Name != "add" {
		t.Fatalf("Aggregate(ks, total, int) = %+v, %v", a, ok)
	}
	a.StateFunc.Value.ArgumentTypes[0] = "changed"
	if again, _ := s.Aggregate("ks", "total", "int"); again.StateFunc.Value.ArgumentTypes[0] != "int" {
		t.Error("Aggregate returned the snapshot's aggregate, not a copy")
	}
	if _, ok := s.Aggregate("ks", "add", "int", "int"); ok {
		t.Error("Aggregate found a function")
	}
	overloads := s.FunctionsNamed("ks", "add")
	if len(overloads) != 2 || overloads[0].Signature() != "add()" || overloads[1].Signature() != "add(int,int)" {
		t.Fatalf("FunctionsNamed(ks, add) = %+v; want add() and add(int,int)", overloads)
	}
	overloads[1].ArgumentTypes[0] = "changed"
	if again := s.FunctionsNamed("ks", "add"); again[1].ArgumentTypes[0] != "int" {
		t.Error("FunctionsNamed returned the snapshot's function, not a copy")
	}
	aggregates := s.AggregatesNamed("ks", "total")
	if len(aggregates) != 1 || aggregates[0].Signature() != "total(int)" {
		t.Fatalf("AggregatesNamed(ks, total) = %+v", aggregates)
	}
	aggregates[0].ArgumentTypes[0] = "changed"
	if again := s.AggregatesNamed("ks", "total"); again[0].ArgumentTypes[0] != "int" {
		t.Error("AggregatesNamed returned the snapshot's aggregate, not a copy")
	}
	if s.FunctionsNamed("ks", "total") != nil || s.AggregatesNamed("ks", "add") != nil || s.FunctionsNamed("other", "add") != nil {
		t.Error("FunctionsNamed or AggregatesNamed found an overload of another name, kind or keyspace")
	}
	// The key of a collection argument has no spaces; a lookup with the
	// server's spacing finds it.
	ks := &metadata.Keyspace{Functions: map[string]*metadata.Function{"count(map<text,int>,tuple<int,text>)": add}}
	if _, ok := ks.Function("count", "map<text, int>", "tuple<int, text>"); !ok {
		t.Error("Function with the server's spacing missed the canonical key")
	}
}

// TestSnapshotBySignature checks FunctionBySignature and
// AggregateBySignature: every signature FunctionSignatures and
// AggregateSignatures list finds its function or aggregate, a copy, and a
// Signature built from a Schema event's object and spaced argument types
// finds it too.
func TestSnapshotBySignature(t *testing.T) {
	merge := &metadata.Function{Keyspace: "ks", Name: "merge", ArgumentTypes: []string{"map<text, int>", "int"}, ReturnType: "int"}
	total := &metadata.Aggregate{Keyspace: "ks", Name: "total", ArgumentTypes: []string{"map<text, int>"}, StateType: "int", StateFunc: cql.Some(*merge)}
	s, err := routingtest.NewSnapshot(routingtest.Cluster{
		Keyspaces: map[string]*metadata.Keyspace{"ks": {
			Name:       "ks",
			Functions:  map[string]*metadata.Function{merge.Signature(): merge},
			Aggregates: map[string]*metadata.Aggregate{total.Signature(): total},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, sig := range s.FunctionSignatures("ks") {
		f, ok := s.FunctionBySignature("ks", sig)
		if !ok || f.Signature() != sig {
			t.Fatalf("FunctionBySignature(ks, %q) = %+v, %v", sig, f, ok)
		}
		f.ArgumentTypes[0] = "changed"
	}
	if f, ok := s.FunctionBySignature("ks", metadata.Signature("merge", "map<text, int>", "int")); !ok || f.ArgumentTypes[0] != "map<text, int>" {
		t.Fatalf("FunctionBySignature of a built signature = %+v, %v; want an unchanged copy", f, ok)
	}
	for _, sig := range s.AggregateSignatures("ks") {
		if a, ok := s.AggregateBySignature("ks", sig); !ok || a.Signature() != sig {
			t.Fatalf("AggregateBySignature(ks, %q) = %+v, %v", sig, a, ok)
		}
	}
	for _, miss := range [][2]string{{"ks", "merge(map<text, int>,int)"}, {"ks", "merge"}, {"other", "merge(map<text,int>,int)"}, {"ks", "total(map<text,int>)"}} {
		if _, ok := s.FunctionBySignature(miss[0], miss[1]); ok {
			t.Errorf("FunctionBySignature(%q, %q) found a function", miss[0], miss[1])
		}
	}
	if _, ok := s.AggregateBySignature("ks", "merge(map<text,int>,int)"); ok {
		t.Error("AggregateBySignature found a function")
	}
}

// TestSnapshotTableObjects checks ViewNames, TableViews and TableIndexes,
// that they copy what they return, and Mode and Coverage.
func TestSnapshotTableObjects(t *testing.T) {
	backing := &metadata.View{Name: "ix_index", BaseTable: "t"}
	s, err := routingtest.NewSnapshot(routingtest.Cluster{
		Keyspaces: map[string]*metadata.Keyspace{
			"ks": {
				Name:   "ks",
				Tables: map[string]*metadata.Table{"t": {Name: "t"}, "u": {Name: "u"}},
				Views: map[string]*metadata.View{
					"v2": {Name: "v2", BaseTable: "t"},
					"v1": {Name: "v1", BaseTable: "t", Options: metadata.TableOptions{Comment: "c"}},
					"w":  {Name: "w", BaseTable: "u"},
				},
				Indexes: map[string]*metadata.Index{
					"ix": {Name: "ix", Table: "t", Options: map[string]string{"target": "a"}, BackingView: backing},
					"iy": {Name: "iy", Table: "u"},
				},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := s.ViewNames("ks"); !slices.Equal(got, []string{"v1", "v2", "w"}) {
		t.Errorf("ViewNames(ks) = %v", got)
	}
	if got := s.ViewNames("none"); got != nil {
		t.Errorf("ViewNames(none) = %v", got)
	}
	views := s.TableViews("ks", "t")
	if len(views) != 2 || views[0].Name != "v1" || views[1].Name != "v2" {
		t.Fatalf("TableViews(ks, t) = %v", views)
	}
	views[0].Options.Comment = "changed"
	if again := s.TableViews("ks", "t"); again[0].Options.Comment != "c" {
		t.Error("TableViews returned the snapshot's view, not a copy")
	}
	indexes := s.TableIndexes("ks", "t")
	if len(indexes) != 1 || indexes[0].Name != "ix" || indexes[0].BackingView == nil || indexes[0].BackingView.Name != "ix_index" {
		t.Fatalf("TableIndexes(ks, t) = %v", indexes)
	}
	indexes[0].Options["target"] = "changed"
	if again := s.TableIndexes("ks", "t"); again[0].Options["target"] != "a" {
		t.Error("TableIndexes returned the snapshot's index, not a copy")
	}
	if s.TableViews("ks", "none") != nil || s.TableIndexes("none", "t") != nil {
		t.Error("lookups of an absent table found objects")
	}
	if s.Mode() != metadata.ModeFull || s.Coverage("ks") != metadata.CoverageFull || s.Coverage("none") != metadata.CoverageFull {
		t.Errorf("Mode %v, Coverage(ks) %v, Coverage(none) %v", s.Mode(), s.Coverage("ks"), s.Coverage("none"))
	}
	var empty *metadata.Snapshot
	if empty.Mode() != metadata.ModeNone || empty.Coverage("ks") != metadata.CoverageNone || empty.ViewNames("ks") != nil || empty.TableViews("ks", "t") != nil || empty.TableIndexes("ks", "t") != nil {
		t.Error("an empty snapshot reports schema")
	}
}

// TestSnapshotNameListings checks TypeNames, FunctionSignatures,
// AggregateSignatures and IndexNames: sorted, nil for an absent keyspace or
// an empty snapshot.
func TestSnapshotNameListings(t *testing.T) {
	s, err := routingtest.NewSnapshot(routingtest.Cluster{
		Keyspaces: map[string]*metadata.Keyspace{
			"ks": {
				Name:  "ks",
				Types: map[string]*metadata.Type{"b": {Name: "b"}, "a": {Name: "a"}},
				Functions: map[string]*metadata.Function{
					"f(text)":    {Name: "f", ArgumentTypes: []string{"text"}},
					"f(int,int)": {Name: "f", ArgumentTypes: []string{"int", "int"}},
				},
				Aggregates: map[string]*metadata.Aggregate{"sum2(int)": {Name: "sum2", ArgumentTypes: []string{"int"}}},
				Indexes:    map[string]*metadata.Index{"iy": {Name: "iy", Table: "u"}, "ix": {Name: "ix", Table: "t"}},
			},
			"empty": {Name: "empty"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct {
		list func(string) []string
		want []string
	}{
		"TypeNames":           {s.TypeNames, []string{"a", "b"}},
		"FunctionSignatures":  {s.FunctionSignatures, []string{"f(int,int)", "f(text)"}},
		"AggregateSignatures": {s.AggregateSignatures, []string{"sum2(int)"}},
		"IndexNames":          {s.IndexNames, []string{"ix", "iy"}},
	} {
		if got := c.list("ks"); !slices.Equal(got, c.want) {
			t.Errorf("%s(ks) = %v, want %v", name, got, c.want)
		}
		if got := c.list("empty"); got != nil {
			t.Errorf("%s(empty) = %v, want nil", name, got)
		}
		if got := c.list("none"); got != nil {
			t.Errorf("%s(none) = %v, want nil", name, got)
		}
	}
	var empty *metadata.Snapshot
	if empty.TypeNames("ks") != nil || empty.FunctionSignatures("ks") != nil || empty.AggregateSignatures("ks") != nil || empty.IndexNames("ks") != nil {
		t.Error("an empty snapshot lists schema")
	}
}

// TestColumnType checks that Snapshot.ColumnType and Keyspace.ParseType
// build a column's DataType from its schema type, resolving user-defined
// types, and reject what they cannot resolve.
func TestColumnType(t *testing.T) {
	ks := &metadata.Keyspace{
		Name:  "ks",
		Types: map[string]*metadata.Type{"addr": {Keyspace: "ks", Name: "addr", FieldNames: []string{"street", "zip"}, FieldTypes: []string{"text", "int"}}},
		Tables: map[string]*metadata.Table{"t": {Keyspace: "ks", Name: "t", Columns: map[string]*metadata.Column{
			"m":    {Keyspace: "ks", Table: "t", Name: "m", Type: "frozen<map<text, int>>"},
			"a":    {Keyspace: "ks", Table: "t", Name: "a", Type: "list<frozen<addr>>"},
			"v":    {Keyspace: "ks", Table: "t", Name: "v", Type: "vector<float, 3>"},
			"bad":  {Keyspace: "ks", Table: "t", Name: "bad", Type: "frozen<missing>"},
			"java": {Keyspace: "ks", Table: "t", Name: "java", Type: "'org.example.Custom'"},
		}}},
		Views: map[string]*metadata.View{"mv": {Keyspace: "ks", Name: "mv", Columns: map[string]*metadata.Column{
			"k": {Keyspace: "ks", Table: "mv", Name: "k", Type: "bigint"},
		}}},
	}
	m, err := routingtest.NewSnapshot(routingtest.Cluster{Keyspaces: map[string]*metadata.Keyspace{"ks": ks}})
	if err != nil {
		t.Fatal(err)
	}
	scalar := func(k cql.Kind) cql.DataType {
		typ := cql.ScalarType(k)
		if err := typ.Err(); err != nil {
			t.Fatal(err)
		}
		return typ
	}
	addr := cql.UDTType("ks", "addr", cql.ColumnSpec{Name: "street", Type: scalar(cql.KindText)}, cql.ColumnSpec{Name: "zip", Type: scalar(cql.KindInt)})
	if err := addr.Err(); err != nil {
		t.Fatal(err)
	}
	for column, want := range map[string]cql.DataType{
		"m": cql.MapType(scalar(cql.KindText), scalar(cql.KindInt)),
		"a": cql.ListType(addr),
		"v": cql.VectorType(scalar(cql.KindFloat), 3),
	} {
		got, err := m.ColumnType("ks", "t", column)
		if err != nil || !got.Equal(want) {
			t.Errorf("ColumnType(%s) = %v, %v; want %v", column, got, err, want)
		}
		parsed, err := ks.ParseType(ks.Tables["t"].Columns[column].Type)
		if err != nil || !parsed.Equal(want) {
			t.Errorf("ParseType(%s) = %v, %v; want %v", column, parsed, err, want)
		}
	}
	if got, err := m.ColumnType("ks", "mv", "k"); err != nil || got.Kind() != cql.KindBigInt {
		t.Errorf("view column = %v, %v", got, err)
	}
	for name, lookup := range map[string]struct {
		table, column string
		is            error
	}{
		"missing table":  {table: "missing", column: "m", is: cqlerr.ErrNoTable},
		"missing column": {table: "t", column: "missing"},
		"missing UDT":    {table: "t", column: "bad"},
		"custom type":    {table: "t", column: "java"},
	} {
		_, err := m.ColumnType("ks", lookup.table, lookup.column)
		if _, ok := errors.AsType[*cql.ValidationError](err); !ok || (lookup.is != nil && !errors.Is(err, lookup.is)) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := m.ColumnType("other", "t", "m"); !errors.Is(err, cqlerr.ErrNoKeyspace) {
		t.Errorf("missing keyspace: %v", err)
	}
	// ParseType resolves a type that is not a column's, such as a UDT
	// field's or a function argument's, without copying the keyspace.
	if got, err := m.ParseType("ks", "frozen<addr>"); err != nil || !got.Equal(addr) {
		t.Errorf("Snapshot.ParseType(frozen<addr>) = %v, %v; want %v", got, err, addr)
	}
	if _, err := m.ParseType("other", "int"); !errors.Is(err, cqlerr.ErrNoKeyspace) {
		t.Errorf("Snapshot.ParseType of a missing keyspace: %v", err)
	}
	if _, err := m.ParseType("ks", "frozen<missing>"); err == nil {
		t.Error("Snapshot.ParseType of a missing UDT succeeded")
	}
	var empty *metadata.Snapshot
	if _, err := empty.ColumnType("ks", "t", "m"); err == nil {
		t.Error("ColumnType of an empty snapshot succeeded")
	}
	var nilKeyspace *metadata.Keyspace
	if _, err := nilKeyspace.ParseType("int"); err == nil {
		t.Error("ParseType of a nil keyspace succeeded")
	}
	if _, err := ks.ParseType("map<int"); err == nil {
		t.Error("ParseType of malformed text succeeded")
	}
}

// TestHostByAddrPort checks that HostByAddr matches the port of Address and
// RPCAddress when addr has one, the IP alone when its port is zero, and
// unmaps IPv4-mapped addresses on both sides.
func TestHostByAddrPort(t *testing.T) {
	a, b, c := cql.UUID{15: 1}, cql.UUID{15: 2}, cql.UUID{15: 3}
	m, err := routingtest.NewSnapshot(routingtest.Cluster{Hosts: []metadata.HostSnapshot{
		{HostID: a, AddrPort: netip.MustParseAddrPort("10.0.0.1:9042"), RPCAddress: netip.MustParseAddrPort("10.0.1.1:9042"), BroadcastAddress: netip.MustParseAddr("10.0.2.1")},
		{HostID: b, AddrPort: netip.MustParseAddrPort("10.0.0.1:19042"), RPCAddress: netip.MustParseAddrPort("10.0.1.2:9142")},
		{HostID: c, AddrPort: netip.MustParseAddrPort("[::ffff:10.0.0.3]:9042")},
	}})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		addr string
		want cql.UUID
	}{
		{"10.0.0.1:9042", a},
		{"10.0.0.1:19042", b},
		{"10.0.0.1:0", a},
		{"10.0.1.1:9042", a},
		{"10.0.1.2:9142", b},
		{"10.0.1.2:0", b},
		{"10.0.2.1:0", a},
		{"10.0.0.3:9042", c},
		{"[::ffff:10.0.0.3]:0", c},
		{"[::ffff:10.0.1.1]:9042", a},
		// A port no address of the IP has, and a broadcast address, which
		// has no port, asked for with one.
		{"10.0.0.1:9999", cql.UUID{}},
		{"10.0.1.2:9042", cql.UUID{}},
		{"10.0.2.1:9042", cql.UUID{}},
	} {
		h, ok := m.HostByAddr(netip.MustParseAddrPort(tc.addr))
		if ok != (tc.want != cql.UUID{}) || h.HostID != tc.want {
			t.Errorf("HostByAddr(%s) = %v %v, want %v", tc.addr, h.HostID, ok, tc.want)
		}
	}
	if _, ok := m.HostByAddr(netip.AddrPort{}); ok {
		t.Error("HostByAddr of the zero address found a host")
	}
}
