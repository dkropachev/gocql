// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package metadata

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
)

// TestObjectToCQL checks that each object's ToCQL is the statement
// Keyspace.ToCQL emits for it, and that a nil object or a custom index is an
// error.
func TestObjectToCQL(t *testing.T) {
	t.Parallel()
	table := &Table{
		Keyspace: "ks", Name: "users",
		OrderedColumns: []*Column{col("id", "uuid", ColumnKindPartitionKey), col("home", "frozen<addr>", ColumnKindRegular)},
		Columns: map[string]*Column{
			"id":   col("id", "uuid", ColumnKindPartitionKey),
			"home": col("home", "frozen<addr>", ColumnKindRegular),
		},
		PartitionKey: []*Column{col("id", "uuid", ColumnKindPartitionKey)},
		Options:      TableOptions{GCGrace: cql.Some(864000 * time.Second)},
	}
	typ := &Type{Keyspace: "ks", Name: "addr", FieldNames: []string{"street", "zip"}, FieldTypes: []string{"text", "int"}}
	index := &Index{Name: "users_by_home", Keyspace: "ks", Table: "users", Options: map[string]string{"target": "home"}}
	function := &Function{
		Keyspace: "ks", Name: "fsum",
		ArgumentNames: []string{"a"}, ArgumentTypes: []string{"int"},
		ReturnType: "int", Language: "lua", Body: "return a", CalledOnNullInput: true,
	}
	aggregate := &Aggregate{
		Keyspace: "ks", Name: "total",
		ArgumentTypes: []string{"int"}, ReturnType: "int", StateType: "int",
		InitCond: "0", StateFunc: cql.Some(Function{Name: "fsum"}),
	}
	view := &View{
		Keyspace: "ks", Name: "users_by_zip", BaseTable: "users",
		WhereClause:    "home IS NOT NULL",
		OrderedColumns: []*Column{{Name: "id"}, {Name: "home"}},
		PartitionKey:   []*Column{col("id", "uuid", ColumnKindPartitionKey)},
	}
	ks := &Keyspace{
		Name: "ks", DurableWrites: true,
		Replication: Replication{Class: "SimpleStrategy", Options: map[string]string{"replication_factor": "1"}},
		Types:       map[string]*Type{"addr": typ},
		Tables:      map[string]*Table{"users": table},
		Indexes:     map[string]*Index{"users_by_home": index},
		Functions:   map[string]*Function{"fsum(int)": function},
		Aggregates:  map[string]*Aggregate{"total(int)": aggregate},
		Views:       map[string]*View{"users_by_zip": view},
	}
	whole, err := ks.ToCQL()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		prefix string
		toCQL  func() (string, error)
	}{
		{"CREATE TABLE ks.users (", table.ToCQL},
		{"CREATE TYPE ks.addr (", typ.ToCQL},
		{"CREATE INDEX users_by_home ON ks.users (home);", index.ToCQL},
		{"CREATE FUNCTION ks.fsum (", function.ToCQL},
		{"CREATE AGGREGATE ks.total(", aggregate.ToCQL},
		{"CREATE MATERIALIZED VIEW ks.users_by_zip AS", view.ToCQL},
	} {
		got, err := tc.toCQL()
		if err != nil {
			t.Fatalf("%s: %v", tc.prefix, err)
		}
		if !strings.HasPrefix(got, tc.prefix) || !strings.HasSuffix(got, ";\n") {
			t.Errorf("ToCQL = %q, want one statement starting %q", got, tc.prefix)
		}
		if !strings.Contains(whole, "\n"+got) {
			t.Errorf("Keyspace.ToCQL does not hold %q\n--- keyspace ---\n%s", got, whole)
		}
	}

	for name, toCQL := range map[string]func() (string, error){
		"table":        (*Table)(nil).ToCQL,
		"view":         (*View)(nil).ToCQL,
		"index":        (*Index)(nil).ToCQL,
		"type":         (*Type)(nil).ToCQL,
		"function":     (*Function)(nil).ToCQL,
		"aggregate":    (*Aggregate)(nil).ToCQL,
		"custom index": (&Index{Keyspace: "ks", Name: "c", Kind: IndexKindCustom}).ToCQL,
	} {
		if got, err := toCQL(); err == nil {
			t.Errorf("%s: ToCQL = %q, want an error", name, got)
		}
	}

	// An aggregate built by hand without a state function would print
	// SFUNC "": ToCQL, and Keyspace.ToCQL, reject it.
	noState := *aggregate
	noState.StateFunc = cql.Option[Function]{}
	var invalid *cql.ValidationError
	if got, err := noState.ToCQL(); !errors.As(err, &invalid) {
		t.Errorf("ToCQL of an aggregate without StateFunc = %q, %v; want a cql.ValidationError", got, err)
	}
	ks.Aggregates = map[string]*Aggregate{"total(int)": &noState}
	if _, err := ks.ToCQL(); !errors.As(err, &invalid) {
		t.Errorf("Keyspace.ToCQL with an aggregate without StateFunc = %v, want a cql.ValidationError", err)
	}
}

// TestAggregateEqualIgnoresLoaderState checks that Aggregate.Equal, and so
// Keyspace.Equal, compare the public fields only, not the function names the
// loader keeps until it resolves them.
func TestAggregateEqualIgnoresLoaderState(t *testing.T) {
	t.Parallel()
	a := &Aggregate{Keyspace: "ks", Name: "agg", StateType: "int", StateFunc: cql.Some(Function{Name: "f"})}
	b := *a
	b.privateStorage = aggregateStorage{InternalStateFunc: "f"}
	if !a.Equal(&b) {
		t.Fatal("Aggregate.Equal compared the loader's private state")
	}
	ka := &Keyspace{Name: "ks", Aggregates: map[string]*Aggregate{"agg(int)": a}}
	kb := &Keyspace{Name: "ks", Aggregates: map[string]*Aggregate{"agg(int)": &b}}
	if !ka.Equal(kb) || !ka.SameSchema(kb) {
		t.Fatal("Keyspace.Equal compared an aggregate's private state")
	}
}
