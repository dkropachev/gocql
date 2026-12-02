// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package metadata_test

import (
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/metadata"
)

// TestSignatureFunc checks that Signature builds the key Function.Signature
// gives: the spaces outside quoted names removed, and "name()" without
// arguments.
func TestSignatureFunc(t *testing.T) {
	t.Parallel()
	if got, want := metadata.Signature("merge", "map<text, int>", `frozen<"My Type">`), `merge(map<text,int>,frozen<"My Type">)`; got != want {
		t.Errorf("Signature = %q, want %q", got, want)
	}
	if got := metadata.Signature("now"); got != "now()" {
		t.Errorf("Signature without arguments = %q, want now()", got)
	}
	f := &metadata.Function{Name: "f", ArgumentTypes: []string{"tuple<int, text>"}}
	if metadata.Signature(f.Name, f.ArgumentTypes...) != f.Signature() {
		t.Error("Signature and Function.Signature disagree")
	}
}

// TestSignature checks that Function.Signature and Aggregate.Signature
// return the key the driver gives them: name and argument types without the
// spaces outside quoted names.
func TestSignature(t *testing.T) {
	t.Parallel()
	f := &metadata.Function{Name: "merge", ArgumentTypes: []string{"map<text, int>", `frozen<"My Type">`, `tuple<int, "a b">`}}
	if got, want := f.Signature(), `merge(map<text,int>,frozen<"My Type">,tuple<int,"a b">)`; got != want {
		t.Errorf("Function.Signature = %q, want %q", got, want)
	}
	if got := (&metadata.Function{Name: "now"}).Signature(); got != "now()" {
		t.Errorf("Function.Signature without arguments = %q, want now()", got)
	}
	a := &metadata.Aggregate{Name: "total", ArgumentTypes: []string{"int", "list<int>"}}
	if got, want := a.Signature(), "total(int,list<int>)"; got != want {
		t.Errorf("Aggregate.Signature = %q, want %q", got, want)
	}
	var nilFunction *metadata.Function
	var nilAggregate *metadata.Aggregate
	if nilFunction.Signature() != "" || nilAggregate.Signature() != "" {
		t.Error("nil Signature is not empty")
	}
}

// handKeyed returns a keyspace whose function and aggregate maps are keyed
// by name alone, as a caller building one by hand may key them.
func handKeyed() *metadata.Keyspace {
	add := &metadata.Function{Keyspace: "ks", Name: "add", ReturnType: "int", ArgumentTypes: []string{"int", "map<text, int>"}, ArgumentNames: []string{"a", "b"}, Language: "lua", Body: "return a"}
	return &metadata.Keyspace{
		Name: "ks",
		Functions: map[string]*metadata.Function{
			"add":  add,
			"none": nil,
		},
		Aggregates: map[string]*metadata.Aggregate{
			"sum": {Keyspace: "ks", Name: "sum", StateType: "int", ReturnType: "int", ArgumentTypes: []string{"int"}, StateFunc: cql.Some(*add)},
		},
	}
}

// signatureKeyed returns handKeyed with its maps keyed by Signature, as the
// driver keys them.
func signatureKeyed() *metadata.Keyspace {
	ks := handKeyed()
	functions := map[string]*metadata.Function{"none": nil}
	for k, f := range ks.Functions {
		if f != nil {
			functions[f.Signature()] = f
		} else {
			functions[k] = nil
		}
	}
	aggregates := map[string]*metadata.Aggregate{}
	for _, a := range ks.Aggregates {
		aggregates[a.Signature()] = a
	}
	ks.Functions, ks.Aggregates = functions, aggregates
	return ks
}

// TestLookupBySignatureFallback checks that Keyspace.Function and Aggregate
// find an entry of a map keyed some other way by its Signature.
func TestLookupBySignatureFallback(t *testing.T) {
	t.Parallel()
	ks := handKeyed()
	if f, ok := ks.Function("add", "int", "map<text,int>"); !ok || f.Name != "add" {
		t.Errorf("Function on a hand-keyed map = %v, %v", f, ok)
	}
	if _, ok := ks.Function("add", "int"); ok {
		t.Error("Function found an overload that does not exist")
	}
	if a, ok := ks.Aggregate("sum", "int"); !ok || a.Name != "sum" {
		t.Errorf("Aggregate on a hand-keyed map = %v, %v", a, ok)
	}
	if _, ok := ks.Aggregate("sum", "bigint"); ok {
		t.Error("Aggregate found an overload that does not exist")
	}
	if f, ok := signatureKeyed().Function("add", "int", "map<text, int>"); !ok || f.Name != "add" {
		t.Errorf("Function on a signature-keyed map = %v, %v", f, ok)
	}
}

// TestKeyspaceEqualBySignature checks that Keyspace.Equal and SameSchema
// match functions and aggregates by Signature, not by map key.
func TestKeyspaceEqualBySignature(t *testing.T) {
	t.Parallel()
	hand, driver := handKeyed(), signatureKeyed()
	if !hand.Equal(driver) || !driver.Equal(hand) {
		t.Error("Equal tells apart keyspaces whose functions differ only in map keys")
	}
	if !hand.SameSchema(driver) {
		t.Error("SameSchema tells apart keyspaces whose functions differ only in map keys")
	}
	if !hand.Equal(handKeyed()) {
		t.Error("Equal of two hand-keyed keyspaces")
	}

	changed := signatureKeyed()
	changed.Functions["add(int,map<text,int>)"].Body = "return b"
	if hand.Equal(changed) {
		t.Error("Equal ignored a changed function body")
	}

	// Two entries with one signature cannot match a map with one.
	dup := handKeyed()
	dup.Functions["add(int,map<text,int>)"] = dup.Functions["add"]
	dup.Functions["other"] = &metadata.Function{Name: "x"}
	both := signatureKeyed()
	both.Functions["x()"] = &metadata.Function{Name: "x"}
	both.Functions["extra"] = &metadata.Function{Name: "y"}
	if dup.Equal(both) {
		t.Error("Equal matched a map holding one signature twice")
	}
	if !dup.Equal(dup) {
		t.Error("Equal of a keyspace with itself")
	}

	// A nil entry is matched by its key.
	nilKey := signatureKeyed()
	delete(nilKey.Functions, "none")
	nilKey.Functions["gone"] = nil
	if driver.Equal(nilKey) {
		t.Error("Equal matched nil entries under different keys")
	}
}
