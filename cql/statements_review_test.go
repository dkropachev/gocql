// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"encoding/json"
	"reflect"
	"testing"
)

// TestPayloadEntryValue checks that a PayloadEntry's Value is plain bytes,
// nil for null, and that Result.CustomPayload returns copies of them.
func TestPayloadEntryValue(t *testing.T) {
	var r Result
	r.addCustomPayload(PayloadEntry{Key: "null"}, PayloadEntry{Key: "empty", Value: []byte{}}, PayloadEntry{Key: "v", Value: []byte("ab")})
	got := r.CustomPayload()
	if got[0].Value != nil || got[1].Value == nil || len(got[1].Value) != 0 || string(got[2].Value) != "ab" {
		t.Fatalf("payload %v", got)
	}
	got[2].Value[0] = 'X'
	if string(r.CustomPayload()[2].Value) != "ab" {
		t.Fatal("CustomPayload shares its values with the Result")
	}
}

// TestPageStateIsZero checks that IsZero is true for the start state only,
// and that json's omitzero honours it.
func TestPageStateIsZero(t *testing.T) {
	if !(PageState{}).IsZero() || !new(PageState).IsZero() {
		t.Error("the start state is not zero")
	}
	if pageStateFromToken(nil).IsZero() || pageStateFromToken([]byte{1}).IsZero() || completePageState().IsZero() {
		t.Error("a continuation or complete state is zero")
	}
	type page struct {
		Next PageState `json:"next,omitzero"`
	}
	b, err := json.Marshal(page{Next: PageState{}})
	if err != nil || string(b) != "{}" {
		t.Errorf("start cursor: %s, %v", b, err)
	}
	b, err = json.Marshal(page{Next: completePageState()})
	if err != nil || string(b) == "{}" {
		t.Errorf("complete cursor: %s, %v", b, err)
	}
}

// TestEmptyParamsDistinct checks that EmptyParams is a type of its own, its
// own encoder, and that EmptyRow carries no parameter-encoder method.
func TestEmptyParamsDistinct(t *testing.T) {
	if reflect.TypeFor[EmptyParams]() == reflect.TypeFor[EmptyRow]() {
		t.Fatal("EmptyParams is EmptyRow")
	}
	var _ ParamEncoder[EmptyParams] = NoParams
	if _, ok := reflect.TypeFor[EmptyRow]().MethodByName("Compile"); ok {
		t.Error("EmptyRow has a Compile method")
	}
	if _, err := NoParams.Compile(NewColumns()); err != nil {
		t.Error(err)
	}
	if _, err := NoParams.Compile(NewColumns(ColumnSpec{Name: "a", Type: IntType})); err == nil {
		t.Error("NoParams accepted a bind marker")
	}
}

// TestCASAppliedIsDriverOwned checks that reassigning CASApplied leaves the
// driver's copy, which the engine reads through internal/link, unchanged.
func TestCASAppliedIsDriverOwned(t *testing.T) {
	saved := CASApplied
	t.Cleanup(func() { CASApplied = saved })
	CASApplied = nil
	if casApplied == nil {
		t.Fatal("the driver's CASApplied followed the variable")
	}
	if _, ok := casApplied.(interface{ conditionalRows() }); !ok {
		t.Fatal("the driver's CASApplied is not a CASDecoder decoder")
	}
	if _, ok := any(DynamicParams).(interface{ dynamicParams() }); !ok {
		t.Fatal("DynamicParams lacks its marker")
	}
	if _, ok := any(NamedDynamicParams).(interface{ dynamicParams() }); ok {
		t.Fatal("NamedDynamicParams has DynamicParams' marker")
	}
}
