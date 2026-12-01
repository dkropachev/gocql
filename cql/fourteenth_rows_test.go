// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"errors"
	"strings"
	"testing"
)

// TestDecodeRow checks that DecodeRow compiles a decoder against the values'
// columns, reporting what Prepare would, and decodes them through the row
// path, NULL default included.
func TestDecodeRow(t *testing.T) {
	type user struct {
		ID    int64
		Name  string
		Email string
		Tags  []string
	}
	nullText := CodecTestMust(ValueOf(TextType, MustCodecOf[*string](), nil))
	got, err := DecodeRow(RowOf[user](),
		ValueField{Name: "id", Value: BigIntValue(7)},
		ValueField{Name: "name", Value: TextValue("Ann")},
		ValueField{Name: "email", Value: nullText},
		ValueField{Name: "tags", Value: ListValue(TextType, TextValue("a"))})
	if err != nil || got.ID != 7 || got.Name != "Ann" || got.Email != "" || len(got.Tags) != 1 || got.Tags[0] != "a" {
		t.Fatalf("DecodeRow = %+v, %v", got, err)
	}
	// A compile error, as Prepare would report it.
	if _, err := DecodeRow(RowOf[user](), ValueField{Name: "nickname", Value: TextValue("x")}); err == nil || !strings.Contains(err.Error(), "nickname") {
		t.Fatalf("unknown column: %v", err)
	}
	// A decode error, from the row path.
	if _, err := DecodeRow(RowOf[user](NullAsError()), ValueField{Name: "email", Value: nullText}); !errors.Is(err, ErrNull) {
		t.Fatalf("NullAsError: %v", err)
	}
	var verr *ValidationError
	if _, err := DecodeRow(RowOf[user](), ValueField{Name: "email", Value: NullValue()}); !errors.As(err, &verr) {
		t.Fatalf("untyped NULL: %v", err)
	}
	if _, err := DecodeRow[user](nil); !errors.As(err, &verr) {
		t.Fatalf("nil decoder: %v", err)
	}
	// Positional and repeated columns decode as a result's do.
	type pair struct{ A, B int64 }
	pos := Row(ColumnAt(0, Int64Codec, func(p *pair) *int64 { return &p.A }), ColumnAt(1, Int64Codec, func(p *pair) *int64 { return &p.B }))
	if p, err := DecodeRow(pos, ValueField{Name: "count", Value: BigIntValue(1)}, ValueField{Name: "count", Value: BigIntValue(2)}); err != nil || p != (pair{1, 2}) {
		t.Fatalf("repeated names: %+v, %v", p, err)
	}
}

// TestCheckMapping checks that CheckMapping reports a struct mapping's
// struct-level error without columns.
func TestCheckMapping(t *testing.T) {
	type good struct {
		ID   int64
		Name string `cql:"name"`
	}
	type badTag struct {
		ID int64 `cql:"id,bogus"`
	}
	type badType struct {
		C chan int
	}
	for _, m := range []any{RowOf[good](), ParamsOf[good](), StreamRowOf[good](), Row[good](), Params[good]()} {
		if err := CheckMapping(m); err != nil {
			t.Fatalf("CheckMapping(%T) = %v", m, err)
		}
	}
	for _, m := range []any{RowOf[badTag](), ParamsOf[badTag](), StreamRowOf[badTag]()} {
		if err := CheckMapping(m); err == nil || !strings.Contains(err.Error(), "bogus") {
			t.Fatalf("CheckMapping(%T) of a bad tag = %v", m, err)
		}
	}
	for _, m := range []any{RowOf[badType](), ParamsOf[badType](), StreamRowOf[badType]()} {
		if err := CheckMapping(m); err == nil || !strings.Contains(err.Error(), "chan int") {
			t.Fatalf("CheckMapping(%T) of a bad field type = %v", m, err)
		}
	}
	if err := CheckMapping(RowOf[good](ReuseBuffers(), NilAsUnset())); err == nil {
		t.Fatal("CheckMapping accepted an option RowOf rejects")
	}
	var verr *ValidationError
	for _, m := range []any{nil, 3} {
		if err := CheckMapping(m); !errors.As(err, &verr) {
			t.Fatalf("CheckMapping(%T) = %v", m, err)
		}
	}
	// The fifteenth pass: a valid OneColumnOf is nil (TestCheckMappingWrappers).
	if err := CheckMapping(OneColumnOf[int64]()); err != nil {
		t.Fatalf("CheckMapping(OneColumnOf[int64]) = %v", err)
	}
}
