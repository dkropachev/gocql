// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"errors"
	"fmt"
	"strings"
	"testing"
)

// seventeenthGeo is a UDT nested in seventeenthAddress, as the reader knows
// it.
type seventeenthGeo struct {
	Lat int32 `cql:"lat"`
}

// seventeenthAddress is a UDT as the reader knows it, before ALTER TYPE
// ADD added the fields seventeenthAddressV2 writes.
type seventeenthAddress struct {
	Street string         `cql:"street"`
	Geo    seventeenthGeo `cql:"geo"`
}

type seventeenthGeoV2 struct {
	Lat int32 `cql:"lat"`
	Lon int32 `cql:"lon"`
}

type seventeenthAddressV2 struct {
	Street string           `cql:"street"`
	Geo    seventeenthGeoV2 `cql:"geo"`
	Zip    int32            `cql:"zip"`
}

type seventeenthUserV2 struct {
	ID   int64                           `cql:"id"`
	Home seventeenthAddressV2            `cql:"home"`
	All  []seventeenthAddressV2          `cql:"all"`
	ByID map[string]seventeenthAddressV2 `cql:"by_id"`
}

// seventeenthUser reads seventeenthUserV2's rows with the old UDT structs.
type seventeenthUser struct {
	ID   int64                         `cql:"id"`
	Home seventeenthAddress            `cql:"home"`
	All  []seventeenthAddress          `cql:"all"`
	ByID map[string]seventeenthAddress `cql:"by_id"`
}

func seventeenthUserColumns() Columns {
	geo := UDTType("ks", "geo", ColumnSpec{Name: "lat", Type: IntType}, ColumnSpec{Name: "lon", Type: IntType})
	address := UDTType("ks", "address", ColumnSpec{Name: "street", Type: TextType}, ColumnSpec{Name: "geo", Type: geo}, ColumnSpec{Name: "zip", Type: IntType})
	return NewColumns(
		ColumnSpec{Name: "id", Type: BigIntType},
		ColumnSpec{Name: "home", Type: address},
		ColumnSpec{Name: "all", Type: ListType(address)},
		ColumnSpec{Name: "by_id", Type: MapType(TextType, address)},
	)
}

// TestIgnoreUnknownFieldsNestedUDT checks that IgnoreUnknownFields given to
// RowOf, StreamRowOf and CodecOf also skips the UDT fields that no field of
// the structs they derive as UDTs maps, at any depth and inside
// collections, so that ALTER TYPE ADD does not break a reader; and that
// without it the error names the option.
func TestIgnoreUnknownFieldsNestedUDT(t *testing.T) {
	columns := seventeenthUserColumns()
	addr := seventeenthAddressV2{Street: "main", Geo: seventeenthGeoV2{Lat: 1, Lon: 2}, Zip: 3}
	written := seventeenthUserV2{ID: 7, Home: addr, All: []seventeenthAddressV2{addr}, ByID: map[string]seventeenthAddressV2{"a": addr}}
	chain := encodeTestParams(t, columns, ParamsOf[seventeenthUserV2](), written)
	want := seventeenthAddress{Street: "main", Geo: seventeenthGeo{Lat: 1}}
	check := func(name string, got seventeenthUser) {
		t.Helper()
		if got.ID != 7 || got.Home != want || len(got.All) != 1 || got.All[0] != want || len(got.ByID) != 1 || got.ByID["a"] != want {
			t.Errorf("%s decoded %+v, want %+v in every field", name, got, want)
		}
	}

	check("RowOf", decodeTestRow(t, columns, RowOf[seventeenthUser](IgnoreUnknownFields()), chain))

	var streamed seventeenthUser
	if err := streamDecodeGrowing(t, columns, StreamRowOf[seventeenthUser](IgnoreUnknownFields()), chainBytes(t, chain), &streamed); err != nil {
		t.Fatal(err)
	}
	check("StreamRowOf", streamed)

	// CodecOf skips them in the UDT it maps and in the UDTs inside it.
	home, _ := columns.At(1)
	encoded := CodecTestMust(encodeValueOwned(home.Type, MustCodecOf[seventeenthAddressV2](), addr))
	if got, err := decodeValue(encoded, Decoder[seventeenthAddress](MustCodecOf[seventeenthAddress](IgnoreUnknownFields()))); err != nil || got != want {
		t.Errorf("CodecOf decoded %+v, %v; want %+v", got, err, want)
	}

	// Without the option every UDT field still needs a struct field, and
	// the error names the option.
	for name, compile := range map[string]func() error{
		"RowOf":       func() error { _, err := RowOf[seventeenthUser]().Compile(columns); return err },
		"StreamRowOf": func() error { _, err := StreamRowOf[seventeenthUser]().Compile(columns); return err },
		"CodecOf":     func() error { return MustCodecOf[seventeenthAddress]().CheckType(home.Type) },
	} {
		err := compile()
		if err == nil || !strings.Contains(err.Error(), "cql.IgnoreUnknownFields()") {
			t.Errorf("%s without IgnoreUnknownFields: %v", name, err)
		}
	}
}

// TestNullValueOf checks that NullValueOf builds a typed NULL, which
// DecodeRow takes a column's type from, that an invalid type fails when the
// value is used, and the NULL handling the ErrNull doc describes.
func TestNullValueOf(t *testing.T) {
	null := NullValueOf(IntType)
	if !null.IsNull() || !null.Type().Equal(IntType) || null.Err() != nil {
		t.Fatalf("NullValueOf(IntType) = %v, type %v, err %v", null, null.Type(), null.Err())
	}
	if _, err := encodeValueOwned(IntType, ValueCodec, null); err != nil {
		t.Fatalf("binding to an int marker: %v", err)
	}
	if _, err := encodeValueOwned(TextType, ValueCodec, null); err == nil {
		t.Fatal("a NULL int bound to a text marker")
	}
	if NullValueOf(DataType{}).Err() == nil {
		t.Fatal("NullValueOf of the zero DataType has no error")
	}

	field := ValueField{Name: "n", Value: null}
	if got, err := DecodeRow(OneColumnOf[int32](), field); err != nil || got != 0 {
		t.Errorf("OneColumnOf[int32]: %v, %v; want 0", got, err)
	}
	if _, err := DecodeRow(OneColumnOf[int32](NullAsError()), field); !errors.Is(err, ErrNull) {
		t.Errorf("OneColumnOf[int32](NullAsError()): %v; want ErrNull", err)
	}
	if _, err := DecodeRow(OneColumn(Int32Codec), field); !errors.Is(err, ErrNull) {
		t.Errorf("OneColumn(Int32Codec): %v; want ErrNull", err)
	}
	if _, err := DecodeRow(OneColumn(Int64Codec), ValueField{Name: "n", Value: NullValueOf(BigIntType)}); !errors.Is(err, ErrNull) {
		t.Errorf("OneColumn(Int64Codec): %v; want ErrNull", err)
	}
	if got, err := DecodeRow(OneColumnOf[*int32](), field); err != nil || got != nil {
		t.Errorf("OneColumnOf[*int32]: %v, %v; want nil", got, err)
	}
	if _, err := DecodeRow(OneColumnOf[int32](), ValueField{Name: "n", Value: NullValue()}); err == nil || !strings.Contains(err.Error(), "NullValueOf") {
		t.Errorf("untyped NULL column: %v", err)
	}
}

// TestOptionFormat checks that an unset Option prints "unset" and a set one
// its value, under every verb, also inside a struct, and that %#v prints Go
// syntax.
func TestOptionFormat(t *testing.T) {
	for _, tc := range []struct {
		format string
		value  any
		want   string
	}{
		{"%v", Option[int]{}, "unset"},
		{"%d", Option[int]{}, "unset"},
		{"%q", Option[string]{}, `"unset"`},
		{"%v", Some(100), "100"},
		{"%5d", Some(7), "    7"},
		{"%q", Some("x"), `"x"`},
		{"%x", Some(255), "ff"},
		{"%v", Some(Option[int]{}), "unset"},
		{"%#v", Some(int64(3)), "cql.Some(3)"},
		{"%#v", Some("x"), `cql.Some("x")`},
		{"%#v", Option[int]{}, "cql.Option[int]{}"},
		{"%+v", struct {
			PageSize Option[int]
			Retries  Option[int]
		}{PageSize: Some(100)}, "{PageSize:100 Retries:unset}"},
	} {
		if got := fmt.Sprintf(tc.format, tc.value); got != tc.want {
			t.Errorf("Sprintf(%q, %T) = %q, want %q", tc.format, tc.value, got, tc.want)
		}
	}
}
