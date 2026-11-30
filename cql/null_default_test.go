// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"errors"
	"reflect"
	"strings"
	"testing"
)

// TestNullDefault checks the struct mappings' NULL rule: a NULL into a
// field that cannot hold it leaves the field zero, NullAsError and the
// notnull tag make it fail with ErrNull, and a field whose decoder holds
// NULL still decodes it.
func TestNullDefault(t *testing.T) {
	integer, text := rowTestType(t, KindInt), rowTestType(t, KindText)
	columns := NewColumns(ColumnSpec{Name: "id", Type: integer}, ColumnSpec{Name: "name", Type: text})
	type source struct {
		ID   int32
		Name *string
	}
	chain := encodeTestParams(t, columns, ParamsOf[source](), source{ID: 7})

	// The struct ParamsOf wrote a partial row from reads it back.
	type plain struct {
		ID   int32
		Name string
	}
	if got := decodeTestRow(t, columns, RowOf[plain](), chain); got != (plain{ID: 7}) {
		t.Fatalf("NULL into a string field: %+v", got)
	}
	// NullAsError and the notnull tag fail with ErrNull.
	plan := CodecTestMust(RowOf[plain](NullAsError()).Compile(columns))
	if _, err := decodeRow(plan, newRowReader(columns, chain, nil)); !errors.Is(err, ErrNull) {
		t.Fatalf("NullAsError: %v", err)
	}
	type tagged struct {
		ID   int32
		Name string `cql:"name,notnull"`
	}
	plan2 := CodecTestMust(RowOf[tagged]().Compile(columns))
	if _, err := decodeRow(plan2, newRowReader(columns, chain, nil)); !errors.Is(err, ErrNull) {
		t.Fatalf("notnull tag: %v", err)
	}
	// The tag applies to its field only.
	nullID := encodeTestParams(t, columns, Params(
		ParamAt(0, NullableEncoder[int32](Int32Codec), func(source) Nullable[int32] { return Nullable[int32]{} }),
		ParamAt(1, StringCodec, func(source) string { return "x" })), source{})
	if got := decodeTestRow(t, columns, RowOf[tagged](), nullID); got != (tagged{Name: "x"}) {
		t.Fatalf("NULL into an untagged field: %+v", got)
	}
	// A pointer, Nullable or Value field holds NULL.
	type holders struct {
		ID   *int32
		Name Value
	}
	held := decodeTestRow(t, columns, RowOf[holders](), nullID)
	if held.ID != nil || held.Name.State() != CellPresent {
		t.Fatalf("pointer field: %+v", held)
	}
	type values struct {
		ID   Nullable[int32]
		Name Value
	}
	got := decodeTestRow(t, columns, RowOf[values](), chain)
	if !got.ID.Valid || got.ID.Value != 7 || got.Name.State() != CellNull || got.Name.Type().Kind() != KindText {
		t.Fatalf("Value field: %+v", got)
	}
	// A NULL list element is not the field's NULL: it still fails.
	list := ListType(IntType)
	listColumns := NewColumns(ColumnSpec{Name: "l", Type: list})
	nullElement := matrixRaw([]byte{0, 0, 0, 2, 0, 0, 0, 4, 0, 0, 0, 1, 0xff, 0xff, 0xff, 0xff})
	type listRow struct{ L []int32 }
	listPlan := CodecTestMust(RowOf[listRow]().Compile(listColumns))
	if _, err := decodeRow(listPlan, newRowReader(listColumns, nullElement, nil)); err == nil {
		t.Fatal("a NULL list element decoded")
	}

	if err := mappingErr(ParamsOf[plain](NullAsError())); err == nil {
		t.Fatal("ParamsOf accepted NullAsError")
	}
	type removed struct {
		Name string `cql:"name,nullzero"`
	}
	if err := mappingErr(RowOf[removed]()); err == nil || !strings.Contains(err.Error(), "notnull") {
		t.Fatalf("nullzero tag: %v", err)
	}
	// A tuple member follows the rule too, with its own tag.
	tuple := TupleType(IntType, TextType)
	nullMember := TupleValue(tuple, IntValue(1), NullValue())
	type member struct {
		A int32
		B string
	}
	if got := CodecTestMust(ValueAs(nullMember, MustCodecOf[member]())); got != (member{A: 1}) {
		t.Fatalf("NULL tuple member: %+v", got)
	}
	type strictMember struct {
		A int32
		B string `cql:"b,notnull"`
	}
	if _, err := ValueAs(nullMember, MustCodecOf[strictMember]()); !errors.Is(err, ErrNull) {
		t.Fatalf("notnull tuple member: %v", err)
	}
}

// TestUDTAddedField is the ALTER TYPE ADD regression: a value written before
// a field was added has no cell for it, and a NULL field is NULL; both decode
// as the struct field's zero value.
func TestUDTAddedField(t *testing.T) {
	integer, text := rowTestType(t, KindInt), rowTestType(t, KindText)
	old := CodecTestMust(UDTType("ks", "person", ColumnSpec{Name: "name", Type: text}))
	grown := CodecTestMust(UDTType("ks", "person", ColumnSpec{Name: "name", Type: text}, ColumnSpec{Name: "age", Type: integer}, ColumnSpec{Name: "nick", Type: text}))
	type before struct{ Name string }
	type person struct {
		Name string
		Age  int32
		Nick string
	}
	written := CodecTestMust(encodeValueOwned(old, MustCodecOf[before](), before{Name: "ann"}))
	// The server sends the value as written, under the grown type.
	value := CodecTestMust(newEncodedValue(grown, CellPresent, written.Bytes()))
	got, err := decodeValue(value, MustCodecOf[person](UDTName("ks", "person")))
	if err != nil || got != (person{Name: "ann"}) {
		t.Fatalf("value predating ALTER TYPE ADD: %+v, %v", got, err)
	}
	// A NULL field decodes as zero too, and a pointer field as nil.
	withNull := CodecTestMust(encodeValueOwned(grown, MustCodecOf[struct {
		Name string
		Age  *int32
		Nick *string
	}](), struct {
		Name string
		Age  *int32
		Nick *string
	}{Name: "bob"}))
	got, err = decodeValue(withNull, MustCodecOf[person]())
	if err != nil || got != (person{Name: "bob"}) {
		t.Fatalf("NULL UDT fields: %+v, %v", got, err)
	}
	type pointers struct {
		Name string
		Age  *int32
		Nick *string
	}
	ptrs, err := decodeValue(value, MustCodecOf[pointers]())
	if err != nil || ptrs.Age != nil || ptrs.Nick != nil {
		t.Fatalf("missing fields into pointers: %+v, %v", ptrs, err)
	}

	t.Run("Stream", func(t *testing.T) {
		type streamed struct {
			Name []byte
			Age  int32
		}
		grown2 := CodecTestMust(UDTType("ks", "person", ColumnSpec{Name: "name", Type: text}, ColumnSpec{Name: "age", Type: integer}))
		row := StreamRow(
			StreamColumn("name", StreamTextBytes, func(v *streamed) *[]byte { return &v.Name }),
			StreamColumn("age", StreamInt32, func(v *streamed) *int32 { return &v.Age }))
		dst := streamed{Name: make([]byte, 0, 8), Age: 99}
		body := streamCellBytes([]byte("ann"))
		if err := StreamDecodeFixture(t, grown2, StreamUDT(row, UDTName("ks", "person")), streamCellBytes(body), &dst, 1); err != nil || string(dst.Name) != "ann" || dst.Age != 0 {
			t.Fatalf("streamed value predating ALTER TYPE ADD: %+v, %v", dst, err)
		}
	})
}

func TestStreamNullDefault(t *testing.T) {
	integer := rowTestType(t, KindInt)
	type row struct{ ID, Hits int32 }
	columns := NewColumns(ColumnSpec{Name: "id", Type: integer}, ColumnSpec{Name: "hits", Type: integer})
	data := append(streamCellBytes([]byte{0, 0, 0, 7}), 0xff, 0xff, 0xff, 0xff)
	plan := CodecTestMust(StreamRowOf[row]().Compile(columns))
	r, scope := streamReaderFixture(t, columns, &streamChunkSource{data: data, step: 1}, len(data))
	dst := row{Hits: 5}
	plan.Reset(&dst)
	if err := plan.DecodeInto(r, &dst); err != nil || !reflect.DeepEqual(dst, row{ID: 7}) {
		t.Fatalf("NULL stream field: %+v, %v", dst, err)
	}
	if err := scope.RequireEnd(); err != nil {
		t.Fatal(err)
	}
	type tagged struct {
		ID   int32
		Hits int32 `cql:"hits,notnull"`
	}
	strictPlan := CodecTestMust(StreamRowOf[tagged]().Compile(columns))
	r, _ = streamReaderFixture(t, columns, &streamChunkSource{data: data, step: 1}, len(data))
	var s tagged
	if err := strictPlan.DecodeInto(r, &s); !errors.Is(err, ErrNull) {
		t.Fatalf("notnull stream field: %v", err)
	}
	errorPlan := CodecTestMust(StreamRowOf[row](NullAsError()).Compile(columns))
	r, _ = streamReaderFixture(t, columns, &streamChunkSource{data: data, step: 1}, len(data))
	var e row
	if err := errorPlan.DecodeInto(r, &e); !errors.Is(err, ErrNull) {
		t.Fatalf("NullAsError stream: %+v, %v", e, err)
	}

	// A NULL map decodes as nil, as MapCodec decodes it.
	mapType := MapType(TextType, IntType)
	mapColumns := NewColumns(ColumnSpec{Name: "m", Type: mapType})
	type mapRow struct{ M map[string]int32 }
	mapPlan := CodecTestMust(StreamRowOf[mapRow](WithStreamDecoder(StreamMap(StreamString, StreamInt32))).Compile(mapColumns))
	nullCell := []byte{0xff, 0xff, 0xff, 0xff}
	r, _ = streamReaderFixture(t, mapColumns, &streamChunkSource{data: nullCell, step: 1}, len(nullCell))
	m := mapRow{M: map[string]int32{"a": 1}}
	if err := mapPlan.DecodeInto(r, &m); err != nil || m.M != nil {
		t.Fatalf("NULL stream map: %+v, %v", m, err)
	}
}
