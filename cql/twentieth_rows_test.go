// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"errors"
	"math/big"
	"reflect"
	"strings"
	"testing"
)

// TestStreamDecoderOf checks that StreamDecoderOf streams a value with a
// buffered decoder, NULL under the decoder's rule, and that a nil decoder
// fails to compile.
func TestStreamDecoderOf(t *testing.T) {
	cols := NewColumns(ColumnSpec{Name: "v", Type: BigIntType})
	type src struct{ V int64 }
	data := chainBytes(t, encodeTestParams(t, cols, ParamsOf[src](), src{V: 42}))
	var got int64
	if err := streamDecodeGrowing(t, cols, StreamOneColumn(StreamDecoderOf(Int64Codec)), data, &got); err != nil || got != 42 {
		t.Fatalf("decoded %d, %v", got, err)
	}
	dec := StreamDecoderOf(Int64Codec)
	v := int64(7)
	dec.Reset(&v)
	if v != 0 {
		t.Fatalf("Reset left %d", v)
	}
	if _, err := StreamDecoderOf[int64](nil).Compile(BigIntType); err == nil {
		t.Fatal("a nil decoder compiled")
	}
	if _, err := StreamDecoderOf(Int64Codec).Compile(TextType); err == nil {
		t.Fatal("bigint codec compiled for text")
	}
	// NULL: a pointer decoder reads it as nil, a scalar one fails with ErrNull.
	type nullable struct{ V *int64 }
	null := chainBytes(t, encodeTestParams(t, cols, ParamsOf[nullable](), nullable{}))
	p := new(int64)
	if err := streamDecodeGrowing(t, cols, StreamOneColumn(StreamDecoderOf(PointerCodec(Int64Codec))), null, &p); err != nil || p != nil {
		t.Fatalf("NULL pointer: %v, %v", p, err)
	}
	if err := streamDecodeGrowing(t, cols, StreamOneColumn(StreamDecoderOf(Int64Codec)), null, &got); !errors.Is(err, ErrNull) {
		t.Fatalf("NULL scalar: %v", err)
	}
}

type twentiethPoint struct{ x, y int32 }

// MarshalText and UnmarshalText make twentiethPoint map as text.
func (p twentiethPoint) MarshalText() ([]byte, error) {
	return []byte(string(rune('0'+p.x)) + "," + string(rune('0'+p.y))), nil
}
func (p *twentiethPoint) UnmarshalText(b []byte) error {
	if len(b) != 3 {
		return errors.New("bad point")
	}
	p.x, p.y = int32(b[0]-'0'), int32(b[2]-'0')
	return nil
}

// TestStreamDecoderOfFallback checks that StreamRowOf decodes the field
// types with a buffered codec but no stream decoder through
// StreamDecoderOf, and that the values own their storage.
func TestStreamDecoderOfFallback(t *testing.T) {
	type row struct {
		Varint Varint
		Big    *big.Int
		Text   Text
		Bytes  Bytes
		Pair   Pair[int32, string]
		Value  Value
		Point  twentiethPoint
		Points []twentiethPoint
	}
	cols := NewColumns(
		ColumnSpec{Name: "varint", Type: VarintType}, ColumnSpec{Name: "big", Type: VarintType},
		ColumnSpec{Name: "text", Type: TextType}, ColumnSpec{Name: "bytes", Type: BlobType},
		ColumnSpec{Name: "pair", Type: TupleType(IntType, TextType)}, ColumnSpec{Name: "value", Type: IntType},
		ColumnSpec{Name: "point", Type: TextType}, ColumnSpec{Name: "points", Type: ListType(TextType)},
	)
	in := row{Varint: VarintFromInt64(-5), Big: big.NewInt(1 << 40), Text: BorrowText("hi"), Bytes: BorrowBytes([]byte{1, 2}),
		Pair: Pair[int32, string]{First: 1, Second: "b"}, Value: IntValue(9), Point: twentiethPoint{1, 2}, Points: []twentiethPoint{{3, 4}}}
	first := chainBytes(t, encodeTestParams(t, cols, ParamsOf[row](), in))
	in2 := in
	in2.Text, in2.Bytes = BorrowText("zz"), BorrowBytes([]byte{9, 9})
	second := chainBytes(t, encodeTestParams(t, cols, ParamsOf[row](), in2))
	dec := StreamRowOf[row]()
	if err := CheckMapping(dec); err != nil {
		t.Fatal(err)
	}
	var got, kept row
	if err := streamDecodeGrowing(t, cols, dec, first, &got); err != nil {
		t.Fatal(err)
	}
	kept = got
	if err := streamDecodeGrowing(t, cols, dec, second, &got); err != nil {
		t.Fatal(err)
	}
	if n, _ := kept.Varint.Int64(); n != -5 || kept.Big.Cmp(in.Big) != 0 || kept.Text.string() != "hi" || kept.Bytes.Len() != 2 ||
		kept.Pair != in.Pair || kept.Point != in.Point || !reflect.DeepEqual(kept.Points, in.Points) {
		t.Fatalf("first row %+v", kept)
	}
	if n, err := kept.Value.Int64(); err != nil || n != 9 {
		t.Fatalf("value %v %v", n, err)
	}
	if got.Text.string() != "zz" {
		t.Fatalf("second row %+v", got)
	}
}

type twentiethTemp int32

// TestStreamRowOfCodecOptions checks that StreamRowOf applies WithCodec,
// alone and in a Types group, at any depth, and that WithStreamDecoder for
// the same type wins.
func TestStreamRowOfCodecOptions(t *testing.T) {
	tenths := ConvertCodec(Int32Codec, func(v twentiethTemp) (int32, error) { return int32(v) * 10, nil },
		func(n int32) (twentiethTemp, error) { return twentiethTemp(n / 10), nil })
	type row struct {
		T  twentiethTemp
		Ts []twentiethTemp
	}
	type raw struct {
		T  int32
		Ts []int32
	}
	cols := NewColumns(ColumnSpec{Name: "t", Type: IntType}, ColumnSpec{Name: "ts", Type: ListType(IntType)})
	data := chainBytes(t, encodeTestParams(t, cols, ParamsOf[raw](), raw{T: 50, Ts: []int32{70}}))
	for name, opt := range map[string]StructOption{"alone": WithCodec(tenths), "group": Types(WithCodec(tenths))} {
		var got row
		if err := streamDecodeGrowing(t, cols, StreamRowOf[row](opt), data, &got); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got.T != 5 || len(got.Ts) != 1 || got.Ts[0] != 7 {
			t.Fatalf("%s: decoded %+v", name, got)
		}
	}
	var got row
	stream := Types(WithCodec(tenths), WithStreamDecoder(StreamDecoderOf[twentiethTemp](ConvertCodec(Int32Codec,
		func(v twentiethTemp) (int32, error) { return int32(v), nil }, func(n int32) (twentiethTemp, error) { return twentiethTemp(n), nil }))))
	if err := streamDecodeGrowing(t, cols, StreamRowOf[row](stream), data, &got); err != nil {
		t.Fatal(err)
	}
	if got.T != 50 || got.Ts[0] != 70 {
		t.Fatalf("WithStreamDecoder lost to WithCodec: %+v", got)
	}
}

type twentiethTwoBad struct {
	A chan int
	B func()
	C int32
}

// TestMappingErrorCollects checks that a mapping reports every problem of
// one build or compile in a MappingError that wraps each CodecError.
func TestMappingErrorCollects(t *testing.T) {
	type row struct {
		ID   int64
		Name int32
	}
	cols := NewColumns(ColumnSpec{Name: "id", Type: BigIntType}, ColumnSpec{Name: "name", Type: TextType},
		ColumnSpec{Name: "x", Type: IntType}, ColumnSpec{Name: "y", Type: IntType})
	for name, compile := range map[string]func() error{
		"RowOf":       func() error { _, err := RowOf[row]().Compile(cols); return err },
		"StreamRowOf": func() error { _, err := StreamRowOf[row]().Compile(cols); return err },
	} {
		err := compile()
		var mapping *MappingError
		if !errors.As(err, &mapping) || len(mapping.Problems) != 3 {
			t.Fatalf("%s: %v", name, err)
		}
		var first *CodecError
		if !errors.As(err, &first) || first.Column != "name" || first.GoField != "cql.row.Name" {
			t.Fatalf("%s: first problem %+v", name, first)
		}
		msg := err.Error()
		if !strings.HasPrefix(msg, "gocql: 3 mapping problems; (1) ") || strings.Count(msg, "gocql: ") != 1 ||
			!strings.Contains(msg, `"x"`) || !strings.Contains(msg, `"y"`) {
			t.Fatalf("%s: message %q", name, msg)
		}
		if len(mapping.Unwrap()) != 3 {
			t.Fatalf("%s: Unwrap", name)
		}
	}
	for name, m := range map[string]any{"RowOf": RowOf[twentiethTwoBad](), "StreamRowOf": StreamRowOf[twentiethTwoBad](), "ParamsOf": ParamsOf[twentiethTwoBad]()} {
		var mapping *MappingError
		if err := CheckMapping(m); !errors.As(err, &mapping) || len(mapping.Problems) != 2 ||
			mapping.Problems[0].GoField != "cql.twentiethTwoBad.A" || mapping.Problems[1].GoField != "cql.twentiethTwoBad.B" {
			t.Fatalf("%s: %v", name, err)
		}
	}
	// Explicit fields too.
	bad := Row(Column("a", Int32Codec, func(r *row) *int32 { return &r.Name }), Column("b", Int32Codec, func(r *row) *int32 { return &r.Name }))
	two := NewColumns(ColumnSpec{Name: "a", Type: TextType}, ColumnSpec{Name: "b", Type: TextType})
	if _, err := bad.Compile(two); !errors.As(err, new(*MappingError)) {
		t.Fatalf("Row: %v", err)
	}
	if err := (mappingProblems{}).err(); err != nil {
		t.Fatal(err)
	}
}

// TestStreamUnknownColumnError checks that StreamRowOf and StreamRow return
// a result column without a field as the CodecError itself.
func TestStreamUnknownColumnError(t *testing.T) {
	type row struct{ A int32 }
	cols := NewColumns(ColumnSpec{Name: "a", Type: IntType}, ColumnSpec{Name: "b", Type: IntType})
	for name, dec := range map[string]StreamRowDecoder[row]{
		"StreamRowOf": StreamRowOf[row](),
		"StreamRow":   StreamRow(StreamColumn("a", StreamInt32, func(r *row) *int32 { return &r.A })),
	} {
		_, err := dec.Compile(cols)
		codecErr, ok := err.(*CodecError)
		if !ok || codecErr.Column != "b" || codecErr.Index != 1 || strings.Count(err.Error(), "gocql: ") != 1 {
			t.Fatalf("%s: %T %v", name, err, err)
		}
	}
	_, err := StreamRow(StreamColumn("a", StreamInt32, func(r *row) *int32 { return &r.A })).Compile(cols)
	if !strings.Contains(err.Error(), `cql.StreamIgnoreColumn("b")`) {
		t.Fatalf("hint: %v", err)
	}
	_, err = Row(Column("a", Int32Codec, func(r *row) *int32 { return &r.A })).Compile(cols)
	if err == nil || !strings.Contains(err.Error(), `cql.IgnoreColumn("b")`) {
		t.Fatalf("Row hint: %v", err)
	}
}

// TestTextBytesCodec checks TextBytesCodec and that RowOf reads
// stream=TextBytes on a []byte field as codec=TextBytesCodec.
func TestTextBytesCodec(t *testing.T) {
	for _, typ := range []DataType{TextType, ASCIIType} {
		if err := TextBytesCodec.CheckType(typ); err != nil {
			t.Fatal(err)
		}
	}
	if err := TextBytesCodec.CheckType(BlobType); err == nil {
		t.Fatal("blob accepted")
	}
	got, err := ValueAs(TextValue("héllo"), TextBytesCodec)
	if err != nil || string(got) != "héllo" {
		t.Fatalf("decoded %q %v", got, err)
	}
	if null, err := ValueAs(NullValueOf(TextType), TextBytesCodec); err != nil || null != nil {
		t.Fatalf("NULL: %v %v", null, err)
	}
	if v := ValueOf(TextType, TextBytesCodec, []byte("ok")); v.Err() != nil {
		t.Fatal(v.Err())
	}
	if v := ValueOf(TextType, TextBytesCodec, []byte{0xff}); v.Err() == nil {
		t.Fatal("invalid UTF-8 encoded")
	}
	if v := ValueOf(ASCIIType, TextBytesCodec, []byte("é")); v.Err() == nil {
		t.Fatal("non-ASCII encoded")
	}
	if v := ValueOf(TextType, TextBytesCodec, nil); !v.IsNull() {
		t.Fatal("nil did not encode NULL")
	}
	if c := TextBytesCodec.Clone([]byte("x")); string(c) != "x" {
		t.Fatal("Clone")
	}
	if d, err := (textBytesCodec{}).DecodeNull(TextType); err != nil || d != nil {
		t.Fatal("DecodeNull")
	}
	type row struct {
		Name []byte   `cql:"name,stream=TextBytes"`
		Tags [][]byte `cql:"tags,codec=TextBytesCodec"`
	}
	r, err := DecodeRow(RowOf[row](), ValueField{Name: "name", Value: TextValue("a")},
		ValueField{Name: "tags", Value: ListValue(TextType, TextValue("b"))})
	if err != nil || string(r.Name) != "a" || len(r.Tags) != 1 || string(r.Tags[0]) != "b" {
		t.Fatalf("RowOf: %+v %v", r, err)
	}
	var s row
	if err := DecodeStreamRow(StreamRowOf[row](), &s, ValueField{Name: "name", Value: TextValue("a")},
		ValueField{Name: "tags", Value: ListValue(TextType, TextValue("b"))}); err != nil || string(s.Name) != "a" || string(s.Tags[0]) != "b" {
		t.Fatalf("StreamRowOf: %+v %v", s, err)
	}
	// A stream= tag with no codec for the type keeps the default.
	type varint struct {
		V []byte `cql:"v,stream=VarintBytes"`
	}
	if err := CheckMapping(RowOf[varint]()); err != nil {
		t.Fatal(err)
	}
}

// TestIgnoreColumns checks that IgnoreColumns skips the named columns in
// RowOf and StreamRowOf, and only those.
func TestIgnoreColumns(t *testing.T) {
	type row struct{ ID int64 }
	cols := NewColumns(ColumnSpec{Name: "id", Type: BigIntType}, ColumnSpec{Name: "blob", Type: BlobType})
	r, err := DecodeRow(RowOf[row](IgnoreColumns("blob")), ValueField{Name: "id", Value: BigIntValue(3)}, ValueField{Name: "blob", Value: BlobValue([]byte{1})})
	if err != nil || r.ID != 3 {
		t.Fatalf("RowOf: %+v %v", r, err)
	}
	var s row
	if err := DecodeStreamRow(StreamRowOf[row](IgnoreColumns("blob")), &s, ValueField{Name: "id", Value: BigIntValue(3)}, ValueField{Name: "blob", Value: BlobValue([]byte{1})}); err != nil || s.ID != 3 {
		t.Fatalf("StreamRowOf: %+v %v", s, err)
	}
	if _, err := RowOf[row](IgnoreColumns("other")).Compile(cols); err == nil {
		t.Fatal("an unnamed column was skipped")
	}
	for name, m := range map[string]any{
		"mapped":     RowOf[row](IgnoreColumns("id")),
		"empty":      StreamRowOf[row](IgnoreColumns("")),
		"ByPosition": RowOf[row](ByPosition(), IgnoreColumns("x")),
	} {
		var verr *ValidationError
		if err := CheckMapping(m); !errors.As(err, &verr) || verr.Field != "IgnoreColumns" && !strings.Contains(err.Error(), "IgnoreColumns") {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// TestMapRows checks MapRows.
func TestMapRows(t *testing.T) {
	m, err := DecodeRow(MapRows, ValueField{Name: "a", Value: IntValue(1)}, ValueField{Name: "b", Value: TextValue("x")}, ValueField{Name: "c", Value: NullValueOf(IntType)})
	if err != nil || m["a"] != int32(1) || m["b"] != "x" || m["c"] != nil || len(m) != 3 {
		t.Fatalf("%v %v", m, err)
	}
	if c := MapRows.Clone(m); !reflect.DeepEqual(c, m) {
		t.Fatal("Clone")
	}
	if _, err := MapRows.Compile(NewColumns(ColumnSpec{Name: "a", Type: IntType}, ColumnSpec{Name: "a", Type: IntType})); err == nil || !strings.Contains(err.Error(), "duplicate") {
		t.Fatalf("duplicate: %v", err)
	}
}

type twentiethAddr struct {
	Street string
	Extra  int32
}

// TestRowErrorHints checks the hints of the one-column, UDT, interface and
// embedded struct errors.
func TestRowErrorHints(t *testing.T) {
	two := NewColumns(ColumnSpec{Name: "a", Type: IntType}, ColumnSpec{Name: "b", Type: IntType})
	if _, err := OneColumnOf[int32]().Compile(two); err == nil || !strings.Contains(err.Error(), "(a, b)") || !strings.Contains(err.Error(), "SELECT *") {
		t.Fatalf("OneColumnOf: %v", err)
	}
	if _, err := StreamOneColumn(StreamInt32).Compile(two); err == nil || !strings.Contains(err.Error(), "(a, b)") {
		t.Fatalf("StreamOneColumn: %v", err)
	}
	udt := UDTType("ks", "addr", ColumnSpec{Name: "street", Type: TextType})
	type row struct{ Home twentiethAddr }
	cols := NewColumns(ColumnSpec{Name: "home", Type: udt})
	for name, compile := range map[string]func() error{
		"CodecOf": func() error {
			_, err := compileValueDecoder(Decoder[twentiethAddr](CodecOf[twentiethAddr]()), udt)
			return err
		},
		"RowOf": func() error { _, err := RowOf[row]().Compile(cols); return err },
		"UDTDecoder": func() error {
			_, err := compileValueDecoder(UDTDecoder(RowOf[twentiethAddr]()), udt)
			return err
		},
		"StreamRowOf": func() error { _, err := StreamRowOf[row]().Compile(cols); return err },
	} {
		err := compile()
		if err == nil || !strings.Contains(err.Error(), "UDT ks.addr has no") || !strings.Contains(err.Error(), "AllowMissingFields") {
			t.Errorf("%s: %v", name, err)
		}
	}
	type anyField struct{ V any }
	if err := CheckMapping(RowOf[anyField]()); err == nil || !strings.Contains(err.Error(), "cql.Value") || !strings.Contains(err.Error(), "MapRows") {
		t.Fatalf("any: %v", err)
	}
	type inner struct{ X int32 }
	type tagged struct {
		inner `cql:"in"`
	}
	if err := CheckMapping(RowOf[tagged]()); err == nil || !strings.Contains(err.Error(), "un-embed it") {
		t.Fatalf("embedded: %v", err)
	}
}
