// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"
)

// secs is a named scalar whose CQLCodec converts: it is stored as
// milliseconds.
type secs int64

func (secs) CQLCodec() Codec[secs] {
	return ConvertCodec(Int64Codec, func(s secs) (int64, error) { return int64(s) * 1000, nil },
		func(ms int64) (secs, error) { return secs(ms / 1000), nil })
}

// TestStreamRowOfCQLCodec checks that StreamRowOf does not decode a field
// whose type has a CQLCodec method as its underlying type: it needs a
// stream decoder, given by WithStreamDecoder.
func TestStreamRowOfCQLCodec(t *testing.T) {
	type row struct{ TTL secs }
	columns := NewColumns(ColumnSpec{Name: "ttl", Type: BigIntType})
	chain := encodeTestParams(t, columns, MustParamsOf[row](), row{TTL: 5})
	if got := decodeTestRow(t, columns, MustRowOf[row](), chain); got.TTL != 5 {
		t.Fatalf("RowOf: %d", got.TTL)
	}
	for _, v := range []any{
		func() error { _, err := StreamRowOf[row](); return err },
		func() error { _, err := StreamRowOf[struct{ TTL []secs }](); return err },
		func() error { _, err := StreamRowOf[struct{ TTL Nullable[secs] }](); return err },
	} {
		err := v.(func() error)()
		if err == nil || !strings.Contains(err.Error(), "CQLCodec") || !strings.Contains(err.Error(), "WithStreamDecoder") {
			t.Fatalf("StreamRowOf mapped a CQLCodec type: %v", err)
		}
	}
	stream := StreamDecoder[secs](streamSecs{})
	var got row
	streamDecodeRow(t, columns, MustStreamRowOf[row](WithStreamDecoder(stream)), chainBytes(t, chain), &got)
	if got.TTL != 5 {
		t.Fatalf("StreamRowOf with a stream decoder: %d", got.TTL)
	}
	// A `stream=` tag picks a built-in decoder explicitly.
	type tagged struct {
		TTL secs `cql:"ttl,stream=Int64"`
	}
	if _, err := StreamRowOf[tagged](); err != nil {
		t.Fatal(err)
	}
}

type streamSecs struct{}

func (streamSecs) Compile(t DataType) (CompiledStreamValue[secs], error) {
	p, err := StreamInt64.Compile(t)
	if err != nil {
		return nil, err
	}
	return streamSecsPlan{p}, nil
}
func (streamSecs) Reset(dst *secs) { *dst = 0 }

type streamSecsPlan struct{ base CompiledStreamValue[int64] }

func (streamSecsPlan) Reset(dst *secs) { *dst = 0 }
func (p streamSecsPlan) DecodeInto(r *StreamValueReader, dst *secs) error {
	var ms int64
	if err := p.base.DecodeInto(r, &ms); err != nil {
		return err
	}
	*dst = secs(ms / 1000)
	return nil
}

// TestEmptyTimestamp checks that an empty timestamp or date, which v1 wrote
// for the zero time.Time, decodes as the zero time.Time, and that a
// MaybeEmpty field tells it apart.
func TestEmptyTimestamp(t *testing.T) {
	for _, typ := range []DataType{TimestampType, DateType} {
		empty := CodecTestMust(NewEncodedValue(typ, CellEmpty, nil))
		got, err := DecodeValue(empty, TimestampTimeCodec)
		if err != nil || !got.IsZero() {
			t.Fatalf("%s: %v, %v", typ, got, err)
		}
		columns := NewColumns(ColumnSpec{Name: "at", Type: typ})
		chain := encodeTestParams(t, columns, OneParam(MaybeEmptyCodec(TimestampTimeCodec)), MaybeEmpty[time.Time]{Empty: true})
		type plain struct{ At time.Time }
		if got := decodeTestRow(t, columns, MustRowOf[plain](), chain); !got.At.IsZero() {
			t.Fatalf("%s: RowOf %v", typ, got.At)
		}
		type wrapped struct{ At MaybeEmpty[time.Time] }
		if got := decodeTestRow(t, columns, MustRowOf[wrapped](), chain); !got.At.Empty {
			t.Fatalf("%s: MaybeEmpty field %+v", typ, got.At)
		}
		var streamed plain
		streamed.At = time.Unix(1, 0)
		streamDecodeRow(t, columns, MustStreamRowOf[plain](), chainBytes(t, chain), &streamed)
		if !streamed.At.IsZero() {
			t.Fatalf("%s: StreamRowOf %v", typ, streamed.At)
		}
		var streamedEmpty wrapped
		streamDecodeRow(t, columns, MustStreamRowOf[wrapped](), chainBytes(t, chain), &streamedEmpty)
		if !streamedEmpty.At.Empty {
			t.Fatalf("%s: streamed MaybeEmpty %+v", typ, streamedEmpty.At)
		}
	}
	// Encoding still rejects the zero time, so v2 never writes an empty
	// cell for it.
	if _, err := EncodeValue(TimestampType, TimestampTimeCodec, time.Time{}); err == nil {
		t.Fatal("encoded the zero time.Time")
	}
	// An empty int names MaybeEmpty.
	_, err := DecodeValue(CodecTestMust(NewEncodedValue(IntType, CellEmpty, nil)), Int32Codec)
	if err == nil || !strings.Contains(err.Error(), "MaybeEmpty") {
		t.Fatalf("empty int: %v", err)
	}
}

// TestMaybeEmptyField checks MaybeEmpty as a derived form: it round-trips
// an empty value and a value through a struct field and CodecOf.
func TestMaybeEmptyField(t *testing.T) {
	columns := NewColumns(ColumnSpec{Name: "n", Type: IntType})
	type row struct{ N MaybeEmpty[int32] }
	for _, v := range []MaybeEmpty[int32]{{Empty: true}, {Value: 7}} {
		chain := encodeTestParams(t, columns, MustParamsOf[row](), row{N: v})
		if got := decodeTestRow(t, columns, MustRowOf[row](), chain); got.N != v {
			t.Fatalf("%+v round-tripped as %+v", v, got.N)
		}
	}
	codec := MustCodecOf[MaybeEmpty[int32]]()
	got, err := DecodeValue(CodecTestMust(EncodeValue(IntType, codec, MaybeEmpty[int32]{Empty: true})), codec)
	if err != nil || !got.Empty {
		t.Fatalf("CodecOf: %+v, %v", got, err)
	}
	if _, err := ParamsOf[struct{ S MaybeEmpty[string] }](); err != nil {
		t.Fatal(err)
	}
	text := NewColumns(ColumnSpec{Name: "s", Type: TextType})
	if _, err := MustParamsOf[struct{ S MaybeEmpty[string] }]().Compile(text); err == nil {
		t.Fatal("MaybeEmpty compiled for text, which has no empty value")
	}
}

type twelfthAddress struct {
	Street string
	Zip    int32 `cql:"postal_code"`
}

type twelfthUser struct {
	Name  string
	Home  twelfthAddress
	Spots []twelfthAddress
	Point twelfthPoint
}

type twelfthPoint struct{ X, Y float64 }

// TestRecordAutoMapping checks that a plain struct field maps a UDT by
// field name, or a tuple by position, whichever the column is.
func TestRecordAutoMapping(t *testing.T) {
	udt := CodecTestMust(UDTType("ks", "address", ColumnSpec{Name: "street", Type: TextType}, ColumnSpec{Name: "postal_code", Type: IntType}))
	tuple := CodecTestMust(TupleType(DoubleType, DoubleType))
	columns := NewColumns(
		ColumnSpec{Name: "name", Type: TextType},
		ColumnSpec{Name: "home", Type: udt},
		ColumnSpec{Name: "spots", Type: CodecTestMust(ListType(udt))},
		ColumnSpec{Name: "point", Type: tuple},
	)
	want := twelfthUser{Name: "a", Home: twelfthAddress{"Main", 10}, Spots: []twelfthAddress{{"B", 1}, {"C", 2}}, Point: twelfthPoint{1.5, -2}}
	chain := encodeTestParams(t, columns, MustParamsOf[twelfthUser](), want)
	if got := decodeTestRow(t, columns, MustRowOf[twelfthUser](), chain); !reflect.DeepEqual(got, want) {
		t.Fatalf("RowOf: %+v", got)
	}
	// The mapping matches the codecs UDTCodecOf and TupleCodecOf build.
	explicit := encodeTestParams(t, columns, MustParamsOf[twelfthUser](
		WithCodec(MustUDTCodecOf[twelfthAddress]()), WithCodec(MustTupleCodecOf[twelfthPoint]())), want)
	if !reflect.DeepEqual(chainBytes(t, chain), chainBytes(t, explicit)) {
		t.Fatal("auto mapping differs from UDTCodecOf and TupleCodecOf")
	}
	type streamed struct {
		Name  []byte `cql:"name,stream=Text"`
		Home  twelfthAddress
		Point twelfthPoint
	}
	stream, err := StreamRowOf[streamed](IgnoreUnknownFields())
	if err != nil {
		t.Fatal(err)
	}
	var s streamed
	s.Name = make([]byte, 0, 8)
	streamDecodeRow(t, columns, stream, chainBytes(t, chain), &s)
	if string(s.Name) != "a" || s.Home != want.Home || s.Point != want.Point {
		t.Fatalf("StreamRowOf: %+v", s)
	}
	// OneParamOf and OneColumnOf map one UDT value.
	one := NewColumns(ColumnSpec{Name: "home", Type: udt})
	homeChain := encodeTestParams(t, one, OneParamOf[twelfthAddress](), want.Home)
	if got := decodeTestRow(t, one, OneColumnOf[twelfthAddress](), homeChain); got != want.Home {
		t.Fatalf("OneColumnOf: %+v", got)
	}
	// A UDT field the struct lacks fails, as UDTCodecOf does by default.
	wide := CodecTestMust(UDTType("ks", "address", ColumnSpec{Name: "street", Type: TextType}, ColumnSpec{Name: "postal_code", Type: IntType}, ColumnSpec{Name: "city", Type: TextType}))
	if _, err := OneParamOf[twelfthAddress]().Compile(NewColumns(ColumnSpec{Name: "home", Type: wide})); err == nil {
		t.Fatal("mapped a UDT with an unmapped field")
	}
	// A NULL UDT field decodes as zero.
	nullField := encodeTestParams(t, one, OneParam(UDTEncoder(Params(Param("street", StringCodec, func(a twelfthAddress) string { return a.Street })), IgnoreUnknownFields())), twelfthAddress{Street: "x"})
	if got := decodeTestRow(t, one, OneColumnOf[twelfthAddress](), nullField); got != (twelfthAddress{Street: "x"}) {
		t.Fatalf("NULL UDT field: %+v", got)
	}
}

// TestOneParamOfStructHint checks that a struct bound to a scalar marker
// names ParamsOf and RowOf.
func TestOneParamOfStructHint(t *testing.T) {
	columns := NewColumns(ColumnSpec{Name: "name", Type: TextType})
	_, err := OneParamOf[twelfthAddress]().Compile(columns)
	if err == nil || !strings.Contains(err.Error(), "ParamsOf") {
		t.Fatalf("OneParamOf[struct] on text: %v", err)
	}
	type opaque struct{ n int }
	_, err = OneParamOf[opaque]().Compile(columns)
	if err == nil || !strings.Contains(err.Error(), "ParamsOf") {
		t.Fatalf("OneParamOf[struct without fields]: %v", err)
	}
	_, err = OneColumnOf[twelfthAddress]().Compile(columns)
	if err == nil || !strings.Contains(err.Error(), "RowOf") {
		t.Fatalf("OneColumnOf[struct] on text: %v", err)
	}
}

type twelfthNode struct {
	Name string
	Kids []twelfthNode
}

// TestRecursiveRecord checks that deriving a recursive struct terminates:
// compiling follows the column type, which is finite, and fails where the
// struct needs a field the type does not have.
func TestRecursiveRecord(t *testing.T) {
	leaf := CodecTestMust(UDTType("ks", "leaf", ColumnSpec{Name: "name", Type: TextType}, ColumnSpec{Name: "kids", Type: CodecTestMust(ListType(TextType))}))
	node := CodecTestMust(UDTType("ks", "node", ColumnSpec{Name: "name", Type: TextType}, ColumnSpec{Name: "kids", Type: CodecTestMust(ListType(leaf))}))
	columns := NewColumns(ColumnSpec{Name: "n", Type: node})
	// The leaf's kids are a list of text, which a twelfthNode cannot be.
	if _, err := OneParamOf[twelfthNode]().Compile(columns); err == nil || !strings.Contains(err.Error(), "twelfthNode") {
		t.Fatalf("compiled a list of text into nodes: %v", err)
	}
	if _, err := StreamRowOf[struct{ N twelfthNode }](); err == nil || !strings.Contains(err.Error(), "StreamUDT") {
		t.Fatalf("StreamRowOf of a recursive struct: %v", err)
	}
}

// TestTypesGroup checks that a Types group serves ParamsOf, RowOf and
// StreamRowOf, each applying the parts it uses, while a lone option is
// still rejected.
func TestTypesGroup(t *testing.T) {
	upper := WithCodec(ConvertCodec(StringCodec, func(s fieldTag) (string, error) { return strings.ToUpper(string(s)), nil },
		func(s string) (fieldTag, error) { return fieldTag(s), nil }))
	group := Types(upper, WithStreamDecoder(StreamString), NullAsZero(), NilAsUnset())
	type row struct {
		Tag fieldTag
		N   int32
	}
	columns := NewColumns(ColumnSpec{Name: "tag", Type: TextType}, ColumnSpec{Name: "n", Type: IntType})
	chain := encodeTestParams(t, columns, MustParamsOf[row](group), row{Tag: "a", N: 1})
	if got := decodeTestRow(t, columns, MustRowOf[row](group), chain); got.Tag != "A" {
		t.Fatalf("RowOf: %+v", got)
	}
	if _, err := StreamRowOf[struct{ N int32 }](group); err != nil {
		t.Fatal(err)
	}
	if _, err := CodecOf[fieldTag](group); err != nil {
		t.Fatal(err)
	}
	if _, err := UDTCodecOf[row](group); err != nil {
		t.Fatal(err)
	}
	var verr *ValidationError
	if _, err := ParamsOf[row](NullAsZero()); !errors.As(err, &verr) {
		t.Fatalf("lone NullAsZero: %v", err)
	}
	for _, bad := range []StructOption{Types(ReuseBuffers()), Types(nil), Types(Types())} {
		if _, err := RowOf[row](bad); !errors.As(err, &verr) || verr.Field != "Types" {
			t.Fatalf("invalid group: %v", err)
		}
	}
}

type fieldTag string

// TestNilCollectionsBindNull checks that a nil slice or map binds NULL, an
// empty one an empty collection, and that both decode back as they were.
func TestNilCollectionsBindNull(t *testing.T) {
	frozen := func(typ DataType) DataType { return typ.WithFrozen(true) }
	columns := NewColumns(
		ColumnSpec{Name: "list", Type: frozen(CodecTestMust(ListType(IntType)))},
		ColumnSpec{Name: "m", Type: frozen(CodecTestMust(MapType(TextType, IntType)))},
		ColumnSpec{Name: "set", Type: frozen(CodecTestMust(SetType(TextType)))},
	)
	type row struct {
		List []int32
		M    map[string]int32
		Set  map[string]struct{}
	}
	for _, want := range []row{{}, {List: []int32{}, M: map[string]int32{}, Set: map[string]struct{}{}}, {List: []int32{1}, M: map[string]int32{"a": 1}, Set: map[string]struct{}{"x": {}}}} {
		chain := encodeTestParams(t, columns, MustParamsOf[row](), want)
		got := decodeTestRow(t, columns, MustRowOf[row](), chain)
		if !reflect.DeepEqual(got, want) || (got.List == nil) != (want.List == nil) || (got.M == nil) != (want.M == nil) || (got.Set == nil) != (want.Set == nil) {
			t.Fatalf("%#v round-tripped as %#v", want, got)
		}
	}
	for name, enc := range map[string]func() EncodedValue{
		"ListCodec": func() EncodedValue {
			return CodecTestMust(EncodeValue(CodecTestMust(ListType(IntType)), ListCodec(Int32Codec), nil))
		},
		"MapCodec": func() EncodedValue {
			return CodecTestMust(EncodeValue(CodecTestMust(MapType(TextType, IntType)), MapCodec(StringCodec, Int32Codec), nil))
		},
		"MapEntriesCodec": func() EncodedValue {
			return CodecTestMust(EncodeValue(CodecTestMust(MapType(TextType, IntType)), MapEntriesCodec(StringCodec, Int32Codec), nil))
		},
	} {
		if v := enc(); v.State() != CellNull {
			t.Fatalf("%s: nil encoded as %v", name, v.State())
		}
	}
	// A nil element of a collection is still an empty collection.
	nested := CodecTestMust(ListType(frozen(CodecTestMust(ListType(IntType)))))
	v := CodecTestMust(EncodeValue(nested, MustCodecOf[[][]int32](), [][]int32{nil}))
	got := CodecTestMust(DecodeValue(v, MustCodecOf[[][]int32]()))
	if len(got) != 1 || got[0] == nil || len(got[0]) != 0 {
		t.Fatalf("nil element: %#v", got)
	}
}

// TestSetMapField checks map[T]struct{} as a set, and that it rejects a
// list.
func TestSetMapField(t *testing.T) {
	set := CodecTestMust(SetType(IntType))
	codec := MustCodecOf[map[int32]struct{}]()
	want := map[int32]struct{}{1: {}, 2: {}}
	got := CodecTestMust(DecodeValue(CodecTestMust(EncodeValue(set, codec, want)), codec))
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("set: %v", got)
	}
	if err := codec.CheckType(CodecTestMust(ListType(IntType))); err == nil {
		t.Fatal("map[T]struct{} accepted a list")
	}
}

// TestValueField checks that a cql.Value field maps a column of any type.
func TestValueField(t *testing.T) {
	type row struct {
		A Value
		B Value
	}
	columns := NewColumns(ColumnSpec{Name: "a", Type: IntType}, ColumnSpec{Name: "b", Type: TextType})
	chain := encodeTestParams(t, columns, MustParamsOf[row](), row{A: IntValue(3), B: TextValue("x")})
	got := decodeTestRow(t, columns, MustRowOf[row](), chain)
	if n, err := got.A.Int64(); err != nil || n != 3 {
		t.Fatalf("A = %v, %v", n, err)
	}
	if s, err := got.B.Text(); err != nil || s != "x" {
		t.Fatalf("B = %v, %v", s, err)
	}
}

// TestNullValueMessage checks that a NULL Value accessor error has one
// "gocql:" prefix and still matches ErrNull.
func TestNullValueMessage(t *testing.T) {
	null := CodecTestMust(DecodeValue(CodecTestMust(NewEncodedValue(IntType, CellNull, nil)), DynamicCodec))
	_, err := null.Int64()
	if !errors.Is(err, ErrNull) || strings.Count(err.Error(), "gocql:") != 1 {
		t.Fatalf("NULL Int64: %v", err)
	}
}

// TestStreamReserve checks that a custom stream decoder grows seeded
// storage within the row's growth budget through Reserve.
func TestStreamReserve(t *testing.T) {
	r := &StreamValueReader{shared: &streamDecodeState{growBytes: 8}}
	var dst []int32
	if err := r.Reserve(&dst, 2); err != nil || cap(dst) != 2 || len(dst) != 0 {
		t.Fatalf("within budget: cap %d, %v", cap(dst), err)
	}
	var capErr *StreamCapacityError
	if err := r.Reserve(&dst, 4); !errors.As(err, &capErr) {
		t.Fatalf("over budget: %v", err)
	}
}
