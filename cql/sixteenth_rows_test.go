// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"bytes"
	"context"
	"errors"
	"math/big"
	"strings"
	"testing"

	"github.com/scylladb/gocql/v2/internal/wire"
)

// streamDecodeGrowing decodes one row of data into dst with rows, whose
// storage grows within a 1 MiB budget, as a session's stream does.
func streamDecodeGrowing[R any](t testing.TB, columns Columns, rows StreamRowDecoder[R], data []byte, dst *R) error {
	t.Helper()
	plan, err := rows.Compile(columns)
	if err != nil {
		t.Fatal(err)
	}
	scope, err := wire.NewStream(context.Background(), bytes.NewReader(data), int64(len(data)), wire.StreamLimits{MaxDepth: 130, DiscardBytes: 127, GrowBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	r, err := newStreamRowReader(columns, scope)
	if err != nil {
		t.Fatal(err)
	}
	plan.Reset(dst)
	if err := plan.DecodeInto(r, dst); err != nil {
		return err
	}
	if err := r.requireEnd(); err != nil {
		return err
	}
	return scope.RequireEnd()
}

// TestStreamTagNames checks that a `stream=` tag names a decoder by its
// name without the Stream prefix, that the CQL-named aliases are gone, and
// that RowOf and ParamsOf reject a bare name no decoder has.
func TestStreamTagNames(t *testing.T) {
	type row struct {
		D  Decimal      `cql:"d,stream=Decimal"`
		P  DecimalParts `cql:"p,stream=DecimalParts"`
		T  []byte       `cql:"t,stream=TextBytes"`
		B  []byte       `cql:"b,stream=ByteSlice"`
		V  []byte       `cql:"v,stream=VarintBytes"`
		C  TimeOfDay    `cql:"c,stream=TimeOfDay"`
		N  int          `cql:"n,stream=Int"`
		Ns []string     `cql:"ns,stream=String"`
	}
	columns := NewColumns(
		ColumnSpec{Name: "d", Type: DecimalType}, ColumnSpec{Name: "p", Type: DecimalType},
		ColumnSpec{Name: "t", Type: TextType}, ColumnSpec{Name: "b", Type: BlobType},
		ColumnSpec{Name: "v", Type: VarintType}, ColumnSpec{Name: "c", Type: TimeType},
		ColumnSpec{Name: "n", Type: BigIntType}, ColumnSpec{Name: "ns", Type: ListType(TextType)},
	)
	if _, err := StreamRowOf[row]().Compile(columns); err != nil {
		t.Fatal(err)
	}
	type textAlias struct {
		F []byte `cql:"f,stream=Text"`
	}
	type decimalValue struct {
		F Decimal `cql:"f,stream=DecimalValue"`
	}
	type timeAlias struct {
		F TimeOfDay `cql:"f,stream=Time"`
	}
	type inet struct {
		F []byte `cql:"f,stream=Inet"`
	}
	type bogus struct {
		F int32 `cql:"f,stream=Bogus"`
	}
	for name, err := range map[string]error{
		"StreamRowOf Text":         mappingErr(StreamRowOf[textAlias]()),
		"StreamRowOf DecimalValue": mappingErr(StreamRowOf[decimalValue]()),
		"StreamRowOf Time":         mappingErr(StreamRowOf[timeAlias]()),
		"StreamRowOf Inet":         mappingErr(StreamRowOf[inet]()),
		"RowOf Bogus":              mappingErr(RowOf[bogus]()),
		"ParamsOf Bogus":           mappingErr(ParamsOf[bogus]()),
		"CodecOf Bogus":            func() error { return CheckMapping(CodecOf[bogus]()) }(),
	} {
		if err == nil || !strings.Contains(err.Error(), "is not a built-in stream decoder") {
			t.Errorf("%s: %v", name, err)
		}
	}
	// A Go expression is cmd/cqlgen's; RowOf does not evaluate it.
	type expression struct {
		F int32 `cql:"f,stream=geo.PointStream"`
	}
	if err := mappingErr(RowOf[expression]()); err != nil {
		t.Fatal(err)
	}

	// stream=Decimal decodes a cql.Decimal.
	type dec struct {
		D Decimal `cql:"d,stream=Decimal"`
	}
	cols := NewColumns(ColumnSpec{Name: "d", Type: DecimalType})
	want := dec{D: CodecTestMust(ParseDecimal("3.14"))}
	data := chainBytes(t, encodeTestParams(t, cols, ParamsOf[dec](), want))
	var got dec
	if err := streamDecodeGrowing(t, cols, StreamRowOf[dec](), data, &got); err != nil {
		t.Fatal(err)
	}
	if got.D.String() != "3.14" {
		t.Fatalf("decoded %v", got.D)
	}
}

// TestStreamRowOfCodecTags checks that StreamRowOf reads a field's `codec=`
// tag as the `stream=` tag of the same decoder, and rejects any other.
func TestStreamRowOfCodecTags(t *testing.T) {
	type set struct {
		V []int32 `cql:"v,codec=SetCodec"`
	}
	list := NewColumns(ColumnSpec{Name: "v", Type: ListType(IntType)})
	if _, err := RowOf[set]().Compile(list); err == nil {
		t.Fatal("RowOf accepted codec=SetCodec for a list")
	}
	if _, err := StreamRowOf[set]().Compile(list); err == nil {
		t.Fatal("StreamRowOf accepted codec=SetCodec for a list")
	}
	setCols := NewColumns(ColumnSpec{Name: "v", Type: SetType(IntType)})
	data := chainBytes(t, encodeTestParams(t, setCols, ParamsOf[set](), set{V: []int32{1, 2}}))
	var got set
	if err := streamDecodeGrowing(t, setCols, StreamRowOf[set](), data, &got); err != nil {
		t.Fatal(err)
	}
	if len(got.V) != 2 || got.V[1] != 2 {
		t.Fatalf("decoded %v", got.V)
	}

	type leaves struct {
		S  string            `cql:"s,codec=StringCodec"`
		Ss []string          `cql:"ss,codec=StringCodec"`
		M  map[string]string `cql:"m,codec=StringCodec"`
		B  []byte            `cql:"b,codec=ByteSliceCodec"`
		N  Nullable[int64]   `cql:"n,codec=Int64Codec"`
	}
	cols := NewColumns(
		ColumnSpec{Name: "s", Type: TextType}, ColumnSpec{Name: "ss", Type: ListType(TextType)},
		ColumnSpec{Name: "m", Type: MapType(TextType, TextType)}, ColumnSpec{Name: "b", Type: BlobType},
		ColumnSpec{Name: "n", Type: BigIntType},
	)
	in := leaves{S: "s", Ss: []string{"a", "b"}, M: map[string]string{"k": "v"}, B: []byte{1}, N: Nullable[int64]{Value: 5, Valid: true}}
	data = chainBytes(t, encodeTestParams(t, cols, ParamsOf[leaves](), in))
	var out leaves
	if err := streamDecodeGrowing(t, cols, StreamRowOf[leaves](), data, &out); err != nil {
		t.Fatal(err)
	}
	if out.S != "s" || len(out.Ss) != 2 || out.M["k"] != "v" || len(out.B) != 1 || out.N != in.N {
		t.Fatalf("decoded %+v", out)
	}

	type expression struct {
		P int32 `cql:"p,codec=geo.Point"`
	}
	err := mappingErr(StreamRowOf[expression]())
	if err == nil || !strings.Contains(err.Error(), "stream=") || !strings.Contains(err.Error(), "WithStreamDecoder") {
		t.Fatalf("a Go-expression codec tag: %v", err)
	}
	if err := mappingErr(StreamRowOf[expression](WithStreamDecoder(StreamInt32))); err != nil {
		t.Fatalf("a Go-expression codec tag with WithStreamDecoder: %v", err)
	}
	type unknown struct {
		P int32 `cql:"p,codec=Bogus,stream=Int32"`
	}
	if err := mappingErr(StreamRowOf[unknown]()); err == nil || !strings.Contains(err.Error(), `"Bogus"`) {
		t.Fatalf("an unknown codec name: %v", err)
	}
	type named struct {
		P int32 `cql:"p,codec=myInt,stream=Int32"`
	}
	group := Types(WithNamedCodec("myInt", Int32Codec))
	if err := mappingErr(StreamRowOf[named](group)); err != nil {
		t.Fatalf("a WithNamedCodec name in a Types group: %v", err)
	}
	if err := mappingErr(StreamRowOf[named]()); err == nil {
		t.Fatal("a codec name nothing gives")
	}
	type both struct {
		V []int32 `cql:"v,codec=geo.Ints,stream=Set"`
	}
	if err := mappingErr(StreamRowOf[both]()); err != nil {
		t.Fatalf("a stream tag beside a Go-expression codec tag: %v", err)
	}
}

// TestStreamRowOfCommonTypes checks that StreamRowOf maps int and arrays as
// RowOf does, and names the field type to use for Varint, *big.Int, Text,
// Bytes and Pair.
func TestStreamRowOfCommonTypes(t *testing.T) {
	type row struct {
		N   int
		Ns  []int
		ID  [16]byte
		Arr [3]int32
		Sub [2][16]byte
	}
	cols := NewColumns(
		ColumnSpec{Name: "n", Type: BigIntType}, ColumnSpec{Name: "ns", Type: ListType(IntType)},
		ColumnSpec{Name: "id", Type: TimeUUIDType}, ColumnSpec{Name: "arr", Type: VectorType(IntType, 3)},
		ColumnSpec{Name: "sub", Type: ListType(UUIDType)},
	)
	u := CodecTestMust(ParseUUID("01020304-0506-4708-890a-0b0c0d0e0f10"))
	tu := CodecTestMust(ParseTimeUUID("979d6000-d9d9-11f1-81eb-687a64797d5e"))
	in := row{N: -7, Ns: []int{1, 2}, ID: tu, Arr: [3]int32{4, 5, 6}, Sub: [2][16]byte{u, u}}
	data := chainBytes(t, encodeTestParams(t, cols, ParamsOf[row](), in))
	var got row
	if err := streamDecodeGrowing(t, cols, StreamRowOf[row](), data, &got); err != nil {
		t.Fatal(err)
	}
	if got.N != -7 || got.ID != tu || got.Arr != in.Arr || got.Sub != in.Sub || len(got.Ns) != 2 || got.Ns[1] != 2 {
		t.Fatalf("decoded %+v", got)
	}

	type short struct{ Arr [2]int32 }
	shortCols := NewColumns(ColumnSpec{Name: "arr", Type: ListType(IntType)})
	type source struct{ Arr []int32 }
	data = chainBytes(t, encodeTestParams(t, shortCols, ParamsOf[source](), source{Arr: []int32{1, 2, 3}}))
	var dst short
	if err := streamDecodeGrowing(t, shortCols, StreamRowOf[short](), data, &dst); err == nil || !strings.Contains(err.Error(), "needs 2") {
		t.Fatalf("an array of the wrong length: %v", err)
	}

	type varint struct{ V Varint }
	type bigInt struct{ V *big.Int }
	type text struct{ V Text }
	type blob struct{ V Bytes }
	type pair struct{ V Pair[int32, string] }
	for name, c := range map[string]struct {
		err  error
		hint string
	}{
		"Varint":   {mappingErr(StreamRowOf[varint]()), "stream=VarintBytes"},
		"*big.Int": {mappingErr(StreamRowOf[bigInt]()), "stream=VarintBytes"},
		"Text":     {mappingErr(StreamRowOf[text]()), "string field"},
		"Bytes":    {mappingErr(StreamRowOf[blob]()), "[]byte field"},
		"Pair":     {mappingErr(StreamRowOf[pair]()), "struct of two fields"},
	} {
		if c.err == nil || !strings.Contains(c.err.Error(), c.hint) || strings.Contains(c.err.Error(), "StreamDecoder[") {
			t.Errorf("%s: %v", name, c.err)
		}
	}
}

// TestStreamInt checks StreamInt, which decodes bigint and counter, and
// widens the narrower integers, into int.
func TestStreamInt(t *testing.T) {
	for _, typ := range []DataType{BigIntType, CounterType, IntType, TinyIntType} {
		if _, err := StreamInt.Compile(typ); err != nil {
			t.Errorf("%s: %v", typ, err)
		}
	}
	if _, err := StreamInt.Compile(TextType); err == nil {
		t.Error("text compiled")
	}
	type row struct {
		N int `cql:"n,notnull"`
	}
	cols := NewColumns(ColumnSpec{Name: "n", Type: SmallIntType})
	type source struct {
		N int16 `cql:"n"`
	}
	data := chainBytes(t, encodeTestParams(t, cols, ParamsOf[source](), source{N: -300}))
	var got row
	if err := streamDecodeGrowing(t, cols, StreamRowOf[row](), data, &got); err != nil {
		t.Fatal(err)
	}
	if got.N != -300 {
		t.Fatalf("decoded %d", got.N)
	}
}

type sixteenthAddress struct {
	Street string
	Zip    int32
}

var sixteenthAddressCodec = CodecOf[sixteenthAddress](UDTName("", "sixteenth_address"))

func (sixteenthAddress) CQLCodec() Codec[sixteenthAddress] { return sixteenthAddressCodec }

// TestStreamCQLCodecUDT checks that StreamRowOf's error for a UDT struct
// with a CQLCodec method spells the decoder that streams it, and that the
// decoder works, also inside a derived type.
func TestStreamCQLCodecUDT(t *testing.T) {
	type row struct {
		Home   sixteenthAddress
		Others map[string][]sixteenthAddress
	}
	err := mappingErr(StreamRowOf[row]())
	want := `cql.WithStreamDecoder(cql.StreamUDT(cql.StreamRowOf[sixteenthAddress](), cql.UDTName("", "sixteenth_address")))`
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("error %v does not contain %s", err, want)
	}
	udt := UDTType("ks", "sixteenth_address", ColumnSpec{Name: "street", Type: TextType}, ColumnSpec{Name: "zip", Type: IntType})
	cols := NewColumns(ColumnSpec{Name: "home", Type: udt}, ColumnSpec{Name: "others", Type: MapType(TextType, ListType(udt))})
	in := row{Home: sixteenthAddress{Street: "Main", Zip: 1}, Others: map[string][]sixteenthAddress{"w": {{Street: "Side", Zip: 2}}}}
	data := chainBytes(t, encodeTestParams(t, cols, ParamsOf[row](), in))
	var got row
	stream := WithStreamDecoder(StreamUDT(StreamRowOf[sixteenthAddress](), UDTName("", "sixteenth_address")))
	if err := streamDecodeGrowing(t, cols, StreamRowOf[row](stream), data, &got); err != nil {
		t.Fatal(err)
	}
	if got.Home != in.Home || len(got.Others["w"]) != 1 || got.Others["w"][0] != in.Others["w"][0] {
		t.Fatalf("decoded %+v", got)
	}
}

// TestByPositionRejectsLenientOptions checks that ByPosition rejects
// IgnoreUnknownFields and AllowMissingFields, which it cannot apply, and
// that CodecOf rejects NullAsError with UDTName, where it changes nothing.
func TestByPositionRejectsLenientOptions(t *testing.T) {
	type row struct{ A, B int32 }
	for name, err := range map[string]error{
		"RowOf IgnoreUnknownFields":       mappingErr(RowOf[row](ByPosition(), IgnoreUnknownFields())),
		"RowOf AllowMissingFields":        mappingErr(RowOf[row](ByPosition(), AllowMissingFields())),
		"ParamsOf AllowMissingFields":     mappingErr(ParamsOf[row](AllowMissingFields(), ByPosition())),
		"StreamRowOf IgnoreUnknownFields": mappingErr(StreamRowOf[row](ByPosition(), IgnoreUnknownFields())),
	} {
		var verr *ValidationError
		if !errors.As(err, &verr) || !strings.Contains(err.Error(), "ByPosition") {
			t.Errorf("%s: %v", name, err)
		}
	}
	if err := mappingErr(RowOf[row](IgnoreUnknownFields())); err != nil {
		t.Fatal(err)
	}

	err := CheckMapping(CodecOf[row](UDTName("ks", "u"), NullAsError()))
	var verr *ValidationError
	if !errors.As(err, &verr) || verr.Field != "NullAsError" {
		t.Fatalf("CodecOf with UDTName and NullAsError: %v", err)
	}
	if err := CheckMapping(CodecOf[row](NullAsError())); err != nil {
		t.Fatalf("CodecOf with NullAsError for a tuple: %v", err)
	}
	if err := mappingErr(OneColumnOf[row](UDTName("ks", "u"), NullAsError())); err != nil {
		t.Fatalf("OneColumnOf with UDTName and NullAsError: %v", err)
	}
}
