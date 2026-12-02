// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"errors"
	"fmt"
	"math"
	"math/big"
	"strings"
	"testing"
)

// TestCodecOfDeferredErr checks that CodecOf returns a codec for a type it
// cannot map, whose CheckType, ValueOf and ValueAs report the error, and
// that CheckMapping reports it and accepts a codec that maps.
func TestCodecOfDeferredErr(t *testing.T) {
	c := CodecOf[chan int]()
	if c == nil {
		t.Fatal("CodecOf returned nil")
	}
	want := CheckMapping(c)
	if want == nil {
		t.Fatal("CheckMapping: no error for chan int")
	}
	if err := c.CheckType(IntType); err == nil || err.Error() != want.Error() {
		t.Fatalf("CheckType = %v, want %v", err, want)
	}
	if err := ValueOf(IntType, c, nil).Err(); err == nil || !strings.Contains(err.Error(), want.Error()) {
		t.Fatalf("ValueOf.Err = %v, want %v", err, want)
	}
	if _, err := ValueAs(IntValue(1), c); err == nil || !strings.Contains(err.Error(), want.Error()) {
		t.Fatalf("ValueAs = %v, want %v", err, want)
	}
	if err := CheckMapping(CodecOf[[]int32]()); err != nil {
		t.Fatalf("CheckMapping of a codec that maps: %v", err)
	}
	if err := CheckMapping(Int64Codec); err != nil {
		t.Fatalf("CheckMapping of a built-in codec: %v", err)
	}
	var verr *ValidationError
	if err := CheckMapping(42); !errors.As(err, &verr) {
		t.Fatalf("CheckMapping(42) = %v", err)
	}
}

// TestCodecOfStrictNull checks that a CodecOf codec fails on NULL with an
// error matching ErrNull that names the Go type.
func TestCodecOfStrictNull(t *testing.T) {
	_, err := ValueAs(NullValueOf(BigIntType), CodecOf[int64]())
	if !errors.Is(err, ErrNull) || err.Error() != "gocql: cannot decode NULL bigint into int64" {
		t.Fatalf("NULL into int64: %v", err)
	}
	_, err = ValueAs(NullValueOf(TextType), TextViewCodec)
	if !errors.Is(err, ErrNull) || err.Error() != "gocql: cannot decode NULL text into cql.Text" {
		t.Fatalf("NULL into Text: %v", err)
	}
	if got := (nullCellError{kind: KindInt}).Error(); got != "gocql: cannot decode NULL int into a non-nullable value" {
		t.Fatalf("untyped NULL error: %q", got)
	}
}

// TestCodecTypeErrors checks that every built-in codec reports a column
// type it does not map as a ValidationError of Field "type", in one form.
func TestCodecTypeErrors(t *testing.T) {
	cases := map[string]struct {
		err  error
		want string
	}{
		"Int64Codec":      {Int64Codec.CheckType(TextType), "Int64Codec maps bigint, counter, tinyint, smallint, int, varint; column is text"},
		"Int32Codec":      {Int32Codec.CheckType(BigIntType), "Int32Codec maps int, tinyint, smallint, varint; column is bigint"},
		"BoolCodec":       {BoolCodec.CheckType(IntType), "BoolCodec maps boolean; column is int"},
		"UUIDCodec":       {UUIDCodec.CheckType(TextType), "UUIDCodec maps uuid, timeuuid; column is text"},
		"VarintCodec":     {VarintCodec.CheckType(TextType), "VarintCodec maps varint, tinyint, smallint, int, bigint, counter; column is text"},
		"VarintBigInt":    {VarintBigIntCodec.CheckType(TextType), "VarintBigIntCodec maps varint, tinyint, smallint, int, bigint, counter; column is text"},
		"StringCodec":     {StringCodec.CheckType(IntType), "StringCodec maps text, ascii; column is int"},
		"TextViewCodec":   {TextViewCodec.CheckType(IntType), "TextViewCodec maps text, ascii; column is int"},
		"ByteSliceCodec":  {ByteSliceCodec.CheckType(IntType), "ByteSliceCodec maps blob, custom, text, ascii; column is int"},
		"IPCodec":         {IPCodec.CheckType(TextType), "IPCodec maps inet; column is text"},
		"ScalarCodec":     {ScalarCodec[int]([]Kind{KindInt}, func(*ValueWriter, int) error { return nil }, func(DataType, []byte) (int, error) { return 0, nil }).CheckType(TextType), "ScalarCodec maps int; column is text"},
		"ListCodec":       {ListCodec(Int32Codec).CheckType(SetType(IntType)), "ListCodec maps list; column is set<int>"},
		"SliceCodec":      {SliceCodec(Int32Codec).CheckType(IntType), "SliceCodec maps list, set, vector; column is int"},
		"MapCodec":        {MapCodec(StringCodec, Int32Codec).CheckType(ListType(IntType)), "MapCodec maps map; column is list<int>"},
		"TupleCodec":      {PairCodec(Int32Codec, Int32Codec).CheckType(IntType), "TupleCodec maps tuple; column is int"},
		"Derived int64":   {CodecOf[int64]().CheckType(TextType), "Int64Codec maps bigint, counter, tinyint, smallint, int, varint; column is text"},
		"Row scalar path": {checkScalarType(TextType, KindBigInt, KindCounter), "the bigint codec maps bigint, counter; column is text"},
	}
	for name, tc := range cases {
		var verr *ValidationError
		if !errors.As(tc.err, &verr) || verr.Field != "type" || verr.Err.Error() != tc.want {
			t.Errorf("%s: %v, want a type ValidationError %q", name, tc.err, tc.want)
		}
	}
}

// TestVarintIntegerKinds checks that VarintCodec, VarintBigIntCodec and
// Value.Varint read and write the integer kinds, range-checked on encode.
func TestVarintIntegerKinds(t *testing.T) {
	for _, tc := range []struct {
		typ      DataType
		min, max int64
	}{
		{TinyIntType, math.MinInt8, math.MaxInt8},
		{SmallIntType, math.MinInt16, math.MaxInt16},
		{IntType, math.MinInt32, math.MaxInt32},
		{BigIntType, math.MinInt64, math.MaxInt64},
		{CounterType, math.MinInt64, math.MaxInt64},
	} {
		for _, n := range []int64{tc.min, -1, 0, 1, tc.max} {
			v := ValueOf(tc.typ, VarintCodec, VarintFromInt64(n))
			if err := v.Err(); err != nil {
				t.Fatalf("%s %d: %v", tc.typ, n, err)
			}
			if got, err := v.Int64(); err != nil || got != n {
				t.Fatalf("%s %d: Int64 = %d, %v", tc.typ, n, got, err)
			}
			back, err := ValueAs(v, VarintCodec)
			if err != nil || back.String() != fmt.Sprint(n) {
				t.Fatalf("%s %d: ValueAs = %v, %v", tc.typ, n, back, err)
			}
			big, err := ValueAs(v, VarintBigIntCodec)
			if err != nil || big.Int64() != n {
				t.Fatalf("%s %d: VarintBigIntCodec = %v, %v", tc.typ, n, big, err)
			}
			if got, err := v.Varint(); err != nil || got.String() != fmt.Sprint(n) {
				t.Fatalf("%s %d: Value.Varint = %v, %v", tc.typ, n, got, err)
			}
		}
		if tc.max == math.MaxInt64 {
			continue
		}
		over := VarintFromInt64(tc.max + 1)
		var verr *ValidationError
		if err := ValueOf(tc.typ, VarintCodec, over).Err(); !errors.As(err, &verr) {
			t.Fatalf("%s: %s encoded: %v", tc.typ, over, err)
		}
		if err := ValueOf(tc.typ, VarintBigIntCodec, big.NewInt(tc.min-1)).Err(); !errors.As(err, &verr) {
			t.Fatalf("%s: %d encoded through big.Int: %v", tc.typ, tc.min-1, err)
		}
	}
	huge, err := ParseVarint("100000000000000000000")
	if err != nil {
		t.Fatal(err)
	}
	if err := ValueOf(BigIntType, VarintCodec, huge).Err(); err == nil {
		t.Fatal("a varint beyond int64 encoded as bigint")
	}
	if v, err := ValueAs(VarintValue(huge), VarintCodec); err != nil || v.String() != huge.String() {
		t.Fatalf("varint column: %v, %v", v, err)
	}
	if _, err := TextValue("x").Varint(); err == nil {
		t.Fatal("Value.Varint read text")
	}
	if v, err := ValueAs(NullValueOf(IntType), VarintBigIntCodec); err != nil || v != nil {
		t.Fatalf("NULL int through VarintBigIntCodec = %v, %v", v, err)
	}
	if err := ValueOf(IntType, VarintBigIntCodec, nil).Err(); err != nil {
		t.Fatalf("nil *big.Int into int: %v", err)
	}
}

// TestWrapperFormat checks that Nullable, BindValue and MaybeEmpty print as
// Option does.
func TestWrapperFormat(t *testing.T) {
	cases := []struct {
		format string
		value  any
		want   string
	}{
		{"%v", NonNull(5), "5"},
		{"%v", Nullable[int]{}, "null"},
		{"%q", Nullable[string]{}, `"null"`},
		{"%q", NonNull("a"), `"a"`},
		{"%03d", NonNull(7), "007"},
		{"%#v", NonNull("a"), `cql.NonNull("a")`},
		{"%#v", Nullable[int]{}, "cql.Nullable[int]{}"},
		{"%+v", struct{ N Nullable[int] }{}, "{N:null}"},
		{"%v", Bind(int32(3)), "3"},
		{"%v", BindNull[int32](), "null"},
		{"%v", BindUnset[int32](), "unset"},
		{"%q", BindUnset[string](), `"unset"`},
		{"%q", BindNull[string](), `"null"`},
		{"%#v", Bind("a"), `cql.Bind("a")`},
		{"%#v", BindNull[int32](), "cql.BindNull[int32]()"},
		{"%#v", BindUnset[UUID](), "cql.BindUnset[cql.UUID]()"},
		{"%v", MaybeEmpty[int32]{Value: 4}, "4"},
		{"%v", MaybeEmpty[int32]{Empty: true}, "empty"},
		{"%q", MaybeEmpty[string]{Empty: true}, `"empty"`},
		{"%#v", MaybeEmpty[int32]{Empty: true}, "cql.MaybeEmpty[int32]{Empty:true}"},
		{"%#v", MaybeEmpty[int32]{Value: 4}, "cql.MaybeEmpty[int32]{Value:4}"},
		{"%v", Some(2), "2"},
		{"%q", Option[int]{}, `"unset"`},
	}
	for _, tc := range cases {
		if got := fmt.Sprintf(tc.format, tc.value); got != tc.want {
			t.Errorf("Sprintf(%q, %T) = %q, want %q", tc.format, tc.value, got, tc.want)
		}
	}
}

// cloneMarker is StringCodec whose Clone marks the value, so a test sees
// whether a wrapper cloned what it decoded.
type cloneMarker struct{ Codec[string] }

func (cloneMarker) Clone(v string) string { return v + " (cloned)" }

// TestConvertDecoderClones checks that ConvertDecoder passes from a clone
// of what its base decodes, and ConvertCodec, which clones through to,
// does not.
func TestConvertDecoderClones(t *testing.T) {
	base := cloneMarker{StringCodec}
	identity := func(s string) (string, error) { return s, nil }
	got, err := ValueAs(TextValue("a"), ConvertDecoder[string](base, identity))
	if err != nil || got != "a (cloned)" {
		t.Fatalf("ConvertDecoder = %q, %v", got, err)
	}
	got, err = ValueAs(TextValue("a"), ConvertCodec[string](Codec[string](base), identity, identity))
	if err != nil || got != "a" {
		t.Fatalf("ConvertCodec = %q, %v", got, err)
	}
}

// TestBorrowTextUnchecked checks that BorrowText keeps any string and that
// encoding it checks the column's text rules.
func TestBorrowTextUnchecked(t *testing.T) {
	text := BorrowText("é")
	if fmt.Sprint(text) != "é" {
		t.Fatalf("BorrowText = %q", text)
	}
	if err := ValueOf(TextType, TextViewCodec, text).Err(); err != nil {
		t.Fatal(err)
	}
	if err := ValueOf(ASCIIType, TextViewCodec, text).Err(); err == nil {
		t.Fatal("non-ASCII text encoded as ascii")
	}
}
