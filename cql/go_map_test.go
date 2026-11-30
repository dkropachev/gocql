// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"reflect"
	"strings"
	"testing"
	"unsafe"
)

func TestGoMapCodec(t *testing.T) {
	typ := MapType(TextType, BigIntType)
	codec := MapCodec(StringCodec, Int64Codec)
	reader := func(v encodedValue) ValueReader {
		return newValueReader(v.Type(), v.State(), bytesChain(v.Bytes()), bytesLease(v.Bytes()))
	}
	t.Run("RoundTrip", func(t *testing.T) {
		want := map[string]int64{"a": 1, "b": -2, "c": 3}
		encoded := CodecTestMust(encodeValueOwned(typ, codec, want))
		got := CodecTestMust(decodeValue(encoded, codec))
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
		// The bytes are a CQL map, whichever entry order Go chose.
		entries := CodecTestMust(decodeValue(encoded, MapEntriesCodec(StringCodec, Int64Codec)))
		if len(entries) != len(want) {
			t.Fatalf("entries %v", entries)
		}
		for _, e := range entries {
			if want[e.Key] != e.Value {
				t.Fatalf("entry %v", e)
			}
		}
	})
	t.Run("DuplicateKey", func(t *testing.T) {
		encoded := CodecTestMust(encodeValueOwned(typ, MapEntriesCodec(StringCodec, Int64Codec), []Entry[string, int64]{{"a", 1}, {"a", 2}}))
		if _, err := decodeValue(encoded, codec); err == nil || !strings.Contains(err.Error(), "repeats an earlier key") {
			t.Fatalf("duplicate key: %v", err)
		}
	})
	t.Run("DecodeIntoReusesMap", func(t *testing.T) {
		dst := map[string]int64{"stale": 9}
		before := reflect.ValueOf(dst).UnsafePointer()
		encoded := CodecTestMust(encodeValueOwned(typ, codec, map[string]int64{"fresh": 1}))
		if err := codec.(interface {
			DecodeInto(ValueReader, *map[string]int64) error
		}).DecodeInto(reader(encoded), &dst); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(dst, map[string]int64{"fresh": 1}) || reflect.ValueOf(dst).UnsafePointer() != before {
			t.Fatalf("dst %v was not cleared and reused", dst)
		}
		null := CodecTestMust(newEncodedValue(typ, CellNull, Bytes{}))
		if err := codec.(interface {
			DecodeInto(ValueReader, *map[string]int64) error
		}).DecodeInto(reader(null), &dst); err != nil || dst != nil {
			t.Fatalf("null: %v, %v", dst, err)
		}
		if m := CodecTestMust(decodeValue(null, codec)); m != nil {
			t.Fatalf("null decodes as %v", m)
		}
	})
	t.Run("TypeMismatch", func(t *testing.T) {
		if err := codec.CheckType(MapType(IntType, BigIntType)); err == nil {
			t.Fatal("int key accepted for a string key codec")
		}
		if err := codec.CheckType(ListType(TextType)); err == nil {
			t.Fatal("list accepted")
		}
	})
}

func TestGoMapStructMapping(t *testing.T) {
	// The erased fields read a map field as one pointer word.
	if unsafe.Sizeof(map[string]int64(nil)) != unsafe.Sizeof(unsafe.Pointer(nil)) {
		t.Fatal("a map value is not one pointer word")
	}
	type row struct {
		ID     int64
		Attrs  map[string]int64
		Blobs  map[UUID][]byte
		Skip   map[string]Text `cql:"-"`
		Hidden string          `cql:"-"`
	}
	text, bigint := TextType, BigIntType
	columns := NewColumns(
		ColumnSpec{Name: "id", Type: bigint},
		ColumnSpec{Name: "attrs", Type: MapType(text, bigint)},
		ColumnSpec{Name: "blobs", Type: MapType(UUIDType, BlobType)},
	)
	want := row{ID: 7, Attrs: map[string]int64{"x": 1, "y": 2}, Blobs: map[UUID][]byte{{1}: []byte("one")}}
	body := encodeTestParams(t, columns, MustParamsOf[row](), want)
	got := decodeTestRow(t, columns, MustRowOf[row](), body)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	rows := MustRowOf[row]()
	if clone := rows.Clone(got); !reflect.DeepEqual(clone, got) || reflect.ValueOf(clone.Attrs).UnsafePointer() == reflect.ValueOf(got.Attrs).UnsafePointer() {
		t.Fatalf("clone %+v shares or differs", clone)
	}
	plan := CodecTestMust(rows.Compile(columns))
	detached := got
	detachRowFor(plan, nil, &detached)
	if !reflect.DeepEqual(detached, want) {
		t.Fatalf("detached %+v", detached)
	}
	// A map's codec is derived from its key and value, so a map of borrowed
	// views maps too, and detaching it copies the views.
	type viewRow struct{ Views map[string]Text }
	if _, err := RowOf[viewRow](); err != nil {
		t.Fatal("reflection did not map a map of views:", err)
	}
}

// TestDirectionalMapAndPointerDecoders calls the methods of MapDecoder,
// PointerEncoder and PointerDecoder that a compiled plan does not: decoding
// into existing storage, NULL, Clone and the type check.
func TestDirectionalMapAndPointerDecoders(t *testing.T) {
	typ := MapType(TextType, BigIntType)
	reader := func(v encodedValue) ValueReader {
		return newValueReader(v.Type(), v.State(), bytesChain(v.Bytes()), bytesLease(v.Bytes()))
	}
	t.Run("MapDecoder", func(t *testing.T) {
		decoder := MapDecoder(Decoder[string](StringCodec), Decoder[int64](Int64Codec))
		into, ok := decoder.(interface {
			DecodeInto(ValueReader, *map[string]int64) error
		})
		if !ok {
			t.Fatal("MapDecoder has no DecodeInto")
		}
		dst := map[string]int64{"stale": 9}
		before := reflect.ValueOf(dst).UnsafePointer()
		encoded := CodecTestMust(encodeValueOwned(typ, MapCodec(StringCodec, Int64Codec), map[string]int64{"fresh": 1}))
		if err := into.DecodeInto(reader(encoded), &dst); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(dst, map[string]int64{"fresh": 1}) || reflect.ValueOf(dst).UnsafePointer() != before {
			t.Fatalf("dst %v was not cleared and reused", dst)
		}
		null, ok := decoder.(NullDecoder[map[string]int64])
		if !ok {
			t.Fatal("MapDecoder is not a NullDecoder")
		}
		if m, err := null.DecodeNull(typ); err != nil || m != nil {
			t.Fatalf("DecodeNull = %v, %v; want a nil map", m, err)
		}
		src := map[string]int64{"a": 1}
		clone := decoder.Clone(src)
		src["a"] = 2
		if !reflect.DeepEqual(clone, map[string]int64{"a": 1}) {
			t.Fatalf("Clone shares the map: %v", clone)
		}
		if decoder.Clone(nil) != nil {
			t.Fatal("Clone of a nil map is not nil")
		}
	})
	t.Run("PointerEncoder", func(t *testing.T) {
		encoder := PointerEncoder(Encoder[int32](Int32Codec))
		if err := encoder.CheckType(IntType); err != nil {
			t.Fatalf("CheckType(int) = %v", err)
		}
		if err := encoder.CheckType(TextType); err == nil {
			t.Fatal("PointerEncoder of an int32 encoder accepted text")
		}
		if err := PointerEncoder[int32](nil).CheckType(IntType); err == nil {
			t.Fatal("PointerEncoder accepted a nil encoder")
		}
	})
	t.Run("PointerDecoder", func(t *testing.T) {
		decoder := PointerDecoder(Decoder[int32](Int32Codec))
		null, ok := decoder.(NullDecoder[*int32])
		if !ok {
			t.Fatal("PointerDecoder is not a NullDecoder")
		}
		if p, err := null.DecodeNull(IntType); err != nil || p != nil {
			t.Fatalf("DecodeNull = %v, %v; want a nil pointer", p, err)
		}
		n := int32(7)
		clone := decoder.Clone(&n)
		if clone == nil || clone == &n || *clone != 7 {
			t.Fatalf("Clone(&7) = %v, want a new pointer to 7", clone)
		}
		if decoder.Clone(nil) != nil {
			t.Fatal("Clone of a nil pointer is not nil")
		}
	})
}
