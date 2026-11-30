/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements. See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership. The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package cql

import (
	"bytes"
	"encoding/hex"
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/scylladb/gocql/v2/internal/wire"
)

func TestContainer(t *testing.T) {
	t.Run("Clone", func(t *testing.T) {
		t.Run("FragmentAliasingAndLease", func(t *testing.T) {
			blob := rowTestType(t, KindBlob)
			list, _ := ListType(blob)
			payload := []byte("fragmented")
			encoded, err := encodeValueBorrowed(list, ListEncoder(ByteSliceCodec), [][]byte{payload})
			if err != nil {
				t.Fatal(err)
			}
			alias := false
			eachBytes(encoded.Bytes(), func(s wire.Span) error {
				if len(s.Bytes()) == len(payload) && &s.Bytes()[0] == &payload[0] {
					alias = true
				}
				return nil
			})
			if !alias {
				t.Fatal("container encoder copied borrowed payload")
			}
			body := encoded.Bytes().ownedBytes()
			spans := make([]wire.Span, len(body))
			for i := range body {
				spans[i] = wire.Borrow(body[i : i+1])
			}
			chain, _ := wire.NewChain(spans...)
			lease := wire.NewLease(chain, nil)
			leased, _ := newEncodedValue(list, CellPresent, bytesView(chain, wire.RefOf(lease)))
			sequence, err := DecodeValue(leased, ListDecoder(BytesViewCodec))
			if err != nil {
				t.Fatal(err)
			}
			clone := ListDecoder(BytesViewCodec).Clone(sequence)
			fragments := 0
			eachBytes(sequence[0], func(s wire.Span) error {
				if &s.Bytes()[0] != &body[8+fragments] {
					t.Error("fragment payload was copied")
				}
				fragments++
				return nil
			})
			if fragments != len(payload) {
				t.Fatalf("got %d fragments, want %d", fragments, len(payload))
			}
			lease.Release()
			if err := checkBytesAlive(sequence[0]); !errors.Is(err, ErrReleased) {
				t.Fatalf("released element: %v", err)
			}
			if string(clone[0].ownedBytes()) != "fragmented" {
				t.Fatal("detached clone failed")
			}
			owned, err := EncodeValue(list, ListEncoder(ByteSliceCodec), [][]byte{payload})
			if err != nil {
				t.Fatal(err)
			}
			payload[0] = 'X'
			if got := owned.Bytes().ownedBytes(); string(got[8:]) != "fragmented" {
				t.Fatal("owned collection retained source")
			}
		})
	})
	t.Run("Detach", func(t *testing.T) {
		text, blob := FoundationScalar(t, KindText), FoundationScalar(t, KindBlob)
		tuple := CodecTestMust(TupleType(text, blob))
		list := CodecTestMust(ListType(tuple))
		encoder := ListEncoder(TupleEncoder(PairParams(OneParam(StringCodec), OneParam(ByteSliceCodec))))
		encoded := CodecTestMust(encodeValueBorrowed(list, encoder, []Pair[string, []byte]{{"one", []byte("blob")}, {"two", []byte("more")}}))
		lease := wire.NewLease(bytesChain(encoded.body), nil)
		borrowed := EncodedValue{typ: list, state: CellPresent, body: bytesView(bytesChain(encoded.body), wire.RefOf(lease))}
		decoder := ListDecoder(TupleDecoder(PairRows(OneColumn(TextViewCodec), OneColumn(BytesViewCodec))))
		seq := CodecTestMust(DecodeValue(borrowed, decoder))
		values := decoder.Clone(seq)
		dynamic := CodecTestMust(DynamicCodec.Decode(valueReaderFromLease(list, CellPresent, bytesChain(encoded.body), lease)))
		dynamicValues := dynamicTestDetach(dynamic.Elements(), cloneValue)
		lease.Release()
		if values[0].First.string() != "one" || !bytes.Equal(values[1].Second.ownedBytes(), []byte("more")) {
			t.Fatal("typed Clone retained lease")
		}
		fields := dynamicTestDetach(dynamicValues[0].Fields(), cloneField)
		txt := CodecTestMust(fields[0].Value.TextView())
		if txt.string() != "one" {
			t.Fatal("dynamic Clone retained lease")
		}
		// Input-side dynamic values borrow caller arrays too; Clone detaches them.
		payload := []byte("input")
		value := CodecTestMust(ListValue(blob, BlobValue(payload)))
		input := dynamicTestDetach(value.Elements(), cloneValue)
		payload[0] = 'X'
		b := CodecTestMust(input[0].BytesView())
		if string(b.ownedBytes()) != "input" {
			t.Fatal("input-side Clone did not detach")
		}
	})
	t.Run("Compile", func(t *testing.T) {
		t.Run("ChecksOnceConcurrently", func(t *testing.T) {
			var checks atomic.Int64
			list, _ := ListType(rowTestType(t, KindInt))
			columns := NewColumns(ColumnSpec{Name: "items", Type: list})
			codec := OneColumn(ListDecoder(containerCheckedInt{checks: &checks}))
			plan, err := codec.Compile(columns)
			if err != nil {
				t.Fatal(err)
			}
			chain := encodeTestParams(t, columns, OneParam(ListEncoder(Int32Codec)), []int32{1, 2, 3})
			var group sync.WaitGroup
			for range 16 {
				group.Add(1)
				go func() {
					defer group.Done()
					for range 30 {
						sequence, err := decodeRow(plan, newRowReader(columns, chain, nil))
						if err != nil {
							t.Error(err)
							return
						}
						values := sequence
						if len(values) != 3 || values[2] != 3 {
							t.Errorf("decode values=%v", values)
							return
						}
					}
				}()
			}
			group.Wait()
			if checks.Load() != 1 {
				t.Fatalf("nested metadata checked %d times", checks.Load())
			}
		})
	})
	t.Run("Decode", func(t *testing.T) {
		t.Run("ElementFailureIsEager", func(t *testing.T) {
			list, _ := ListType(rowTestType(t, KindInt))
			// Valid enclosing frames, but the second integer body is too short.
			body, _ := hex.DecodeString("00000002000000040000000700000003010203")
			values, err := DecodeValue(containerValue(t, list, body), ListDecoder(Int32Codec))
			if err == nil || values != nil {
				t.Fatalf("malformed collection exposed partial values: %v, %v", values, err)
			}
		})
		t.Run("StrictEnclosingFraming", func(t *testing.T) {
			integer := rowTestType(t, KindInt)
			list, _ := ListType(integer)
			set, _ := SetType(integer)
			mapType, _ := MapType(integer, integer)
			for _, test := range []struct {
				typ      DataType
				validate func(EncodedValue) error
			}{
				{list, func(v EncodedValue) error { _, e := DecodeValue(v, ListDecoder(Int32Codec)); return e }},
				{set, func(v EncodedValue) error { _, e := DecodeValue(v, SetDecoder(Int32Codec)); return e }},
				{mapType, func(v EncodedValue) error {
					_, e := DecodeValue(v, MapEntriesDecoder(Int32Codec, Int32Codec))
					return e
				}},
			} {
				for _, bad := range []string{"", "000000", "ffffffff", "7fffffff", "000000010000000401", "00000001ffffffff", "00000001fffffffe", "00000001fffffffd", "0000000000"} {
					body, _ := hex.DecodeString(bad)
					if err := test.validate(containerValue(t, test.typ, body)); err == nil {
						t.Fatalf("%s accepted %s", test.typ, bad)
					}
				}
				null, _ := newEncodedValue(test.typ, CellNull, Bytes{})
				if err := test.validate(null); err != nil {
					t.Fatalf("%s rejected null collection: %v", test.typ, err)
				}
				if err := test.validate(containerValue(t, test.typ, []byte{0, 0, 0, 0})); err != nil {
					t.Fatalf("empty collection rejected: %v", err)
				}
			}
			encoded, err := encodeValueBorrowed(list, ListEncoder(Int32Codec), nil)
			if err != nil || encoded.State() != CellNull {
				t.Fatalf("nil slice must encode NULL: %v", err)
			}
			encoded, err = encodeValueBorrowed(list, ListEncoder(Int32Codec), []int32{})
			if err != nil || !bytes.Equal(encoded.Bytes().ownedBytes(), []byte{0, 0, 0, 0}) {
				t.Fatalf("empty slice must encode empty: %v", err)
			}
			if _, err := encodeValueBorrowed(list, ListEncoder(NullableEncoder(Int32Codec)), []Nullable[int32]{{}}); err == nil {
				t.Fatal("null collection member accepted")
			}
			if _, err := encodeValueBorrowed(list, ListEncoder(BindEncoder(Int32Codec)), []BindValue[int32]{BindUnset[int32]()}); err == nil {
				t.Fatal("unset collection member accepted")
			}
		})
	})
	t.Run("Golden", func(t *testing.T) {
		integer := rowTestType(t, KindInt)
		list, _ := ListType(integer)
		set, _ := SetType(integer)
		vector, _ := VectorType(integer, 2)
		for _, test := range []struct {
			typ    DataType
			enc    Encoder[[]int32]
			dec    Decoder[[]int32]
			golden string
		}{
			{list, ListEncoder(Int32Codec), ListDecoder(Int32Codec), "00000002000000040000000100000004ffffffff"},
			{set, SetEncoder(Int32Codec), SetDecoder(Int32Codec), "00000002000000040000000100000004ffffffff"},
			{vector, VectorEncoder(Int32Codec), VectorDecoder(Int32Codec), "00000001ffffffff"},
		} {
			encoded := containerGolden(t, test.typ, test.enc, []int32{1, -1}, test.golden)
			sequence, err := DecodeValue(encoded, test.dec)
			if err != nil {
				t.Fatal(err)
			}
			values := sequence
			if !reflect.DeepEqual(values, []int32{1, -1}) {
				t.Fatalf("values=%v", values)
			}
		}
		text := rowTestType(t, KindText)
		blob := rowTestType(t, KindBlob)
		mapType, _ := MapType(text, blob)
		encoded := containerGolden(t, mapType, MapEntriesEncoder(StringCodec, ByteSliceCodec), []Entry[string, []byte]{{"x", []byte("y")}}, "0000000100000001780000000179")
		mapping, err := DecodeValue(encoded, MapEntriesDecoder(TextViewCodec, BytesViewCodec))
		if err != nil {
			t.Fatal(err)
		}
		entries := mapping
		if len(entries) != 1 || entries[0].Key.string() != "x" || string(entries[0].Value.ownedBytes()) != "y" {
			t.Fatalf("entries=%v", entries)
		}
		tiny, _ := VectorType(rowTestType(t, KindTinyInt), 2)
		containerGolden(t, tiny, VectorEncoder(Int8Codec), []int8{1, -1}, "010101ff")
		texts, _ := VectorType(text, 2)
		encoded = containerGolden(t, texts, VectorEncoder(StringCodec), []string{"", "é"}, "0002c3a9")
		strings, err := DecodeValue(encoded, VectorDecoder(TextViewCodec))
		if err != nil {
			t.Fatal(err)
		}
		stringsValues := strings
		if stringsValues[0].string() != "" || stringsValues[1].string() != "é" {
			t.Fatalf("variable vector: %v", stringsValues)
		}
		nested, _ := VectorType(vector, 2)
		encoded = containerGolden(t, nested, VectorEncoder(VectorEncoder(Int32Codec)), [][]int32{{1, 2}, {3, 4}}, "00000001000000020000000300000004")
		outer, err := DecodeValue(encoded, VectorDecoder(VectorDecoder(Int32Codec)))
		if err != nil {
			t.Fatal(err)
		}
		for i, inner := range outer {
			n := int32(2*i + 1)
			if !reflect.DeepEqual(inner, []int32{n, n + 1}) {
				t.Fatalf("nested vector=%v", inner)
			}
		}
	})

	t.Run("Vector", func(t *testing.T) {
		t.Run("StrictDimensionsAndLengths", func(t *testing.T) {
			integer := rowTestType(t, KindInt)
			vector, _ := VectorType(integer, 2)
			for _, bad := range [][]byte{nil, {0, 0, 0, 1}, make([]byte, 7), make([]byte, 9)} {
				if _, err := DecodeValue(containerValue(t, vector, bad), VectorDecoder(NullableDecoder(Int32Codec))); err == nil {
					t.Fatalf("short/surplus vector accepted: %x", bad)
				}
			}
			if _, err := encodeValueBorrowed(vector, VectorEncoder(Int32Codec), []int32{1}); err == nil {
				t.Fatal("short vector encoded")
			}
			if _, err := encodeValueBorrowed(vector, VectorEncoder(NullableEncoder(Int32Codec)), []Nullable[int32]{{}, {}}); err == nil {
				t.Fatal("null vector member encoded")
			}
			text := rowTestType(t, KindText)
			texts, _ := VectorType(text, 1)
			for _, bad := range []string{"", "02ff", "8000", "ff0000000000000000", "f080000000", "0000"} {
				body, _ := hex.DecodeString(bad)
				if _, err := DecodeValue(containerValue(t, texts, body), VectorDecoder(TextViewCodec)); err == nil {
					t.Fatalf("bad vint/length accepted: %s", bad)
				}
			}
			empty, err := DecodeValue(containerValue(t, texts, []byte{0}), VectorDecoder(TextViewCodec))
			if err != nil {
				t.Fatal(err)
			}
			values := empty
			if len(values) != 1 || values[0].string() != "" {
				t.Fatalf("final zero length must stay present: %v", values)
			}
			huge, _ := VectorType(integer, 65535)
			huge, _ = VectorType(huge, 65535)
			if err := VectorDecoder(VectorDecoder(Int32Codec)).CheckType(huge); err == nil {
				t.Fatal("overflowing vector width accepted")
			}
		})
		t.Run("VariablePayloadBorrowingAndOwnedDetach", func(t *testing.T) {
			vector, _ := VectorType(rowTestType(t, KindBlob), 2)
			payload := bytes.Repeat([]byte{'x'}, 128)
			input := [][]byte{payload, {}}
			borrowed, err := encodeValueBorrowed(vector, VectorEncoder(ByteSliceCodec), input)
			if err != nil {
				t.Fatal(err)
			}
			data := borrowed.Bytes().ownedBytes()
			if len(data) != 131 || data[0] != 0x80 || data[1] != 0x80 || data[130] != 0 {
				t.Fatalf("unsigned vint body = %x", data)
			}
			alias := false
			eachBytes(borrowed.Bytes(), func(span wire.Span) error {
				if span.Len() == len(payload) && &span.Bytes()[0] == &payload[0] {
					alias = true
				}
				return nil
			})
			if !alias {
				t.Fatal("variable vector encoder gathered its payload")
			}
			owned, err := EncodeValue(vector, VectorEncoder(ByteSliceCodec), input)
			if err != nil {
				t.Fatal(err)
			}
			payload[0] = 'Y'
			if got := owned.Bytes().ownedBytes(); got[2] != 'x' {
				t.Fatal("owned vector retained borrowed payload")
			}
			// Every scalar and vint can straddle receive segments without gathering.
			spans := make([]wire.Span, len(data))
			for index := range data {
				spans[index] = wire.Borrow(data[index : index+1])
			}
			chain, _ := wire.NewChain(spans...)
			sequence, err := VectorDecoder(BytesViewCodec).Decode(valueReaderFromLease(vector, CellPresent, chain, nil))
			if err != nil {
				t.Fatal(err)
			}
			values := sequence
			if len(values) != 2 || values[0].Len() != 128 || values[1].Len() != 0 {
				t.Fatalf("segmented vector values=%v", values)
			}
		})
	})
}
