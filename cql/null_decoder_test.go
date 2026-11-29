// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"errors"
	"math/big"
	"net"
	"reflect"
	"testing"
)

// nullTestInt is a named int32, which CodecOf maps through reflection.
type nullTestInt int32

// checkDecodeNull asserts that dec implements NullDecoder[T] and that NULL
// of t decodes to want, or fails when wantErr is set.
func checkDecodeNull[T any](t *testing.T, dec any, typ DataType, want T, wantErr bool) {
	t.Helper()
	null, ok := dec.(NullDecoder[T])
	if !ok {
		t.Fatalf("%T does not implement NullDecoder[%s]", dec, reflect.TypeFor[T]())
	}
	got, err := null.DecodeNull(typ)
	if wantErr {
		if err == nil {
			t.Fatalf("DecodeNull(%s) = %#v, want an error", typ, got)
		}
		return
	}
	if err != nil {
		t.Fatalf("DecodeNull(%s): %v", typ, err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("DecodeNull(%s) = %#v, want %#v", typ, got, want)
	}
}

// TestDecodeNull runs DecodeNull of every null-aware decoder of the package
// and checks the value its doc comment promises.
func TestDecodeNull(t *testing.T) {
	listType := CodecTestMust(ListType(IntType))
	vectorType := CodecTestMust(VectorType(IntType, 2))
	mapType := CodecTestMust(MapType(TextType, IntType))
	cases := []struct {
		name string
		run  func(*testing.T)
	}{
		{"Nullable", func(t *testing.T) {
			checkDecodeNull(t, NullableDecoder(Decoder[int32](Int32Codec)), IntType, Nullable[int32]{}, false)
		}},
		{"Pointer", func(t *testing.T) {
			checkDecodeNull(t, PointerCodec(Int32Codec), IntType, (*int32)(nil), false)
		}},
		{"ListDecoder", func(t *testing.T) {
			checkDecodeNull(t, ListDecoder(Decoder[int32](Int32Codec)), listType, []int32(nil), false)
		}},
		{"VectorDecoder", func(t *testing.T) {
			checkDecodeNull(t, VectorDecoder(Decoder[int32](Int32Codec)), vectorType, []int32(nil), true)
		}},
		{"ListCodec", func(t *testing.T) {
			checkDecodeNull(t, ListCodec(Int32Codec), listType, []int32(nil), false)
		}},
		{"VectorCodec", func(t *testing.T) {
			checkDecodeNull(t, VectorCodec(Int32Codec), vectorType, []int32(nil), true)
		}},
		{"MapEntriesDecoder", func(t *testing.T) {
			dec := MapEntriesDecoder(Decoder[string](StringCodec), Decoder[int32](Int32Codec))
			checkDecodeNull(t, dec, mapType, []Entry[string, int32](nil), false)
		}},
		{"MapEntriesCodec", func(t *testing.T) {
			checkDecodeNull(t, MapEntriesCodec(StringCodec, Int32Codec), mapType, []Entry[string, int32](nil), false)
		}},
		{"MapCodec", func(t *testing.T) {
			checkDecodeNull(t, MapCodec(StringCodec, Int32Codec), mapType, map[string]int32(nil), false)
		}},
		{"DynamicCodec", func(t *testing.T) {
			checkDecodeNull(t, DynamicCodec, IntType, CodecTestMust(DynamicCodec.Decode(nullReader(IntType))), false)
			v := CodecTestMust(DynamicCodec.(NullDecoder[Value]).DecodeNull(IntType))
			if !v.IsNull() || !v.Type().Equal(IntType) {
				t.Fatalf("NULL Value: null=%v type=%s", v.IsNull(), v.Type())
			}
		}},
		{"CompiledDynamic", func(t *testing.T) {
			dec := CodecTestMust(compileValueDecoder(Decoder[Value](DynamicCodec), IntType))
			if _, ok := dec.(checkedDynamicDecoder); !ok {
				t.Fatalf("compiled DynamicCodec is %T", dec)
			}
			v := CodecTestMust(dec.(NullDecoder[Value]).DecodeNull(IntType))
			if !v.IsNull() || !v.Type().Equal(IntType) {
				t.Fatalf("NULL Value: null=%v type=%s", v.IsNull(), v.Type())
			}
			if _, err := dec.(NullDecoder[Value]).DecodeNull(TextType); err == nil {
				t.Fatal("DecodeNull of another type: no error")
			}
		}},
		{"ByteSlice", func(t *testing.T) {
			checkDecodeNull(t, ByteSliceCodec, BlobType, []byte(nil), false)
		}},
		{"ConvertCodec", func(t *testing.T) {
			codec := ConvertCodec(PointerCodec(Int32Codec),
				func(v string) (*int32, error) { return nil, nil },
				func(v *int32) (string, error) {
					if v == nil {
						return "null", nil
					}
					return "set", nil
				})
			checkDecodeNull(t, codec, IntType, "null", false)
			strict := ConvertDecoder(Decoder[int32](Int32Codec), func(v int32) (string, error) { return "x", nil })
			if _, err := strict.(NullDecoder[string]).DecodeNull(IntType); !errors.Is(err, ErrNull) {
				t.Fatalf("ConvertDecoder of a non-null base: %v", err)
			}
		}},
		{"MaybeEmpty", func(t *testing.T) {
			checkDecodeNull(t, MaybeEmptyCodec(PointerCodec(Int32Codec)), IntType, MaybeEmpty[*int32]{}, false)
		}},
		{"CodecOfPointer", func(t *testing.T) {
			checkDecodeNull(t, MustCodecOf[*int32](), IntType, (*int32)(nil), false)
		}},
		{"CodecOfNullable", func(t *testing.T) {
			checkDecodeNull(t, MustCodecOf[Nullable[int32]](), IntType, Nullable[int32]{}, false)
		}},
		{"CodecOfSlice", func(t *testing.T) {
			checkDecodeNull(t, MustCodecOf[[]int32](), listType, []int32(nil), false)
		}},
		{"CodecOfScalar", func(t *testing.T) {
			codec := MustCodecOf[nullTestInt]()
			if _, ok := codec.(derivedCodec[nullTestInt]); !ok {
				t.Fatalf("CodecOf[nullTestInt] is %T", codec)
			}
			_, err := codec.(NullDecoder[nullTestInt]).DecodeNull(IntType)
			if !errors.Is(err, ErrNull) {
				t.Fatalf("CodecOf[nullTestInt] NULL: %v", err)
			}
		}},
		{"VarintBigInt", func(t *testing.T) {
			checkDecodeNull(t, VarintBigIntCodec, VarintType, (*big.Int)(nil), false)
		}},
		{"InetIP", func(t *testing.T) {
			checkDecodeNull(t, InetIPCodec, InetType, net.IP(nil), false)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, tc.run)
	}
}

// TestNullCheckedDecoder runs the methods of the wrapper compileValueDecoder
// puts around an application decoder.
func TestNullCheckedDecoder(t *testing.T) {
	calls := 0
	aware := CodecTestMust(compileValueDecoder(Decoder[int](nullAwareDecoder{zeroingDecoder{&calls}}), IntType))
	if _, ok := aware.(nullCheckedDecoder[int]); !ok {
		t.Fatalf("compiled application decoder is %T", aware)
	}
	if err := aware.CheckType(IntType); err != nil {
		t.Fatalf("CheckType(int): %v", err)
	}
	if err := aware.CheckType(TextType); err == nil {
		t.Fatal("CheckType(text): no error")
	}
	if got := aware.Clone(5); got != 5 {
		t.Fatalf("Clone(5) = %d", got)
	}
	checkDecodeNull(t, aware, IntType, -1, false)

	strict := CodecTestMust(compileValueDecoder(Decoder[int](zeroingDecoder{&calls}), IntType))
	if _, err := strict.(NullDecoder[int]).DecodeNull(IntType); !errors.Is(err, ErrNull) {
		t.Fatalf("DecodeNull without NullDecoder: %v", err)
	}
	if calls != 0 {
		t.Fatalf("Decode called %d times", calls)
	}
}

// TestInetIPCodecMethods runs InetIPCodec's Clone and DecodeNull, and its
// stream plan's Compile, Reset and DecodeInto.
func TestInetIPCodecMethods(t *testing.T) {
	t.Run("Clone", func(t *testing.T) {
		if got := InetIPCodec.Clone(nil); got != nil {
			t.Fatalf("Clone(nil) = %#v", got)
		}
		ip := net.ParseIP("2001:db8::1")
		clone := InetIPCodec.Clone(ip)
		if !clone.Equal(ip) {
			t.Fatalf("Clone = %s, want %s", clone, ip)
		}
		clone[0] = 0
		if ip[0] != 0x20 {
			t.Fatal("Clone shares storage with its argument")
		}
	})
	t.Run("DecodeValue", func(t *testing.T) {
		ip := net.ParseIP("192.0.2.7").To4()
		got := CodecTestMust(DecodeValue(InetIPCodec, CodecTestMust(EncodeValue(InetType, InetIPCodec, ip))))
		if !got.Equal(ip) || len(got) != net.IPv4len {
			t.Fatalf("decoded %#v, want %#v", got, ip)
		}
		null := CodecTestMust(NewEncodedValue(InetType, CellNull, nil))
		if got := CodecTestMust(DecodeValue(InetIPCodec, null)); got != nil {
			t.Fatalf("NULL decoded as %#v", got)
		}
	})
	t.Run("Stream", func(t *testing.T) {
		if _, err := StreamInetIP.Compile(TextType); err == nil {
			t.Fatal("Compile(text): no error")
		}
		plan := CodecTestMust(StreamInetIP.Compile(InetType))
		dst := net.ParseIP("192.0.2.1")
		plan.Reset(&dst)
		if dst != nil {
			t.Fatalf("plan Reset left %#v", dst)
		}
		plan.Reset(nil)
		dst = net.ParseIP("192.0.2.1")
		StreamInetIP.Reset(&dst)
		if dst != nil {
			t.Fatalf("codec Reset left %#v", dst)
		}
		StreamInetIP.Reset(nil)

		for _, want := range []net.IP{net.ParseIP("2001:db8::1"), net.ParseIP("10.1.2.3").To4()} {
			data := streamEncodedFixture(t, InetType, InetIPCodec, want)
			for step := 1; step <= len(data); step++ {
				var got net.IP
				if err := StreamDecodeFixture(t, InetType, StreamInetIP, data, &got, step); err != nil {
					t.Fatalf("%s split %d: %v", want, step, err)
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("%s split %d: got %#v", want, step, got)
				}
			}
		}
		got := net.ParseIP("192.0.2.1")
		null := streamEncodedFixture(t, InetType, InetIPCodec, nil)
		if err := StreamDecodeFixture(t, InetType, StreamInetIP, null, &got, 1); err != nil {
			t.Fatalf("NULL: %v", err)
		}
		if got != nil {
			t.Fatalf("NULL streamed as %#v", got)
		}
	})
}

// TestScalarCodecClone runs Clone of the codec ScalarCodec returns.
func TestScalarCodecClone(t *testing.T) {
	codec := ScalarCodec([]Kind{KindInt},
		func(w *ValueWriter, v int) error { return Int32Codec.Encode(w, int32(v)) },
		func(b []byte) (int, error) { return len(b), nil })
	if got := codec.Clone(42); got != 42 {
		t.Fatalf("Clone(42) = %d", got)
	}
	if got := CodecTestMust(DecodeValue(codec, CodecTestMust(EncodeValue(IntType, codec, 9)))); got != 4 {
		t.Fatalf("decoded %d, want 4", got)
	}
}
