// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"

	"github.com/scylladb/gocql/v2/internal/wire"
)

func TestValue(t *testing.T) {
	t.Run("BytesView", func(t *testing.T) {
		t.Run("Borrowed", func(t *testing.T) {
			first, second := []byte("ab"), []byte("cdef")
			chain := FoundationChain(t, first, second)
			released := 0
			lease := wire.NewLease(chain, func() { released++ })
			view := bytesView(chain, wire.RefOf(lease))
			slice, err := view.Slice(1, 4)
			if err != nil {
				t.Fatal(err)
			}
			if view.Len() != 6 || slice.Len() != 4 {
				t.Fatal("wrong view length")
			}
			var spans [][]byte
			if err := eachBytes(slice, func(s wire.Span) error { spans = append(spans, s.Bytes()); return nil }); err != nil {
				t.Fatal(err)
			}
			if len(spans) != 2 || &spans[0][0] != &first[1] || &spans[1][0] != &second[0] {
				t.Fatal("slice copied payload")
			}
			var out bytes.Buffer
			if n, err := slice.WriteTo(&out); err != nil || n != 4 || out.String() != "bcde" {
				t.Fatalf("WriteTo: %d %v %q", n, err, out.String())
			}
			short := make([]byte, 2)
			if n, err := slice.CopyTo(short); n != 2 || !errors.Is(err, io.ErrShortBuffer) || string(short) != "bc" {
				t.Fatalf("short copy: %d %v %q", n, err, short)
			}
			cloned := slice.Clone()
			if !lease.Retain() {
				t.Fatal("retain failed")
			}
			lease.Release()
			if b, err := slice.At(0); err != nil || b != 'b' {
				t.Fatalf("retained view: %c %v", b, err)
			}
			lease.Release()
			if released != 1 {
				t.Fatalf("release count %d", released)
			}
			if slice.Len() != 4 {
				t.Fatal("released length changed")
			}
			if _, err := slice.At(0); !errors.Is(err, ErrReleased) {
				t.Fatalf("At after release: %v", err)
			}
			if _, err := slice.Slice(0, 0); !errors.Is(err, ErrReleased) {
				t.Fatalf("Slice after release: %v", err)
			}
			if _, err := slice.CopyTo(nil); !errors.Is(err, ErrReleased) {
				t.Fatalf("CopyTo after release: %v", err)
			}
			if _, err := slice.WriteTo(io.Discard); !errors.Is(err, ErrReleased) {
				t.Fatalf("WriteTo after release: %v", err)
			}
			foundationPanicReleased(t, func() { slice.Clone() })
			foundationPanicReleased(t, func() { slice.ownedBytes() })
			if got := string(cloned.ownedBytes()); got != "bcde" {
				t.Fatalf("clone lost ownership: %q", got)
			}
		})
		t.Run("ConcurrentRetained", func(t *testing.T) {
			data := []byte("immutable retained page")
			chain := FoundationChain(t, data)
			lease := wire.NewLease(chain, nil)
			view := bytesView(chain, wire.RefOf(lease))
			var wg sync.WaitGroup
			for i := 0; i < 12; i++ {
				if !lease.Retain() {
					t.Fatal("retain failed")
				}
				wg.Add(1)
				go func() {
					defer wg.Done()
					defer lease.Release()
					for j := 0; j < 500; j++ {
						v, err := view.At(2)
						if err != nil || v != 'm' {
							t.Errorf("retained read %c: %v", v, err)
							return
						}
					}
				}()
			}
			lease.Release()
			wg.Wait()
			if _, err := view.At(0); !errors.Is(err, ErrReleased) {
				t.Fatalf("final release: %v", err)
			}
		})
	})
	t.Run("Codec", func(t *testing.T) {
		t.Run("PublicChecks", func(t *testing.T) {
			typ := FoundationScalar(t, KindBlob)
			checks, encodes, decodes := 0, 0, 0
			codec := foundationCustomBlob{checks: &checks, encodes: &encodes, decodes: &decodes}
			encoded, err := encodeValueBorrowed(typ, codec, []byte("value"))
			if err != nil {
				t.Fatal(err)
			}
			if checks != 1 || encodes != 1 {
				t.Fatalf("encode checks/calls: %d/%d", checks, encodes)
			}
			value, err := decodeValue(encoded, codec)
			if err != nil || string(value) != "value" {
				t.Fatalf("decode: %q %v", value, err)
			}
			if checks != 2 || decodes != 1 {
				t.Fatalf("decode checks/calls: %d/%d", checks, decodes)
			}
			codec.reject = true
			if _, err := encodeValueBorrowed(typ, codec, nil); err == nil || encodes != 1 {
				t.Fatal("rejected type entered encoder")
			}
			if _, err := decodeValue(encoded, codec); err == nil || decodes != 1 {
				t.Fatal("rejected type entered decoder")
			}
			codec.reject = false
			codec.errorAfterWrite = true
			failed, err := encodeValueBorrowed(typ, codec, []byte("partial"))
			if err == nil || descriptorOf(failed.Type()) != nil {
				t.Fatal("failed encoder published a value")
			}
			var nilEncoder Encoder[[]byte]
			if _, err := encodeValueBorrowed(typ, nilEncoder, nil); err == nil {
				t.Fatal("nil encoder accepted")
			}
			var nilDecoder Decoder[[]byte]
			if _, err := decodeValue(encoded, nilDecoder); err == nil {
				t.Fatal("nil decoder accepted")
			}
		})
		t.Run("WrapperCheckType", func(t *testing.T) {
			integer, text := FoundationScalar(t, KindInt), FoundationScalar(t, KindText)
			list := ListType(integer)
			set := SetType(integer)
			vector := VectorType(integer, 2)
			for _, test := range []struct {
				name      string
				check     func(DataType) error
				ok, wrong DataType
			}{
				{"NullableCodec", NullableCodec(Int32Codec).CheckType, integer, text},
				{"ListEncoder", ListEncoder(Int32Codec).CheckType, list, set},
				{"SetEncoder", SetEncoder(Int32Codec).CheckType, set, list},
				{"VectorEncoder", VectorEncoder(Int32Codec).CheckType, vector, list},
				{"ListEncoderElement", ListEncoder(Int32Codec).CheckType, list, ListType(text)},
			} {
				t.Run(test.name, func(t *testing.T) {
					if err := test.check(test.ok); err != nil {
						t.Fatalf("CheckType(%s) = %v", test.ok, err)
					}
					if err := test.check(test.wrong); err == nil {
						t.Fatalf("CheckType(%s) accepted the wrong type", test.wrong)
					}
				})
			}
		})
		t.Run("EmptyCodecClone", func(t *testing.T) {
			codec := MaybeEmptyCodec(TextViewCodec)
			payload := []byte("value")
			value := MaybeEmpty[Text]{Value: Text{bytes: BorrowBytes(payload)}}
			cloned := codec.Clone(value)
			payload[0] = 'V'
			if value.Value.string() != "Value" || cloned.Value.string() != "value" || cloned.Empty {
				t.Fatalf("Clone shares the borrowed text: original %q clone %q", value.Value.string(), cloned.Value.string())
			}
			if got := codec.Clone(MaybeEmpty[Text]{Empty: true, Value: value.Value}); !got.Empty || got.Value.Bytes().Len() != 0 {
				t.Fatalf("Clone of an empty value = %+v, want only Empty set", got)
			}
		})
	})
	t.Run("EncodeValue", func(t *testing.T) {
		t.Run("OwnedAndBorrowed", func(t *testing.T) {
			typ := FoundationScalar(t, KindBlob)
			source := []byte("source")
			borrowed, err := encodeValueBorrowed(typ, ByteSliceCodec, source)
			if err != nil {
				t.Fatal(err)
			}
			if err := eachBytes(borrowed.Bytes(), func(s wire.Span) error {
				if &s.Bytes()[0] != &source[0] {
					t.Error("borrowed encode copied payload")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			owned, err := encodeValueOwned(typ, ByteSliceCodec, source)
			if err != nil {
				t.Fatal(err)
			}
			clone := borrowed.Clone()
			source[0] = 'X'
			if got := string(owned.Bytes().ownedBytes()); got != "source" {
				t.Fatalf("owned data retained source: %q", got)
			}
			if got := string(clone.Bytes().ownedBytes()); got != "source" {
				t.Fatalf("cloned data retained source: %q", got)
			}
			// An owned parent propagates its mode through nested child writers.
			source = []byte("nested")
			builder := wire.NewBuilder(0)
			w := newOwnedValueWriter(builder, typ, false)
			if err := w.Child(typ, func(child *ValueWriter) error { return child.BorrowBytes(source) }); err != nil {
				t.Fatal(err)
			}
			if err := finishValueWriter(w); err != nil {
				t.Fatal(err)
			}
			chain, _ := builder.Freeze()
			source[0] = 'X'
			parent, err := readValue(wire.NewCursor(chain), typ, nil, false)
			if err != nil {
				t.Fatal(err)
			}
			child, err := parent.Cursor().Child(typ)
			if err != nil {
				t.Fatal(err)
			}
			if got := string(child.Bytes().ownedBytes()); got != "nested" {
				t.Fatalf("owned child retained source: %q", got)
			}
		})
		t.Run("RejectsOversized", func(t *testing.T) {
			typ := FoundationScalar(t, KindBlob)
			// Reuse immutable storage to represent 2 GiB without allocating its payload.
			block := make([]byte, 1<<16)
			spans := make([]wire.Span, 1<<15)
			for i := range spans {
				spans[i] = wire.Borrow(block)
			}
			chain, err := wire.NewChain(spans...)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := newEncodedValue(typ, CellPresent, bytesView(chain, wire.Ref{})); err == nil {
				t.Fatal("oversized standalone cell accepted")
			}
			builder := wire.NewBuilder(0)
			w := newValueWriter(builder, typ, false)
			if err := w.borrowView(bytesView(chain, wire.Ref{})); err != nil {
				t.Fatal(err)
			}
			if err := finishValueWriter(w); err == nil {
				t.Fatal("oversized framed cell accepted")
			}
			if builder.Len() != 0 {
				t.Fatal("oversized cell was not rolled back")
			}
		})
	})
	t.Run("encodedValue", func(t *testing.T) {
		t.Run("StatesAndLifetime", func(t *testing.T) {
			blob := FoundationScalar(t, KindBlob)
			integer := FoundationScalar(t, KindInt)
			for _, test := range []struct {
				state CellState
				body  []byte
				typ   DataType
			}{{CellNull, []byte{1}, blob}, {CellUnset, []byte{1}, blob}, {CellEmpty, []byte{1}, integer}, {CellState(42), nil, blob}, {CellEmpty, nil, blob}} {
				if _, err := newEncodedValue(test.typ, test.state, BorrowBytes(test.body)); err == nil {
					t.Fatalf("invalid state/body accepted: %+v", test)
				}
			}
			empty, err := encodeValueBorrowed(integer, MaybeEmptyCodec(Int32Codec), MaybeEmpty[int32]{Empty: true})
			if err != nil {
				t.Fatal(err)
			}
			if empty.State() != CellEmpty || empty.Bytes().Len() != 0 {
				t.Fatal("explicit empty state lost")
			}
			decoded, err := decodeValue(empty, MaybeEmptyCodec(Int32Codec))
			if err != nil || !decoded.Empty {
				t.Fatalf("empty decode: %+v %v", decoded, err)
			}
			unset, err := newEncodedValue(blob, CellUnset, BorrowBytes(nil))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := decodeValue(unset, BytesViewCodec); err == nil {
				t.Fatal("unset result accepted")
			}
			chain := FoundationChain(t, []byte("leased"))
			lease := wire.NewLease(chain, nil)
			leased, err := newEncodedValue(blob, CellPresent, bytesView(chain, wire.RefOf(lease)))
			if err != nil {
				t.Fatal(err)
			}
			detached := leased.Clone()
			lease.Release()
			if _, err := decodeValue(leased, BytesViewCodec); !errors.Is(err, ErrReleased) {
				t.Fatalf("decode released: %v", err)
			}
			if _, err := newEncodedValue(blob, CellPresent, leased.Bytes()); !errors.Is(err, ErrReleased) {
				t.Fatalf("construct released: %v", err)
			}
			foundationPanicReleased(t, func() { leased.Clone() })
			if got, err := decodeValue(detached, BytesViewCodec); err != nil || string(got.ownedBytes()) != "leased" {
				t.Fatalf("owned decode: %v", err)
			}
		})
	})
	t.Run("TextView", func(t *testing.T) {
		t.Run("EncodeValidates", func(t *testing.T) {
			// BorrowText does not check; encoding the Text does.
			if err := ValueOf(TextType, TextViewCodec, BorrowText(string([]byte{0xff}))).Err(); err == nil {
				t.Fatalf("invalid UTF-8: %v", err)
			}
			if _, err := TextValue(string([]byte{0xff})).TextView(); !hasErrorType[*ValidationError](err) {
				t.Fatalf("invalid dynamic text: %v", err)
			}
		})
		t.Run("Chunks", func(t *testing.T) {
			data := []byte("a€界z")
			chain := FoundationChain(t, data[:2], data[2:4], data[4:6], data[6:])
			lease := wire.NewLease(chain, nil)
			text := textView(bytesView(chain, wire.RefOf(lease)))
			if got := text.string(); got != string(data) {
				t.Fatalf("String: %q", got)
			}
			clone := text.Clone()
			lease.Release()
			if got := text.string(); got != "<released>" {
				t.Fatalf("String of a released view: %q", got)
			}
			if _, err := text.Copy(); !errors.Is(err, ErrReleased) {
				t.Fatalf("Copy of a released view: %v", err)
			}
			foundationPanicReleased(t, func() { text.Clone() })
			if clone.string() != string(data) {
				t.Fatal("text clone did not detach")
			}
			borrowed := BorrowText("source")
			if borrowed.string() != "source" {
				t.Fatal("external string view failed")
			}
			if BorrowBytes(nil).Len() != 0 || BorrowBytes([]byte{}).Len() != 0 {
				t.Fatal("empty borrowed bytes")
			}
		})
	})
	t.Run("ValueReader", func(t *testing.T) {
		t.Run("MalformedFraming", func(t *testing.T) {
			typ := foundationScalar(t, KindBlob)
			for _, data := range [][]byte{{}, {0}, {0, 0, 0}, {0, 0, 0, 2, 1}, {0x7f, 0xff, 0xff, 0xff}, {0xff, 0xff, 0xff, 0xfe}, {0xff, 0xff, 0xff, 0xfd}, {0x80, 0, 0, 0}} {
				c := wire.NewCursor(foundationChain(t, data))
				before := c.Remaining()
				_, err := readValue(c, typ, nil, false)
				if _, ok := errors.AsType[*ProtocolError](err); !ok {
					t.Fatalf("%x: expected protocol error, got %v", data, err)
				}
				if c.Remaining() != before {
					t.Fatalf("%x: failed framing advanced cursor", data)
				}
			}
			reader := valueReaderFromLease(typ, CellPresent, foundationChain(t, []byte{1, 2, 3}), nil)
			c := reader.Cursor()
			if _, err := c.Uint32(); err == nil {
				t.Fatal("truncated scalar accepted")
			}
			if c.Remaining() != 3 {
				t.Fatal("failed scalar advanced")
			}
			if _, err := c.Uint8(); err == nil {
				t.Fatal("failure was not sticky")
			}
			c = reader.Cursor()
			if _, err := c.Take(-1); err == nil {
				t.Fatal("negative range accepted")
			}
			c = reader.Cursor()
			if err := c.RequireEnd(); err == nil {
				t.Fatal("trailing bytes accepted")
			}
		})
	})
	t.Run("ValueWriter", func(t *testing.T) {
		t.Run("CellStates", func(t *testing.T) {
			typ := foundationScalar(t, KindBlob)
			builder := wire.NewBuilder(4)
			encoders := []func(*ValueWriter) error{func(w *ValueWriter) error { return w.BorrowBytes(nil) }, func(w *ValueWriter) error { return w.BorrowBytes([]byte{}) }, func(w *ValueWriter) error { return w.Null() }, func(w *ValueWriter) error { return w.Unset() }}
			for _, encode := range encoders {
				w := newValueWriter(builder, typ, true)
				if err := encode(w); err != nil {
					t.Fatal(err)
				}
				if err := finishValueWriter(w); err != nil {
					t.Fatal(err)
				}
			}
			chain, _ := builder.Freeze()
			c := wire.NewCursor(chain)
			for i, want := range []CellState{CellPresent, CellPresent, CellNull, CellUnset} {
				reader, err := readValue(c, typ, nil, true)
				if err != nil || reader.State() != want || reader.Bytes().Len() != 0 {
					t.Fatalf("cell %d state=%d err=%v", i, reader.State(), err)
				}
			}
			if err := c.RequireEnd(); err != nil {
				t.Fatal(err)
			}
		})
		t.Run("Empty", func(t *testing.T) {
			integer, blob := foundationScalar(t, KindInt), foundationScalar(t, KindBlob)
			builder := wire.NewBuilder(4)
			w := newValueWriter(builder, integer, true)
			if err := w.Empty(); err != nil {
				t.Fatal(err)
			}
			if err := finishValueWriter(w); err != nil {
				t.Fatal(err)
			}
			chain, _ := builder.Freeze()
			out := make([]byte, chain.Len())
			chain.CopyTo(out)
			if !bytes.Equal(out, []byte{0, 0, 0, 0}) {
				t.Fatalf("empty int cell = %x, want a zero length", out)
			}
			for name, test := range map[string]struct {
				typ    DataType
				encode func(*ValueWriter) error
			}{
				"UnsupportedType": {blob, func(w *ValueWriter) error { return w.Empty() }},
				"AfterNull":       {integer, func(w *ValueWriter) error { _ = w.Null(); return w.Empty() }},
				"AfterPayload":    {integer, func(w *ValueWriter) error { _ = w.Uint32(1); return w.Empty() }},
			} {
				t.Run(name, func(t *testing.T) {
					w := newValueWriter(wire.NewBuilder(1), test.typ, true)
					if err := test.encode(w); err == nil {
						t.Fatal("Empty accepted")
					}
				})
			}
		})
		t.Run("FramingTransactions", func(t *testing.T) {
			typ := foundationScalar(t, KindBlob)
			builder := wire.NewBuilder(3)
			payload := []byte("payload")
			writer := newValueWriter(builder, typ, true)
			if err := writer.BorrowBytes(payload); err != nil {
				t.Fatal(err)
			}
			if err := finishValueWriter(writer); err != nil {
				t.Fatal(err)
			}
			for _, test := range []struct {
				name   string
				encode func(*ValueWriter) error
			}{
				{"payload-null", func(w *ValueWriter) error { _ = w.BorrowBytes(nil); return w.Null() }},
				{"null-payload", func(w *ValueWriter) error { _ = w.Null(); _, err := w.WriteString("x"); return err }},
				{"double-null", func(w *ValueWriter) error { _ = w.Null(); return w.Null() }},
				{"nested-unset", func(w *ValueWriter) error { return w.Child(typ, func(c *ValueWriter) error { return c.Unset() }) }},
				{"child-error", func(w *ValueWriter) error {
					return w.Child(typ, func(c *ValueWriter) error { _, _ = c.WriteString("partial"); return fmt.Errorf("custom failure") })
				}},
			} {
				t.Run(test.name, func(t *testing.T) {
					before := builder.Len()
					w := newValueWriter(builder, typ, true)
					if err := test.encode(w); err == nil {
						t.Fatal("malformed cell accepted")
					}
					if err := finishValueWriter(w); err == nil {
						t.Fatal("failed writer committed")
					}
					if builder.Len() != before {
						t.Fatal("failed cell not rolled back")
					}
				})
			}
			chain, err := builder.Freeze()
			if err != nil {
				t.Fatal(err)
			}
			out := make([]byte, chain.Len())
			chain.CopyTo(out)
			if !bytes.Equal(out, append([]byte{0, 0, 0, 7}, payload...)) {
				t.Fatalf("wire: %x", out)
			}
			borrowed := false
			chain.Each(func(s wire.Span) error {
				if len(s.Bytes()) > 0 && &s.Bytes()[0] == &payload[0] {
					borrowed = true
				}
				return nil
			})
			if !borrowed {
				t.Fatal("writer copied borrowed payload")
			}
		})
		t.Run("SegmentedCursor", func(t *testing.T) {
			typ := foundationScalar(t, KindBlob)
			builder := wire.NewBuilder(1)
			w := newValueWriter(builder, typ, false)
			if err := w.Uint16(0x1234); err != nil {
				t.Fatal(err)
			}
			if err := w.Child(typ, func(c *ValueWriter) error { _, err := c.WriteString("abc"); return err }); err != nil {
				t.Fatal(err)
			}
			if err := w.Uint64(0x123456789abcdef0); err != nil {
				t.Fatal(err)
			}
			if err := finishValueWriter(w); err != nil {
				t.Fatal(err)
			}
			wireBytes := make([]byte, builder.Len())
			chain, _ := builder.Freeze()
			chain.CopyTo(wireBytes)
			parts := make([][]byte, len(wireBytes))
			for i := range wireBytes {
				parts[i] = wireBytes[i : i+1]
			}
			chain = foundationChain(t, parts...)
			lease := wire.NewLease(chain, nil)
			reader, err := readValue(wire.NewCursor(chain), typ, lease, false)
			if err != nil {
				t.Fatal(err)
			}
			a, b := reader.Cursor(), reader.Cursor()
			v, err := a.Uint16()
			if err != nil || v != 0x1234 {
				t.Fatalf("scalar %x %v", v, err)
			}
			child, err := a.Child(typ)
			if err != nil || string(child.Bytes().ownedBytes()) != "abc" {
				t.Fatalf("child: %v", err)
			}
			large, err := a.Uint64()
			if err != nil || large != 0x123456789abcdef0 {
				t.Fatalf("scalar %x %v", large, err)
			}
			if err := a.RequireEnd(); err != nil {
				t.Fatal(err)
			}
			if b.Remaining() != reader.Bytes().Len() {
				t.Fatal("independent cursor advanced")
			}
			lease.Release()
			if _, err := b.Uint8(); !errors.Is(err, ErrReleased) {
				t.Fatalf("cursor after release: %v", err)
			}
		})
	})
}
