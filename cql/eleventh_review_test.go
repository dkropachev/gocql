// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"bytes"
	"errors"
	"io"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/internal/wire"
)

// zeroingDecoder is an application decoder that decodes any cell, NULL
// included, as its body's length, and counts its Decode calls.
type zeroingDecoder struct{ calls *int }

func (zeroingDecoder) CheckType(t DataType) error { return checkScalarType(t, KindInt, 0) }
func (d zeroingDecoder) Decode(r ValueReader) (int, error) {
	*d.calls++
	return int(r.Bytes().Len()), nil
}
func (zeroingDecoder) Clone(v int) int { return v }

// nullAwareDecoder is zeroingDecoder opting in to NULL with DecodeNull.
type nullAwareDecoder struct{ zeroingDecoder }

func (nullAwareDecoder) DecodeNull(DataType) (int, error) { return -1, nil }

// intCellDecoder is an application codec of an int column, the shape a
// CQLCodec method returns.
type nullInt int

type nullIntCodec struct{}

func (nullIntCodec) CheckType(t DataType) error { return checkScalarType(t, KindInt, 0) }
func (nullIntCodec) Encode(w *ValueWriter, v nullInt) error {
	return Int32Codec.Encode(w, int32(v))
}
func (nullIntCodec) Decode(r ValueReader) (nullInt, error) {
	if r.State() == CellNull {
		return 42, nil // must never be reached
	}
	v, err := Int32Codec.Decode(r)
	return nullInt(v), err
}
func (nullIntCodec) Clone(v nullInt) nullInt { return v }
func (nullInt) CQLCodec() Codec[nullInt]     { return nullIntCodec{} }

func nullIntValue(t *testing.T) encodedValue {
	t.Helper()
	return CodecTestMust(encodedBody(IntType, CellNull, nil))
}

// TestNullDecoderRule checks that no decoder outside the package sees a NULL
// cell unless it implements NullDecoder, on every plan that reaches one.
func TestNullDecoderRule(t *testing.T) {
	null := nullIntValue(t)
	t.Run("DecodeValue", func(t *testing.T) {
		calls := 0
		_, err := decodeValue(null, Decoder[int](zeroingDecoder{&calls}))
		if !errors.Is(err, ErrNull) || calls != 0 {
			t.Fatalf("err=%v calls=%d", err, calls)
		}
		v, err := decodeValue(null, Decoder[int](nullAwareDecoder{zeroingDecoder{&calls}}))
		if err != nil || v != -1 || calls != 0 {
			t.Fatalf("DecodeNull: %d, %v, calls=%d", v, err, calls)
		}
		present := CodecTestMust(encodeValueOwned(IntType, Int32Codec, 7))
		if v, err := decodeValue(present, Decoder[int](zeroingDecoder{&calls})); err != nil || v != 4 || calls != 1 {
			t.Fatalf("present: %d, %v, calls=%d", v, err, calls)
		}
	})
	t.Run("Wrappers", func(t *testing.T) {
		calls := 0
		dec := Decoder[int](zeroingDecoder{&calls})
		if v, err := decodeValue(null, NullableDecoder(dec)); err != nil || v.Valid {
			t.Fatalf("Nullable: %+v, %v", v, err)
		}
		if _, err := decodeValue(null, ConvertDecoder(dec, func(v int) (string, error) { return "x", nil })); !errors.Is(err, ErrNull) {
			t.Fatalf("ConvertDecoder: %v", err)
		}
		if calls != 0 {
			t.Fatalf("calls=%d", calls)
		}
		// The built-in null-aware codecs implement NullDecoder.
		for name, d := range map[string]any{
			"Nullable":   NullableCodec(Int32Codec),
			"Pointer":    PointerCodec(Int32Codec),
			"List":       ListCodec(Int32Codec),
			"Map":        MapCodec(StringCodec, Int32Codec),
			"Dynamic":    ValueCodec,
			"ByteSlice":  ByteSliceCodec,
			"InetIP":     IPCodec,
			"VarintBig":  VarintBigIntCodec,
			"CodecOfPtr": CodecOf[*int32](),
		} {
			if _, ok := d.(interface{ DecodeNull(DataType) error }); ok {
				t.Fatalf("%s: unexpected signature", name)
			}
			if !reflect.ValueOf(d).MethodByName("DecodeNull").IsValid() {
				t.Errorf("%s does not implement NullDecoder", name)
			}
		}
	})
	t.Run("Rows", func(t *testing.T) {
		columns := NewColumns(ColumnSpec{Name: "v", Type: IntType})
		chain := wire.ChainOf([]byte{0xff, 0xff, 0xff, 0xff})
		calls := 0
		plan := CodecTestMust(OneColumn(Decoder[int](zeroingDecoder{&calls})).Compile(columns))
		_, err := decodeRow(plan, newRowReader(columns, chain, wire.NewLease(chain, nil)))
		if !errors.Is(err, ErrNull) || calls != 0 {
			t.Fatalf("OneColumn: %v calls=%d", err, calls)
		}
		reader := newRowReader(columns, chain, wire.NewLease(chain, nil))
		if _, err := reader.ReadColumn(Decoder[int](zeroingDecoder{&calls})); !errors.Is(err, ErrNull) || calls != 0 {
			t.Fatalf("ReadColumn: %v calls=%d", err, calls)
		}
		reader = newRowReader(columns, chain, wire.NewLease(chain, nil))
		if v, err := reader.ReadColumn(Decoder[int](nullAwareDecoder{zeroingDecoder{&calls}})); err != nil || v != -1 {
			t.Fatalf("ReadColumn DecodeNull: %d, %v", v, err)
		}
		// A struct field with a codec from a CQLCodec method, which the
		// mapping calls through reflection.
		type row struct{ V nullInt }
		rowPlan := CodecTestMust(RowOf[row](NullAsError()).Compile(columns))
		if _, err := decodeRow(rowPlan, newRowReader(columns, chain, wire.NewLease(chain, nil))); !errors.Is(err, ErrNull) {
			t.Fatalf("CQLCodec field: %v", err)
		}
		type ptrRow struct{ V *nullInt }
		got := decodeTestRow(t, columns, RowOf[ptrRow](), chain)
		if got.V != nil {
			t.Fatalf("*nullInt field: %v", *got.V)
		}
	})
	t.Run("NoAllocations", func(t *testing.T) {
		columns := NewColumns(ColumnSpec{Name: "v", Type: IntType})
		chain := wire.ChainOf([]byte{0, 0, 0, 4, 0, 0, 0, 7})
		calls := 0
		plan := CodecTestMust(OneColumn(Decoder[int](zeroingDecoder{&calls})).Compile(columns))
		var dst int
		reader := &rowReader{columns: columns, chain: chain}
		allocs := testing.AllocsPerRun(100, func() {
			if err := plan.DecodeInto(reader.reader(), &dst); err != nil {
				t.Fatal(err)
			}
		})
		if allocs != 0 || dst != 4 {
			t.Fatalf("allocs=%v dst=%d", allocs, dst)
		}
	})
}

// rowReader builds a RowReader on the stack for an allocation test.
type rowReader struct {
	columns Columns
	chain   wire.Chain
	cursor  wire.Cursor
	r       RowReader
}

func (b *rowReader) reader() *RowReader {
	b.cursor = wire.CursorOver(b.chain)
	b.r = RowReader{columns: b.columns, cursor: &b.cursor}
	return &b.r
}

// TestByteSliceNull checks that nil and []byte{} stay apart through
// ByteSliceCodec: NULL and an empty blob.
func TestByteSliceNull(t *testing.T) {
	columns := NewColumns(ColumnSpec{Name: "v", Type: BlobType})
	type row struct{ V []byte }
	for _, path := range []struct {
		name string
		rows RowDecoder[row]
	}{{"struct", RowOf[row]()}, {"generic", Row(Column("v", ByteSliceCodec, func(r *row) *[]byte { return &r.V }))}} {
		null := encodeTestParams(t, columns, ParamsOf[row](), row{V: nil})
		if !bytes.Equal(chainBytes(t, null), []byte{0xff, 0xff, 0xff, 0xff}) {
			t.Fatalf("nil encoded %x", chainBytes(t, null))
		}
		if got := decodeTestRow(t, columns, path.rows, null); got.V != nil {
			t.Fatalf("%s: NULL decoded %#v", path.name, got.V)
		}
		empty := encodeTestParams(t, columns, ParamsOf[row](), row{V: []byte{}})
		if !bytes.Equal(chainBytes(t, empty), []byte{0, 0, 0, 0}) {
			t.Fatalf("[]byte{} encoded %x", chainBytes(t, empty))
		}
		if got := decodeTestRow(t, columns, path.rows, empty); got.V == nil || len(got.V) != 0 {
			t.Fatalf("%s: empty decoded %#v", path.name, got.V)
		}
	}
	// A seeded destination drops its storage for NULL and keeps it otherwise.
	seeded := make([]byte, 0, 8)
	if err := ByteSliceCodec.(byteSliceCodec).DecodeInto(ScalarReader(t, KindBlob, CellNull), &seeded); err != nil || seeded != nil {
		t.Fatalf("seeded NULL: %#v, %v", seeded, err)
	}
	seeded = make([]byte, 0, 8)
	if err := ByteSliceCodec.(byteSliceCodec).DecodeInto(ScalarReader(t, KindBlob, CellPresent, []byte{1, 2}), &seeded); err != nil || cap(seeded) != 8 || !bytes.Equal(seeded, []byte{1, 2}) {
		t.Fatalf("seeded present: %#v, %v", seeded, err)
	}
	if ByteSliceCodec.Clone(nil) != nil || ByteSliceCodec.Clone([]byte{}) == nil {
		t.Fatal("Clone lost nil or empty")
	}
	if v, err := ValueAs(BlobValue(nil), ByteSliceCodec); err != nil || v == nil {
		t.Fatalf("ValueAs empty blob: %#v, %v", v, err)
	}
}

// TestCommonFieldTypes checks net.IP, a date into time.Time and a time into
// time.Duration.
func TestCommonFieldTypes(t *testing.T) {
	t.Run("NetIP", func(t *testing.T) {
		columns := NewColumns(ColumnSpec{Name: "ip", Type: InetType}, ColumnSpec{Name: "addrs", Type: MustParseDataType("list<inet>")})
		type row struct {
			IP    net.IP
			Addrs []net.IP
		}
		in := row{IP: net.ParseIP("10.0.0.1"), Addrs: []net.IP{net.ParseIP("::1")}}
		chain := encodeTestParams(t, columns, ParamsOf[row](), in)
		if b := chainBytes(t, chain); !bytes.Equal(b[:8], []byte{0, 0, 0, 4, 10, 0, 0, 1}) {
			t.Fatalf("IPv4 encoded %x", b)
		}
		got := decodeTestRow(t, columns, RowOf[row](), chain)
		if !got.IP.Equal(in.IP) || len(got.IP) != 4 || !got.Addrs[0].Equal(in.Addrs[0]) {
			t.Fatalf("got %+v", got)
		}
		null := encodeTestParams(t, columns, ParamsOf[row](), row{})
		if got := decodeTestRow(t, columns, RowOf[row](), null); got.IP != nil {
			t.Fatalf("NULL decoded %v", got.IP)
		}
		if _, err := encodeValueOwned(InetType, IPCodec, net.IP{1, 2, 3}); err == nil {
			t.Fatal("encoded a 3-byte net.IP")
		}
		if err := IPCodec.CheckType(BlobType); err == nil {
			t.Fatal("IPCodec accepted blob")
		}
	})
	t.Run("DateTime", func(t *testing.T) {
		day := time.Date(2026, 11, 28, 0, 0, 0, 0, time.UTC)
		encoded, err := encodeValueOwned(DateType, TimestampTimeCodec, day)
		if err != nil {
			t.Fatal(err)
		}
		if d := CodecTestMust(decodeValue(encoded, DateCodec)); d.Time() != day {
			t.Fatalf("date %v", d)
		}
		if got := CodecTestMust(decodeValue(encoded, TimestampTimeCodec)); !got.Equal(day) || got.Location() != time.UTC {
			t.Fatalf("decoded %v", got)
		}
		// The same instant shown in another zone is midnight UTC, and
		// writes the UTC date.
		if got := CodecTestMust(decodeValue(CodecTestMust(encodeValueOwned(DateType, TimestampTimeCodec, day.In(time.FixedZone("x", 3600)))), DateCodec)); got.Time() != day {
			t.Fatalf("date %v", got)
		}
		if _, err := encodeValueOwned(DateType, TimestampTimeCodec, day.Add(time.Millisecond)); err == nil {
			t.Fatal("encoded a time that is not midnight UTC as a date")
		}
		if _, err := encodeValueOwned(DateType, TimestampTimeCodec, time.Time{}); err == nil {
			t.Fatal("encoded the zero time as a date")
		}
		plan := CodecTestMust(StreamTimestampTime.Compile(DateType))
		if plan == nil {
			t.Fatal("StreamTimestampTime rejected date")
		}
	})
	t.Run("TimeOfDayDuration", func(t *testing.T) {
		d := 13*time.Hour + 5*time.Second
		encoded, err := encodeValueOwned(TimeType, TimeDurationCodec, d)
		if err != nil {
			t.Fatal(err)
		}
		if v := CodecTestMust(decodeValue(encoded, TimeOfDayCodec)); time.Duration(v) != d {
			t.Fatalf("time %v", v)
		}
		if v := CodecTestMust(decodeValue(encoded, TimeDurationCodec)); v != d {
			t.Fatalf("decoded %v", v)
		}
		for _, bad := range []time.Duration{-1, 24 * time.Hour} {
			if _, err := encodeValueOwned(TimeType, TimeDurationCodec, bad); err == nil {
				t.Fatalf("encoded %v as a time", bad)
			}
		}
		if CodecTestMust(StreamTimeDuration.Compile(TimeType)) == nil {
			t.Fatal("StreamTimeDuration rejected time")
		}
	})
}

// TestScalarCodecContract checks the checks ScalarCodec and
// TextMarshalerCodec make for the functions they are given.
func TestScalarCodecContract(t *testing.T) {
	var kept []byte
	c := ScalarCodec([]Kind{KindBlob}, func(w *ValueWriter, v string) error { _, err := w.Write([]byte(v)); return err },
		func(_ DataType, b []byte) (string, error) { kept = b; return string(b), nil })
	if err := c.CheckType(IntType); err == nil {
		t.Fatal("accepted int")
	}
	if _, err := encodeValueOwned(IntType, c, "x"); err == nil {
		t.Fatal("encoded into int")
	}
	body := []byte("abc")
	v := CodecTestMust(decodeValue(CodecTestMust(encodedBody(BlobType, CellPresent, body)), c))
	body[0] = 'z'
	// decode borrows the body since the thirteenth review pass: the
	// string it built is a copy, the slice it kept is not.
	if v != "abc" || string(kept) != "zbc" {
		t.Fatalf("decode did not borrow its bytes: %q %q", v, kept)
	}
	if _, err := decodeValue(CodecTestMust(encodedBody(BlobType, CellNull, nil)), c); !errors.Is(err, ErrNull) {
		t.Fatalf("NULL: %v", err)
	}
	if err := ScalarCodec[int](nil, nil, nil).CheckType(IntType); err == nil {
		t.Fatal("accepted an empty codec")
	}
	levels := TextMarshalerCodec[TimeOfDay]()
	if _, err := encodeValueOwned(ASCIIType, levels, TimeOfDay(1)); err != nil {
		t.Fatal(err)
	}
	if _, err := encodeValueOwned(TextType, levels, TimeOfDay(-1)); err == nil {
		t.Fatal("encoded a value MarshalText rejects")
	}
	bad := CodecTestMust(encodedBody(TextType, CellPresent, []byte{0xff}))
	if _, err := decodeValue(bad, levels); err == nil {
		t.Fatal("decoded invalid UTF-8")
	}
}

// TestValueAsOf checks ValueAs, ValueOf and IsNull.
func TestValueAsOf(t *testing.T) {
	v := valueMust(ValueOf(TextType, StringCodec, "a"))
	if v.IsNull() || CodecTestMust(v.Text()) != "a" {
		t.Fatalf("ValueOf: %v", v)
	}
	null := valueMust(ValueOf(IntType, PointerCodec(Int32Codec), nil))
	if !null.IsNull() || !null.Type().Equal(IntType) {
		t.Fatalf("NULL ValueOf: %v", null)
	}
	if _, err := ValueAs(null, Int32Codec); !errors.Is(err, ErrNull) {
		t.Fatalf("ValueAs NULL into int32: %v", err)
	}
	if p, err := ValueAs(null, PointerCodec(Int32Codec)); err != nil || p != nil {
		t.Fatalf("ValueAs NULL into *int32: %v, %v", p, err)
	}
	if !NullValue().IsNull() || IntValue(1).IsNull() {
		t.Fatal("IsNull")
	}
	// The untyped NULL decodes as a NULL of a type the decoder accepts.
	if p, err := ValueAs(NullValue(), PointerCodec(Int32Codec)); err != nil || p != nil {
		t.Fatalf("ValueAs untyped NULL into *int32: %v, %v", p, err)
	}
}

// TestCustomTypes checks CustomType, KindInvalid and the codecs that read a
// custom type's bytes.
func TestCustomTypes(t *testing.T) {
	const class = "com.example.My'Type"
	typ := CustomType(class)
	if got, ok := typ.CustomClass(); !ok || got != class || typ.Kind() != KindCustom {
		t.Fatalf("CustomClass = %q, %v", got, ok)
	}
	if _, ok := IntType.CustomClass(); ok {
		t.Fatal("int is custom")
	}
	if typ.String() != "'com.example.My''Type'" {
		t.Fatalf("String = %s", typ)
	}
	if parsed := MustParseDataType("list<" + typ.String() + ">"); !parsed.Equal(ListType(typ)) {
		t.Fatalf("parsed %s", parsed)
	}
	if typ.Equal(CustomType("other")) || !typ.Equal(CustomType(class)) {
		t.Fatal("Equal ignores the class")
	}
	if (DataType{}).Kind() != KindInvalid || CustomType("").Kind() != KindInvalid || KindInvalid.String() != "invalid" {
		t.Fatal("zero DataType kind")
	}
	if err := Int32Codec.CheckType(DataType{}); err == nil {
		t.Fatal("accepted the zero type")
	}
	body := []byte{1, 2, 3}
	encoded := CodecTestMust(encodeValueOwned(typ, ByteSliceCodec, body))
	if got := CodecTestMust(decodeValue(encoded, ByteSliceCodec)); !bytes.Equal(got, body) {
		t.Fatalf("ByteSliceCodec %x", got)
	}
	if got := CodecTestMust(decodeValue(encoded, BytesViewCodec)); !bytes.Equal(CodecTestMust(got.Copy()), body) {
		t.Fatal("BytesViewCodec")
	}
	dyn := CodecTestMust(decodeValue(encoded, ValueCodec))
	if b, err := dyn.Bytes(); err != nil || !bytes.Equal(b, body) || !dyn.Type().Equal(typ) || dyn.String() != "0x010203" {
		t.Fatalf("ValueCodec %v %x %v", dyn, b, err)
	}
	if again := CodecTestMust(encodeValueOwned(typ, ValueCodec, dyn)); !bytes.Equal(CodecTestMust(again.Bytes().Copy()), body) {
		t.Fatal("ValueCodec encode")
	}
	if err := StringCodec.CheckType(typ); err == nil {
		t.Fatal("StringCodec accepted a custom type")
	}
	// A row column of a custom type, through the struct fast paths.
	columns := NewColumns(ColumnSpec{Name: "v", Type: typ})
	type row struct{ V []byte }
	chain := encodeTestParams(t, columns, ParamsOf[row](), row{V: body})
	if got := decodeTestRow(t, columns, RowOf[row](), chain); !bytes.Equal(got.V, body) {
		t.Fatalf("row %x", got.V)
	}
	type viewRow struct{ V Bytes }
	if got := decodeTestRow(t, columns, RowOf[viewRow](), chain); !bytes.Equal(CodecTestMust(got.V.Copy()), body) {
		t.Fatal("view row")
	}
}

// TestValueOfOptions checks that OneParamOf and OneColumnOf take CodecOf's options.
func TestValueOfOptions(t *testing.T) {
	columns := NewColumns(ColumnSpec{Name: "v", Type: TextType})
	upper := ConvertCodec(StringCodec,
		func(s string) (string, error) { return strings.ToUpper(s), nil },
		func(s string) (string, error) { return s, nil })
	chain := encodeTestParams(t, columns, OneParamOf[string](WithCodec(upper)), "a")
	if got := decodeTestRow(t, columns, OneColumnOf[string](WithCodec(upper)), chain); got != "A" {
		t.Fatalf("got %q", got)
	}
	if _, err := OneColumnOf[string](IgnoreUnknownFields()).Compile(columns); err == nil {
		t.Fatal("OneColumnOf accepted a struct-only option")
	}
}

// TestValueCursorRead checks that a ValueCursor is an io.Reader.
func TestValueCursorRead(t *testing.T) {
	r := ScalarReader(t, KindBlob, CellPresent, []byte{1, 2}, []byte{3})
	var _ io.Reader = r.Cursor()
	got, err := io.ReadAll(r.Cursor())
	if err != nil || !bytes.Equal(got, []byte{1, 2, 3}) {
		t.Fatalf("ReadAll = %x, %v", got, err)
	}
	c := r.Cursor()
	buf := make([]byte, 2)
	if n, err := c.Read(buf); n != 2 || err != nil {
		t.Fatalf("Read = %d, %v", n, err)
	}
	if n, err := c.Read(buf); n != 1 || err != nil || buf[0] != 3 {
		t.Fatalf("Read = %d, %v", n, err)
	}
	if n, err := c.Read(buf); n != 0 || err != io.EOF {
		t.Fatalf("Read at end = %d, %v", n, err)
	}
	if _, err := (&ValueCursor{}).Read(buf); err == nil {
		t.Fatal("zero cursor read")
	}
}

// TestOptionIsNotAColumnType checks that a struct mapping rejects an Option
// field, pointing to the column types.
func TestOptionIsNotAColumnType(t *testing.T) {
	type row struct{ V Option[int32] }
	if err := mappingErr(RowOf[row]()); err == nil || !strings.Contains(err.Error(), "settings type") {
		t.Fatalf("RowOf: %v", err)
	}
}

// TestOptionGetOr checks Option's accessors on a set and an unset value,
// a set zero included.
func TestOptionGetOr(t *testing.T) {
	if v, ok := Some(int32(7)).Get(); v != 7 || !ok {
		t.Errorf("Some(7).Get() = %v, %v", v, ok)
	}
	if v, ok := (Option[int32]{}).Get(); v != 0 || ok {
		t.Errorf("unset Get() = %v, %v", v, ok)
	}
	if v := Some(int32(0)).Or(5); v != 0 {
		t.Errorf("Some(0).Or(5) = %v", v)
	}
	if v := (Option[string]{}).Or("default"); v != "default" {
		t.Errorf("unset Or = %q", v)
	}
}

// TestByteSliceNilElement checks that a nil []byte in a collection, which
// cannot hold NULL, encodes an empty blob, and in a tuple stays NULL.
func TestByteSliceNilElement(t *testing.T) {
	tuple := TupleEncoder(Params(ParamAt(0, ByteSliceCodec, func(p Pair[[]byte, int32]) []byte { return p.First }),
		ParamAt(1, Int32Codec, func(p Pair[[]byte, int32]) int32 { return p.Second })))
	for _, tc := range []struct {
		name string
		typ  string
		enc  func(DataType) (encodedValue, error)
		want []byte
	}{
		{"list", "list<blob>", func(typ DataType) (encodedValue, error) {
			return encodeValueOwned(typ, CodecOf[[][]byte](), [][]byte{nil})
		}, []byte{0, 0, 0, 1, 0, 0, 0, 0}},
		{"set", "set<blob>", func(typ DataType) (encodedValue, error) {
			return encodeValueOwned(typ, SetCodec(ByteSliceCodec), [][]byte{nil})
		}, []byte{0, 0, 0, 1, 0, 0, 0, 0}},
		{"vector", "vector<blob, 1>", func(typ DataType) (encodedValue, error) {
			return encodeValueOwned(typ, VectorCodec(ByteSliceCodec), [][]byte{nil})
		}, []byte{0}},
		{"map value", "map<text, blob>", func(typ DataType) (encodedValue, error) {
			return encodeValueOwned(typ, CodecOf[map[string][]byte](), map[string][]byte{"k": nil})
		}, []byte{0, 0, 0, 1, 0, 0, 0, 1, 'k', 0, 0, 0, 0}},
		{"map key", "map<blob, int>", func(typ DataType) (encodedValue, error) {
			return encodeValueOwned(typ, MapEntriesCodec(ByteSliceCodec, Int32Codec), []Entry[[]byte, int32]{{Key: nil, Value: 1}})
		}, []byte{0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0, 1}},
		{"tuple field", "tuple<blob, int>", func(typ DataType) (encodedValue, error) {
			return encodeValueOwned(typ, tuple, Pair[[]byte, int32]{Second: 1})
		}, []byte{0xff, 0xff, 0xff, 0xff, 0, 0, 0, 4, 0, 0, 0, 1}},
	} {
		v, err := tc.enc(MustParseDataType(tc.typ))
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if got := v.Bytes().ownedBytes(); !bytes.Equal(got, tc.want) {
			t.Fatalf("%s: encoded %x, want %x", tc.name, got, tc.want)
		}
	}
}

// TestStreamByteSliceNull checks that StreamRowOf reads a NULL blob as an
// empty slice that keeps its capacity, and a Nullable[[]byte] field as NULL.
func TestStreamByteSliceNull(t *testing.T) {
	columns := NewColumns(ColumnSpec{Name: "v", Type: BlobType})
	type row struct{ V []byte }
	null := encodeTestParams(t, columns, ParamsOf[row](), row{V: nil})
	got := row{V: make([]byte, 2, 4)}
	streamDecodeRow(t, columns, StreamRowOf[row](), chainBytes(t, null), &got)
	if got.V == nil || len(got.V) != 0 || cap(got.V) != 4 {
		t.Fatalf("NULL streamed %#v cap=%d", got.V, cap(got.V))
	}
	type nullableRow struct{ V Nullable[[]byte] }
	var nullable nullableRow
	streamDecodeRow(t, columns, StreamRowOf[nullableRow](), chainBytes(t, null), &nullable)
	if nullable.V.Valid {
		t.Fatalf("NULL streamed into Nullable as %#v", nullable.V)
	}
	empty := encodeTestParams(t, columns, ParamsOf[row](), row{V: []byte{}})
	got = row{V: make([]byte, 0, 4)}
	streamDecodeRow(t, columns, StreamRowOf[row](), chainBytes(t, empty), &got)
	if got.V == nil || len(got.V) != 0 {
		t.Fatalf("empty streamed %#v", got.V)
	}
}

// TestByteSliceNullNoAllocations checks that RowOf reads a NULL []byte
// field without allocating.
func TestByteSliceNullNoAllocations(t *testing.T) {
	columns := NewColumns(ColumnSpec{Name: "v", Type: BlobType})
	type row struct{ V []byte }
	plan := CodecTestMust(RowOf[row]().Compile(columns))
	reader := &rowReader{columns: columns, chain: wire.ChainOf([]byte{0xff, 0xff, 0xff, 0xff})}
	var dst row
	allocs := testing.AllocsPerRun(100, func() {
		if err := plan.DecodeInto(reader.reader(), &dst); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 || dst.V != nil {
		t.Fatalf("allocs=%v V=%#v", allocs, dst.V)
	}
}

// TestNarrowedTimeCodecsNoAllocations checks that an uncompiled date into
// time.Time and time into time.Duration do not rebuild their codecs.
func TestNarrowedTimeCodecsNoAllocations(t *testing.T) {
	date := ScalarReader(t, KindDate, CellPresent, []byte{0x80, 0, 0, 1})
	if allocs := testing.AllocsPerRun(100, func() {
		if _, err := TimestampTimeCodec.Decode(date); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("date: allocs=%v", allocs)
	}
	tod := ScalarReader(t, KindTime, CellPresent, []byte{0, 0, 0, 0, 0, 0, 0, 1})
	if allocs := testing.AllocsPerRun(100, func() {
		if _, err := TimeDurationCodec.Decode(tod); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("time: allocs=%v", allocs)
	}
}

// intoCodec is an application codec with an exported DecodeInto, which must
// not see a NULL cell either.
type intoCodec struct{ zeroingDecoder }

func (intoCodec) Encode(w *ValueWriter, v int) error { return Int32Codec.Encode(w, int32(v)) }
func (d intoCodec) DecodeInto(r ValueReader, dst *int) error {
	*d.calls++
	*dst = int(r.Bytes().Len())
	return nil
}

// TestNullDecoderRuleDecodeInto checks the NULL rule on the uncompiled paths
// that call a decoder's DecodeInto.
func TestNullDecoderRuleDecodeInto(t *testing.T) {
	calls := 0
	codec := intoCodec{zeroingDecoder{&calls}}
	null := ScalarReader(t, KindInt, CellNull)
	var dst int
	if err := decodeValueInto[int](codec, null, &dst); !errors.Is(err, ErrNull) || calls != 0 {
		t.Fatalf("decodeValueInto: %v calls=%d", err, calls)
	}
	var empty MaybeEmpty[int]
	if err := MaybeEmptyCodec[int](codec).(emptyCodec[int]).DecodeInto(null, &empty); !errors.Is(err, ErrNull) || calls != 0 {
		t.Fatalf("MaybeEmptyCodec: %v calls=%d", err, calls)
	}
	if err := decodeValueInto[int](codec, ScalarReader(t, KindInt, CellPresent, []byte{0, 0, 0, 7}), &dst); err != nil || dst != 4 || calls != 1 {
		t.Fatalf("present: %d, %v, calls=%d", dst, err, calls)
	}
}
