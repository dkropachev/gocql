// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"reflect"
	"strings"
	"testing"
	"time"
	"unsafe"
)

// TestTimeUUIDSaturates checks that a time outside the range a version 1
// UUID holds saturates to its nearer end instead of wrapping around.
func TestTimeUUIDSaturates(t *testing.T) {
	first := time.Date(1582, time.October, 15, 0, 0, 0, 0, time.UTC)
	last := time.Unix(first.Unix()+maxTimeUUIDTicks/10_000_000, 0).UTC()
	for name, c := range map[string]struct {
		at   time.Time
		want time.Time
	}{
		"year 1500":     {time.Date(1500, 1, 1, 0, 0, 0, 0, time.UTC), first},
		"zero time":     {time.Time{}, first},
		"first":         {first, first},
		"year 6000":     {time.Date(6000, 1, 1, 0, 0, 0, 0, time.UTC), last},
		"far future":    {time.Unix(1<<62, 0), last},
		"far past":      {time.Unix(-1<<62, 0), first},
		"in range 2026": {time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)},
	} {
		for ctor, u := range map[string]TimeUUID{
			"NewTimeUUIDAt": NewTimeUUIDAt(c.at),
			"MinTimeUUID":   MinTimeUUID(c.at),
			"MaxTimeUUID":   MaxTimeUUID(c.at),
			"TimeUUIDWith":  TimeUUIDWith(c.at, 1, [6]byte{}),
		} {
			got := u.Time()
			if got.Truncate(time.Second) != c.want.Truncate(time.Second) || u.Version() != 1 {
				t.Errorf("%s(%s) = %s, version %d; want %s", ctor, name, got, u.Version(), c.want)
			}
		}
	}
	if MinTimeUUID(time.Date(1500, 1, 1, 0, 0, 0, 0, time.UTC)).Compare(MinTimeUUID(time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC))) >= 0 {
		t.Fatal("a time before 1582 sorts after 2000")
	}
}

// TestValueOfDeferredErr checks that ValueOf returns a Value whose Err
// reports what it could not encode, as the other Value constructors do.
func TestValueOfDeferredErr(t *testing.T) {
	if v := ValueOf(TextType, StringCodec, "a"); v.Err() != nil || CodecTestMust(v.Text()) != "a" {
		t.Fatalf("ValueOf(text) = %v, %v", v, v.Err())
	}
	bad := ValueOf(IntType, StringCodec, "a")
	if bad.Err() == nil {
		t.Fatal("ValueOf encoded a string as int")
	}
	if _, err := bad.Int64(); err == nil {
		t.Fatal("an accessor of a failed Value succeeded")
	}
	if err := ValueOf(IntType, ValueCodec, UnsetValue()).Err(); err == nil || !strings.Contains(err.Error(), "unset") {
		t.Fatalf("ValueOf(unset) = %v", err)
	}
}

// TestUUIDUnmarshalTextKeepsReceiver checks that UUID.UnmarshalText, like
// TimeUUID.UnmarshalText, leaves the receiver unchanged on error.
func TestUUIDUnmarshalTextKeepsReceiver(t *testing.T) {
	u := NewRandomUUID()
	before := u
	if err := u.UnmarshalText([]byte("not a uuid")); err == nil || u != before {
		t.Fatalf("UnmarshalText = %v, receiver %s, want %s", err, u, before)
	}
	tu := NewTimeUUID()
	beforeTU := tu
	if err := tu.UnmarshalText([]byte("not a uuid")); err == nil || tu != beforeTU {
		t.Fatalf("TimeUUID.UnmarshalText = %v, receiver %s, want %s", err, tu, beforeTU)
	}
	var holder struct{ ID UUID }
	holder.ID = before
	if err := json.Unmarshal([]byte(`{"ID":"zz"}`), &holder); err == nil || holder.ID != before {
		t.Fatalf("json.Unmarshal = %v, ID %s", err, holder.ID)
	}
}

// TestUDTTypeClearsFieldIdentity checks that UDTType keeps a field's name
// and type only, so a UDT built with column identities equals the one the
// server describes.
func TestUDTTypeClearsFieldIdentity(t *testing.T) {
	built := UDTType("ks", "u", ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "a", Type: IntType})
	plain := UDTType("ks", "u", ColumnSpec{Name: "a", Type: IntType})
	if !built.Equal(plain) {
		t.Fatalf("%v != %v", built, plain)
	}
	if f, _ := built.Fields().At(0); f.Keyspace != "" || f.Table != "" || f.Name != "a" {
		t.Fatalf("field %+v", f)
	}
}

// TestNoFieldCaseHint checks that a column or marker whose field differs
// only in case names that field in the error.
func TestNoFieldCaseHint(t *testing.T) {
	type row struct {
		UserID int32 `cql:"UserID"`
	}
	columns := NewColumns(ColumnSpec{Name: "userid", Type: IntType})
	_, err := RowOf[row]().Compile(columns)
	if err == nil || !strings.Contains(err.Error(), `field "UserID" differs only in case`) || !strings.Contains(err.Error(), "IgnoreUnknownFields") {
		t.Fatalf("RowOf: %v", err)
	}
	if _, err := ParamsOf[row]().Compile(columns); err == nil || !strings.Contains(err.Error(), `field "UserID" differs only in case`) {
		t.Fatalf("ParamsOf: %v", err)
	}
	if _, err := StreamRowOf[row]().Compile(columns); err == nil || !strings.Contains(err.Error(), `field "UserID" differs only in case`) {
		t.Fatalf("StreamRowOf: %v", err)
	}
	type other struct{ Name string }
	if _, err := RowOf[other]().Compile(columns); err == nil || strings.Contains(err.Error(), "differs only in case") {
		t.Fatalf("an unrelated field got the hint: %v", err)
	}
}

type seventeenthCelsius struct{ deci int32 }

var celsiusDecoder = ConvertDecoder(Int32Codec, func(v int32) (seventeenthCelsius, error) { return seventeenthCelsius{deci: v}, nil })

var celsiusEncoder = ConvertEncoder(Int32Codec, func(v seventeenthCelsius) (int32, error) { return v.deci, nil })

// TestWithDecoder checks that WithDecoder maps a decode-only type in
// RowOf, OneColumnOf and Types groups, and that the encoding mappings
// reject what they could not encode.
func TestWithDecoder(t *testing.T) {
	type reading struct {
		Temp  seventeenthCelsius
		Temps []seventeenthCelsius
		Max   *seventeenthCelsius
	}
	columns := NewColumns(ColumnSpec{Name: "temp", Type: IntType}, ColumnSpec{Name: "temps", Type: ListType(IntType)},
		ColumnSpec{Name: "max", Type: IntType})
	type source struct {
		Temp  int32
		Temps []int32
		Max   int32
	}
	data := encodeTestParams(t, columns, ParamsOf[source](), source{Temp: 215, Temps: []int32{1, 2}, Max: 300})
	if _, err := RowOf[reading]().Compile(columns); err == nil {
		t.Fatal("RowOf mapped a type with no codec")
	}
	got := decodeTestRow(t, columns, RowOf[reading](WithDecoder(celsiusDecoder)), data)
	if got.Temp.deci != 215 || len(got.Temps) != 2 || got.Temps[1].deci != 2 || got.Max == nil || got.Max.deci != 300 {
		t.Fatalf("decoded %+v", got)
	}

	// A Types group with WithEncoder and WithDecoder for one type serves
	// ParamsOf and RowOf.
	both := Types(WithEncoder(celsiusEncoder), WithDecoder(celsiusDecoder))
	in := reading{Temp: seventeenthCelsius{7}, Temps: []seventeenthCelsius{{8}}, Max: &seventeenthCelsius{9}}
	got = decodeTestRow(t, columns, RowOf[reading](both), encodeTestParams(t, columns, ParamsOf[reading](both), in))
	if got.Temp.deci != 7 || got.Temps[0].deci != 8 || got.Max.deci != 9 {
		t.Fatalf("round trip %+v", got)
	}

	// OneColumnOf decodes it; CodecOf and OneParamOf cannot encode it.
	one := NewColumns(ColumnSpec{Name: "temps", Type: ListType(IntType)})
	list := ValueOf(ListType(IntType), SliceCodec(Int32Codec), []int32{3, 4})
	temps, err := DecodeRow(OneColumnOf[[]seventeenthCelsius](WithDecoder(celsiusDecoder)), ValueField{Name: "temps", Value: list})
	if err != nil || len(temps) != 2 || temps[0].deci != 3 {
		t.Fatalf("OneColumnOf = %v, %v", temps, err)
	}
	if err := CheckMapping(CodecOf[[]seventeenthCelsius](WithDecoder(celsiusDecoder))); err == nil || !strings.Contains(err.Error(), "only decodes columns") {
		t.Fatalf("CodecOf = %v", err)
	}
	if _, err := OneParamOf[seventeenthCelsius](WithDecoder(celsiusDecoder)).Compile(one); err == nil || !strings.Contains(err.Error(), "only decodes columns") {
		t.Fatalf("OneParamOf = %v", err)
	}
	if err := mappingErr(ParamsOf[reading](WithDecoder(celsiusDecoder))); err == nil || !strings.Contains(err.Error(), "WithDecoder") {
		t.Fatalf("ParamsOf accepted WithDecoder alone: %v", err)
	}
	// StreamRowOf decodes V with WithDecoder's decoder through
	// StreamDecoderOf.
	if err := mappingErr(StreamRowOf[reading](WithDecoder(celsiusDecoder))); err != nil {
		t.Fatalf("StreamRowOf with WithDecoder alone: %v", err)
	}
	var verr *ValidationError
	if err := mappingErr(RowOf[reading](WithDecoder[seventeenthCelsius](nil))); !errors.As(err, &verr) {
		t.Fatalf("WithDecoder(nil) = %v", err)
	}
	if _, err := (derivedCodec[seventeenthCelsius]{c: leafR[seventeenthCelsius]{dec: celsiusDecoder}, decodes: true, noEncode: true}).forType(IntType); err != nil {
		t.Fatal(err)
	}
	if err := (derivedCodec[seventeenthCelsius]{noEncode: true}).Encode(nil, seventeenthCelsius{}); err == nil {
		t.Fatal("a decode-only codec encoded")
	}
}

// TestByteArrayFields checks that an array of bytes maps a blob of its
// length, and an array of 16 bytes a uuid, a timeuuid or a blob, in RowOf,
// ParamsOf, CodecOf and StreamRowOf.
func TestByteArrayFields(t *testing.T) {
	type hashes struct {
		Sum  [32]byte
		ID   [16]byte
		Raw  [16]byte
		Tag  [4]byte
		Tags [][4]byte
	}
	columns := NewColumns(ColumnSpec{Name: "sum", Type: BlobType}, ColumnSpec{Name: "id", Type: UUIDType},
		ColumnSpec{Name: "raw", Type: BlobType}, ColumnSpec{Name: "tag", Type: BlobType}, ColumnSpec{Name: "tags", Type: ListType(BlobType)})
	var in hashes
	for i := range in.Sum {
		in.Sum[i] = byte(i)
	}
	in.ID = NewRandomUUID()
	in.Raw = [16]byte{1, 2, 3}
	in.Tag = [4]byte{9, 8, 7, 6}
	in.Tags = [][4]byte{{1}, {2}}
	data := encodeTestParams(t, columns, ParamsOf[hashes](), in)
	got := decodeTestRow(t, columns, RowOf[hashes](), data)
	if got.Sum != in.Sum || got.ID != in.ID || got.Raw != in.Raw || got.Tag != in.Tag || len(got.Tags) != 2 || got.Tags[1] != in.Tags[1] {
		t.Fatalf("decoded %+v, want %+v", got, in)
	}
	var streamed hashes
	if err := streamDecodeGrowing(t, columns, StreamRowOf[hashes](), chainBytes(t, data), &streamed); err != nil {
		t.Fatal(err)
	}
	if streamed.Sum != in.Sum || streamed.ID != in.ID || streamed.Raw != in.Raw || streamed.Tag != in.Tag || len(streamed.Tags) != 2 {
		t.Fatalf("streamed %+v", streamed)
	}

	// A blob of another length fails, buffered and streamed.
	type short struct{ Sum [8]byte }
	shortCols := NewColumns(ColumnSpec{Name: "sum", Type: BlobType})
	type blob struct{ Sum []byte }
	shortData := encodeTestParams(t, shortCols, ParamsOf[blob](), blob{Sum: []byte{1, 2, 3}})
	plan, err := RowOf[short]().Compile(shortCols)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeRow(RowOf[short](), ValueField{Name: "sum", Value: BlobValue([]byte{1, 2, 3})}); err == nil || !strings.Contains(err.Error(), "8 bytes") {
		t.Fatalf("a short blob: %v", err)
	}
	_ = plan
	var dst short
	if err := streamDecodeGrowing(t, shortCols, StreamRowOf[short](), chainBytes(t, shortData), &dst); err == nil || !strings.Contains(err.Error(), "8 bytes") {
		t.Fatalf("a short streamed blob: %v", err)
	}

	// Another kind fails at compile time, naming what the array maps.
	textCols := NewColumns(ColumnSpec{Name: "sum", Type: TextType})
	if _, err := RowOf[short]().Compile(textCols); err == nil || !strings.Contains(err.Error(), "blob of 8 bytes") {
		t.Fatalf("text column: %v", err)
	}
	type id struct{ ID [16]byte }
	if _, err := StreamRowOf[id]().Compile(textCols2("id")); err == nil || !strings.Contains(err.Error(), "uuid, a timeuuid or a blob of 16 bytes") {
		t.Fatalf("streamed text column: %v", err)
	}
	if _, err := StreamRowOf[short]().Compile(textCols); err == nil || !strings.Contains(err.Error(), "blob of 8 bytes") {
		t.Fatalf("streamed text column: %v", err)
	}

	// ByteArrayCodec and CodecOf code a blob, and a uuid or timeuuid for
	// 16 bytes.
	codec := ByteArrayCodec[[16]byte]()
	tu := NewTimeUUID()
	for _, typ := range []DataType{BlobType, UUIDType, TimeUUIDType} {
		v := ValueOf(typ, codec, [16]byte(tu))
		if back, err := ValueAs(v, codec); err != nil || back != [16]byte(tu) {
			t.Errorf("%s: %v, %v", typ, back, err)
		}
	}
	derived := CodecOf[[3]byte]()
	if back, err := ValueAs(ValueOf(BlobType, derived, [3]byte{1, 2, 3}), derived); err != nil || back != [3]byte{1, 2, 3} {
		t.Fatalf("CodecOf[[3]byte] = %v, %v", back, err)
	}
	if err := ByteArrayCodec[[3]byte]().CheckType(UUIDType); err == nil {
		t.Fatal("[3]byte mapped a uuid")
	}
	if err := ByteArrayCodec[int]().CheckType(BlobType); err == nil {
		t.Fatal("ByteArrayCodec[int] compiled")
	}
	if _, err := ValueAs(ValueOf(BlobType, ByteSliceCodec, nil), codec); !errors.Is(err, ErrNull) {
		t.Fatalf("NULL: %v", err)
	}
	// clone copies the bytes.
	c := newByteArrayR(reflect.TypeFor[[4]byte]())
	src, dst4 := [4]byte{1, 2, 3, 4}, [4]byte{}
	c.clone(unsafe.Pointer(&dst4), unsafe.Pointer(&src))
	c.detach(unsafe.Pointer(&dst4))
	if dst4 != src {
		t.Fatalf("clone = %v", dst4)
	}
	var s streamByteArray = streamByteArray{typ: reflect.TypeFor[[4]byte]()}
	s.Reset((*erasedBase)(unsafe.Pointer(&dst4)))
	streamByteArrayPlan{size: 4}.Reset((*erasedBase)(unsafe.Pointer(&src)))
	if dst4 != [4]byte{} || src != [4]byte{} {
		t.Fatal("Reset left bytes")
	}
	if err := (streamByteArrayPlan{size: 4}).DecodeInto(nil, nil); err == nil {
		t.Fatal("DecodeInto(nil)")
	}
}

func textCols2(name string) Columns { return NewColumns(ColumnSpec{Name: name, Type: TextType}) }

// marshaled has only unexported fields, so it maps no UDT or tuple, and
// codes as text "a:b" or as two bytes.
type marshaled struct{ a, b byte }

func (m marshaled) MarshalText() ([]byte, error) {
	if m.a == 0xff {
		return nil, errors.New("unmarshalable")
	}
	return fmt.Appendf(nil, "%c:%c", m.a, m.b), nil
}
func (m *marshaled) UnmarshalText(b []byte) error {
	if len(b) != 3 || b[1] != ':' {
		return fmt.Errorf("bad text %q", b)
	}
	m.a, m.b = b[0], b[2]
	return nil
}
func (m marshaled) MarshalBinary() ([]byte, error) { return []byte{m.a, m.b}, nil }
func (m *marshaled) UnmarshalBinary(b []byte) error {
	if len(b) != 2 {
		return fmt.Errorf("bad binary %v", b)
	}
	m.a, m.b = b[0], b[1]
	return nil
}

type textOnly struct{ s string }

func (m textOnly) MarshalText() ([]byte, error) { return []byte(m.s), nil }

// TestMarshalerFallback checks that a type with no other codec maps a text
// or ascii column through MarshalText and UnmarshalText and a blob through
// MarshalBinary and UnmarshalBinary, chosen by the column.
func TestMarshalerFallback(t *testing.T) {
	type row struct {
		Text   marshaled
		ASCII  marshaled
		Blob   marshaled
		Ptr    *marshaled
		List   []marshaled
		Prefix netip.Prefix
	}
	columns := NewColumns(ColumnSpec{Name: "text", Type: TextType}, ColumnSpec{Name: "ascii", Type: ASCIIType},
		ColumnSpec{Name: "blob", Type: BlobType}, ColumnSpec{Name: "ptr", Type: TextType},
		ColumnSpec{Name: "list", Type: ListType(BlobType)}, ColumnSpec{Name: "prefix", Type: TextType})
	in := row{Text: marshaled{'x', 'y'}, ASCII: marshaled{'a', 'b'}, Blob: marshaled{1, 2}, Ptr: &marshaled{'p', 'q'},
		List: []marshaled{{3, 4}}, Prefix: netip.MustParsePrefix("10.0.0.0/8")}
	data := encodeTestParams(t, columns, ParamsOf[row](), in)
	got := decodeTestRow(t, columns, RowOf[row](), data)
	if got.Text != in.Text || got.ASCII != in.ASCII || got.Blob != in.Blob || *got.Ptr != *in.Ptr || got.List[0] != in.List[0] || got.Prefix != in.Prefix {
		t.Fatalf("decoded %+v, want %+v", got, in)
	}
	raw := chainBytes(t, data)
	if !bytes.Contains(raw, []byte("x:y")) || !bytes.Contains(raw, []byte("10.0.0.0/8")) {
		t.Fatalf("encoded %q", raw)
	}

	// CodecOf derives it too.
	c := CodecOf[marshaled]()
	for _, typ := range []DataType{TextType, BlobType} {
		if back, err := ValueAs(ValueOf(typ, c, marshaled{'m', 'n'}), c); err != nil || back != (marshaled{'m', 'n'}) {
			t.Errorf("%s: %v, %v", typ, back, err)
		}
	}
	if err := ValueOf(TextType, c, marshaled{0xff, 0}).Err(); err == nil || !strings.Contains(err.Error(), "unmarshalable") {
		t.Fatalf("a MarshalText error: %v", err)
	}
	if err := ValueOf(ASCIIType, c, marshaled{'é', 'x'}).Err(); err == nil {
		t.Fatal("non-ASCII text bound to ascii")
	}
	if _, err := ValueAs(TextValue("bad"), c); err == nil || !strings.Contains(err.Error(), "bad text") {
		t.Fatalf("an UnmarshalText error: %v", err)
	}
	if _, err := ValueAs(BlobValue([]byte{1}), c); err == nil {
		t.Fatal("an UnmarshalBinary error was lost")
	}
	if _, err := ValueAs(ValueOf(TextType, StringCodec, "\xff:a"), c); err == nil {
		t.Fatal("invalid UTF-8 decoded")
	}
	if err := c.CheckType(IntType); err == nil || !strings.Contains(err.Error(), "text, ascii, decimal, varint, uuid, timeuuid, inet, date, time, timestamp, duration or blob") {
		t.Fatalf("int column: %v", err)
	}

	// A type with only MarshalText binds text, and no column decodes it.
	if err := CheckMapping(CodecOf[textOnly]()); err == nil || !strings.Contains(err.Error(), "only binds parameters") {
		t.Fatalf("CodecOf[textOnly] = %v", err)
	}
	type bound struct{ V textOnly }
	textCol := NewColumns(ColumnSpec{Name: "v", Type: TextType})
	if raw := chainBytes(t, encodeTestParams(t, textCol, ParamsOf[bound](), bound{V: textOnly{"hi"}})); !bytes.Contains(raw, []byte("hi")) {
		t.Fatalf("encoded %q", raw)
	}
	if _, err := ParamsOf[bound]().Compile(NewColumns(ColumnSpec{Name: "v", Type: BlobType})); err == nil || !strings.Contains(err.Error(), "but not both of a") {
		t.Fatalf("textOnly as blob: %v", err)
	}
	only := marshalerR{typ: reflect.TypeFor[marshaled](), textEnc: true, textDec: true}
	if _, err := only.compile(BlobType, decDir); err == nil || !strings.Contains(err.Error(), "timestamp or duration column") {
		t.Fatalf("text-only blob: %v", err)
	}
	only = marshalerR{typ: reflect.TypeFor[marshaled](), binEnc: true, binDec: true}
	if _, err := only.compile(TextType, decDir); err == nil || !strings.Contains(err.Error(), "a blob column") {
		t.Fatalf("binary-only text: %v", err)
	}
	m := marshaled{1, 2}
	var out marshaled
	(marshalerR{typ: reflect.TypeFor[marshaled]()}).clone(unsafe.Pointer(&out), unsafe.Pointer(&m))
	(marshalerR{}).detach(unsafe.Pointer(&out))
	if out != m {
		t.Fatalf("clone = %v", out)
	}
}
