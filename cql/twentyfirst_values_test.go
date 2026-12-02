// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/scylladb/gocql/v2/internal/wire"
)

// civilDate is a struct-shaped text marshaler with exported fields, as
// cloud.google.com/go/civil's Date is.
type civilDate struct{ Year, Month, Day int }

func (d civilDate) MarshalText() ([]byte, error) {
	return fmt.Appendf(nil, "%04d-%02d-%02d", d.Year, d.Month, d.Day), nil
}

func (d *civilDate) UnmarshalText(b []byte) error {
	_, err := fmt.Sscanf(string(b), "%d-%d-%d", &d.Year, &d.Month, &d.Day)
	return err
}

// unmappedMarshaler has text methods and an exported field no codec maps,
// so it maps no UDT or tuple.
type unmappedMarshaler struct {
	C chan int
	S string
}

func (u unmappedMarshaler) MarshalText() ([]byte, error) { return []byte(u.S), nil }
func (u *unmappedMarshaler) UnmarshalText(b []byte) error {
	u.S = string(b)
	return nil
}

// scanOnly is a struct with only UnmarshalText, which decodes text.
type scanOnly struct{ S string }

func (s *scanOnly) UnmarshalText(b []byte) error {
	s.S = string(b)
	return nil
}

func valueRow(t *testing.T, cols Columns, values ...Value) []byte {
	t.Helper()
	chain, err := encodeValueRow(cols, values)
	if err != nil {
		t.Fatal(err)
	}
	return chainBytes(t, chain)
}

// TestStructMarshalerByColumnKind checks that a struct with marshaling
// methods maps a UDT or a tuple by its fields and any other column through
// its methods, whichever the column is when the plan compiles, in RowOf,
// ParamsOf, StreamRowOf and CodecOf.
func TestStructMarshalerByColumnKind(t *testing.T) {
	c := CodecOf[civilDate]()
	d := civilDate{2026, 1, 2}
	text := ValueOf(TextType, c, d)
	if s, err := ValueAs(text, StringCodec); err != nil || s != "2026-01-02" {
		t.Fatalf("text: %q, %v", s, err)
	}
	if back, err := ValueAs(text, c); err != nil || back != d {
		t.Fatalf("text back: %v, %v", back, err)
	}
	date := ValueOf(DateType, c, d)
	if got, err := ValueAs(date, DateCodec); err != nil || got != MustParseDate("2026-01-02") {
		t.Fatalf("date: %v, %v", got, err)
	}
	if back, err := ValueAs(date, c); err != nil || back != d {
		t.Fatalf("date back: %v, %v", back, err)
	}
	tuple := ValueOf(TupleType(BigIntType, BigIntType, BigIntType), c, d)
	if err := tuple.Err(); err != nil {
		t.Fatal(err)
	}
	if back, err := ValueAs(tuple, c); err != nil || back != d {
		t.Fatalf("tuple back: %v, %v", back, err)
	}
	err := ValueOf(IntType, c, d).Err()
	if err == nil || !strings.Contains(err.Error(), "methods MarshalText and UnmarshalText") {
		t.Fatalf("int: %v", err)
	}

	type row struct {
		D civilDate `cql:"d"`
	}
	for _, typ := range []DataType{TextType, DateType, TupleType(BigIntType, BigIntType, BigIntType)} {
		cols := NewColumns(ColumnSpec{Name: "d", Type: typ})
		value := ValueOf(typ, c, d)
		data := valueRow(t, cols, value)
		chain, err := encodeValueRow(cols, []Value{value})
		if err != nil {
			t.Fatal(err)
		}
		if got := decodeTestRow(t, cols, RowOf[row](), chain); got.D != d {
			t.Fatalf("%s RowOf: %v", typ, got)
		}
		var got row
		streamDecodeRow(t, cols, StreamRowOf[row](), data, &got)
		if got.D != d {
			t.Fatalf("%s StreamRowOf: %v", typ, got)
		}
		if raw := chainBytes(t, encodeTestParams(t, cols, ParamsOf[row](), row{D: d})); len(raw) == 0 {
			t.Fatalf("%s ParamsOf: nothing encoded", typ)
		}
	}
	if _, err := StreamRowOf[row]().Compile(NewColumns(ColumnSpec{Name: "d", Type: IntType})); err == nil || !strings.Contains(err.Error(), "MarshalText") {
		t.Fatalf("StreamRowOf int: %v", err)
	}

	// Fields that map no UDT leave the methods: a UDT fails with the
	// fields' error, text maps.
	u := CodecOf[unmappedMarshaler]()
	if back, err := ValueAs(ValueOf(TextType, u, unmappedMarshaler{S: "x"}), u); err != nil || back.S != "x" {
		t.Fatalf("unmapped text: %v, %v", back, err)
	}
	if err := u.CheckType(UDTType("ks", "u", ColumnSpec{Name: "s", Type: TextType})); err == nil || !strings.Contains(err.Error(), "chan") {
		t.Fatalf("unmapped UDT: %v", err)
	}
	type unmappedRow struct {
		U unmappedMarshaler `cql:"u"`
	}
	cols := NewColumns(ColumnSpec{Name: "u", Type: TextType})
	var ur unmappedRow
	streamDecodeRow(t, cols, StreamRowOf[unmappedRow](), valueRow(t, cols, TextValue("y")), &ur)
	if ur.U.S != "y" {
		t.Fatalf("unmapped StreamRowOf: %v", ur)
	}

	// A struct with only UnmarshalText decodes text through it.
	type scanRow struct {
		S scanOnly `cql:"s"`
	}
	chain, err := encodeValueRow(NewColumns(ColumnSpec{Name: "s", Type: TextType}), []Value{TextValue("z")})
	if err != nil {
		t.Fatal(err)
	}
	if got := decodeTestRow(t, NewColumns(ColumnSpec{Name: "s", Type: TextType}), RowOf[scanRow](), chain); got.S.S != "z" {
		t.Fatalf("scanOnly: %v", got)
	}
	if _, err := ParamsOf[scanRow]().Compile(NewColumns(ColumnSpec{Name: "s", Type: TextType})); err == nil || !strings.Contains(err.Error(), "method UnmarshalText") {
		t.Fatalf("scanOnly ParamsOf: %v", err)
	}
}

// TestRecordMarshalerUncompiled runs the uncompiled codec of a struct
// marshaler, which compiles for each value's column.
func TestRecordMarshalerUncompiled(t *testing.T) {
	m, _ := marshalerOf(reflect.TypeFor[civilDate]())
	d, err := deriveField(reflect.TypeFor[civilDate](), "", nil, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	c, ok := d.codec.(recordMarshalerR)
	if !ok {
		t.Fatalf("codec %T", d.codec)
	}
	src := civilDate{2026, 3, 4}
	for _, typ := range []DataType{TextType, TupleType(BigIntType, BigIntType, BigIntType)} {
		v := ValueOf(typ, encoderOf(c), unsafe.Pointer(&src))
		if err := v.Err(); err != nil {
			t.Fatalf("%s: %v", typ, err)
		}
		var dst civilDate
		if _, err := ValueAs(v, rDecoderAt{c: c, p: unsafe.Pointer(&dst)}); err != nil || dst != src {
			t.Fatalf("%s: %v, %v", typ, dst, err)
		}
	}
	if err := ValueOf(IntType, encoderOf(c), unsafe.Pointer(&src)).Err(); err == nil {
		t.Fatal("int encoded")
	}
	if _, err := ValueAs(IntValue(1), rDecoderAt{c: c, p: unsafe.Pointer(&src)}); err == nil {
		t.Fatal("int decoded")
	}
	var out civilDate
	c.clone(unsafe.Pointer(&out), unsafe.Pointer(&src))
	c.detach(unsafe.Pointer(&out))
	if out != src {
		t.Fatalf("clone: %v", out)
	}
	failed := recordMarshalerR{recordErr: errors.New("no record"), marshal: m}
	if _, err := failed.compile(TupleType(IntType), decDir); err == nil || err.Error() != "no record" {
		t.Fatalf("failed record: %v", err)
	}
	failed.clone(unsafe.Pointer(&out), unsafe.Pointer(&src))
	failed.detach(unsafe.Pointer(&out))
	if out != src {
		t.Fatalf("failed clone: %v", out)
	}
	if got := (marshalerR{}).methods(); got != "no marshaling methods" {
		t.Fatal(got)
	}
	if dd := recordMarshalerDerived(marshalerR{textDec: true}, derived{}, errors.New("x")); !dd.noEncode || dd.decodes {
		t.Fatalf("decode-only methods without a record: %+v", dd)
	}
}

// rDecoderAt decodes into p with c, to run an uncompiled rcodec's decode.
type rDecoderAt struct {
	c rcodec
	p unsafe.Pointer
}

func (rDecoderAt) CheckType(DataType) error { return nil }
func (d rDecoderAt) Decode(r ValueReader) (int, error) {
	return 0, d.c.decode(r, d.p)
}
func (rDecoderAt) Clone(v int) int { return v }

// TestNewTimeUUIDAtUnique checks that NewTimeUUIDAt never repeats a UUID
// for one time, from one goroutine or many, stepping the timestamp by 100
// nanoseconds, and that the node is random with the multicast bit set.
func TestNewTimeUUIDAtUnique(t *testing.T) {
	at := time.UnixMilli(1_700_000_000_000)
	const n = 100_000
	seen := make(map[TimeUUID]bool, n)
	var first TimeUUID
	for i := range n {
		u := NewTimeUUIDAt(at)
		if seen[u] {
			t.Fatalf("duplicate %s at %d", u, i)
		}
		seen[u] = true
		if i == 0 {
			first = u
		}
	}
	if first.Node()[0]&0x01 == 0 {
		t.Fatalf("node %x has no multicast bit", first.Node())
	}
	if got := NewTimeUUIDAt(at).Time(); got.Before(at) || got.Sub(at) > time.Second {
		t.Fatalf("stepped to %v from %v", got, at)
	}

	var mu sync.Mutex
	clear(seen)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			local := make([]TimeUUID, 0, n/8)
			for range n / 8 {
				local = append(local, NewTimeUUIDAt(at))
				local = append(local, NewTimeUUID())
			}
			mu.Lock()
			defer mu.Unlock()
			for _, u := range local {
				if seen[u] {
					t.Errorf("duplicate %s", u)
					return
				}
				seen[u] = true
			}
		}()
	}
	wg.Wait()
}

// TestTimeUUIDStateRuns checks the runs timeUUIDState issues: a timestamp
// far behind the last one, or before the run, starts a new run with the
// next clock sequence, and the largest timestamp does not overflow.
func TestTimeUUIDStateRuns(t *testing.T) {
	var s timeUUIDState
	a := TimeUUID(s.at(1000))
	b := TimeUUID(s.at(1000))
	if a.Ticks()+1 != b.Ticks() || a.Clock() != b.Clock() {
		t.Fatalf("step: %d/%d, %d/%d", a.Ticks(), a.Clock(), b.Ticks(), b.Clock())
	}
	c := TimeUUID(s.at(500))
	if c.Ticks() != 500 || c.Clock() == b.Clock() {
		t.Fatalf("earlier time: %d/%d", c.Ticks(), c.Clock())
	}
	d := TimeUUID(s.at(500 + maxTimeUUIDStep*3))
	e := TimeUUID(s.at(600))
	if d.Clock() != c.Clock() || e.Ticks() != 600 || e.Clock() == d.Clock() {
		t.Fatalf("far behind: %d/%d after %d/%d", e.Ticks(), e.Clock(), d.Ticks(), d.Clock())
	}
	m1 := TimeUUID(s.at(maxTimeUUIDTicks))
	m2 := TimeUUID(s.at(maxTimeUUIDTicks))
	if m1 == m2 || m2.Ticks() != maxTimeUUIDTicks {
		t.Fatalf("max: %s, %s", m1, m2)
	}

	// NewTimeUUID's timestamps strictly increase with their own clock
	// sequence, which NewTimeUUIDAt's runs skip.
	n1 := TimeUUID(s.now(2000))
	n2 := TimeUUID(s.now(1500))
	if n2.Ticks() != 2001 || n1.Clock() != n2.Clock() || n1.Clock() == m2.Clock() {
		t.Fatalf("now: %d/%d, %d/%d", n1.Ticks(), n1.Clock(), n2.Ticks(), n2.Clock())
	}
	for range 1 << 15 {
		if u := TimeUUID(s.at(10)); u.Clock() == s.nowClock {
			t.Fatalf("NewTimeUUIDAt took NewTimeUUID's clock sequence %d", u.Clock())
		}
		s.at(10 + 2*maxTimeUUIDStep)
	}
}

// TestSQLNullTypes checks that the database/sql nullable types map as
// Nullable of their value in RowOf, ParamsOf, StreamRowOf and CodecOf.
func TestSQLNullTypes(t *testing.T) {
	type row struct {
		S  sql.NullString          `cql:"s"`
		I  sql.NullInt64           `cql:"i"`
		I3 sql.NullInt32           `cql:"i3"`
		I2 sql.NullInt16           `cql:"i2"`
		F  sql.NullFloat64         `cql:"f"`
		B  sql.NullBool            `cql:"b"`
		T  sql.NullTime            `cql:"t"`
		G  sql.Null[string]        `cql:"g"`
		L  []sql.Null[int32]       `cql:"l"`
		P  *sql.NullString         `cql:"p"`
		M  map[string]sql.NullBool `cql:"m"`
	}
	cols := NewColumns(
		ColumnSpec{Name: "s", Type: TextType}, ColumnSpec{Name: "i", Type: BigIntType},
		ColumnSpec{Name: "i3", Type: IntType}, ColumnSpec{Name: "i2", Type: SmallIntType},
		ColumnSpec{Name: "f", Type: DoubleType}, ColumnSpec{Name: "b", Type: BooleanType},
		ColumnSpec{Name: "t", Type: TimestampType}, ColumnSpec{Name: "g", Type: TextType},
		ColumnSpec{Name: "l", Type: ListType(IntType)}, ColumnSpec{Name: "p", Type: TextType},
		ColumnSpec{Name: "m", Type: MapType(TextType, BooleanType)},
	)
	when := time.UnixMilli(1_767_323_045_123).UTC()
	want := row{
		S: sql.NullString{String: "a", Valid: true}, I: sql.NullInt64{Int64: 7, Valid: true},
		I2: sql.NullInt16{Int16: 2, Valid: true}, F: sql.NullFloat64{Float64: 1.5, Valid: true},
		B: sql.NullBool{Bool: true, Valid: true}, T: sql.NullTime{Time: when, Valid: true},
		G: sql.Null[string]{V: "g", Valid: true}, L: []sql.Null[int32]{{V: 1, Valid: true}},
		P: &sql.NullString{String: "p", Valid: true}, M: map[string]sql.NullBool{"k": {Bool: true, Valid: true}},
	}
	chain := encodeTestParams(t, cols, ParamsOf[row](), want)
	got := decodeTestRow(t, cols, RowOf[row](), chain)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("RowOf:\n got %+v\nwant %+v", got, want)
	}
	var streamed row
	if err := streamDecodeGrowing(t, cols, StreamRowOf[row](), chainBytes(t, chain), &streamed); err != nil {
		t.Fatal(err)
	}
	if streamed.S != want.S || streamed.I3.Valid || streamed.T != want.T || streamed.G != want.G {
		t.Fatalf("StreamRowOf: %+v", streamed)
	}

	// The zero value binds NULL, and NULL decodes as invalid.
	null := ValueOf(TextType, CodecOf[sql.NullString](), sql.NullString{})
	if !null.IsNull() {
		t.Fatalf("zero NullString bound %v", null)
	}
	if v, err := ValueAs(null, CodecOf[sql.NullString]()); err != nil || v.Valid {
		t.Fatalf("NULL: %v, %v", v, err)
	}
	if err := CodecOf[sql.NullString]().CheckType(TupleType(TextType, BooleanType)); err == nil {
		t.Fatal("NullString mapped a tuple")
	}
	if err := CheckMapping(ParamsOf[struct {
		B sql.NullByte `cql:"b"`
	}]()); err == nil || !strings.Contains(err.Error(), "signed") {
		t.Fatalf("NullByte: %v", err)
	}
	if typ, ok := defaultType(reflect.TypeFor[sql.NullInt32]()); !ok || typ.Kind() != KindInt {
		t.Fatalf("default type: %v, %v", typ, ok)
	}
	for _, typ := range []reflect.Type{reflect.TypeFor[struct{ A, B bool }](), reflect.TypeFor[sql.NullString]()} {
		if got := sqlNullable(typ); got != (typ.PkgPath() == "database/sql") {
			t.Errorf("sqlNullable(%s) = %v", typ, got)
		}
	}
	if sqlNullable(reflect.TypeFor[sql.DBStats]()) || sqlNullable(reflect.TypeFor[sql.TxOptions]()) {
		t.Error("a database/sql struct that is not nullable")
	}
}

// TestDateTimeTextForms checks the text forms of date, time, timestamp
// and duration columns for a text-marshaling type.
func TestDateTimeTextForms(t *testing.T) {
	text := CodecOf[textUUID]()
	for _, tc := range []struct {
		typ      DataType
		in, want string
	}{
		{DateType, "2026-01-02", "2026-01-02"},
		{TimeType, "15:04:05.5", "15:04:05.500000000"},
		{TimestampType, "2026-01-02T15:04:05.123456789+01:00", "2026-01-02T14:04:05.123Z"},
		{DurationType, "P1DT2H", "1d2h"},
	} {
		v := ValueOf(tc.typ, text, textUUID{tc.in})
		if err := v.Err(); err != nil {
			t.Fatalf("%s: %v", tc.typ, err)
		}
		back, err := ValueAs(v, text)
		if err != nil || back.s != tc.want {
			t.Fatalf("%s: %q, %v", tc.typ, back.s, err)
		}
		if err := ValueOf(tc.typ, text, textUUID{"nope"}).Err(); err == nil {
			t.Fatalf("%s: bad text bound", tc.typ)
		}
	}
	// time.Time's RFC 3339 text maps a timestamp through TextMarshalerCodec
	// too, as a type printing it would.
	if _, err := textFormOf(KindDate, []byte{1}); err == nil {
		t.Fatal("a short date decoded")
	}
	tm := TextMarshalerCodec[textUUID]()
	if err := tm.CheckType(DurationType); err != nil {
		t.Fatal(err)
	}
}

// TestTimeUUIDOnUUIDColumn checks that TimeUUIDCodec and StreamTimeUUID map
// a uuid column, rejecting another version when decoding.
func TestTimeUUIDOnUUIDColumn(t *testing.T) {
	u := NewTimeUUID()
	v := ValueOf(UUIDType, TimeUUIDCodec, u)
	if got, err := ValueAs(v, TimeUUIDCodec); err != nil || got != u {
		t.Fatalf("uuid: %v, %v", got, err)
	}
	random := ValueOf(UUIDType, UUIDCodec, NewRandomUUID())
	if _, err := ValueAs(random, TimeUUIDCodec); err == nil || !strings.Contains(err.Error(), "decode the column into cql.UUID") {
		t.Fatalf("random uuid: %v", err)
	}
	type row struct {
		ID TimeUUID `cql:"id"`
	}
	cols := NewColumns(ColumnSpec{Name: "id", Type: UUIDType})
	chain := encodeTestParams(t, cols, ParamsOf[row](), row{ID: u})
	if got := decodeTestRow(t, cols, RowOf[row](), chain); got.ID != u {
		t.Fatalf("RowOf: %v", got)
	}
	var got row
	streamDecodeRow(t, cols, StreamRowOf[row](), chainBytes(t, chain), &got)
	if got.ID != u {
		t.Fatalf("StreamRowOf: %v", got)
	}
	var dst TimeUUID
	if err := StreamDecodeFixture(t, UUIDType, StreamTimeUUID, streamEncodedFixture(t, UUIDType, UUIDCodec, NewRandomUUID()), &dst, 0); err == nil {
		t.Fatal("StreamTimeUUID decoded a version 4 uuid")
	}
	if _, err := timeUUIDOf(KindTimeUUID, NewRandomUUID()); err == nil {
		t.Fatal("version 4 timeuuid")
	}
}

// TestByteSliceTextColumns checks that an untagged []byte, and
// json.RawMessage, map a text or ascii column as well as a blob.
func TestByteSliceTextColumns(t *testing.T) {
	raw := json.RawMessage(`{"a":1}`)
	c := CodecOf[json.RawMessage]()
	for _, typ := range []DataType{TextType, ASCIIType, BlobType} {
		v := ValueOf(typ, c, raw)
		if err := v.Err(); err != nil {
			t.Fatalf("%s: %v", typ, err)
		}
		if back, err := ValueAs(v, c); err != nil || string(back) != string(raw) {
			t.Fatalf("%s: %s, %v", typ, back, err)
		}
	}
	if err := ValueOf(ASCIIType, ByteSliceCodec, []byte("é")).Err(); err == nil {
		t.Fatal("non-ASCII bound an ascii column")
	}
	if _, err := ValueAs(ValueOf(TextType, StringCodec, "x"), TextBytesCodec); err != nil {
		t.Fatal(err)
	}
	type row struct {
		Doc  json.RawMessage `cql:"doc"`
		Blob []byte          `cql:"blob"`
	}
	cols := NewColumns(ColumnSpec{Name: "doc", Type: TextType}, ColumnSpec{Name: "blob", Type: BlobType})
	want := row{Doc: raw, Blob: []byte{1, 2}}
	chain := encodeTestParams(t, cols, ParamsOf[row](), want)
	if got := decodeTestRow(t, cols, RowOf[row](), chain); string(got.Doc) != string(raw) || string(got.Blob) != string(want.Blob) {
		t.Fatalf("RowOf: %+v", got)
	}
	var got row
	if err := streamDecodeGrowing(t, cols, StreamRowOf[row](), chainBytes(t, chain), &got); err != nil {
		t.Fatal(err)
	}
	if string(got.Doc) != string(raw) || string(got.Blob) != string(want.Blob) {
		t.Fatalf("StreamRowOf: %+v", got)
	}
	textCols := NewColumns(ColumnSpec{Name: "doc", Type: TextType})
	textRow, err := encodeValueRow(textCols, []Value{TextValue("hi")})
	if err != nil {
		t.Fatal(err)
	}
	var direct []byte
	if err := (byteSliceCodec{}).decodeColumnInto(newRowReader(textCols, textRow, wire.NewLease(textRow, nil)), &direct); err != nil || string(direct) != "hi" {
		t.Fatalf("decodeColumnInto text: %q, %v", direct, err)
	}
	if err := ByteSliceCodec.CheckType(IntType); err == nil {
		t.Fatal("int")
	}
	var dst []byte
	if err := (byteSliceCodec{}).DecodeInto(newValueReader(IntType, CellPresent, wire.ChainOf([]byte{0, 0, 0, 1}), wire.Ref{}), &dst); err == nil {
		t.Fatal("int decoded")
	}
}

// TestUnsignedNoCodecMessage checks that the error for an unsigned integer
// field suggests a signed type or a converting codec.
func TestUnsignedNoCodecMessage(t *testing.T) {
	err := CheckMapping(ParamsOf[struct {
		N uint32 `cql:"n"`
	}]())
	if err == nil || !strings.Contains(err.Error(), "ConvertCodec(cql.Int64Codec") {
		t.Fatalf("uint32: %v", err)
	}
}
