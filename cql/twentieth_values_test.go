// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"math/big"
	"net/netip"
	"path/filepath"
	"strings"
	"testing"
	"time"

	inf "gopkg.in/inf.v0"
)

// textUUID is a uuid type known only by its text methods, as google/uuid's
// UUID is to the driver.
type textUUID struct{ s string }

func (u textUUID) MarshalText() ([]byte, error) { return []byte(u.s), nil }
func (u *textUUID) UnmarshalText(b []byte) error {
	u.s = string(b)
	return nil
}

// TestTextMarshalerFallbackKinds checks that a type with text methods maps
// decimal, varint, uuid, timeuuid and inet columns through the value's
// canonical text, as v1 converted inf.Dec and strings.
func TestTextMarshalerFallbackKinds(t *testing.T) {
	dec := CodecOf[inf.Dec]()
	for _, tc := range []struct {
		in, out string
		typ     DataType
	}{
		{"12.30", "12.30", DecimalType},
		{"-0.0000001", "-0.0000001", DecimalType},
		{"12300", "12300", DecimalType},
	} {
		d, ok := new(inf.Dec).SetString(tc.in)
		if !ok {
			t.Fatal(tc.in)
		}
		v := ValueOf(tc.typ, dec, *d)
		if err := v.Err(); err != nil {
			t.Fatalf("%s: %v", tc.in, err)
		}
		got, err := ValueAs(v, DecimalCodec)
		if err != nil || got.String() != MustParseDecimal(tc.out).String() {
			t.Fatalf("%s: bound %v, %v", tc.in, got, err)
		}
		back, err := ValueAs(v, dec)
		if err != nil || back.String() != tc.out {
			t.Fatalf("%s: decoded %v, %v", tc.in, back.String(), err)
		}
	}
	// A negative scale decodes in plain notation, which inf.Dec parses.
	neg := ValueOf(DecimalType, DecimalCodec, Decimal{Unscaled: VarintFromInt64(123), Scale: -2})
	if back, err := ValueAs(neg, dec); err != nil || back.String() != "12300" {
		t.Fatalf("negative scale: %v, %v", back.String(), err)
	}
	// A pointer field maps NULL as nil, as for any type.
	ptr, err := ValueAs(NullValue(), PointerCodec(dec))
	if err != nil || ptr != nil {
		t.Fatalf("NULL *inf.Dec: %v, %v", ptr, err)
	}

	text := CodecOf[textUUID]()
	u := NewRandomUUID()
	for _, typ := range []DataType{UUIDType, TimeUUIDType} {
		want := u
		if typ.Kind() == KindTimeUUID {
			want = UUID(NewTimeUUID())
		}
		v := ValueOf(typ, text, textUUID{want.String()})
		if got, err := ValueAs(v, UUIDCodec); err != nil || got != want {
			t.Fatalf("%s: %v, %v", typ, got, err)
		}
		if back, err := ValueAs(v, text); err != nil || back.s != want.String() {
			t.Fatalf("%s back: %v, %v", typ, back, err)
		}
	}
	if err := ValueOf(TimeUUIDType, text, textUUID{u.String()}).Err(); err == nil {
		t.Fatal("a version 4 uuid bound a timeuuid")
	}
	for typ, s := range map[DataType]string{VarintType: "-123456789012345678901234567890", InetType: "10.0.0.1"} {
		v := ValueOf(typ, text, textUUID{s})
		if back, err := ValueAs(v, text); err != nil || back.s != s {
			t.Fatalf("%s: %v, %v", typ, back, err)
		}
	}
	if err := ValueOf(InetType, text, textUUID{"nope"}).Err(); err == nil {
		t.Fatal("a bad address bound")
	}
	if err := ValueOf(BigIntType, text, textUUID{"1"}).Err(); err == nil || !strings.Contains(err.Error(), "decimal, varint, uuid, timeuuid, inet, date, time, timestamp or duration") {
		t.Fatalf("bigint: %v", err)
	}

	// TextMarshalerCodec maps the same kinds.
	tm := TextMarshalerCodec[textUUID]()
	v := ValueOf(InetType, tm, textUUID{"::1"})
	if got, err := ValueAs(v, AddrCodec); err != nil || got != netip.MustParseAddr("::1") {
		t.Fatalf("TextMarshalerCodec inet: %v, %v", got, err)
	}
	if back, err := ValueAs(v, tm); err != nil || back.s != "::1" {
		t.Fatalf("TextMarshalerCodec inet back: %v, %v", back, err)
	}
	if err := tm.CheckType(DecimalType); err != nil {
		t.Fatal(err)
	}
}

func TestTextFormOfMalformed(t *testing.T) {
	for k, b := range map[Kind][]byte{KindDecimal: {0, 0}, KindVarint: nil, KindUUID: {1}, KindInet: {1, 2}} {
		if _, err := textFormOf(k, b); err == nil {
			t.Errorf("%s: no error", k)
		}
	}
	if _, err := textFormOf(KindInt, []byte{0, 0, 0, 1}); err == nil {
		t.Error("int has a text form")
	}
	huge := Decimal{Unscaled: VarintFromInt64(1), Scale: -maxPlainZeros - 1}
	if s := decimalPlain(huge); !strings.Contains(s, "E+") {
		t.Errorf("huge negative scale: %s", s)
	}
	tiny := Decimal{Unscaled: VarintFromInt64(1), Scale: maxPlainZeros + 5}
	if s := decimalPlain(tiny); !strings.Contains(s, "E-") {
		t.Errorf("huge scale: %s", s)
	}
	if s := decimalPlain(Decimal{Scale: -3}); s != "0" {
		t.Errorf("zero: %s", s)
	}
}

// TestTimestampCodecTagOnInt64 checks that codec=TimestampCodec maps an
// int64 field of milliseconds, as v1 bound one.
func TestTimestampCodecTagOnInt64(t *testing.T) {
	type millis int64
	type event struct {
		At    int64           `cql:"at,codec=TimestampCodec"`
		Seen  millis          `cql:"seen,codec=TimestampCodec"`
		Opt   *int64          `cql:"opt,codec=TimestampCodec"`
		All   []int64         `cql:"all,codec=TimestampCodec"`
		Maybe Nullable[int64] `cql:"maybe,codec=TimestampCodec"`
	}
	udt := UDTType("ks", "event",
		ColumnSpec{Name: "at", Type: TimestampType},
		ColumnSpec{Name: "seen", Type: TimestampType},
		ColumnSpec{Name: "opt", Type: TimestampType},
		ColumnSpec{Name: "all", Type: ListType(TimestampType)},
		ColumnSpec{Name: "maybe", Type: TimestampType})
	c := CodecOf[event]()
	seven := int64(7)
	in := event{At: 1_700_000_000_000, Seen: 5, Opt: &seven, All: []int64{1, 2}, Maybe: NonNull(int64(3))}
	v := ValueOf(udt, c, in)
	if err := v.Err(); err != nil {
		t.Fatal(err)
	}
	out, err := ValueAs(v, c)
	if err != nil || out.At != in.At || out.Seen != 5 || *out.Opt != 7 || len(out.All) != 2 || out.Maybe.Value != 3 {
		t.Fatalf("round trip: %+v, %v", out, err)
	}
	// Without the tag an int64 field still fails on a timestamp column.
	type untagged struct{ At int64 }
	if err := CodecOf[untagged]().CheckType(UDTType("ks", "u", ColumnSpec{Name: "at", Type: TimestampType})); err == nil {
		t.Fatal("untagged int64 mapped a timestamp")
	}
	// Other types do not take the tag.
	type wrong struct {
		At int32 `cql:"at,codec=TimestampCodec"`
	}
	if err := CodecOf[wrong]().CheckType(UDTType("ks", "w", ColumnSpec{Name: "at", Type: TimestampType})); err == nil {
		t.Fatal("int32 took codec=TimestampCodec")
	}

	type streamed struct {
		At  int64  `cql:"at,codec=TimestampCodec"`
		Opt *int64 `cql:"opt,stream=Timestamp"`
	}
	columns := NewColumns(ColumnSpec{Name: "at", Type: TimestampType}, ColumnSpec{Name: "opt", Type: TimestampType})
	plan := CodecTestMust(StreamRowOf[streamed]().Compile(columns))
	at := time.UnixMilli(1234).UTC()
	data := append(streamCellBytes(encodeTimestampBytes(at)), streamCellBytes(encodeTimestampBytes(at))...)
	r, _ := streamReaderFixture(t, columns, &streamChunkSource{data: data, step: 1}, len(data))
	var dst streamed
	if err := plan.DecodeInto(r, &dst); err != nil || dst.At != 1234 || dst.Opt == nil || *dst.Opt != 1234 {
		t.Fatalf("stream: %+v, %v", dst, err)
	}
}

func encodeTimestampBytes(t time.Time) []byte {
	b := make([]byte, 8)
	ms := uint64(t.UnixMilli())
	for i := range 8 {
		b[7-i] = byte(ms >> (8 * i))
	}
	return b
}

// TestExportedVarsHaveTypes checks that every exported variable of the
// package declares its type and holds no function literal, so go doc
// shows each variable's type and not its implementation.
func TestExportedVarsHaveTypes(t *testing.T) {
	fs := token.NewFileSet()
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fs, name, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range f.Decls {
			g, ok := d.(*ast.GenDecl)
			if !ok || g.Tok != token.VAR {
				continue
			}
			for _, s := range g.Specs {
				vs := s.(*ast.ValueSpec)
				for i, n := range vs.Names {
					if !n.IsExported() {
						continue
					}
					if vs.Type == nil {
						t.Errorf("%s: exported variable %s has no explicit type", fs.Position(n.Pos()), n.Name)
					}
					if i < len(vs.Values) {
						ast.Inspect(vs.Values[i], func(x ast.Node) bool {
							if _, ok := x.(*ast.FuncLit); ok {
								t.Errorf("%s: exported variable %s is initialized with a function literal; move it into an unexported variable or function", fs.Position(x.Pos()), n.Name)
								return false
							}
							return true
						})
					}
				}
			}
		}
	}
}

func TestDecimalFromRat(t *testing.T) {
	for _, tc := range []struct {
		r     *big.Rat
		want  string
		scale int32
	}{
		{big.NewRat(1, 4), "0.25", 2},
		{big.NewRat(1, 4), "0.250", 3},
		{big.NewRat(-5, 2), "-2.5", 1},
		{big.NewRat(12300, 1), "1.23E+4", -2},
		{big.NewRat(0, 1), "0", 0},
	} {
		d, err := DecimalFromRat(tc.r, tc.scale)
		if err != nil || d.String() != tc.want || d.Scale != tc.scale || d.Rat().Cmp(tc.r) != 0 {
			t.Errorf("%s at %d: %v, %v; want %s", tc.r, tc.scale, d, err, tc.want)
		}
	}
	for _, tc := range []struct {
		r     *big.Rat
		scale int32
	}{{big.NewRat(1, 3), 10}, {big.NewRat(1, 4), 1}, {big.NewRat(12345, 1), -2}, {nil, 0}} {
		if _, err := DecimalFromRat(tc.r, tc.scale); !hasErrorType[*ValidationError](err) {
			t.Errorf("%v at %d: %v, want a ValidationError", tc.r, tc.scale, err)
		}
	}
	// == depends on the scale; Compare does not.
	a, b := MustParseDecimal("1.0"), MustParseDecimal("1")
	if a == b || a.Compare(b) != 0 {
		t.Fatal("1.0 and 1")
	}
}

func TestUUIDCompare(t *testing.T) {
	early := UUID(MinTimeUUID(time.Unix(100, 0)))
	late := UUID(MinTimeUUID(time.Unix(200, 0)))
	if early.Compare(late) != -1 || late.Compare(early) != 1 || late.Compare(late) != 0 {
		t.Fatal("version 1 order")
	}
	// The timestamp orders version 1 UUIDs, not their bytes: time_low,
	// the first four bytes, wraps every 2^32 * 100ns, about 429s.
	before := UUID(MinTimeUUID(time.Unix(0, 0).Add(429 * time.Second)))
	after := UUID(MinTimeUUID(time.Unix(0, 0).Add(430 * time.Second)))
	if before.Compare(after) != -1 {
		t.Fatalf("%s before %s", before, after)
	}
	r1 := MustParseUUID("00000000-0000-4000-8000-000000000001")
	r2 := MustParseUUID("00000000-0000-4000-8000-000000000002")
	r3 := MustParseUUID("ffffffff-0000-4000-8000-000000000000")
	if r1.Compare(r2) != -1 || r2.Compare(r3) != -1 || r3.Compare(r1) != 1 {
		t.Fatal("version 4 order")
	}
	if early.Compare(r1) != -1 || r1.Compare(early) != 1 {
		t.Fatal("version order")
	}
}

func TestZeroValueMessages(t *testing.T) {
	for name, err := range map[string]error{
		"TimeUUIDCodec": ValueOf(TimeUUIDType, TimeUUIDCodec, TimeUUID{}).Err(),
		"UUIDCodec":     ValueOf(TimeUUIDType, UUIDCodec, UUID{}).Err(),
		"TimeUUIDValue": TimeUUIDValue(TimeUUID{}).Err(),
	} {
		if !isValueError(err) || !strings.Contains(err.Error(), "zero cql.") || !strings.Contains(err.Error(), "BindUnset") {
			t.Errorf("%s: %v", name, err)
		}
	}
	if err := ValueOf(UUIDType, UUIDCodec, UUID{}).Err(); err != nil {
		t.Fatalf("the nil UUID binds a uuid: %v", err)
	}
	var zero Value
	_, asErr := ValueAs(zero, Int32Codec)
	for name, err := range map[string]error{
		"Err":     zero.Err(),
		"bind":    ValueOf(IntType, ValueCodec, zero).Err(),
		"ValueAs": asErr,
	} {
		if !isValueError(err) || !strings.Contains(err.Error(), "zero cql.Value") {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestUntypedNullValueAs(t *testing.T) {
	if p, err := ValueAs(NullValue(), PointerCodec(Int64Codec)); err != nil || p != nil {
		t.Fatalf("pointer: %v, %v", p, err)
	}
	if n, err := ValueAs(NullValue(), NullableCodec(StringCodec)); err != nil || n.Valid {
		t.Fatalf("nullable: %v, %v", n, err)
	}
	if l, err := ValueAs(NullValue(), ListCodec(Int32Codec)); err != nil || l != nil {
		t.Fatalf("list: %v, %v", l, err)
	}
	if m, err := ValueAs(NullValue(), MapCodec(StringCodec, Int32Codec)); err != nil || m != nil {
		t.Fatalf("map: %v, %v", m, err)
	}
	if v, err := ValueAs(NullValue(), ValueCodec); err != nil || !v.IsNull() || v.Type().Kind() != KindInvalid {
		t.Fatalf("value: %v, %v", v, err)
	}
	if _, err := ValueAs(NullValue(), Int64Codec); !errors.Is(err, ErrNull) {
		t.Fatalf("int64: %v", err)
	}
	udt := CodecOf[struct{ A int32 }](UDTName("ks", "u"))
	if _, err := ValueAs(NullValue(), udt); !hasErrorType[*ValidationError](err) || !strings.Contains(err.Error(), "NullValueOf") {
		t.Fatalf("udt: %v", err)
	}
	if _, err := ValueAs(UnsetValue(), PointerCodec(Int64Codec)); err == nil {
		t.Fatal("unset decoded")
	}
}
