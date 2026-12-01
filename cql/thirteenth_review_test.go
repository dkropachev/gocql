// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"errors"
	"net"
	"net/netip"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/internal/wire"
)

type thirteenthAddress struct {
	Street string
	Zip    int32
}

type thirteenthUDTOnly struct {
	Street string
	Zip    int32
}

func (thirteenthUDTOnly) CQLCodec() Codec[thirteenthUDTOnly] {
	return UDTCodec(ParamsOf[thirteenthUDTOnly](), RowOf[thirteenthUDTOnly]())
}

// TestCodecOfRecordOptions checks that CodecOf takes the options of the
// removed UDTCodecOf and TupleCodecOf, applying each to the struct it maps
// by its fields.
func TestCodecOfRecordOptions(t *testing.T) {
	udt := UDTType("ks", "address",
		ColumnSpec{Name: "street", Type: TextType}, ColumnSpec{Name: "zip", Type: IntType})
	other := UDTType("ks", "place",
		ColumnSpec{Name: "street", Type: TextType}, ColumnSpec{Name: "zip", Type: IntType})
	wide := UDTType("ks", "address",
		ColumnSpec{Name: "street", Type: TextType}, ColumnSpec{Name: "zip", Type: IntType}, ColumnSpec{Name: "city", Type: TextType})
	narrow := UDTType("ks", "address", ColumnSpec{Name: "street", Type: TextType})
	tuple := TupleType(TextType, IntType)
	var verr *ValidationError

	// UDTName names the UDT and rejects a tuple.
	named := MustCodecOf[thirteenthAddress](UDTName("", "address"))
	if err := named.CheckType(udt); err != nil {
		t.Fatal(err)
	}
	if err := named.CheckType(other); err == nil {
		t.Fatal("UDTName accepted another UDT")
	}
	if err := named.CheckType(tuple); !errors.As(err, &verr) || verr.Field != "UDTName" {
		t.Fatalf("UDTName accepted a tuple: %v", err)
	}
	if err := MustCodecOf[thirteenthAddress]().CheckType(tuple); err != nil {
		t.Fatalf("no option: %v", err)
	}
	ks, name, _ := udt.UDTName()
	if err := MustCodecOf[thirteenthAddress](UDTName(ks, name)).CheckType(other); err == nil {
		t.Fatal("UDTName from DataType.UDTName accepted another UDT")
	}

	// IgnoreUnknownFields and AllowMissingFields relax a UDT, not a tuple.
	if err := MustCodecOf[thirteenthAddress]().CheckType(wide); err == nil {
		t.Fatal("an unknown UDT field was accepted")
	}
	ignore := MustCodecOf[thirteenthAddress](IgnoreUnknownFields())
	v := UDTValue(wide, ValueField{Name: "street", Value: TextValue("Main")},
		ValueField{Name: "zip", Value: IntValue(7)}, ValueField{Name: "city", Value: TextValue("X")})
	if got := CodecTestMust(ValueAs(v, ignore)); got != (thirteenthAddress{"Main", 7}) {
		t.Fatalf("IgnoreUnknownFields: %+v", got)
	}
	encoded := valueMust(ValueOf(wide, ignore, thirteenthAddress{"Main", 7}))
	if city := CodecTestMust(encoded.Field("city")); !city.IsNull() {
		t.Fatalf("an unmapped UDT field encoded %v", city)
	}
	if err := MustCodecOf[thirteenthAddress]().CheckType(narrow); err == nil {
		t.Fatal("a missing UDT field was accepted")
	}
	if err := MustCodecOf[thirteenthAddress](AllowMissingFields()).CheckType(narrow); err != nil {
		t.Fatal(err)
	}
	if err := MustCodecOf[thirteenthAddress](IgnoreUnknownFields()).CheckType(TupleType(TextType, IntType, TextType)); err == nil {
		t.Fatal("IgnoreUnknownFields relaxed a tuple")
	}

	// A NULL tuple member decodes as zero, unless NullAsError.
	nullZip := TupleValue(tuple, TextValue("a"), NullValue())
	if got := CodecTestMust(ValueAs(nullZip, MustCodecOf[thirteenthAddress]())); got != (thirteenthAddress{Street: "a"}) {
		t.Fatalf("a NULL tuple member: %+v", got)
	}
	if _, err := ValueAs(nullZip, MustCodecOf[thirteenthAddress](NullAsError())); !errors.Is(err, ErrNull) {
		t.Fatalf("NullAsError: %v", err)
	}

	// The options reach the struct of a derived form, not nested structs.
	list := ListType(other)
	if err := MustCodecOf[[]thirteenthAddress](UDTName("", "address")).CheckType(list); err == nil {
		t.Fatal("UDTName skipped a list element")
	}
	type outer struct{ Home thirteenthAddress }
	outerType := UDTType("ks", "outer", ColumnSpec{Name: "home", Type: other})
	if err := MustCodecOf[outer](UDTName("", "outer")).CheckType(outerType); err != nil {
		t.Fatalf("UDTName reached a nested struct: %v", err)
	}

	// An option with no struct to apply to fails; in a group NullAsError is
	// ignored.
	for _, build := range []func() error{
		func() error { _, err := CodecOf[int32](UDTName("", "u")); return err },
		func() error { _, err := CodecOf[[]thirteenthUDTOnly](IgnoreUnknownFields()); return err },
		func() error { _, err := CodecOf[[]string](NullAsError()); return err },
	} {
		if err := build(); !errors.As(err, &verr) {
			t.Fatalf("an unused option: %v", err)
		}
	}
	if _, err := CodecOf[int32](Types(NullAsError())); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(CodecTestMust(ValueAs(valueMust(ValueOf(udt, MustCodecOf[thirteenthUDTOnly](), thirteenthUDTOnly{"x", 1})), MustCodecOf[thirteenthAddress]())), thirteenthAddress{"x", 1}) {
		t.Fatal("a UDTCodec CQLCodec method did not round-trip")
	}
	if err := MustCodecOf[thirteenthUDTOnly]().CheckType(tuple); err == nil {
		t.Fatal("UDTCodec accepted a tuple")
	}
}

// TestUDTCodecOptions checks UDTCodec's options.
func TestUDTCodecOptions(t *testing.T) {
	udt := UDTType("ks", "address",
		ColumnSpec{Name: "street", Type: TextType}, ColumnSpec{Name: "zip", Type: IntType})
	codec := UDTCodec(ParamsOf[thirteenthAddress](), RowOf[thirteenthAddress](), UDTName("ks", "address"))
	if err := codec.CheckType(udt); err != nil {
		t.Fatal(err)
	}
	if err := UDTCodec(ParamsOf[thirteenthAddress](), RowOf[thirteenthAddress](), UDTName("ks", "x")).CheckType(udt); err == nil {
		t.Fatal("UDTCodec ignored UDTName")
	}
	if err := UDTCodec(ParamsOf[thirteenthAddress](), RowOf[thirteenthAddress](), ReuseBuffers()).CheckType(udt); err == nil {
		t.Fatal("UDTCodec accepted ReuseBuffers")
	}
}

// TestTimeOnDateLocalMidnight checks that TimestampTimeCodec writes a time
// at midnight in its own location as that calendar date, and still decodes
// midnight UTC.
func TestTimeOnDateLocalMidnight(t *testing.T) {
	locations := []*time.Location{time.FixedZone("+01:00", 3600), time.FixedZone("-05:00", -5*3600)}
	if ny, err := time.LoadLocation("America/New_York"); err == nil {
		locations = append(locations, ny)
	} else {
		t.Logf("no tzdata: %v", err)
	}
	for _, loc := range locations {
		local := time.Date(2026, 1, 2, 0, 0, 0, 0, loc)
		v := ValueOf(DateType, TimestampTimeCodec, local)
		if err := v.Err(); err != nil {
			t.Fatalf("%s: %v", loc, err)
		}
		if d, _ := v.Any(); d.(Date).String() != "2026-01-02" {
			t.Fatalf("%s: wrote %v", loc, d)
		}
		got := CodecTestMust(ValueAs(v, TimestampTimeCodec))
		if want := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC); !got.Equal(want) || got.Location() != time.UTC {
			t.Fatalf("%s: decoded %v", loc, got)
		}
		if err := ValueOf(DateType, TimestampTimeCodec, local.Add(30*time.Minute)).Err(); err == nil {
			t.Fatalf("%s: wrote a time that is not midnight", loc)
		}
	}
}

// TestTimestampValueDeferred checks TimestampValue's deferred range check.
func TestTimestampValueDeferred(t *testing.T) {
	at := time.Date(2026, 1, 2, 3, 4, 5, 6_789_000, time.FixedZone("x", 3600))
	got := CodecTestMust(TimestampValue(at).Time())
	if !got.Equal(at.Truncate(time.Millisecond)) || got.Location() != time.UTC {
		t.Fatalf("Time: %v", got)
	}
	ts := Timestamp(-1)
	if n, _ := TimestampValue(ts.Time()).Time(); TimestampFromTime(n) != -1 {
		t.Fatalf("from a Timestamp: %v", n)
	}
	for _, bad := range []time.Time{{}, time.Date(400_000_000, 1, 1, 0, 0, 0, 0, time.UTC)} {
		v := TimestampValue(bad)
		var verr *ValidationError
		if _, err := v.Time(); !errors.As(err, &verr) {
			t.Fatalf("%v: accessor %v", bad, err)
		}
		if _, err := ValueAs(v, TimestampTimeCodec); err == nil {
			t.Fatalf("%v: bound", bad)
		}
		if v.Type().Kind() != KindInvalid || v.String() == "" {
			t.Fatalf("%v: %s %s", bad, v.Type(), v)
		}
	}
	if DurationFromTimeDuration(time.Second).Nanoseconds != int64(time.Second) {
		t.Fatal("DurationFromTimeDuration")
	}
}

// TestDeferredConstructors checks that the aggregate Value constructors and
// the collection DataType constructors report a mismatch when the value or
// type is used, not when it is built.
func TestDeferredConstructors(t *testing.T) {
	udt := UDTType("ks", "u", ColumnSpec{Name: "a", Type: IntType})
	tuple := TupleType(IntType, TextType)
	for name, v := range map[string]Value{
		"list element":    ListValue(IntType, TextValue("x")),
		"list null":       ListValue(IntType, NullValue()),
		"set of invalid":  SetValue(DataType{}, IntValue(1)),
		"short tuple":     TupleValue(tuple, IntValue(1)),
		"empty vector":    VectorValue(IntType),
		"map key":         MapValue(IntType, IntType, ValueEntry{Key: TextValue("k"), Value: IntValue(1)}),
		"unknown field":   UDTValue(udt, ValueField{Name: "b", Value: IntValue(1)}),
		"empty of a list": EmptyValue(ListType(IntType)),
		"nested invalid":  ListValue(ListType(IntType), ListValue(IntType, TextValue("x"))),
	} {
		var verr *ValidationError
		if err := buildErr(v); !errors.As(err, &verr) {
			t.Fatalf("%s: %v", name, err)
		}
		if v.Type().Kind() != KindInvalid || v.Len() != 0 {
			t.Fatalf("%s: type %s, len %d", name, v.Type(), v.Len())
		}
		if _, err := v.Any(); err == nil {
			t.Fatalf("%s: Any", name)
		}
		if _, err := ValueAs(v, ValueCodec); err == nil {
			t.Fatalf("%s: bound", name)
		}
		for _, err := range v.Elements() {
			if err == nil {
				t.Fatalf("%s: Elements", name)
			}
		}
		if s := v.String(); len(s) < len("<invalid: ") || s[:len("<invalid: ")] != "<invalid: " {
			t.Fatalf("%s: String %q", name, s)
		}
	}
	for name, typ := range map[string]DataType{
		"list":   ListType(DataType{}),
		"set":    SetType(DataType{}),
		"map":    MapType(IntType, DataType{}),
		"tuple":  TupleType(IntType, DataType{}),
		"vector": VectorType(IntType, 0),
		"nested": ListType(ListType(DataType{})),
	} {
		if typ.Kind() != KindInvalid || buildErr(typ) == nil || typ.Equal(typ) {
			t.Fatalf("%s: %s", name, typ)
		}
		if err := Int32Codec.CheckType(typ); err == nil {
			t.Fatalf("%s: a codec accepted it", name)
		}
	}
	if v := ListValue(IntType, IntValue(1)); buildErr(v) != nil || v.Len() != 1 {
		t.Fatalf("valid list: %v", v)
	}
}

// TestValueAny checks the Go type Any returns for each kind.
func TestValueAny(t *testing.T) {
	at := time.Date(2026, 1, 2, 3, 4, 5, 6_000_000, time.UTC)
	udt := UDTType("ks", "u", ColumnSpec{Name: "a", Type: IntType}, ColumnSpec{Name: "b", Type: TextType})
	for _, tc := range []struct {
		v    Value
		want any
	}{
		{BooleanValue(true), true},
		{TinyIntValue(-1), int8(-1)},
		{SmallIntValue(2), int16(2)},
		{IntValue(3), int32(3)},
		{BigIntValue(4), int64(4)},
		{FloatValue(1.5), float32(1.5)},
		{DoubleValue(2.5), 2.5},
		{TextValue("t"), "t"},
		{ASCIIValue("a"), "a"},
		{BlobValue([]byte{1}), []byte{1}},
		{UUIDValue(UUID{1}), UUID{1}},
		{DateValue(1), Date(1)},
		{TimeOfDayValue(5), TimeOfDay(5)},
		{TimestampValue(at), at},
		{DurationValue(Duration{Days: 1}), Duration{Days: 1}},
		{NullValue(), nil},
		{ListValue(IntType, IntValue(1), IntValue(2)), []any{int32(1), int32(2)}},
		{TupleValue(TupleType(IntType, TextType), IntValue(1), NullValue()), []any{int32(1), nil}},
		{MapValue(BlobType, IntType, ValueEntry{Key: BlobValue([]byte{9}), Value: IntValue(1)}), []Entry[any, any]{{Key: []byte{9}, Value: int32(1)}}},
		{UDTValue(udt, ValueField{Name: "a", Value: IntValue(1)}), map[string]any{"a": int32(1), "b": nil}},
	} {
		got, err := tc.v.Any()
		if err != nil || !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("%s: %#v, %v; want %#v", tc.v, got, err, tc.want)
		}
		// A decoded value gives the same.
		if !tc.v.IsNull() {
			decoded := valueMust(ValueOf(tc.v.Type(), ValueCodec, tc.v))
			if got, err := decoded.Any(); err != nil || !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("decoded %s: %#v, %v", tc.v, got, err)
			}
		}
	}
	if _, err := (Value{}).Any(); err == nil {
		t.Fatal("Any of the zero Value")
	}
	if got, err := EmptyValue(IntType).Any(); got != nil || err != nil {
		t.Fatalf("empty: %v %v", got, err)
	}
}

// TestDirectionalCodecs checks MapEncoder, MapDecoder, SliceEncoder,
// SliceDecoder, PointerEncoder and PointerDecoder against their codecs.
func TestDirectionalCodecs(t *testing.T) {
	mt := MapType(TextType, IntType)
	m := map[string]int32{"a": 1, "b": 2}
	v := valueMust(ValueOf(mt, MapEncoder(Encoder[string](StringCodec), Encoder[int32](Int32Codec)), m))
	if got := CodecTestMust(ValueAs(v, MapDecoder(Decoder[string](StringCodec), Decoder[int32](Int32Codec)))); !reflect.DeepEqual(got, m) {
		t.Fatalf("map: %v", got)
	}
	if null := valueMust(ValueOf(mt, MapEncoder(Encoder[string](StringCodec), Encoder[int32](Int32Codec)), nil)); !null.IsNull() {
		t.Fatal("a nil map did not encode NULL")
	}
	if got := CodecTestMust(ValueAs(valueMust(ValueOf(mt, MapCodec(StringCodec, Int32Codec), nil)), MapDecoder(Decoder[string](StringCodec), Decoder[int32](Int32Codec)))); got != nil {
		t.Fatalf("NULL map: %v", got)
	}
	if err := MapEncoder(Encoder[string](StringCodec), Encoder[int32](Int32Codec)).CheckType(ListType(IntType)); err == nil {
		t.Fatal("MapEncoder accepted a list")
	}
	if err := MapDecoder[string, int32](nil, Int32Codec).CheckType(mt); err == nil {
		t.Fatal("MapDecoder accepted a nil key decoder")
	}

	ints := []int32{3, 4}
	for _, typ := range []DataType{ListType(IntType), SetType(IntType), VectorType(IntType, 2)} {
		v := valueMust(ValueOf(typ, SliceEncoder(Encoder[int32](Int32Codec)), ints))
		if !v.Type().Equal(typ) {
			t.Fatalf("%s: %s", typ, v.Type())
		}
		if got := CodecTestMust(ValueAs(v, SliceDecoder(Decoder[int32](Int32Codec)))); !reflect.DeepEqual(got, ints) {
			t.Fatalf("%s: %v", typ, got)
		}
	}

	n := int32(7)
	pv := valueMust(ValueOf(IntType, PointerEncoder(Encoder[int32](Int32Codec)), &n))
	if got := CodecTestMust(ValueAs(pv, PointerDecoder(Decoder[int32](Int32Codec)))); got == nil || *got != 7 {
		t.Fatalf("pointer: %v", got)
	}
	null := valueMust(ValueOf(IntType, PointerEncoder(Encoder[int32](Int32Codec)), nil))
	if got := CodecTestMust(ValueAs(null, PointerDecoder(Decoder[int32](Int32Codec)))); !null.IsNull() || got != nil {
		t.Fatalf("NULL pointer: %v %v", null, got)
	}
	if err := PointerDecoder[int32](nil).CheckType(IntType); err == nil {
		t.Fatal("PointerDecoder accepted a nil decoder")
	}
}

// TestRenamedCodecTags checks that the codecs' and stream decoders' names
// select them in tags, and that the names they had before the thirteenth
// review pass, kept as aliases until the sixteenth, no longer do.
func TestRenamedCodecTags(t *testing.T) {
	type row struct {
		Addr2 netip.Addr `cql:"addr2,codec=AddrCodec"`
		IP2   net.IP     `cql:"ip2,codec=IPCodec"`
		Any   Value      `cql:"any,codec=ValueCodec"`
	}
	if err := mappingErr(RowOf[row]()); err != nil {
		t.Fatal(err)
	}
	type streamed struct {
		B netip.Addr `cql:"b,stream=Addr"`
		D net.IP     `cql:"d,stream=IP"`
	}
	if err := mappingErr(StreamRowOf[streamed]()); err != nil {
		t.Fatal(err)
	}
	type oldAddr struct {
		A netip.Addr `cql:"a,codec=InetCodec"`
	}
	type oldIP struct {
		A net.IP `cql:"a,codec=InetIPCodec"`
	}
	type oldValue struct {
		A Value `cql:"a,codec=DynamicCodec"`
	}
	type oldASCII struct {
		A string `cql:"a,codec=ASCIIStringCodec"`
	}
	type oldInet struct {
		A netip.Addr `cql:"a,stream=Inet"`
	}
	for name, err := range map[string]error{
		"InetCodec": mappingErr(RowOf[oldAddr]()), "InetIPCodec": mappingErr(RowOf[oldIP]()),
		"DynamicCodec": mappingErr(RowOf[oldValue]()), "ASCIIStringCodec": mappingErr(RowOf[oldASCII]()),
		"Inet": mappingErr(StreamRowOf[oldInet]()),
	} {
		if err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// TestScalarCodecBorrows checks that ScalarCodec's decode function gets the
// response's bytes, not a copy.
func TestScalarCodecBorrows(t *testing.T) {
	body := []byte{1, 2, 3}
	var seen []byte
	codec := ScalarCodec([]Kind{KindBlob}, func(w *ValueWriter, v int) error { return nil },
		func(_ DataType, b []byte) (int, error) { seen = b; return len(b), nil })
	if n := CodecTestMust(decodeValue(CodecTestMust(encodedBody(BlobType, CellPresent, body)), codec)); n != 3 || &seen[0] != &body[0] {
		t.Fatal("ScalarCodec copied a contiguous body")
	}
	if err := BinaryMarshalerCodec[thirteenthVersion]().CheckType(TextType); err == nil {
		t.Fatal("BinaryMarshalerCodec accepted text")
	}
	if _, err := ValueAs(valueMust(ValueOf(BlobType, ByteSliceCodec, nil)), BinaryMarshalerCodec[thirteenthVersion]()); !errors.Is(err, ErrNull) {
		t.Fatalf("BinaryMarshalerCodec on NULL: %v", err)
	}
}

type thirteenthVersion struct{ b []byte }

func (v thirteenthVersion) MarshalBinary() ([]byte, error) { return v.b, nil }
func (v *thirteenthVersion) UnmarshalBinary(b []byte) error {
	v.b = append([]byte(nil), b...)
	return nil
}

func TestDynamicRowAllAndMap(t *testing.T) {
	integer, text, blob := dynamicTestType(KindInt), dynamicTestType(KindText), dynamicTestType(KindBlob)
	cols := NewColumns(ColumnSpec{Name: "id", Type: integer}, ColumnSpec{Name: "name", Type: text}, ColumnSpec{Name: "data", Type: blob})
	chain := dynamicTestRowBody(t, cols, []Value{IntValue(7), TextValue("ann"), NullValue()})
	lease := wire.NewLease(chain, nil)
	plan := dynamicTestMust(DynamicRows.Compile(cols))
	row := dynamicTestMust(decodeRow(plan, newRowReader(cols, chain, lease)))
	var names []string
	for field, err := range row.All() {
		if err != nil {
			t.Fatal(err)
		}
		names = append(names, field.Name+"="+field.Value.String())
	}
	if got := strings.Join(names, " "); got != "id=7 name='ann' data=null" {
		t.Fatalf("All: %s", got)
	}
	m, err := row.Map()
	if err != nil {
		t.Fatal(err)
	}
	lease.Release()
	if len(m) != 3 || m["id"] != int32(7) || m["name"] != "ann" || m["data"] != nil {
		t.Fatalf("Map: %#v", m)
	}
	// The map owns its values; the row does not outlive its page.
	if _, err := row.Map(); !errors.Is(err, ErrReleased) {
		t.Fatalf("Map after release: %v", err)
	}
	for _, err := range row.All() {
		if !errors.Is(err, ErrReleased) {
			t.Fatalf("All after release: %v", err)
		}
	}

	dup := NewColumns(ColumnSpec{Name: "n", Type: integer}, ColumnSpec{Name: "n", Type: integer})
	dupChain := dynamicTestRowBody(t, dup, []Value{IntValue(1), IntValue(2)})
	dupRow := dynamicTestMust(decodeRow(dynamicTestMust(DynamicRows.Compile(dup)), newRowReader(dup, dupChain, wire.NewLease(dupChain, nil))))
	var verr *ValidationError
	if _, err := dupRow.Map(); !errors.As(err, &verr) || !strings.Contains(err.Error(), "duplicate") {
		t.Fatalf("Map with duplicate names: %v", err)
	}
	count := 0
	for range dupRow.All() {
		count++
	}
	if count != 2 {
		t.Fatalf("All with duplicate names yielded %d columns", count)
	}
}

func TestWithNamedCodec(t *testing.T) {
	type row struct {
		N  int32      `cql:"n,codec=myInt"`
		Ns []int32    `cql:"ns,codec=myInt"`
		A  netip.Addr `cql:"a,codec=AddrCodec"`
	}
	cols := NewColumns(ColumnSpec{Name: "n", Type: IntType}, ColumnSpec{Name: "ns", Type: ListType(IntType)}, ColumnSpec{Name: "a", Type: InetType})
	named := WithNamedCodec("myInt", Int32Codec)
	if _, err := ParamsOf[row]().Compile(cols); err == nil || !strings.Contains(err.Error(), "cmd/cqlgen") || !strings.Contains(err.Error(), "field N") {
		t.Fatalf("an unnamed expression tag: %v", err)
	}
	value := row{N: 1, Ns: []int32{2, 3}, A: netip.MustParseAddr("10.0.0.1")}
	chain := encodeTestParams(t, cols, ParamsOf[row](named), value)
	got := decodeTestRow(t, cols, RowOf[row](named), chain)
	if !reflect.DeepEqual(got, value) {
		t.Fatalf("round trip: %+v", got)
	}
	// A Types group carries it to every mapping, and StreamRowOf ignores it there.
	group := Types(named)
	if err := mappingErr(RowOf[row](group)); err != nil {
		t.Fatal(err)
	}
	if err := mappingErr(StreamRowOf[struct{ N int32 }](named)); err == nil || !strings.Contains(err.Error(), "WithNamedCodec") {
		t.Fatalf("StreamRowOf with WithNamedCodec alone: %v", err)
	}
	for name, opt := range map[string]StructOption{
		"from which field type": WithNamedCodec("myInt", StringCodec),
		"built-in codec":        WithNamedCodec("Int32Codec", Int32Codec),
		"empty codec name":      WithNamedCodec("", Int32Codec),
	} {
		if err := mappingErr(RowOf[row](opt)); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("%s: got %v", name, err)
		}
	}
	// CodecOf resolves a named tag inside the struct it maps as a UDT.
	type udt struct {
		N int32 `cql:"n,codec=myInt"`
	}
	typ := UDTType("ks", "u", ColumnSpec{Name: "n", Type: IntType})
	if err := typ.Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := CodecOf[udt](); err == nil || !strings.Contains(err.Error(), "WithNamedCodec") {
		t.Fatalf("CodecOf with an unnamed expression tag: %v", err)
	}
	codec, err := CodecOf[udt](named)
	if err != nil {
		t.Fatal(err)
	}
	if err := codec.CheckType(typ); err != nil {
		t.Fatal(err)
	}
}

// TestStructMappingStrictness checks the one strictness rule: a database
// field without a struct field fails unless IgnoreUnknownFields; a struct
// field without a database field fails unless AllowMissingFields, which
// the statement mappings imply and every mapping accepts.
func TestStructMappingStrictness(t *testing.T) {
	type row struct {
		ID   int32
		Name string
	}
	subset := NewColumns(ColumnSpec{Name: "id", Type: IntType})
	extra := NewColumns(ColumnSpec{Name: "id", Type: IntType}, ColumnSpec{Name: "name", Type: TextType}, ColumnSpec{Name: "other", Type: IntType})
	for _, allow := range [][]StructOption{nil, {AllowMissingFields()}} {
		if _, err := ParamsOf[row](allow...).Compile(subset); err != nil {
			t.Errorf("ParamsOf %v subset: %v", allow, err)
		}
		if _, err := RowOf[row](allow...).Compile(subset); err != nil {
			t.Errorf("RowOf %v subset: %v", allow, err)
		}
		if _, err := StreamRowOf[row](allow...).Compile(subset); err != nil {
			t.Errorf("StreamRowOf %v subset: %v", allow, err)
		}
		if _, err := RowOf[row](allow...).Compile(extra); err == nil {
			t.Errorf("RowOf %v accepted an unknown column", allow)
		}
		if _, err := StreamRowOf[row](allow...).Compile(extra); err == nil {
			t.Errorf("StreamRowOf %v accepted an unknown column", allow)
		}
		if _, err := ParamsOf[row](allow...).Compile(extra); err == nil {
			t.Errorf("ParamsOf %v accepted a marker without a field", allow)
		}
	}
	if _, err := RowOf[row](IgnoreUnknownFields()).Compile(extra); err != nil {
		t.Error(err)
	}
	if _, err := StreamRowOf[row](IgnoreUnknownFields()).Compile(extra); err != nil {
		t.Error(err)
	}
	narrow := UDTType("ks", "r", ColumnSpec{Name: "id", Type: IntType})
	if err := narrow.Err(); err != nil {
		t.Fatal(err)
	}
	if err := MustCodecOf[row]().CheckType(narrow); err == nil {
		t.Error("CodecOf accepted a struct field the UDT lacks")
	}
	if err := MustCodecOf[row](AllowMissingFields()).CheckType(narrow); err != nil {
		t.Error(err)
	}
	if err := UDTCodec(ParamsOf[row](), RowOf[row]()).CheckType(narrow); err == nil {
		t.Error("UDTCodec accepted a struct field the UDT lacks")
	}
	if err := UDTCodec(ParamsOf[row](), RowOf[row](), AllowMissingFields()).CheckType(narrow); err != nil {
		t.Error(err)
	}
}
