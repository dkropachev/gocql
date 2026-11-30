// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"errors"
	"reflect"
	"testing"
	"time"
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
	return UDTCodec(MustParamsOf[thirteenthUDTOnly](), MustRowOf[thirteenthUDTOnly]())
}

// TestCodecOfRecordOptions checks that CodecOf takes the options of the
// removed UDTCodecOf and TupleCodecOf, applying each to the struct it maps
// by its fields.
func TestCodecOfRecordOptions(t *testing.T) {
	udt := CodecTestMust(UDTType("ks", "address",
		ColumnSpec{Name: "street", Type: TextType}, ColumnSpec{Name: "zip", Type: IntType}))
	other := CodecTestMust(UDTType("ks", "place",
		ColumnSpec{Name: "street", Type: TextType}, ColumnSpec{Name: "zip", Type: IntType}))
	wide := CodecTestMust(UDTType("ks", "address",
		ColumnSpec{Name: "street", Type: TextType}, ColumnSpec{Name: "zip", Type: IntType}, ColumnSpec{Name: "city", Type: TextType}))
	narrow := CodecTestMust(UDTType("ks", "address", ColumnSpec{Name: "street", Type: TextType}))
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
	opt := CodecTestMust(UDTNameOf(udt))
	if err := MustCodecOf[thirteenthAddress](opt).CheckType(other); err == nil {
		t.Fatal("UDTNameOf accepted another UDT")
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
	encoded := CodecTestMust(ValueOf(wide, ignore, thirteenthAddress{"Main", 7}))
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

	// NullAsZero decodes a NULL tuple member as zero.
	nullZip := TupleValue(tuple, TextValue("a"), NullValue())
	if _, err := ValueAs(nullZip, MustCodecOf[thirteenthAddress]()); !errors.Is(err, ErrNull) {
		t.Fatalf("a NULL tuple member decoded: %v", err)
	}
	if got := CodecTestMust(ValueAs(nullZip, MustCodecOf[thirteenthAddress](NullAsZero()))); got != (thirteenthAddress{Street: "a"}) {
		t.Fatalf("NullAsZero: %+v", got)
	}

	// The options reach the struct of a derived form, not nested structs.
	list := ListType(other)
	if err := MustCodecOf[[]thirteenthAddress](UDTName("", "address")).CheckType(list); err == nil {
		t.Fatal("UDTName skipped a list element")
	}
	type outer struct{ Home thirteenthAddress }
	outerType := CodecTestMust(UDTType("ks", "outer", ColumnSpec{Name: "home", Type: other}))
	if err := MustCodecOf[outer](UDTName("", "outer")).CheckType(outerType); err != nil {
		t.Fatalf("UDTName reached a nested struct: %v", err)
	}

	// An option with no struct to apply to fails; in a group NullAsZero is
	// ignored.
	for _, build := range []func() error{
		func() error { _, err := CodecOf[int32](UDTName("", "u")); return err },
		func() error { _, err := CodecOf[thirteenthUDTOnly](IgnoreUnknownFields()); return err },
		func() error { _, err := CodecOf[[]string](NullAsZero()); return err },
	} {
		if err := build(); !errors.As(err, &verr) {
			t.Fatalf("an unused option: %v", err)
		}
	}
	if _, err := CodecOf[int32](Types(NullAsZero())); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(CodecTestMust(ValueAs(CodecTestMust(ValueOf(udt, MustCodecOf[thirteenthUDTOnly](), thirteenthUDTOnly{"x", 1})), MustCodecOf[thirteenthAddress]())), thirteenthAddress{"x", 1}) {
		t.Fatal("a UDTCodec CQLCodec method did not round-trip")
	}
	if err := MustCodecOf[thirteenthUDTOnly]().CheckType(tuple); err == nil {
		t.Fatal("UDTCodec accepted a tuple")
	}
}

// TestUDTCodecOptions checks UDTCodec's options.
func TestUDTCodecOptions(t *testing.T) {
	udt := CodecTestMust(UDTType("ks", "address",
		ColumnSpec{Name: "street", Type: TextType}, ColumnSpec{Name: "zip", Type: IntType}))
	codec := UDTCodec(MustParamsOf[thirteenthAddress](), MustRowOf[thirteenthAddress](), UDTName("ks", "address"))
	if err := codec.CheckType(udt); err != nil {
		t.Fatal(err)
	}
	if err := UDTCodec(MustParamsOf[thirteenthAddress](), MustRowOf[thirteenthAddress](), UDTName("ks", "x")).CheckType(udt); err == nil {
		t.Fatal("UDTCodec ignored UDTName")
	}
	if err := UDTCodec(MustParamsOf[thirteenthAddress](), MustRowOf[thirteenthAddress](), ReuseBuffers()).CheckType(udt); err == nil {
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
		v, err := ValueOf(DateType, TimestampTimeCodec, local)
		if err != nil {
			t.Fatalf("%s: %v", loc, err)
		}
		if d, _ := v.Int64(); Date(d).String() != "2026-01-02" {
			t.Fatalf("%s: wrote %s", loc, Date(d))
		}
		got := CodecTestMust(ValueAs(v, TimestampTimeCodec))
		if want := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC); !got.Equal(want) || got.Location() != time.UTC {
			t.Fatalf("%s: decoded %v", loc, got)
		}
		if _, err := ValueOf(DateType, TimestampTimeCodec, local.Add(30*time.Minute)); err == nil {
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
	if n, _ := TimestampValue(ts.Time()).Int64(); n != -1 {
		t.Fatalf("from a Timestamp: %d", n)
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
	udt := CodecTestMust(UDTType("ks", "u", ColumnSpec{Name: "a", Type: IntType}))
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
		if _, err := ValueAs(v, DynamicCodec); err == nil {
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
	udt := CodecTestMust(UDTType("ks", "u", ColumnSpec{Name: "a", Type: IntType}, ColumnSpec{Name: "b", Type: TextType}))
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
			decoded := CodecTestMust(ValueOf(tc.v.Type(), DynamicCodec, tc.v))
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
