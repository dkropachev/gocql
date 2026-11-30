// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"errors"
	"reflect"
	"testing"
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
	tuple := CodecTestMust(TupleType(TextType, IntType))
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
	v := CodecTestMust(UDTValue(wide, ValueField{Name: "street", Value: TextValue("Main")},
		ValueField{Name: "zip", Value: IntValue(7)}, ValueField{Name: "city", Value: TextValue("X")}))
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
	if err := MustCodecOf[thirteenthAddress](IgnoreUnknownFields()).CheckType(CodecTestMust(TupleType(TextType, IntType, TextType))); err == nil {
		t.Fatal("IgnoreUnknownFields relaxed a tuple")
	}

	// NullAsZero decodes a NULL tuple member as zero.
	nullZip := CodecTestMust(TupleValue(tuple, TextValue("a"), NullValue()))
	if _, err := ValueAs(nullZip, MustCodecOf[thirteenthAddress]()); !errors.Is(err, ErrNull) {
		t.Fatalf("a NULL tuple member decoded: %v", err)
	}
	if got := CodecTestMust(ValueAs(nullZip, MustCodecOf[thirteenthAddress](NullAsZero()))); got != (thirteenthAddress{Street: "a"}) {
		t.Fatalf("NullAsZero: %+v", got)
	}

	// The options reach the struct of a derived form, not nested structs.
	list := CodecTestMust(ListType(other))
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
