// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"errors"
	"strings"
	"testing"
)

func TestDataType(t *testing.T) {
	t.Run("Immutability", func(t *testing.T) {
		integer := FoundationScalar(t, KindInt)
		text := FoundationScalar(t, KindText)
		fields := []ColumnSpec{{Name: "a", Type: integer}, {Name: "b", Type: text}}
		udt := UDTType("ks", "record", fields...)
		if err := udt.Err(); err != nil {
			t.Fatal(err)
		}
		fields[0] = ColumnSpec{Name: "changed", Type: text}
		first, _ := udt.Fields().At(0)
		if first.Name != "a" || !first.Type.Equal(integer) {
			t.Fatal("constructor retained mutable input")
		}
		exposed := udt.Fields()
		columnSlice(exposed)[0] = fields[0]
		again, _ := udt.Fields().At(0)
		if again.Name != "a" {
			t.Fatal("Fields exposed descriptor storage")
		}
		columns := NewColumns(ColumnSpec{Name: "record", Type: udt})
		c, _ := columns.At(0)
		c.Name = "changed"
		original, _ := columns.At(0)
		if original.Name != "record" {
			t.Fatal("At exposed mutable column")
		}
		frozen := udt.WithFrozen(true)
		uf, uk := udt.Frozen()
		ff, fk := frozen.Frozen()
		if uf || uk || !ff || !fk || !udt.Equal(frozen) || typeFingerprint(udt) != typeFingerprint(frozen) {
			t.Fatal("frozen annotation changed wire compatibility or was lost")
		}
		changed := UDTType("ks", "record", ColumnSpec{Name: "other", Type: integer}, ColumnSpec{Name: "b", Type: text})
		if udt.Equal(changed) || typeFingerprint(udt) == typeFingerprint(changed) {
			t.Fatal("UDT names missing from identity")
		}
		list := ListType(udt)
		different := ListType(changed)
		if list.Equal(different) || typeFingerprint(list) == typeFingerprint(different) {
			t.Fatal("nested identity lost")
		}
		mapType := MapType(integer, list)
		k, v, ok := mapType.KeyValue()
		if !ok || !k.Equal(integer) || !v.Equal(list) {
			t.Fatal("map children lost")
		}
		vector := VectorType(mapType, 17)
		dimension, ok := vector.Dimension()
		if !ok || dimension != 17 {
			t.Fatal("dimension lost")
		}
		element, ok := vector.Element()
		if !ok || !element.Equal(mapType) {
			t.Fatal("vector element lost")
		}
		if _, ok := columns.At(-1); ok {
			t.Fatal("negative index accepted")
		}
		if _, ok := columns.At(1); ok {
			t.Fatal("past-end index accepted")
		}
	})

	t.Run("Constructors", func(t *testing.T) {
		t.Run("Validation", func(t *testing.T) {
			integer := FoundationScalar(t, KindInt)
			cases := []func() (DataType, error){func() (DataType, error) { return checkedType(ScalarType(KindList)) }, func() (DataType, error) { return checkedType(ScalarType(KindCustom)) }, func() (DataType, error) { return checkedType(ScalarType(wireText)) }, func() (DataType, error) { return checkedType(ListType(DataType{})) }, func() (DataType, error) { return checkedType(MapType(integer, DataType{})) }, func() (DataType, error) { return checkedType(VectorType(integer, 0)) }, func() (DataType, error) { return checkedType(UDTType("", "record")) }, func() (DataType, error) {
				return checkedType(UDTType("ks", "record", ColumnSpec{Name: "x", Type: integer}, ColumnSpec{Name: "x", Type: integer}))
			}, func() (DataType, error) { return checkedType(UDTType("ks", "record", ColumnSpec{Type: integer})) }, func() (DataType, error) {
				return checkedType(UDTType("ks", "record", ColumnSpec{Name: "x"}))
			}}
			for i, test := range cases {
				_, err := test()
				if _, ok := errors.AsType[*ValidationError](err); !ok {
					t.Errorf("case %d: expected ValidationError, got %v", i, err)
				}
			}
			if err := validateDataType(DataType{}.WithFrozen(true)); err == nil {
				t.Fatal("zero descriptor became valid")
			}
		})
	})

	t.Run("ValidateScalarKind", func(t *testing.T) {
		for kind := KindASCII; kind <= KindDuration; kind++ {
			if kind == wireText {
				continue
			}
			if err := validateScalarKind(kind); err != nil {
				t.Fatalf("valid scalar %v: %v", kind, err)
			}
			if allocations := testing.AllocsPerRun(100, func() {
				if err := validateScalarKind(kind); err != nil {
					panic(err)
				}
			}); allocations != 0 {
				t.Fatalf("scalar %v validation allocated: %g", kind, allocations)
			}
		}
		for _, kind := range []Kind{KindCustom, wireText, KindDuration + 1, KindList, KindMap, KindSet, KindTuple, KindUDT, 65535} {
			err := validateScalarKind(kind)
			if validation, ok := errors.AsType[*ValidationError](err); !ok || validation.Field != "kind" {
				t.Fatalf("unsupported scalar %v: expected kind ValidationError, got %v", kind, err)
			}
			if got := ScalarType(kind); got.Kind() != KindInvalid || got.Err() == nil || got.Err().Error() != err.Error() {
				t.Fatalf("constructor and validation disagree for %v: %v / %v", kind, got, err)
			}
		}
	})

	t.Run("Predeclared", func(t *testing.T) {
		t.Run("Shared", func(t *testing.T) {
			predeclared := map[Kind]DataType{
				KindASCII: ASCIIType, KindBigInt: BigIntType, KindBlob: BlobType, KindBoolean: BooleanType,
				KindCounter: CounterType, KindDecimal: DecimalType, KindDouble: DoubleType, KindFloat: FloatType,
				KindInt: IntType, KindText: TextType, KindTimestamp: TimestampType, KindUUID: UUIDType,
				KindVarint: VarintType, KindTimeUUID: TimeUUIDType, KindInet: InetType,
				KindDate: DateType, KindTime: TimeType, KindSmallInt: SmallIntType, KindTinyInt: TinyIntType,
				KindDuration: DurationType,
			}
			for kind := KindASCII; kind <= KindDuration; kind++ {
				if kind == wireText {
					continue
				}
				want, ok := predeclared[kind]
				if !ok {
					t.Fatalf("no predeclared type for %v", kind)
				}
				got := ScalarType(kind)
				if err := got.Err(); err != nil {
					t.Fatal(err)
				}
				if descriptorOf(got) != descriptorOf(want) || got.Kind() != kind {
					t.Fatalf("ScalarType(%v) = %v, want shared %v", kind, got, want)
				}
			}
			if err := ScalarType(KindList).Err(); err == nil {
				t.Fatal("ScalarType accepted a collection kind")
			}
			if allocs := testing.AllocsPerRun(100, func() { _ = ScalarType(KindText) }); allocs != 0 {
				t.Fatalf("ScalarType allocated %v times", allocs)
			}
		})
	})
}

// Text and varchar are one CQL type: the varchar ID and the schema names
// both produce TextType, so types that differ only in which spelling the
// server used are Equal, also when nested. The protocol's legacy text ID is
// no Kind of this package: ScalarType rejects it, and the protocol decoder
// reads it as KindText (TestLegacyTextTypeID).
func TestTextVarcharOneKind(t *testing.T) {
	legacy := MustParseDataType("varchar")
	if legacy.Kind() != KindText || descriptorOf(legacy) != descriptorOf(TextType) || !legacy.Equal(TextType) {
		t.Fatalf("varchar = %v, want TextType", legacy)
	}
	if got := ScalarType(wireText); got.Kind() != KindInvalid || got.Err() == nil {
		t.Fatalf("ScalarType(Kind(0x000A)) = %v, want an invalid type", got)
	}
	if got := KindText.String(); got != "text" {
		t.Fatalf("KindText.String() = %q", got)
	}
	nest := func(text DataType) DataType {
		list := ListType(text)
		set := SetType(text)
		m := MapType(text, list)
		tuple := TupleType(text, set)
		udt := UDTType("ks", "u", ColumnSpec{Name: "f", Type: tuple})
		return MapType(m, udt)
	}
	if a, b := nest(TextType), nest(legacy); !a.Equal(b) || a.String() != b.String() {
		t.Fatalf("nested text types differ: %v / %v", a, b)
	}
}

// TestColumnsAllIndex checks that All yields every column in order and stops
// when asked, and that Index finds a column by its exact name and rejects an
// unknown or duplicated one.
func TestColumnsAllIndex(t *testing.T) {
	columns := NewColumns(
		ColumnSpec{Name: "id", Type: IntType},
		ColumnSpec{Name: "v", Type: TextType},
		ColumnSpec{Name: "v", Type: BigIntType},
	)
	var names []string
	for i, column := range columns.All() {
		if want, _ := columns.At(i); column != want {
			t.Fatalf("All yielded %v at %d, want %v", column, i, want)
		}
		names = append(names, column.Name)
	}
	if len(names) != 3 || names[0] != "id" || names[2] != "v" {
		t.Fatalf("All yielded %v", names)
	}
	for i := range columns.All() {
		if i > 0 {
			t.Fatal("All continued after yield returned false")
		}
		break
	}
	for range (Columns{}).All() {
		t.Fatal("zero Columns yielded a column")
	}
	if got, err := columns.Index("id"); err != nil || got != 0 {
		t.Errorf("Index(%q) = %d, %v; want 0", "id", got, err)
	}
	// "v" names two columns: ambiguous, as DynamicRow.Get reports it.
	for _, name := range []string{"v", "ID", "x", ""} {
		got, err := columns.Index(name)
		if _, ok := errors.AsType[*ValidationError](err); !ok || got != -1 {
			t.Errorf("Index(%q) = %d, %v; want -1 and a ValidationError", name, got, err)
		}
	}
	if _, err := columns.Index("v"); err == nil || !strings.Contains(err.Error(), "duplicate") {
		t.Errorf("Index of a duplicated name = %v; want a duplicate-name error", err)
	}
}
