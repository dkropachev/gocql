// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"errors"
	"math/big"
	"net"
	"net/netip"
	"reflect"
	"strings"
	"testing"
	"time"
)

// TestInferBindMarkers checks the markers an unprepared execution of a
// positional typed mapping takes from its Go types, and that mappings whose
// markers it cannot know are rejected or left alone.
func TestInferBindMarkers(t *testing.T) {
	infer := func(t *testing.T, encoder any) []DataType {
		t.Helper()
		columns, ok, err := inferBindMarkers(encoder, false)
		if !ok || err != nil {
			t.Fatalf("inferBindMarkers = %v, %v, %v", columns, ok, err)
		}
		out := make([]DataType, columns.Len())
		for i := range out {
			c, _ := columns.At(i)
			out[i] = c.Type
		}
		return out
	}
	want := func(t *testing.T, got []DataType, want ...DataType) {
		t.Helper()
		if len(got) != len(want) {
			t.Fatalf("markers %v, want %v", got, want)
		}
		for i := range got {
			if !got[i].Equal(want[i]) {
				t.Fatalf("marker %d is %v, want %v", i, got[i], want[i])
			}
		}
	}

	t.Run("Scalars", func(t *testing.T) {
		list := func(e DataType) DataType { l := ListType(e); return l }
		set := func(e DataType) DataType { s := SetType(e); return s }
		m := func(k, v DataType) DataType { r := MapType(k, v); return r }
		tuple := func(a, b DataType) DataType { r := TupleType(a, b); return r }
		for name, tc := range map[string]struct {
			encoder any
			want    DataType
		}{
			"string":            {OneParamOf[string](), TextType},
			"int32":             {OneParamOf[int32](), IntType},
			"int64":             {OneParamOf[int64](), BigIntType},
			"int16":             {OneParamOf[int16](), SmallIntType},
			"int8":              {OneParamOf[int8](), TinyIntType},
			"bool":              {OneParamOf[bool](), BooleanType},
			"float32":           {OneParamOf[float32](), FloatType},
			"float64":           {OneParamOf[float64](), DoubleType},
			"[]byte":            {OneParamOf[[]byte](), BlobType},
			"UUID":              {OneParamOf[UUID](), UUIDType},
			"TimeUUID":          {OneParamOf[TimeUUID](), TimeUUIDType},
			"time.Time":         {OneParamOf[time.Time](), TimestampType},
			"time.Duration":     {OneParamOf[time.Duration](), DurationType},
			"Date":              {OneParamOf[Date](), DateType},
			"TimeOfDay":         {OneParamOf[TimeOfDay](), TimeType},
			"Decimal":           {OneParamOf[Decimal](), DecimalType},
			"Varint":            {OneParamOf[Varint](), VarintType},
			"*big.Int":          {OneParamOf[*big.Int](), VarintType},
			"netip.Addr":        {OneParamOf[netip.Addr](), InetType},
			"net.IP":            {OneParamOf[net.IP](), InetType},
			"[]net.IP":          {OneParamOf[[]net.IP](), list(InetType)},
			"map[string]net.IP": {OneParamOf[map[string]net.IP](), m(TextType, InetType)},
			"*string":           {OneParamOf[*string](), TextType},
			"Nullable[int32]":   {OneParamOf[Nullable[int32]](), IntType},
			"BindValue[string]": {OneParamOf[BindValue[string]](), TextType},
			"named string":      {OneParamOf[markerStatus](), TextType},
			"[]int32":           {OneParamOf[[]int32](), list(IntType)},
			"map[string]int64":  {OneParamOf[map[string]int64](), m(TextType, BigIntType)},
			"Pair":              {OneParamOf[Pair[string, int32]](), tuple(TextType, IntType)},
			"OneParam":          {OneParam(Int32Codec), IntType},
			"OneParam(Set)":     {OneParam(SetCodec(StringCodec)), set(TextType)},
			"ConvertParams": {ConvertParams(OneParam(StringCodec), func(s markerStatus) (string, error) {
				return string(s), nil
			}), TextType},
		} {
			t.Run(name, func(t *testing.T) { want(t, infer(t, tc.encoder), tc.want) })
		}
	})

	t.Run("BuiltinTable", func(t *testing.T) {
		// Every Go type of the built-in codec table defaults to a CQL type
		// its codec accepts.
		for _, l := range leafTypes() {
			if l.Type == reflect.TypeFor[Value]() || !l.Default || l.Type.Kind() == reflect.Int {
				// A Value carries its own type; an alternative codec, such
				// as TextBytesCodec, maps another CQL type than the
				// default; Go int has no fixed width.
				continue
			}
			typ, ok := defaultType(l.Type)
			if !ok {
				t.Errorf("%s: no default CQL type", l.TypeSrc)
				continue
			}
			if _, err := l.derive().codec.compile(typ, encDir); err != nil {
				t.Errorf("%s: codec %s rejects its default CQL type %s: %v", l.TypeSrc, l.Names[0], typ, err)
			}
		}
	})

	t.Run("Positional", func(t *testing.T) {
		type row struct {
			ID   UUID
			Name string
		}
		encoder := Params(
			ParamAt(1, StringCodec, func(r row) string { return r.Name }),
			ParamAt(0, UUIDCodec, func(r row) UUID { return r.ID }),
		)
		want(t, infer(t, encoder), UUIDType, TextType)
	})

	// Go int has no default: its width is the platform's, and the column
	// may be an int or a bigint. The error points to int32 and int64.
	t.Run("GoInt", func(t *testing.T) {
		for name, encoder := range map[string]any{
			"int":              OneParamOf[int](),
			"*int":             OneParamOf[*int](),
			"[]int":            OneParamOf[[]int](),
			"map[string]int":   OneParamOf[map[string]int](),
			"Nullable[int]":    OneParamOf[Nullable[int]](),
			"Pair[string,int]": OneParamOf[Pair[string, int]](),
		} {
			_, ok, err := inferBindMarkers(encoder, false)
			var verr *ValidationError
			if !ok || !errors.As(err, &verr) || verr.Field != "bind markers" || !strings.Contains(err.Error(), "int32") || !strings.Contains(err.Error(), "int64") || !strings.Contains(err.Error(), "WithBindMarkers") {
				t.Errorf("%s: ok %v, err %v; want a ValidationError naming int32, int64 and WithBindMarkers", name, ok, err)
			}
		}
	})

	t.Run("Rejects", func(t *testing.T) {
		type row struct{ ID UUID }
		for name, encoder := range map[string]any{
			"named Param": Params(Param("id", UUIDCodec, func(r row) UUID { return r.ID })),
			"ParamsOf":    ParamsOf[row](),
			"gap":         Params(ParamAt(1, UUIDCodec, func(r row) UUID { return r.ID })),
			"dynamic":     OneParam(ValueCodec),
			"struct":      OneParamOf[row](),
		} {
			_, ok, err := inferBindMarkers(encoder, false)
			var verr *ValidationError
			if name == "ParamsOf" && !ok {
				continue // a struct mapping need not support inference at all
			}
			if !ok || !errors.As(err, &verr) || verr.Field != "bind markers" || !strings.Contains(err.Error(), "WithBindMarkers") {
				t.Errorf("%s: ok %v, err %v; want a ValidationError naming WithBindMarkers", name, ok, err)
			}
		}
	})

	// With byName, a mapping by name takes one marker per field, in field
	// order, named after the field and typed by its Go type, as a QUERY
	// sending its values with their names binds them.
	t.Run("ByName", func(t *testing.T) {
		type row struct {
			ID   UUID
			Name string `cql:"label"`
			N    *int32
			Tags []string
		}
		named := func(t *testing.T, encoder any) ([]string, []DataType) {
			t.Helper()
			columns, ok, err := inferBindMarkers(encoder, true)
			if !ok || err != nil {
				t.Fatalf("inferBindMarkers by name = %v, %v, %v", columns, ok, err)
			}
			names, types := make([]string, columns.Len()), make([]DataType, columns.Len())
			for i := range names {
				c, _ := columns.At(i)
				names[i], types[i] = c.Name, c.Type
			}
			return names, types
		}
		names, types := named(t, ParamsOf[row]())
		if strings.Join(names, ",") != "id,label,n,tags" {
			t.Fatalf("ParamsOf names %v", names)
		}
		want(t, types, UUIDType, TextType, IntType, ListType(TextType))
		names, types = named(t, Params(
			Param("b", StringCodec, func(r row) string { return r.Name }),
			Param("a", UUIDCodec, func(r row) UUID { return r.ID }),
		))
		if strings.Join(names, ",") != "b,a" {
			t.Fatalf("Params names %v", names)
		}
		want(t, types, TextType, UUIDType)
		// A positional mapping keeps unnamed markers.
		if names, _ = named(t, OneParamOf[int64]()); names[0] != "" {
			t.Fatalf("OneParamOf by name named its marker %q", names[0])
		}
		type opaque struct{ V struct{ X int } }
		for name, encoder := range map[string]any{
			"mixed": Params(
				Param("a", UUIDCodec, func(r row) UUID { return r.ID }),
				ParamAt(1, StringCodec, func(r row) string { return r.Name }),
			),
			"repeated": Params(
				Param("a", UUIDCodec, func(r row) UUID { return r.ID }),
				Param("a", StringCodec, func(r row) string { return r.Name }),
			),
			"no default type": ParamsOf[opaque](),
		} {
			_, ok, err := inferBindMarkers(encoder, true)
			var verr *ValidationError
			if !ok || !errors.As(err, &verr) || !strings.Contains(err.Error(), "WithBindMarkers") {
				t.Errorf("%s: ok %v, err %v; want a ValidationError naming WithBindMarkers", name, ok, err)
			}
		}
	})

	t.Run("NotInferrer", func(t *testing.T) {
		if _, ok, err := inferBindMarkers(DynamicParams, true); ok || err != nil {
			t.Fatalf("DynamicParams: ok %v, err %v; want not an inferrer", ok, err)
		}
	})
}

type markerStatus string

// TestInferPairedBindMarkers checks a PairParams of positional encoders infers
// the markers of both sides in order, nested pairs included, and that a Go int
// is reported.
func TestInferPairedBindMarkers(t *testing.T) {
	enc := PairParams(OneParamOf[int32](), PairParams(OneParamOf[string](), OneParamOf[int64]()))
	columns, ok, err := inferBindMarkers(enc, false)
	if !ok || err != nil {
		t.Fatalf("inferBindMarkers = %v, %v, %v", columns, ok, err)
	}
	want := []DataType{IntType, TextType, BigIntType}
	if columns.Len() != len(want) {
		t.Fatalf("%d markers, want %d", columns.Len(), len(want))
	}
	for i, w := range want {
		if c, _ := columns.At(i); !c.Type.Equal(w) {
			t.Errorf("marker %d is %v, want %v", i, c.Type, w)
		}
	}
	// An int has no default type: the pair reports it.
	if _, _, err := inferBindMarkers(PairParams(OneParamOf[int32](), OneParamOf[int]()), false); err == nil {
		t.Error("a pair with a Go int inferred markers")
	}
}
