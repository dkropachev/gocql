// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"errors"
	"math/big"
	"net"
	"net/netip"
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
		columns, ok, err := inferBindMarkers(encoder)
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
		list := func(e DataType) DataType { l, _ := ListType(e); return l }
		set := func(e DataType) DataType { s, _ := SetType(e); return s }
		m := func(k, v DataType) DataType { r, _ := MapType(k, v); return r }
		tuple := func(a, b DataType) DataType { r, _ := TupleType(a, b); return r }
		for name, tc := range map[string]struct {
			encoder any
			want    DataType
		}{
			"string":            {ParamOf[string](), TextType},
			"int32":             {ParamOf[int32](), IntType},
			"int64":             {ParamOf[int64](), BigIntType},
			"int":               {ParamOf[int](), BigIntType},
			"int16":             {ParamOf[int16](), SmallIntType},
			"int8":              {ParamOf[int8](), TinyIntType},
			"bool":              {ParamOf[bool](), BooleanType},
			"float32":           {ParamOf[float32](), FloatType},
			"float64":           {ParamOf[float64](), DoubleType},
			"[]byte":            {ParamOf[[]byte](), BlobType},
			"UUID":              {ParamOf[UUID](), UUIDType},
			"TimeUUID":          {ParamOf[TimeUUID](), TimeUUIDType},
			"time.Time":         {ParamOf[time.Time](), TimestampType},
			"time.Duration":     {ParamOf[time.Duration](), DurationType},
			"Date":              {ParamOf[Date](), DateType},
			"TimeOfDay":         {ParamOf[TimeOfDay](), TimeType},
			"Decimal":           {ParamOf[Decimal](), DecimalType},
			"Varint":            {ParamOf[Varint](), VarintType},
			"*big.Int":          {ParamOf[*big.Int](), VarintType},
			"netip.Addr":        {ParamOf[netip.Addr](), InetType},
			"net.IP":            {ParamOf[net.IP](), InetType},
			"[]net.IP":          {ParamOf[[]net.IP](), list(InetType)},
			"map[string]net.IP": {ParamOf[map[string]net.IP](), m(TextType, InetType)},
			"*string":           {ParamOf[*string](), TextType},
			"Nullable[int32]":   {ParamOf[Nullable[int32]](), IntType},
			"BindValue[string]": {ParamOf[BindValue[string]](), TextType},
			"named string":      {ParamOf[markerStatus](), TextType},
			"[]int32":           {ParamOf[[]int32](), list(IntType)},
			"map[string]int64":  {ParamOf[map[string]int64](), m(TextType, BigIntType)},
			"Pair":              {ParamOf[Pair[string, int32]](), tuple(TextType, IntType)},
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

	t.Run("Rejects", func(t *testing.T) {
		type row struct{ ID UUID }
		for name, encoder := range map[string]any{
			"named Param": Params(Param("id", UUIDCodec, func(r row) UUID { return r.ID })),
			"ParamsOf":    MustParamsOf[row](),
			"gap":         Params(ParamAt(1, UUIDCodec, func(r row) UUID { return r.ID })),
			"dynamic":     OneParam(DynamicCodec),
			"struct":      ParamOf[row](),
		} {
			_, ok, err := inferBindMarkers(encoder)
			var verr *ValidationError
			if name == "ParamsOf" && !ok {
				continue // a struct mapping need not support inference at all
			}
			if !ok || !errors.As(err, &verr) || verr.Field != "bind markers" || !strings.Contains(err.Error(), "WithBindMarkers") {
				t.Errorf("%s: ok %v, err %v; want a ValidationError naming WithBindMarkers", name, ok, err)
			}
		}
	})

	t.Run("NotInferrer", func(t *testing.T) {
		if _, ok, err := inferBindMarkers(DynamicParams); ok || err != nil {
			t.Fatalf("DynamicParams: ok %v, err %v; want not an inferrer", ok, err)
		}
	})
}

type markerStatus string
