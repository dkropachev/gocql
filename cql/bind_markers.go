// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/netip"
	"reflect"
	"time"
)

// An unprepared statement with typed parameters and no BindMarkers takes its
// markers' types from its encoder: each positional field's Go type has a
// default CQL type, the one its built-in codec maps first (string is text,
// int32 int, int64 and int bigint, []byte blob, time.Time timestamp, and so
// on; see defaultTypes). The field's encoder must accept it, as compiling
// the plan checks. A mapping by name (Param, ParamsOf) is not inferred: the
// order of its markers is in the CQL text only.

// markerInferrer is a parameter encoder that can supply its own bind
// markers.
type markerInferrer interface {
	inferMarkers() (Columns, error)
}

// fieldTyper is an input field whose Go type has a default CQL type.
type fieldTyper interface {
	defaultType() (DataType, error)
}

// errNamedMarkers rejects inference for a mapping by name.
var errNamedMarkers = errors.New("a mapping by name, such as Param or ParamsOf, does not give the order of its markers; set BindMarkers with WithBindMarkers, map them by position with ParamAt, or prepare the statement")

// inferBindMarkers returns the bind markers of an unprepared execution of
// encoder, and whether encoder can infer them at all.
func inferBindMarkers(encoder any) (Columns, bool, error) {
	inferrer, ok := encoder.(markerInferrer)
	if !ok {
		return Columns{}, false, nil
	}
	columns, err := inferrer.inferMarkers()
	if err != nil {
		return Columns{}, true, &ValidationError{Field: "bind markers", Err: err}
	}
	return columns, true, nil
}

func (c paramsCodec[P]) inferMarkers() (Columns, error) {
	specs := make([]ColumnSpec, len(c.fields))
	seen := make([]bool, len(c.fields))
	for _, field := range c.fields {
		loc := field.location()
		if !loc.positional {
			return Columns{}, errNamedMarkers
		}
		if loc.index < 0 || loc.index >= len(specs) || seen[loc.index] {
			return Columns{}, fmt.Errorf("positional fields must map markers 0 to %d once each, not %d; set BindMarkers with WithBindMarkers", len(specs)-1, loc.index)
		}
		typer, ok := field.(fieldTyper)
		if !ok {
			return Columns{}, fmt.Errorf("parameter %d has no default type; set BindMarkers with WithBindMarkers", loc.index)
		}
		typ, err := typer.defaultType()
		if err != nil {
			return Columns{}, fmt.Errorf("parameter %d: %w", loc.index, err)
		}
		specs[loc.index] = ColumnSpec{Type: typ}
		seen[loc.index] = true
	}
	return NewColumns(specs...), nil
}

func (c mappedParams[A, B]) inferMarkers() (Columns, error) {
	if inferrer, ok := c.codec.(markerInferrer); ok {
		return inferrer.inferMarkers()
	}
	return Columns{}, errors.New("the converted encoder has no default bind markers; set BindMarkers with WithBindMarkers")
}

func (f inputField[P, V]) defaultType() (DataType, error) {
	t := reflect.TypeFor[V]()
	candidates := defaultTypes(t)
	if len(candidates) == 0 {
		return DataType{}, fmt.Errorf("Go type %s has no default CQL type; set BindMarkers with WithBindMarkers", t)
	}
	if f.codec == nil {
		return candidates[0], nil
	}
	var first error
	for _, typ := range candidates {
		err := f.codec.CheckType(typ)
		if err == nil {
			return typ, nil
		}
		if first == nil {
			first = err
		}
	}
	return DataType{}, fmt.Errorf("the encoder of Go type %s rejects its default CQL type %s (%w); set BindMarkers with WithBindMarkers", t, candidates[0], first)
}

var (
	timeType      = reflect.TypeFor[time.Time]()
	durationType  = reflect.TypeFor[time.Duration]()
	addrType      = reflect.TypeFor[netip.Addr]()
	bigIntPtrType = reflect.TypeFor[*big.Int]()
)

// exactDefaultTypes are the default CQL types of the built-in codec table's
// named types, which the kinds below would map otherwise or not at all.
var exactDefaultTypes = map[reflect.Type]DataType{
	reflect.TypeFor[UUID]():      UUIDType,
	reflect.TypeFor[TimeUUID]():  TimeUUIDType,
	reflect.TypeFor[Text]():      TextType,
	reflect.TypeFor[Bytes]():     BlobType,
	reflect.TypeFor[Varint]():    VarintType,
	reflect.TypeFor[Decimal]():   DecimalType,
	reflect.TypeFor[Date]():      DateType,
	reflect.TypeFor[TimeOfDay](): TimeType,
	reflect.TypeFor[Timestamp](): TimestampType,
	reflect.TypeFor[Duration]():  DurationType,
	timeType:                     TimestampType,
	durationType:                 DurationType,
	addrType:                     InetType,
	reflect.TypeFor[net.IP]():    InetType,
	bigIntPtrType:                VarintType,
}

// defaultTypes returns the CQL types a value of Go type t binds as without
// bind-marker metadata, the default first: a slice also tries set, and an
// array set and vector. It returns nil for a type without a default, such
// as a struct with a CQLCodec method or a dynamic Value, whose CQL type only
// the codec or the value knows.
func defaultTypes(t reflect.Type) []DataType {
	typ, ok := defaultType(t)
	if !ok {
		return nil
	}
	out := []DataType{typ}
	if typ.Kind() == KindList {
		elem, _ := typ.Element()
		if set, err := SetType(elem); err == nil {
			out = append(out, set)
		}
		if t.Kind() == reflect.Array && t.Len() > 0 && t.Len() <= 1<<16-1 {
			if vector, err := VectorType(elem, uint16(t.Len())); err == nil {
				out = append(out, vector)
			}
		}
	}
	return out
}

// defaultType returns the default CQL type of Go type t.
func defaultType(t reflect.Type) (DataType, bool) {
	if typ, ok := exactDefaultTypes[t]; ok {
		return typ, true
	}
	switch t.Kind() {
	case reflect.Bool:
		return scalarTypes[KindBoolean], true
	case reflect.Int8:
		return scalarTypes[KindTinyInt], true
	case reflect.Int16:
		return scalarTypes[KindSmallInt], true
	case reflect.Int32:
		return scalarTypes[KindInt], true
	case reflect.Int64, reflect.Int:
		return scalarTypes[KindBigInt], true
	case reflect.Float32:
		return scalarTypes[KindFloat], true
	case reflect.Float64:
		return scalarTypes[KindDouble], true
	case reflect.String:
		return scalarTypes[KindText], true
	case reflect.Pointer:
		return defaultType(t.Elem())
	case reflect.Slice, reflect.Array:
		if t.Kind() == reflect.Slice && t.Elem().Kind() == reflect.Uint8 {
			return scalarTypes[KindBlob], true
		}
		elem, ok := defaultType(t.Elem())
		if !ok {
			return DataType{}, false
		}
		list, err := ListType(elem)
		return list, err == nil
	case reflect.Map:
		key, ok := defaultType(t.Key())
		if !ok {
			return DataType{}, false
		}
		value, ok := defaultType(t.Elem())
		if !ok {
			return DataType{}, false
		}
		m, err := MapType(key, value)
		return m, err == nil
	case reflect.Struct:
		switch {
		case genericOf(t, nullableName), genericOf(t, bindName):
			return defaultType(t.Field(0).Type)
		case genericOf(t, pairName):
			a, ok := defaultType(t.Field(0).Type)
			if !ok {
				return DataType{}, false
			}
			b, ok := defaultType(t.Field(1).Type)
			if !ok {
				return DataType{}, false
			}
			tuple, err := TupleType(a, b)
			return tuple, err == nil
		}
	}
	return DataType{}, false
}
