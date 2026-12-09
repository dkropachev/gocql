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
// int32 int, int64 bigint, []byte blob, time.Time timestamp, and so on; see
// defaultTypes). Go int has none: its width is the platform's, and the
// column it binds may be an int or a bigint, which only the server knows,
// so a field of Go int, or of a type built from it, fails before anything
// is sent, pointing to int32, int64 and WithBindMarkers. The field's encoder must accept it, as compiling
// the plan checks. The order of the markers of a mapping by name (Param,
// ParamsOf) is in the CQL text only, so its markers are inferred only when
// the request can name its values, as a QUERY can and a BATCH cannot: one
// marker per field, in field order, named after the field.

// markerInferrer is a parameter encoder that can supply its own bind
// markers; byName lets a mapping by name supply named markers.
type markerInferrer interface {
	inferMarkers(byName bool) (Columns, error)
}

// fieldTyper is an input field whose Go type has a default CQL type.
type fieldTyper interface {
	defaultType() (DataType, error)
}

// errNamedMarkers rejects inference for a mapping by name.
var errNamedMarkers = errors.New("a mapping by name, such as Param or ParamsOf, does not give the order of its markers; set BindMarkers with WithBindMarkers, map them by position with ParamAt or ByPosition, or prepare the statement")

// inferBindMarkers returns the bind markers of an unprepared execution of
// encoder, and whether encoder can infer them at all. With byName, a mapping
// by name infers markers named after its fields, which only a request that
// sends its values with their names can bind.
func inferBindMarkers(encoder any, byName bool) (Columns, bool, error) {
	inferrer, ok := encoder.(markerInferrer)
	if !ok {
		return Columns{}, false, nil
	}
	columns, err := inferrer.inferMarkers(byName)
	if err != nil {
		return Columns{}, true, &ValidationError{Field: "bind markers", Err: err}
	}
	return columns, true, nil
}

func (c paramsCodec[P]) inferMarkers(byName bool) (Columns, error) {
	if c.err != nil {
		return Columns{}, c.err
	}
	if byName && !c.info.byPosition && len(c.fields) != 0 && c.fields[0] != nil && !c.fields[0].location().positional {
		return c.inferNamedMarkers()
	}
	specs := make([]ColumnSpec, len(c.fields))
	seen := make([]bool, len(c.fields))
	for i, field := range c.fields {
		if field == nil {
			return Columns{}, fmt.Errorf("nil parameter field at index %d", i)
		}
		loc := field.location()
		if c.info.byPosition {
			// ByPosition maps field i to marker i.
			loc = fieldLocation{index: i, positional: true}
		}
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

// inferNamedMarkers returns one marker per field of a mapping by name, in
// field order, named after the field and typed with the default CQL type of
// its Go type.
func (c paramsCodec[P]) inferNamedMarkers() (Columns, error) {
	specs := make([]ColumnSpec, len(c.fields))
	seen := make(map[string]bool, len(c.fields))
	for i, field := range c.fields {
		if field == nil {
			return Columns{}, fmt.Errorf("nil parameter field at index %d", i)
		}
		loc := field.location()
		if loc.positional {
			return Columns{}, errors.New("a mapping that mixes fields by name and by position has no default bind markers; set BindMarkers with WithBindMarkers")
		}
		if seen[loc.name] {
			return Columns{}, fmt.Errorf("two fields bind %q; set BindMarkers with WithBindMarkers", loc.name)
		}
		seen[loc.name] = true
		typer, ok := field.(fieldTyper)
		if !ok {
			return Columns{}, fmt.Errorf("parameter %q has no default type; set BindMarkers with WithBindMarkers", loc.name)
		}
		typ, err := typer.defaultType()
		if err != nil {
			return Columns{}, fmt.Errorf("parameter %q: %w", loc.name, err)
		}
		specs[i] = ColumnSpec{Name: loc.name, Type: typ}
	}
	return NewColumns(specs...), nil
}

// inferMarkers concatenates the markers of both sides, a's first, as Compile
// binds them. A side that cannot infer its markers makes the pair unable to.
func (c pairedParams[A, B]) inferMarkers(byName bool) (Columns, error) {
	left, ok := c.a.(markerInferrer)
	if !ok {
		return Columns{}, errors.New("a paired encoder has no default bind markers when one side has none; set BindMarkers with WithBindMarkers")
	}
	right, ok := c.b.(markerInferrer)
	if !ok {
		return Columns{}, errors.New("a paired encoder has no default bind markers when one side has none; set BindMarkers with WithBindMarkers")
	}
	l, err := left.inferMarkers(byName)
	if err != nil {
		return Columns{}, err
	}
	r, err := right.inferMarkers(byName)
	if err != nil {
		return Columns{}, err
	}
	specs := make([]ColumnSpec, 0, l.Len()+r.Len())
	for i := range l.Len() {
		spec, _ := l.At(i)
		specs = append(specs, spec)
	}
	for i := range r.Len() {
		spec, _ := r.At(i)
		specs = append(specs, spec)
	}
	return NewColumns(specs...), nil
}

func (c mappedParams[A, B]) inferMarkers(byName bool) (Columns, error) {
	if inferrer, ok := c.codec.(markerInferrer); ok {
		return inferrer.inferMarkers(byName)
	}
	return Columns{}, errors.New("the converted encoder has no default bind markers; set BindMarkers with WithBindMarkers")
}

func (f paramField[P, V]) defaultType() (DataType, error) {
	if f.codec == nil {
		return defaultTypeOf(reflect.TypeFor[V](), nil)
	}
	return defaultTypeOf(reflect.TypeFor[V](), f.codec.CheckType)
}

// defaultTypeOf returns the default CQL type of Go type t that check
// accepts, the first of defaultTypes(t) with a nil check.
func defaultTypeOf(t reflect.Type, check func(DataType) error) (DataType, error) {
	candidates := defaultTypes(t)
	if len(candidates) == 0 {
		if holdsGoInt(t) {
			return DataType{}, fmt.Errorf("Go type %s has no default CQL type: Go int has no fixed width; use int32 for an int column or int64 for a bigint column, or set BindMarkers with WithBindMarkers", t)
		}
		return DataType{}, fmt.Errorf("Go type %s has no default CQL type; set BindMarkers with WithBindMarkers", t)
	}
	if check == nil {
		return candidates[0], nil
	}
	var first error
	for _, typ := range candidates {
		err := check(typ)
		if err == nil {
			return typ, nil
		}
		if first == nil {
			first = err
		}
	}
	return DataType{}, fmt.Errorf("the encoder of Go type %s rejects its default CQL type %s (%w); set BindMarkers with WithBindMarkers", t, candidates[0], first)
}

// typedParam is a reflected struct field, which knows its Go type, so that
// an unprepared execution without bind markers can take the field's default
// CQL type. Compiling it returns the field it wraps.
type typedParam[P any] struct {
	ParamField[P]
	goType reflect.Type
}

func (f typedParam[P]) defaultType() (DataType, error) {
	return defaultTypeOf(f.goType, func(typ DataType) error {
		_, err := f.ParamField.compile(typ)
		return err
	})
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
		out = append(out, SetType(elem))
		if t.Kind() == reflect.Array && t.Len() > 0 && t.Len() <= 1<<16-1 {
			out = append(out, VectorType(elem, uint16(t.Len())))
		}
	}
	return out
}

// holdsGoInt reports whether Go type t is int, or a pointer, slice, array,
// map, Nullable, Bind or Pair of one: a type without a default CQL type
// because of the width of int.
func holdsGoInt(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Int:
		return true
	case reflect.Pointer, reflect.Slice, reflect.Array:
		return holdsGoInt(t.Elem())
	case reflect.Map:
		return holdsGoInt(t.Key()) || holdsGoInt(t.Elem())
	case reflect.Struct:
		switch {
		case nullableForm(t), genericOf(t, bindName):
			return holdsGoInt(t.Field(0).Type)
		case genericOf(t, pairName):
			return holdsGoInt(t.Field(0).Type) || holdsGoInt(t.Field(1).Type)
		}
	}
	return false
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
	case reflect.Int64:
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
		return ListType(elem), true
	case reflect.Map:
		key, ok := defaultType(t.Key())
		if !ok {
			return DataType{}, false
		}
		value, ok := defaultType(t.Elem())
		if !ok {
			return DataType{}, false
		}
		return MapType(key, value), true
	case reflect.Struct:
		switch {
		case nullableForm(t), genericOf(t, bindName):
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
			return TupleType(a, b), true
		}
	}
	return DataType{}, false
}
