// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"reflect"
	"time"
	"unsafe"

	"github.com/scylladb/gocql/v2/internal/structmap"
)

// A struct mapping reads a NULL cell into a field that cannot hold NULL as
// the field's zero value, so it binds the zero time.Time and the zero
// TimeUUID, which no column holds, as NULL: a row read with a NULL
// timestamp or timeuuid writes back. The notnull tag says the column is
// never NULL, both ways: reading a NULL fails with an error matching
// ErrNull whatever the field's type, and binding a value that stands for
// NULL fails with a ValidationError.

// notNullError is the error of a NULL cell read into a field tagged notnull.
type notNullError struct{}

func (notNullError) Error() string        { return "gocql: NULL for a field tagged notnull" }
func (notNullError) Is(target error) bool { return target == ErrNull }

// nullValue returns, for a struct field of type t, a predicate reporting
// whether the field's value at an address stands for NULL, and what that
// value is, or nil when no value of t needs one. With notNull (the tag),
// such a value fails to bind: a nil pointer, slice or map, an invalid
// Nullable, or the zero time.Time or TimeUUID. Without it, the zero
// time.Time and TimeUUID bind NULL when the field has its default codec
// (defaultCodec), and the others bind NULL through their codecs already.
func nullValue(t reflect.Type, notNull, defaultCodec bool) (func(unsafe.Pointer) bool, string) {
	switch {
	case t == timeType && (notNull || defaultCodec):
		// unsafe: p is the address of a time.Time field.
		return func(p unsafe.Pointer) bool { return (*time.Time)(p).IsZero() }, "the zero time.Time"
	case t == timeUUIDType && (notNull || defaultCodec):
		// unsafe: p is the address of a TimeUUID field.
		return func(p unsafe.Pointer) bool { return *(*TimeUUID)(p) == TimeUUID{} }, "the zero cql.TimeUUID"
	case !notNull:
		return nil, ""
	}
	switch t.Kind() {
	case reflect.Pointer, reflect.Map:
		// unsafe: a pointer and a map are one pointer word.
		return func(p unsafe.Pointer) bool { return *(*unsafe.Pointer)(p) == nil }, "a nil " + t.Kind().String()
	case reflect.Slice:
		// unsafe: every slice header has the same layout (see bufferReset).
		return func(p unsafe.Pointer) bool { return *(*[]byte)(p) == nil }, "a nil slice"
	case reflect.Struct:
		if genericOf(t, nullableName) {
			valid := t.Field(1).Offset
			// unsafe: Nullable's Valid is a bool at valid.
			return func(p unsafe.Pointer) bool { return !*(*bool)(unsafe.Add(p, valid)) }, "an invalid Nullable"
		}
	}
	return nil, ""
}

var timeUUIDType = reflect.TypeFor[TimeUUID]()

// nullParamField binds a struct field of P whose value stands for NULL
// (nullValue): as NULL, or, under the notnull tag, not at all.
type nullParamField[P any] struct {
	ParamField[P]
	isNull  func(unsafe.Pointer) bool
	what    string // the value isNull matches, for the error
	field   string // the Go field, for the error
	offset  uintptr
	deref   bool // P is a pointer to the struct (ParamsOf[*S])
	notNull bool
}

// nullParam returns field, which binds struct field sf of P, binding NULL
// for its zero time.Time or TimeUUID, or rejecting a value that stands for
// NULL when its tag has notnull. defaultCodec says that the field is
// mapped with its type's default codec. A tag with both notnull and
// nilunset is an error: one rejects a nil value the other binds as UNSET.
func nullParam[P any](field ParamField[P], sf reflect.StructField, tag structmap.FieldTag, defaultCodec bool) (ParamField[P], error) {
	if tag.NotNull && tag.NilUnset {
		return nil, typeValidation("tag", "notnull rejects the nil value that nilunset binds as UNSET; keep one")
	}
	isNull, what := nullValue(sf.Type, tag.NotNull, defaultCodec)
	if isNull == nil {
		return field, nil
	}
	return nullParamField[P]{ParamField: field, isNull: isNull, what: what, field: structType[P]().String() + "." + sf.Name, offset: sf.Offset, deref: structPointer[P](), notNull: tag.NotNull}, nil
}

func (f nullParamField[P]) compile(typ DataType) (ParamField[P], error) {
	inner, err := f.ParamField.compile(typ)
	if err != nil {
		return nil, err
	}
	f.ParamField = inner
	return f, nil
}

func (f nullParamField[P]) encode(w *ParamWriter, value P) error {
	base, err := paramBase(&value, f.deref)
	if err != nil {
		return err
	}
	if !f.isNull(unsafe.Add(unsafe.Pointer(base), f.offset)) {
		return f.ParamField.encode(w, value)
	}
	if f.notNull {
		return typeValidation("notnull", "field %s is tagged notnull and holds %s, which binds NULL", f.field, f.what)
	}
	return w.WriteParam(Encoder[struct{}](nullFieldEncoder{}), struct{}{})
}

func (f nullParamField[P]) deferredErr() error { return checkNested(f.ParamField) }

// notNullField decodes its field, failing with an error matching ErrNull
// for a NULL or missing cell whatever the field's type: a struct field
// tagged notnull. The plans that run it check the cell themselves
// (rowOps).
type notNullField[R any] struct{ ColumnField[R] }

func (f notNullField[R]) compile(typ DataType) (ColumnField[R], error) {
	inner, err := f.ColumnField.compile(typ)
	if err != nil {
		return nil, err
	}
	return notNullField[R]{inner}, nil
}

func (f notNullField[R]) decode(r *RowReader, row *R) error {
	if r.nullCellNext() {
		return notNullError{}
	}
	return f.ColumnField.decode(r, row)
}

func (f notNullField[R]) deferredErr() error { return checkNested(f.ColumnField) }

// nullColumn returns field wrapped for a struct field with tag: left zero
// for a NULL its decoder rejects (nullZeroField), unless the tag has
// notnull, which rejects every NULL (notNullField), or nullError
// (NullAsError) is set.
func nullColumn[R any](field ColumnField[R], tag structmap.FieldTag, nullError bool) ColumnField[R] {
	switch {
	case tag.NotNull:
		return notNullField[R]{field}
	case nullError:
		return field
	}
	return nullZeroField[R]{field}
}

// notNullStream makes field fail for a NULL cell, whatever its decoder: a
// struct field tagged notnull.
func notNullStream[R any](field StreamColumnField[R]) StreamColumnField[R] {
	inner := field.streamDeclaration()
	return &streamColumnField[R]{loc: inner.loc, decoder: inner.decoder, resetMissing: inner.resetMissing, compile: func(t DataType) (streamFieldPlan[R], error) {
		plan, err := inner.compile(t)
		if err != nil {
			return plan, err
		}
		decode := plan.decode
		plan.decode = func(r *StreamRowReader, dst *R) error {
			r.notNull = true
			err := decode(r, dst)
			r.notNull = false
			return err
		}
		return plan, nil
	}}
}

// checkNull checks a record member's value at p before it is bound: the zero
// time.Time or TimeUUID binds NULL (null), and under notnull a value that
// stands for NULL is an error.
func (m recordMember) checkNull(p unsafe.Pointer) (null bool, err error) {
	if m.isNull == nil || !m.isNull(p) {
		return false, nil
	}
	if m.notNull {
		return false, typeValidation("notnull", "field %s is tagged notnull and holds %s, which binds NULL", m.goField, m.nullWhat)
	}
	return true, nil
}
