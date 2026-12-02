// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"unsafe"
)

// CodecOf returns the codec a struct mapping derives for a field of type T:
// a built-in codec for a leaf type such as int32, string or UUID, a type's
// own CQLCodec method, slices, arrays, pointers, maps, Nullable, MaybeEmpty
// and Pair built from those, and for any other struct a UDT or a tuple of
// its fields, as ParamsOf and RowOf map a field. WithCodec maps a type T is
// derived from with the codec it names. It fails for a type the rules do
// not map, and for one that only binds parameters, as WithEncoder maps it; use
// OneParamOf for that.
//
// Like RowOf and UDTType, CodecOf defers its error: a type or an option it
// cannot map returns a codec whose CheckType, Encode and Decode fail with
// the reason, so ValueOf(...).Err(), ValueAs and the Prepare of a mapping
// that uses it report it, and CheckMapping reports it without a column
// type. It can therefore set a package-level variable directly.
//
// The codec is strict on NULL, as every Codec is: decoding a NULL a type
// such as int64 or string cannot hold fails with an error matching ErrNull,
// where a struct field or OneColumnOf of the same type reads its zero value.
//
// CodecOf is the one constructor of a struct's UDT or tuple codec. A struct
// maps a UDT by field name (`cql` tag or snake_case) or a tuple by position
// (declaration order, with a struct embedded by value flattened in place),
// whichever the column is when the plan compiles, with a field's `codec=`
// tags and `cql:"-"` applying as in RowOf. Every UDT field or tuple member
// needs a struct field and every struct field one. A NULL UDT field, and a
// trailing field the server leaves out of a value written before ALTER TYPE
// ADD added it, decodes as the field's zero value; a Nullable or pointer
// field holds it as invalid or nil. A NULL tuple member decodes as RowOf
// decodes a NULL cell: as zero unless its decoder holds NULL, and with an
// error matching ErrNull under NullAsError. A NULL UDT field or tuple
// member whose struct field is tagged notnull fails with an error matching
// ErrNull whatever the field's type. Encoding binds a zero time.Time or
// TimeUUID field with its default codec as NULL, as ParamsOf does, and a
// field tagged notnull fails to encode a value that stands for NULL.
//
// These options apply to the struct T maps by its fields, T itself or the
// struct of a []S, *S, map value or other derived form of it, and, but for
// IgnoreUnknownFields, which applies to every struct mapped as a UDT at any
// depth, not to the structs of its fields:
//
//   - UDTName names the UDT the column must be, and makes the
//     struct map a UDT only: a tuple column fails.
//   - IgnoreUnknownFields binds a UDT field no struct field maps as NULL and
//     skips it when decoding; AllowMissingFields accepts struct fields the
//     UDT does not have. Neither relaxes a tuple, which is matched by
//     position.
//   - NullAsError fails a NULL tuple member whose field cannot hold NULL
//     with an error matching ErrNull; a UDT field still decodes as zero,
//     so passing it with UDTName, which rules a tuple out, fails with a
//     ValidationError.
//
// Each fails with a ValidationError when T maps no struct by its fields,
// such as a []S of a type S with its own CQLCodec method; in a Types group
// NullAsError is ignored then. Passed alone, any of them maps a struct T by
// its fields even when T has a CQLCodec method, which CodecOf then does not
// call, so the method can return a package variable that CodecOf sets:
//
//	var addressCodec = cql.CodecOf[address](cql.UDTName("ks", "address"))
//
//	func (address) CQLCodec() cql.Codec[address] { return addressCodec }
//
// Without such an option CodecOf[T] calls T's CQLCodec method, so the
// method must not derive its codec with CodecOf[T]() alone: a call that
// reaches CodecOf[T]() again from inside the method fails with a
// ValidationError. UDTCodec and TupleCodec over ParamsOf and RowOf, which
// cmd/cqlgen -udt generates, need no option. CodecOf also applies
// WithCodec and WithDecoder, and the parts of a Types group it uses, and
// rejects other options. A type WithDecoder maps, or one derived from it,
// has no encoder, so CodecOf fails for it; OneColumnOf decodes it.
func CodecOf[T any](opts ...StructOption) Codec[T] {
	d, _, err := deriveValue[T](targetCodecOf, opts)
	if err == nil && !d.decodes {
		err = typeValidation("codec", "%s only binds parameters; use OneParamOf", reflect.TypeFor[T]())
	}
	if err == nil && d.noEncode {
		err = typeValidation("codec", "%s only decodes columns, as WithDecoder maps it; use OneColumnOf", reflect.TypeFor[T]())
	}
	if err != nil {
		return failedCodec[T]{err: err}
	}
	return derivedCodecOf[T](d)
}

// OneParamOf binds one parameter of type T with the codec CodecOf derives for
// it with opts: it is OneParam with a derived encoder, and a BindValue is
// accepted. A struct T binds one UDT or tuple marker; ParamsOf binds a
// struct's fields as separate markers. Besides CodecOf's options it applies
// WithEncoder, as ParamsOf does, to T and the types derived from it, such
// as []V for WithEncoder of V. A type the rules do not map, or an option it
// rejects, which the error names OneParamOf, fails when the statement is
// prepared or bound.
func OneParamOf[T any](opts ...StructOption) ParamEncoder[T] {
	d, _, err := deriveValue[T](targetOneParam, opts)
	if err == nil && d.noEncode {
		err = typeValidation("codec", "%s only decodes columns, as WithDecoder maps it; use OneColumnOf", reflect.TypeFor[T]())
	}
	if err != nil {
		return OneParam[T](failedCodec[T]{err: err})
	}
	return OneParam[T](derivedCodecOf[T](d))
}

// OneColumnOf decodes one result column of type T with the codec CodecOf
// derives for it with opts: it is OneColumn with a derived decoder. A struct
// T decodes one UDT or tuple column; RowOf decodes a struct's fields from
// separate columns. A type the rules do not map, one that only binds
// parameters, or an option CodecOf rejects, fails when the statement is
// prepared or run.
//
// A NULL cell that T cannot hold, as an int64 or a string cannot, reads as
// T's zero value, as a struct field of type T reads it; NullAsError makes
// it fail with an error matching ErrNull instead, and for a struct T mapped
// as a tuple also applies to its members, as in CodecOf. A pointer,
// Nullable or Value T holds NULL. OneColumn and Row, with a codec the
// application chose, keep the codec's strict NULL handling.
func OneColumnOf[T any](opts ...StructOption) RowDecoder[T] {
	d, nullError, err := deriveValue[T](targetOneColumn, opts)
	if err == nil && !d.decodes {
		err = typeValidation("codec", "%s only binds parameters; use OneParamOf", reflect.TypeFor[T]())
	}
	if err != nil {
		return singleColumnRows[T]{decoder: failedCodec[T]{err: err}}
	}
	return singleColumnRows[T]{decoder: derivedCodecOf[T](d), nullZero: !nullError}
}

// deriveValue derives the codec of a value of type T with opts, and reports
// whether they hold NullAsError, for target, the constructor called, which
// an option it rejects names. For OneColumnOf, whose NullAsError also
// applies to the column itself, NullAsError does not fail for a T that maps
// no struct by its fields.
func deriveValue[T any](target structTarget, opts []StructOption) (derived, bool, error) {
	t := reflect.TypeFor[T]()
	rowNull := target == targetOneColumn
	set, err := applyOptions(target, t.String(), opts)
	if err != nil {
		return derived{}, false, err
	}
	if set.udt.named && !rowNull && slices.Contains(set.bare, "NullAsError") {
		return derived{}, false, typeValidation("NullAsError", "a UDT field decodes NULL as zero, and UDTName maps %s as a UDT only, so it would change nothing", t)
	}
	rec := &recordOptions{udt: set.udt, nullError: set.nullError}
	fieldOption, strictOption := "", ""
	for _, name := range set.bare {
		if recordOption(name) {
			if fieldOption == "" {
				fieldOption = name
			}
			if strictOption == "" && !(rowNull && name == "NullAsError") {
				strictOption = name
			}
		}
	}
	d, err := deriveRecordField(t, set.codecs, set.named, rec, fieldOption != "" && recordStruct(t))
	if err != nil {
		var verr *ValidationError
		if t.Kind() == reflect.Struct && !(errors.As(err, &verr) && verr.Field == "CQLCodec") {
			err = fmt.Errorf("%w; ParamsOf and RowOf map a struct's fields as separate columns", err)
		}
		return d, false, err
	}
	if !rec.used && strictOption != "" {
		return derived{}, false, typeValidation(strictOption, "%s maps no struct by its fields, as a UDT or a tuple", t)
	}
	return d, set.nullError, nil
}

// deferredErr is the error of a codec that could not be derived, which
// CheckMapping reports.
func (c failedCodec[T]) deferredErr() error { return c.err }

// recordOption reports whether the option named name applies to a struct
// CodecOf maps by its fields.
func recordOption(name string) bool {
	switch name {
	case "UDTName", "IgnoreUnknownFields", "AllowMissingFields", "NullAsError":
		return true
	}
	return false
}

// derivedCodecOf returns d as a Codec[T]: its generic leaf codec when it has
// one, else its rcodec over the value's address.
func derivedCodecOf[T any](d derived) Codec[T] {
	if leaf, ok := d.codec.(leafR[T]); ok {
		if c, ok := leaf.enc.(Codec[T]); ok && leaf.dec != nil {
			return c
		}
	}
	return derivedCodec[T]{c: d.codec, decodes: d.decodes, noEncode: d.noEncode}
}

// derivedCodec adapts an rcodec to Codec[T]. Compiled for a type, it keeps
// the compiled rcodec and checks that a value's type is still that one.
type derivedCodec[T any] struct {
	c        rcodec
	typ      DataType
	decodes  bool
	noEncode bool
	compiled bool
}

func (c derivedCodec[T]) dirs() rdir {
	switch {
	case c.noEncode:
		return decDir
	case c.decodes:
		return encDir | decDir
	}
	return encDir
}

func (c derivedCodec[T]) CheckType(t DataType) error {
	perfCheckType()
	if c.compiled {
		if c.typ.Equal(t) {
			return nil
		}
		return typeValidation("type", "compiled derived codec metadata changed")
	}
	_, err := c.c.compile(t, c.dirs())
	return err
}

// forType returns c compiled for t.
func (c derivedCodec[T]) forType(t DataType) (derivedCodec[T], error) {
	if c.compiled {
		if !c.typ.Equal(t) {
			return c, typeValidation("type", "compiled derived codec metadata changed")
		}
		return c, nil
	}
	compiled, err := c.c.compile(t, c.dirs())
	if err != nil {
		return c, err
	}
	return derivedCodec[T]{c: compiled, typ: t, decodes: c.decodes, noEncode: c.noEncode, compiled: true}, nil
}

func (c derivedCodec[T]) compileValueEncoder(t DataType) (Encoder[T], error) {
	return c.forType(t)
}

func (c derivedCodec[T]) compileValueDecoder(t DataType) (Decoder[T], error) {
	return c.forType(t)
}

func (c derivedCodec[T]) Encode(w *ValueWriter, v T) error {
	if c.noEncode {
		return typeValidation("codec", "%s only decodes columns", reflect.TypeFor[T]())
	}
	compiled, err := c.forType(w.Type())
	if err != nil {
		return err
	}
	return compiled.c.encode(w, unsafe.Pointer(&v))
}

func (c derivedCodec[T]) Decode(r ValueReader) (T, error) {
	var v T
	if !c.decodes {
		return v, typeValidation("codec", "%s only binds parameters", reflect.TypeFor[T]())
	}
	compiled, err := c.forType(r.Type())
	if err != nil {
		return v, err
	}
	if err := compiled.c.decode(r, unsafe.Pointer(&v)); err != nil {
		var zero T
		return zero, err
	}
	return v, nil
}

func (c derivedCodec[T]) Clone(v T) T {
	var out T
	c.c.clone(unsafe.Pointer(&out), unsafe.Pointer(&v))
	return out
}

// failedCodec is the codec of a type that could not be derived: it fails
// when a plan compiles it.
type failedCodec[T any] struct{ err error }

func (c failedCodec[T]) CheckType(DataType) error { return c.err }
func (c failedCodec[T]) Encode(*ValueWriter, T) error {
	return c.err
}
func (c failedCodec[T]) Decode(ValueReader) (T, error) {
	var zero T
	return zero, c.err
}
func (c failedCodec[T]) Clone(v T) T { return v }
