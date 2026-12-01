// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"fmt"
	"reflect"
	"unsafe"
)

// An array of bytes, such as [32]byte or a type defined from one, maps a
// blob of exactly its length, and an array of 16 bytes also a uuid or a
// timeuuid, as UUID maps one: whichever the column is when the plan
// compiles. UUID and TimeUUID themselves map only their own kinds.

// byteArrayType reports whether t is an array of bytes.
func byteArrayType(t reflect.Type) bool {
	return t.Kind() == reflect.Array && t.Elem().Kind() == reflect.Uint8
}

// ByteArrayCodec returns the codec of A, an array of bytes such as [32]byte
// or a type defined from one: a blob of exactly len(A) bytes and, for an
// array of 16 bytes, a uuid or a timeuuid too, as UUIDCodec maps it,
// whichever the column is when the plan compiles. A blob of another length
// fails to decode, and NULL fails with an error matching ErrNull, as for
// UUIDCodec; wrap it in PointerCodec or NullableCodec to hold NULL. Struct
// mappings and CodecOf map such a field with it, and cmd/cqlgen spells it.
// For an A that is not an array of bytes the codec fails with a
// ValidationError when a plan compiles it.
func ByteArrayCodec[A any]() Codec[A] {
	t := reflect.TypeFor[A]()
	if !byteArrayType(t) {
		return failedCodec[A]{err: typeValidation("ByteArrayCodec", "%s is not an array of bytes", t)}
	}
	return derivedCodec[A]{c: newByteArrayR(t), decodes: true}
}

// byteArrayR is the rcodec of an array of bytes of type typ: a blob of its
// length, or through uuid, for an array of 16 bytes, a uuid or a timeuuid.
type byteArrayR struct {
	typ  reflect.Type
	uuid rcodec // UUID's codec, for an array of 16 bytes, or nil
}

func newByteArrayR(t reflect.Type) byteArrayR {
	c := byteArrayR{typ: t}
	if t.Len() == 16 {
		c.uuid = leafR[UUID]{enc: UUIDCodec, dec: UUIDCodec}
	}
	return c
}

func (c byteArrayR) compile(t DataType, dir rdir) (rcodec, error) {
	switch k := t.Kind(); {
	case k == KindBlob:
		return c, nil
	case (k == KindUUID || k == KindTimeUUID) && c.uuid != nil:
		return c.uuid.compile(t, dir)
	}
	return nil, byteArrayTypeError(c.typ, t)
}

// byteArrayTypeError is the error of an array of bytes of type typ for a
// column of type t it does not map.
func byteArrayTypeError(typ reflect.Type, t DataType) error {
	if typ.Len() == 16 {
		return typeValidation("type", "%s maps a uuid, a timeuuid or a blob of 16 bytes, not %s", typ, t)
	}
	return typeValidation("type", "%s maps a blob of %d bytes, not %s", typ, typ.Len(), t)
}

// bytesAt returns the n bytes of the array at p.
func bytesAt(p unsafe.Pointer, n int) []byte { return unsafe.Slice((*byte)(p), n) }

func (c byteArrayR) encode(w *ValueWriter, p unsafe.Pointer) error {
	_, err := w.Write(bytesAt(p, c.typ.Len()))
	return err
}

func (c byteArrayR) decode(r ValueReader, p unsafe.Pointer) error {
	if err := requirePresent(r); err != nil {
		return nullAs(err, c.typ)
	}
	b := r.Bytes()
	if b.Len() != c.typ.Len() {
		return fmt.Errorf("gocql: %s requires a blob of %d bytes, got %d", c.typ, c.typ.Len(), b.Len())
	}
	_, err := b.CopyTo(bytesAt(p, c.typ.Len()))
	return err
}

func (c byteArrayR) clone(dst, src unsafe.Pointer) {
	copy(bytesAt(dst, c.typ.Len()), bytesAt(src, c.typ.Len()))
}

func (c byteArrayR) detach(unsafe.Pointer) {}

// streamByteArray decodes a streamed array of bytes as byteArrayR does.
type streamByteArray struct {
	typ  reflect.Type
	uuid StreamDecoder[erasedBase] // for an array of 16 bytes, or nil
}

type streamByteArrayPlan struct {
	typ  DataType
	size int
}

func (c streamByteArray) Compile(t DataType) (CompiledStreamValue[erasedBase], error) {
	switch k := t.Kind(); {
	case k == KindBlob:
		return streamByteArrayPlan{typ: t, size: c.typ.Len()}, nil
	case (k == KindUUID || k == KindTimeUUID) && c.uuid != nil:
		return c.uuid.Compile(t)
	}
	return nil, byteArrayTypeError(c.typ, t)
}

func (c streamByteArray) Reset(dst *erasedBase) {
	if dst != nil {
		clear(bytesAt(unsafe.Pointer(dst), c.typ.Len()))
	}
}

func (p streamByteArrayPlan) Reset(dst *erasedBase) {
	if dst != nil {
		clear(bytesAt(unsafe.Pointer(dst), p.size))
	}
}

func (p streamByteArrayPlan) DecodeInto(r *StreamValueReader, dst *erasedBase) error {
	if dst == nil {
		return r.fail(typeValidation("destination", "nil stream destination"))
	}
	if err := r.present(); err != nil {
		return err
	}
	if !r.matches(p.typ) {
		return r.fail(typeValidation("type", "compiled streaming blob metadata changed"))
	}
	if n := r.remaining(); n != int64(p.size) {
		return r.fail(typeValidation("length", "%s requires %d bytes, got %d", r.typ, p.size, n))
	}
	if err := r.readFull(bytesAt(unsafe.Pointer(dst), p.size)); err != nil {
		return err
	}
	return r.RequireEnd()
}
