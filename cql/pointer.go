// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"errors"
)

// PointerCodec maps a *T with base, as NullableCodec maps a Nullable[T]: a
// nil pointer encodes NULL, and NULL decodes to nil. A present value
// decodes into a newly allocated T. Struct mappings use it for *T fields.
func PointerCodec[T any](base Codec[T]) Codec[*T] {
	if base == nil {
		return pointerCodec[T]{nilBase: true}
	}
	return pointerCodec[T]{enc: base, dec: base}
}

// PointerEncoder encodes a *T with base, as PointerCodec does: a nil
// pointer encodes NULL.
func PointerEncoder[T any](base Encoder[T]) Encoder[*T] {
	return pointerEncoder[T]{c: pointerCodec[T]{enc: base, nilBase: base == nil}}
}

// PointerDecoder decodes a *T with base, as PointerCodec does: NULL decodes
// to nil and a present value into a newly allocated T.
func PointerDecoder[T any](base Decoder[T]) Decoder[*T] {
	return pointerDecoder[T]{c: pointerCodec[T]{dec: base, nilBase: base == nil}}
}

// pointerCodec maps a *T with enc and dec, either of which is nil for a
// PointerDecoder or a PointerEncoder; encoder and decoder are them
// compiled for typ.
type pointerCodec[T any] struct {
	enc     Encoder[T]
	dec     Decoder[T]
	encoder Encoder[T]
	decoder Decoder[T]
	typ     DataType
	nilBase bool
}

func (c pointerCodec[T]) CheckType(t DataType) error {
	perfCheckType()
	if descriptorOf(c.typ) != nil {
		if c.typ.Equal(t) {
			return nil
		}
		return typeValidation("type", "compiled wrapper metadata changed")
	}
	if c.nilBase {
		return errors.New("gocql: nil pointer codec")
	}
	// PointerCodec's base is both enc and dec, so checking enc checks it.
	if c.enc != nil {
		return c.enc.CheckType(t)
	}
	return c.dec.CheckType(t)
}

func (c pointerCodec[T]) typeGuard(t DataType) error {
	if descriptorOf(c.typ) == nil {
		return c.CheckType(t)
	}
	if !c.typ.Equal(t) {
		return typeValidation("type", "compiled wrapper metadata changed")
	}
	return nil
}

func (c pointerCodec[T]) Encode(w *ValueWriter, v *T) error {
	if e := c.typeGuard(w.Type()); e != nil {
		return e
	}
	if v == nil {
		return w.Null()
	}
	encoder := c.encoder
	if encoder == nil {
		encoder = c.enc
	}
	return encoder.Encode(w, *v)
}

func (c pointerCodec[T]) Decode(r ValueReader) (*T, error) {
	if e := c.typeGuard(r.Type()); e != nil {
		return nil, e
	}
	if r.err != nil {
		return nil, r.err
	}
	if r.State() == CellNull {
		return nil, checkBytesAlive(r.Bytes())
	}
	decoder := c.decoder
	if decoder == nil {
		decoder = c.dec
	}
	v := new(T)
	if err := decodeValueInto(decoder, r, v); err != nil {
		return nil, err
	}
	return v, nil
}

func (c pointerCodec[T]) Clone(v *T) *T {
	if v == nil {
		return nil
	}
	out := new(T)
	*out = c.dec.Clone(*v)
	return out
}

func (c pointerCodec[T]) compileValueEncoder(t DataType) (Encoder[*T], error) {
	if c.nilBase {
		return nil, errors.New("gocql: nil pointer codec")
	}
	base, err := compileValueEncoder(c.enc, t)
	if err != nil {
		return nil, err
	}
	c.encoder, c.typ = base, t
	return c, nil
}

func (c pointerCodec[T]) compileValueDecoder(t DataType) (Decoder[*T], error) {
	if c.nilBase {
		return nil, errors.New("gocql: nil pointer codec")
	}
	base, err := compileValueDecoder(c.dec, t)
	if err != nil {
		return nil, err
	}
	c.decoder, c.typ = base, t
	return c, nil
}

// pointerEncoder is PointerEncoder's encoder: a pointerCodec with only an
// encoder.
type pointerEncoder[T any] struct{ c pointerCodec[T] }

func (e pointerEncoder[T]) CheckType(t DataType) error        { return e.c.CheckType(t) }
func (e pointerEncoder[T]) Encode(w *ValueWriter, v *T) error { return e.c.Encode(w, v) }
func (e pointerEncoder[T]) compileValueEncoder(t DataType) (Encoder[*T], error) {
	c, err := e.c.compileValueEncoder(t)
	if err != nil {
		return nil, err
	}
	return pointerEncoder[T]{c: c.(pointerCodec[T])}, nil
}

// pointerDecoder is PointerDecoder's decoder: a pointerCodec with only a
// decoder.
type pointerDecoder[T any] struct{ c pointerCodec[T] }

func (d pointerDecoder[T]) CheckType(t DataType) error        { return d.c.CheckType(t) }
func (d pointerDecoder[T]) Decode(r ValueReader) (*T, error)  { return d.c.Decode(r) }
func (d pointerDecoder[T]) DecodeNull(t DataType) (*T, error) { return d.c.DecodeNull(t) }
func (d pointerDecoder[T]) Clone(v *T) *T                     { return d.c.Clone(v) }
func (d pointerDecoder[T]) compileValueDecoder(t DataType) (Decoder[*T], error) {
	c, err := d.c.compileValueDecoder(t)
	if err != nil {
		return nil, err
	}
	return pointerDecoder[T]{c: c.(pointerCodec[T])}, nil
}
