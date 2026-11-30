// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"fmt"
	"math"
)

type goMapCodec[K comparable, V any] struct {
	// The key and value encoders and decoders, as given: a MapEncoder has
	// no decoders and a MapDecoder no encoders.
	keyEnc   Encoder[K]
	keyDec   Decoder[K]
	valueEnc Encoder[V]
	valueDec Decoder[V]
	// Compiled for typ; nil until then.
	keyEncoder   Encoder[K]
	keyDecoder   Decoder[K]
	valueEncoder Encoder[V]
	valueDecoder Decoder[V]
	typ          DataType
	encodes      bool
	decodes      bool
}

// MapCodec encodes and decodes a map as a Go map[K]V, the form struct
// mappings use for map fields of built-in key and value types. Encoding
// writes the entries in Go's map iteration order; the server keeps a map in
// key order. A response that repeats a key fails to decode. A nil map
// encodes NULL and decodes from it, and a non-nil empty map an empty one, as
// for ListCodec. DecodeInto clears the destination map and reuses it.
func MapCodec[K comparable, V any](key Codec[K], value Codec[V]) Codec[map[K]V] {
	return goMapCodec[K, V]{keyEnc: key, keyDec: key, valueEnc: value, valueDec: value, encodes: true, decodes: true}
}

// MapEncoder encodes a Go map[K]V as a map, as MapCodec does, with a key
// and a value encoder.
func MapEncoder[K comparable, V any](key Encoder[K], value Encoder[V]) Encoder[map[K]V] {
	return goMapEncoder[K, V]{c: goMapCodec[K, V]{keyEnc: key, valueEnc: value, encodes: true}}
}

// MapDecoder decodes a map into a Go map[K]V, as MapCodec does, with a key
// and a value decoder.
func MapDecoder[K comparable, V any](key Decoder[K], value Decoder[V]) Decoder[map[K]V] {
	return goMapDecoder[K, V]{c: goMapCodec[K, V]{keyDec: key, valueDec: value, decodes: true}}
}

func (c goMapCodec[K, V]) CheckType(typ DataType) error {
	perfCheckType()
	_, err := c.compile(typ)
	return err
}

func (c goMapCodec[K, V]) compile(typ DataType) (goMapCodec[K, V], error) {
	if c.encodes && (c.keyEnc == nil || c.valueEnc == nil) || c.decodes && (c.keyDec == nil || c.valueDec == nil) {
		return c, typeValidation("codec", "nil map key or value codec")
	}
	kt, vt, ok := typ.KeyValue()
	if !ok {
		return c, typeValidation("type", "expected map, got %s", typ)
	}
	var err error
	if c.encodes {
		c.keyEncoder, err = compileValueEncoder(c.keyEnc, kt)
	}
	if err == nil && c.decodes {
		c.keyDecoder, err = compileValueDecoder(c.keyDec, kt)
	}
	if err != nil {
		return c, fmt.Errorf("gocql: map key type: %w", err)
	}
	if c.encodes {
		c.valueEncoder, err = compileValueEncoder(c.valueEnc, vt)
	}
	if err == nil && c.decodes {
		c.valueDecoder, err = compileValueDecoder(c.valueDec, vt)
	}
	if err != nil {
		return c, fmt.Errorf("gocql: map value type: %w", err)
	}
	c.typ = typ
	return c, nil
}

func (c goMapCodec[K, V]) compileValueEncoder(typ DataType) (Encoder[map[K]V], error) {
	return c.compile(typ)
}

func (c goMapCodec[K, V]) compileValueDecoder(typ DataType) (Decoder[map[K]V], error) {
	return c.compile(typ)
}

// bound returns c compiled for typ, compiling it now when it was not.
func (c goMapCodec[K, V]) bound(typ DataType) (goMapCodec[K, V], error) {
	if descriptorOf(c.typ) == nil {
		return c.compile(typ)
	}
	if !c.typ.Equal(typ) {
		return c, typeValidation("type", "map metadata changed after compilation")
	}
	return c, nil
}

func (c goMapCodec[K, V]) Encode(w *ValueWriter, m map[K]V) error {
	c, err := c.bound(w.Type())
	if err != nil {
		return err
	}
	if m == nil && !w.element {
		// A nil map binds NULL, as a nil slice does.
		return w.Null()
	}
	if uint64(len(m)) > math.MaxInt32 {
		return typeValidation("count", "map has too many entries")
	}
	if err := w.Uint32(uint32(len(m))); err != nil {
		return err
	}
	kt, vt, _ := c.typ.KeyValue()
	for k, v := range m {
		if err := writeCollectionElement(w, kt, c.keyEncoder, k); err != nil {
			return fmt.Errorf("gocql: map key: %w", err)
		}
		if err := writeCollectionElement(w, vt, c.valueEncoder, v); err != nil {
			return fmt.Errorf("gocql: map value: %w", err)
		}
	}
	return nil
}

func (c goMapCodec[K, V]) Decode(r ValueReader) (map[K]V, error) {
	var m map[K]V
	if err := c.DecodeInto(r, &m); err != nil {
		return nil, err
	}
	return m, nil
}

func (c goMapCodec[K, V]) DecodeInto(r ValueReader, dst *map[K]V) error {
	if dst == nil {
		return typeValidation("destination", "nil map destination")
	}
	c, err := c.bound(r.Type())
	if err != nil {
		return err
	}
	if r.err == nil && r.State() == CellNull {
		if err := checkBytesAlive(r.Bytes()); err != nil {
			return err
		}
		*dst = nil
		return nil
	}
	body, count, err := validateMapBody(r)
	if err != nil {
		return err
	}
	m := *dst
	if m == nil {
		m = make(map[K]V, count)
	} else {
		clear(m)
	}
	kt, vt, _ := c.typ.KeyValue()
	cursor := ValueReader{body: bytesChain(body), lease: bytesLease(body)}.cursorValue()
	for i := range count {
		var k K
		var v V
		kr, err := cursor.Child(kt)
		if err == nil {
			err = decodeValueInto(c.keyDecoder, kr, &k)
		}
		if err != nil {
			return fmt.Errorf("gocql: map key %d: %w", i, err)
		}
		vr, err := cursor.Child(vt)
		if err == nil {
			err = decodeValueInto(c.valueDecoder, vr, &v)
		}
		if err != nil {
			return fmt.Errorf("gocql: map value %d: %w", i, err)
		}
		m[k] = v
		if len(m) != i+1 {
			return typeValidation("map", "key %d repeats an earlier key", i)
		}
	}
	*dst = m
	return nil
}

func (c goMapCodec[K, V]) Clone(m map[K]V) map[K]V {
	if m == nil {
		return nil
	}
	out := make(map[K]V, len(m))
	for k, v := range m {
		out[c.keyDec.Clone(k)] = c.valueDec.Clone(v)
	}
	return out
}

// detachValue detaches the values in place when the keys own their storage,
// as the built-in codecs a struct mapping picks do; otherwise it clones.
func (c goMapCodec[K, V]) detachValue(dst *map[K]V) {
	if !ownsDecoded(c.keyDec) {
		*dst = c.Clone(*dst)
		return
	}
	if ownsDecoded(c.valueDec) {
		return
	}
	for k, v := range *dst {
		detachValue(c.valueDec, &v)
		(*dst)[k] = v
	}
}

// ownsDecoded reports whether d is a built-in codec whose decoded values hold
// no response storage.
func ownsDecoded[T any](d Decoder[T]) bool {
	switch c := any(d).(type) {
	case scalarCodec[T]:
		return c.clone == nil
	case stringCodec, byteSliceCodec:
		return true
	}
	return false
}

// goMapEncoder is MapEncoder's encoder: a goMapCodec with only encoders.
type goMapEncoder[K comparable, V any] struct{ c goMapCodec[K, V] }

func (e goMapEncoder[K, V]) CheckType(typ DataType) error { return e.c.CheckType(typ) }
func (e goMapEncoder[K, V]) Encode(w *ValueWriter, m map[K]V) error {
	return e.c.Encode(w, m)
}
func (e goMapEncoder[K, V]) compileValueEncoder(typ DataType) (Encoder[map[K]V], error) {
	c, err := e.c.compile(typ)
	return goMapEncoder[K, V]{c: c}, err
}

// goMapDecoder is MapDecoder's decoder: a goMapCodec with only decoders.
type goMapDecoder[K comparable, V any] struct{ c goMapCodec[K, V] }

func (d goMapDecoder[K, V]) CheckType(typ DataType) error { return d.c.CheckType(typ) }
func (d goMapDecoder[K, V]) Decode(r ValueReader) (map[K]V, error) {
	return d.c.Decode(r)
}
func (d goMapDecoder[K, V]) DecodeInto(r ValueReader, dst *map[K]V) error {
	return d.c.DecodeInto(r, dst)
}
func (d goMapDecoder[K, V]) DecodeNull(t DataType) (map[K]V, error) { return d.c.DecodeNull(t) }
func (d goMapDecoder[K, V]) Clone(m map[K]V) map[K]V                { return d.c.Clone(m) }
func (d goMapDecoder[K, V]) detachValue(dst *map[K]V)               { d.c.detachValue(dst) }
func (d goMapDecoder[K, V]) compileValueDecoder(typ DataType) (Decoder[map[K]V], error) {
	c, err := d.c.compile(typ)
	return goMapDecoder[K, V]{c: c}, err
}
