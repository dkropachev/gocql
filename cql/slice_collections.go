// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"fmt"
)

// Collection codecs and decoder-only constructors use the same eager decoders.
// They allocate result slices unless DecodeInto finds enough capacity. Elements
// may borrow page storage; Clone recursively detaches them.

type sliceCodec[T any] struct {
	enc sequenceEncoder[T]
	dec sequenceDecoder[T]
}

// ListCodec encodes and decodes a list as a []T. A nil slice encodes NULL
// and a non-nil empty one an empty list, as ByteSliceCodec does for a blob;
// NULL decodes as nil and an empty list as a non-nil empty slice, so the two
// round-trip in a frozen list, the only kind that stores them apart. As a
// collection element, a nil slice encodes an empty list. Decoding allocates
// the slice unless the destination has the capacity (see ReuseBuffers).
// ListDecoder uses the same eager decoding path.
func ListCodec[T any](element Codec[T]) Codec[[]T] {
	return sliceCodec[T]{
		enc: sequenceEncoder[T]{kind: KindList, element: element},
		dec: sequenceDecoder[T]{kind: KindList, element: element},
	}
}

// SetCodec is ListCodec for a set; elements keep the order the server sends.
func SetCodec[T any](element Codec[T]) Codec[[]T] {
	return sliceCodec[T]{
		enc: sequenceEncoder[T]{kind: KindSet, element: element},
		dec: sequenceDecoder[T]{kind: KindSet, element: element},
	}
}

// VectorCodec encodes and decodes a vector as a []T of its declared dimension.
func VectorCodec[T any](element Codec[T]) Codec[[]T] {
	return sliceCodec[T]{
		enc: sequenceEncoder[T]{kind: KindVector, element: element},
		dec: sequenceDecoder[T]{kind: KindVector, element: element},
	}
}

// SliceCodec encodes and decodes a list, a set or a vector as a []T,
// whichever the column is when the codec is compiled; struct mappings use it
// for slice fields. It behaves as ListCodec, SetCodec or VectorCodec does
// for that kind.
func SliceCodec[T any](element Codec[T]) Codec[[]T] {
	return sliceCodec[T]{
		enc: sequenceEncoder[T]{kind: anySequence, element: element},
		dec: sequenceDecoder[T]{kind: anySequence, element: element},
	}
}

// SliceEncoder encodes a []T as a list, a set or a vector, whichever the
// column is when it is compiled, as SliceCodec does, with an element
// encoder.
func SliceEncoder[T any](element Encoder[T]) Encoder[[]T] {
	return sequenceEncoder[T]{kind: anySequence, element: element}
}

// SliceDecoder decodes a list, a set or a vector into a []T, whichever the
// column is when it is compiled, as SliceCodec does, with an element
// decoder.
func SliceDecoder[T any](element Decoder[T]) Decoder[[]T] {
	return sequenceDecoder[T]{kind: anySequence, element: element}
}

func (c sliceCodec[T]) CheckType(typ DataType) error {
	perfCheckType()
	if _, err := c.enc.compileValueEncoder(typ); err != nil {
		return err
	}
	_, err := c.dec.compileValueDecoder(typ)
	return err
}

func (c sliceCodec[T]) compileValueEncoder(typ DataType) (Encoder[[]T], error) {
	enc, err := c.enc.compileValueEncoder(typ)
	if err != nil {
		return nil, err
	}
	c.enc = enc.(sequenceEncoder[T])
	return c, nil
}

func (c sliceCodec[T]) compileValueDecoder(typ DataType) (Decoder[[]T], error) {
	dec, err := c.dec.compileValueDecoder(typ)
	if err != nil {
		return nil, err
	}
	c.dec = dec.(sequenceDecoder[T])
	return c, nil
}

func (c sliceCodec[T]) Encode(w *ValueWriter, values []T) error { return c.enc.Encode(w, values) }

func (c sliceCodec[T]) Decode(r ValueReader) ([]T, error)        { return c.dec.Decode(r) }
func (c sliceCodec[T]) DecodeInto(r ValueReader, dst *[]T) error { return c.dec.DecodeInto(r, dst) }
func (c sliceCodec[T]) Clone(v []T) []T                          { return c.dec.Clone(v) }

func (c sequenceDecoder[T]) Decode(r ValueReader) ([]T, error) {
	var values []T
	err := c.DecodeInto(r, &values)
	if err != nil {
		return nil, err
	}
	return values, nil
}

// DecodeInto decodes into dst's storage when it has the capacity, and into
// its elements' storage when the element codec decodes in place.
func (c sequenceDecoder[T]) DecodeInto(r ValueReader, dst *[]T) error {
	if dst == nil {
		return typeValidation("destination", "nil slice destination")
	}
	dec := c
	if descriptorOf(dec.typ) == nil {
		compiled, err := dec.compileValueDecoder(r.Type())
		if err != nil {
			return err
		}
		dec = compiled.(sequenceDecoder[T])
	} else if !dec.typ.Equal(r.Type()) {
		return typeValidation("type", "sequence metadata changed after compilation")
	}
	if dec.kind != KindVector && r.err == nil && r.State() == CellNull {
		if err := checkBytesAlive(r.Bytes()); err != nil {
			return err
		}
		*dst = nil
		return nil
	}
	element, _ := dec.typ.Element()
	body, count, _, err := validateSequenceLayout(r, dec.kind, element, dec.width)
	if err != nil {
		return err
	}
	out := *dst
	if cap(out) < count || out == nil {
		out = make([]T, count)
	} else {
		out = out[:count]
	}
	cursor := ValueReader{body: bytesChain(body), lease: bytesLease(body)}.cursorValue()
	for i := range out {
		var child ValueReader
		var err error
		if dec.kind == KindVector {
			child, err = readVectorElement(&cursor, element, dec.width)
		} else {
			child, err = validatedChild(&cursor, element)
		}
		if err == nil {
			err = decodeResolved(dec.element, dec.elementInto, child, &out[i])
		}
		if err != nil {
			return fmt.Errorf("gocql: element %d: %w", i, err)
		}
	}
	*dst = out
	return nil
}

func (c sequenceDecoder[T]) Clone(values []T) []T {
	if values == nil {
		return nil
	}
	out := make([]T, len(values))
	for i, v := range values {
		out[i] = c.element.Clone(v)
	}
	return out
}

type mapSliceCodec[K, V any] struct {
	enc mapEncoder[K, V]
	dec mapDecoder[K, V]
}

// MapEntriesCodec encodes and decodes a map as a []Entry[K, V], in the order the
// server sends; keys need not be comparable, and a RowOf field under
// ReuseBuffers reuses the slice's capacity. Struct mappings take it through WithCodec or a `codec=`
// tag. MapCodec decodes into a Go map instead. NULL and nil, and an empty
// map and a non-nil empty slice, round-trip as for ListCodec.
func MapEntriesCodec[K, V any](key Codec[K], value Codec[V]) Codec[[]Entry[K, V]] {
	return mapSliceCodec[K, V]{enc: mapEncoder[K, V]{key: key, value: value}, dec: mapDecoder[K, V]{key: key, value: value}}
}

func (c mapSliceCodec[K, V]) CheckType(typ DataType) error {
	perfCheckType()
	if _, err := c.enc.compileValueEncoder(typ); err != nil {
		return err
	}
	_, err := c.dec.compileValueDecoder(typ)
	return err
}

func (c mapSliceCodec[K, V]) compileValueEncoder(typ DataType) (Encoder[[]Entry[K, V]], error) {
	enc, err := c.enc.compileValueEncoder(typ)
	if err != nil {
		return nil, err
	}
	c.enc = enc.(mapEncoder[K, V])
	return c, nil
}

func (c mapSliceCodec[K, V]) compileValueDecoder(typ DataType) (Decoder[[]Entry[K, V]], error) {
	dec, err := c.dec.compileValueDecoder(typ)
	if err != nil {
		return nil, err
	}
	c.dec = dec.(mapDecoder[K, V])
	return c, nil
}

func (c mapSliceCodec[K, V]) Encode(w *ValueWriter, entries []Entry[K, V]) error {
	return c.enc.Encode(w, entries)
}

func (c mapSliceCodec[K, V]) Decode(r ValueReader) ([]Entry[K, V], error) { return c.dec.Decode(r) }
func (c mapSliceCodec[K, V]) DecodeInto(r ValueReader, dst *[]Entry[K, V]) error {
	return c.dec.DecodeInto(r, dst)
}
func (c mapSliceCodec[K, V]) Clone(v []Entry[K, V]) []Entry[K, V] { return c.dec.Clone(v) }

func (c mapDecoder[K, V]) Decode(r ValueReader) ([]Entry[K, V], error) {
	var entries []Entry[K, V]
	err := c.DecodeInto(r, &entries)
	if err != nil {
		return nil, err
	}
	return entries, nil
}

func (c mapDecoder[K, V]) DecodeInto(r ValueReader, dst *[]Entry[K, V]) error {
	if dst == nil {
		return typeValidation("destination", "nil map destination")
	}
	dec := c
	if descriptorOf(dec.typ) == nil {
		compiled, err := dec.compileValueDecoder(r.Type())
		if err != nil {
			return err
		}
		dec = compiled.(mapDecoder[K, V])
	} else if !dec.typ.Equal(r.Type()) {
		return typeValidation("type", "map metadata changed after compilation")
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
	kt, vt, _ := dec.typ.KeyValue()
	out := *dst
	if cap(out) < count || out == nil {
		out = make([]Entry[K, V], count)
	} else {
		out = out[:count]
	}
	cursor := ValueReader{body: bytesChain(body), lease: bytesLease(body)}.cursorValue()
	for i := range out {
		kr, err := validatedChild(&cursor, kt)
		if err == nil {
			err = decodeResolved(dec.key, dec.keyInto, kr, &out[i].Key)
		}
		if err != nil {
			return fmt.Errorf("gocql: map key %d: %w", i, err)
		}
		vr, err := validatedChild(&cursor, vt)
		if err == nil {
			err = decodeResolved(dec.value, dec.valueInto, vr, &out[i].Value)
		}
		if err != nil {
			return fmt.Errorf("gocql: map value %d: %w", i, err)
		}
	}
	*dst = out
	return nil
}

func (c mapDecoder[K, V]) Clone(entries []Entry[K, V]) []Entry[K, V] {
	if entries == nil {
		return nil
	}
	out := make([]Entry[K, V], len(entries))
	for i, e := range entries {
		out[i] = Entry[K, V]{Key: c.key.Clone(e.Key), Value: c.value.Clone(e.Value)}
	}
	return out
}
