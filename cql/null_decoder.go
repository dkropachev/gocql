// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"math/big"
	"reflect"

	"github.com/scylladb/gocql/v2/internal/wire"
)

// NullDecoder is implemented by a Decoder that decodes a CQL NULL. A plan
// never passes a NULL cell to the Decode method of a decoder outside this
// package: it calls DecodeNull with the cell's type when the decoder
// implements NullDecoder, and otherwise fails with an error matching ErrNull
// without calling the decoder. DecodeNull returns the value NULL decodes
// to, or an error, which may match ErrNull, when NULL has no meaning for
// the type.
//
// The driver's null-aware decoders implement it: NullableCodec,
// PointerCodec, the collection codecs, which decode NULL as a nil slice or
// map, ValueCodec, which decodes it as a NULL Value, ByteSliceCodec and
// IPCodec, which decode it as a nil slice or net.IP, VarintBigIntCodec,
// which decodes it as a nil *big.Int, and BindDecoder, which decodes it as
// BindNull. Wrappers such as ConvertCodec, MaybeEmptyCodec and the codecs
// CodecOf returns implement it by asking the codec they wrap.
type NullDecoder[T any] interface {
	// DecodeNull returns the value a NULL cell of the type decodes to.
	DecodeNull(DataType) (T, error)
}

// nullCheckedDecoder applies the NULL rule to an application decoder: a
// NULL cell goes to null, or fails with ErrNull when null is nil, and
// never reaches dec.Decode. compileValueDecoder wraps every decoder the
// package does not define in one; its per-value cost is one branch on the
// cell state.
type nullCheckedDecoder[T any] struct {
	dec  Decoder[T]
	null NullDecoder[T] // nil: a NULL cell fails with ErrNull
}

// checkNulls returns dec with the NULL rule applied.
func checkNulls[T any](dec Decoder[T]) Decoder[T] {
	null, _ := dec.(NullDecoder[T])
	return nullCheckedDecoder[T]{dec: dec, null: null}
}

func (c nullCheckedDecoder[T]) CheckType(t DataType) error { return c.dec.CheckType(t) }
func (c nullCheckedDecoder[T]) Clone(v T) T                { return c.dec.Clone(v) }
func (c nullCheckedDecoder[T]) compileValueDecoder(t DataType) (Decoder[T], error) {
	if err := c.dec.CheckType(t); err != nil {
		return nil, err
	}
	return c, nil
}

func (c nullCheckedDecoder[T]) Decode(r ValueReader) (T, error) {
	if r.state == CellNull {
		return decodeNullCell(c.null, r)
	}
	return c.dec.Decode(r)
}

// DecodeNull implements NullDecoder for a wrapped decoder that does.
func (c nullCheckedDecoder[T]) DecodeNull(t DataType) (T, error) {
	if c.null == nil {
		var zero T
		return zero, nullError(t.Kind(), reflect.TypeFor[T]())
	}
	return c.null.DecodeNull(t)
}

// decodeNullCell decodes the NULL cell r with null, or fails with ErrNull
// when null is nil.
//
//go:noinline
func decodeNullCell[T any](null NullDecoder[T], r ValueReader) (T, error) {
	var zero T
	if r.err != nil {
		return zero, r.err
	}
	if !r.lease.IsZero() && !r.lease.Alive() {
		return zero, ErrReleased
	}
	if null == nil {
		return zero, nullError(r.typ.Kind(), reflect.TypeFor[T]())
	}
	return null.DecodeNull(r.typ)
}

// decodeCell decodes r with an uncompiled decoder under the NULL rule: a
// decoder of this package sees the NULL cell, as compileValueDecoder leaves
// it, and any other one gets DecodeNull or ErrNull.
func decodeCell[T any](dec Decoder[T], r ValueReader) (T, error) {
	if r.state == CellNull {
		if _, builtin := dec.(compiledValueDecoder[T]); !builtin {
			null, _ := dec.(NullDecoder[T])
			return decodeNullCell(null, r)
		}
	}
	return dec.Decode(r)
}

// nullReader is a NULL cell of t, which a built-in decoder's DecodeNull
// passes to its Decode.
func nullReader(t DataType) ValueReader {
	return newValueReader(t, CellNull, wire.Chain{}, wire.Ref{})
}

// The driver's null-aware decoders decode NULL as their Decode does.

// DecodeNull returns the NULL Nullable.
func (c nullableDecoder[T]) DecodeNull(t DataType) (Nullable[T], error) {
	return c.Decode(nullReader(t))
}

// DecodeNull returns nil.
func (c pointerCodec[T]) DecodeNull(t DataType) (*T, error) { return c.Decode(nullReader(t)) }

// DecodeNull returns a nil slice, or fails for a vector.
func (c sequenceDecoder[T]) DecodeNull(t DataType) ([]T, error) { return c.Decode(nullReader(t)) }

// DecodeNull returns a nil slice, or fails for a vector.
func (c sliceCodec[T]) DecodeNull(t DataType) ([]T, error) { return c.Decode(nullReader(t)) }

// DecodeNull returns a nil slice.
func (c mapDecoder[K, V]) DecodeNull(t DataType) ([]Entry[K, V], error) {
	return c.Decode(nullReader(t))
}

// DecodeNull returns a nil slice.
func (c mapSliceCodec[K, V]) DecodeNull(t DataType) ([]Entry[K, V], error) {
	return c.Decode(nullReader(t))
}

// DecodeNull returns a nil map.
func (c goMapCodec[K, V]) DecodeNull(t DataType) (map[K]V, error) {
	return c.Decode(nullReader(t))
}

// DecodeNull returns a NULL Value of t.
func (dynamicCodec) DecodeNull(t DataType) (Value, error) { return ValueCodec.Decode(nullReader(t)) }

// DecodeNull returns a NULL Value of t.
func (c checkedDynamicDecoder) DecodeNull(t DataType) (Value, error) { return c.Decode(nullReader(t)) }

// DecodeNull returns a nil slice.
func (c byteSliceCodec) DecodeNull(t DataType) ([]byte, error) { return c.Decode(nullReader(t)) }

// DecodeNull asks the wrapped decoder.
func (c convertDecoder[A, B]) DecodeNull(t DataType) (A, error) { return c.Decode(nullReader(t)) }

// DecodeNull asks the wrapped decoder.
func (c emptyDecoder[T]) DecodeNull(t DataType) (MaybeEmpty[T], error) {
	return c.Decode(nullReader(t))
}

// DecodeNull decodes NULL as a field of type T does: nil for a pointer, a
// slice or a map, the NULL Nullable, and otherwise an error matching
// ErrNull.
func (c derivedCodec[T]) DecodeNull(t DataType) (T, error) { return c.Decode(nullReader(t)) }

// DecodeNull returns nil.
func (c varintBigIntCodec) DecodeNull(t DataType) (*big.Int, error) { return c.Decode(nullReader(t)) }

// The decoders below have no plan of their own to compile; their
// compileValueDecoder marks them as this package's, which handle a NULL cell
// themselves.

func (c byteSliceCodec) compileValueDecoder(t DataType) (Decoder[[]byte], error) {
	if err := c.CheckType(t); err != nil {
		return nil, err
	}
	if textKind(t.Kind()) {
		return textBytesCodec{}, nil
	}
	return c, nil
}

func (c varintBigIntCodec) compileValueDecoder(t DataType) (Decoder[*big.Int], error) {
	if err := c.CheckType(t); err != nil {
		return nil, err
	}
	return c, nil
}

func (c failedCodec[T]) compileValueDecoder(DataType) (Decoder[T], error) { return nil, c.err }

func (c checkedDynamicDecoder) compileValueDecoder(t DataType) (Decoder[Value], error) {
	if err := c.CheckType(t); err != nil {
		return nil, err
	}
	return c, nil
}
