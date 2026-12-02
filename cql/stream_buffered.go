// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"math"
	"reflect"
	"unsafe"

	"github.com/scylladb/gocql/v2/internal/wire"
)

// StreamDecoderOf decodes a streamed value with a buffered decoder: it reads
// the cell into a scratch buffer the stream keeps from row to row, decodes
// it with decoder and clones the result, so the value owns its storage and
// stays valid after the next row, as StreamString's does; like
// StreamString it allocates outside the row's growth budget,
// execopt.StreamOptions.MaxGrowBytes. NULL goes to decoder under its NULL
// rule (see Decoder).
//
// It serves a type that has a buffered codec but no stream decoder, such as
// Varint, *big.Int, a type with a CQLCodec method, a cmd/cqlgen UDT or an
// application codec, so a custom scalar needs only its Codec:
//
//	cql.WithStreamDecoder(cql.StreamDecoderOf(pointCodec))
//
// StreamRowOf applies it by itself to a field of such a type, and to the
// codecs WithCodec, WithNamedCodec and WithDecoder give, alone or in a Types
// group. Each value costs the decoder's allocations, so a built-in stream
// decoder, which reuses the destination's storage, suits a hot scan
// better.
func StreamDecoderOf[V any](decoder Decoder[V]) StreamDecoder[V] {
	if decoder == nil {
		return streamBuffered[V]{typ: reflect.TypeFor[V]()}
	}
	return streamBuffered[V]{codec: leafR[V]{dec: decoder}, typ: reflect.TypeFor[V]()}
}

// streamBufferedOf is StreamDecoderOf for a value of type typ, known by
// reflection, decoded with codec, a derived codec of typ.
func streamBufferedOf(codec rcodec, typ reflect.Type) StreamDecoder[erasedBase] {
	return streamBuffered[erasedBase]{codec: codec, typ: typ}
}

// streamBuffered decodes the value at a *T, whose Go type is typ: V, or
// for erasedBase a type known by reflection.
type streamBuffered[T any] struct {
	codec rcodec // nil for a nil decoder
	typ   reflect.Type
}
type streamBufferedPlan[T any] struct {
	codec rcodec
	typ   reflect.Type
	ctyp  DataType
}

func (c streamBuffered[T]) Compile(t DataType) (CompiledStreamValue[T], error) {
	if c.codec == nil {
		return nil, typeValidation("stream codec", "StreamDecoderOf of a nil decoder")
	}
	codec, err := c.codec.compile(t, decDir)
	if err != nil {
		return nil, err
	}
	return streamBufferedPlan[T]{codec: codec, typ: c.typ, ctyp: t}, nil
}
func (c streamBuffered[T]) Reset(dst *T) {
	if dst != nil {
		zeroAt(c.typ, unsafe.Pointer(dst))
	}
}
func (p streamBufferedPlan[T]) Reset(dst *T) {
	if dst != nil {
		zeroAt(p.typ, unsafe.Pointer(dst))
	}
}
func (p streamBufferedPlan[T]) DecodeInto(r *StreamValueReader, dst *T) error {
	if dst == nil {
		return r.fail(typeValidation("destination", "nil stream destination"))
	}
	if err := r.check(); err != nil {
		return err
	}
	if !r.matches(p.ctyp) {
		return r.fail(typeValidation("type", "compiled metadata changed"))
	}
	state := CellNull
	var body wire.Chain
	if r.state != CellNull {
		buf, err := r.readBuffered()
		if err != nil {
			return err
		}
		state, body = CellPresent, wire.ChainOf(buf)
	}
	ptr := unsafe.Pointer(dst)
	zeroAt(p.typ, ptr)
	if err := p.codec.decode(newValueReader(r.typ, state, body, wire.Ref{}), ptr); err != nil {
		zeroAt(p.typ, ptr)
		return r.fail(err)
	}
	// The value may borrow the scratch buffer, which the next value reuses.
	p.codec.clone(ptr, ptr)
	return nil
}

// zeroAt sets the value of type typ at p to its zero value.
//
// unsafe: p points to a value of type typ (see erasedBase).
func zeroAt(typ reflect.Type, p unsafe.Pointer) {
	reflect.NewAt(typ, p).Elem().SetZero()
}

// readBuffered reads the rest of the value into the stream's scratch buffer
// and returns the bytes, valid until the next readBuffered. The scratch is
// working storage, as a skipped value's is, not the destination's, so it
// does not count against the row's growth budget.
func (r *StreamValueReader) readBuffered() ([]byte, error) {
	if err := r.check(); err != nil {
		return nil, err
	}
	n := r.remaining()
	if n > math.MaxInt32 {
		return nil, r.fail(typeValidation("stream value", "value of %d bytes", n))
	}
	if int64(cap(r.shared.buffered)) < n {
		r.shared.buffered = make([]byte, n)
	}
	buf := r.shared.buffered[:n]
	if err := r.readFull(buf); err != nil {
		return nil, err
	}
	return buf, nil
}
