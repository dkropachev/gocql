// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import "slices"

// StreamScalarDecoder returns a stream decoder of the column kinds kinds that
// reads each present value with decode, for a custom scalar decoder that
// needs no compiled state. It supplies the rest of StreamDecoder and
// CompiledStreamValue: Compile rejects a column of a kind kinds does not name
// with a ValidationError, Reset sets the destination to the zero T, and a
// NULL cell fails with an error matching ErrNull, so a struct field mapped
// with it reads NULL as its zero value unless the mapping is NullAsError or
// the field is tagged notnull. decode reads the value's bytes from r, up to
// r.Remaining(), and writes the result into dst, which is never nil; the
// decoder then fails when bytes remain unread. A decode that fails may
// leave dst partially written.
//
// Reset discards the destination's storage, so a decoder that reuses it, as
// StreamTextBytes does, implements StreamDecoder and CompiledStreamValue
// itself.
func StreamScalarDecoder[T any](kinds []Kind, decode func(r *StreamValueReader, dst *T) error) StreamDecoder[T] {
	return streamFuncCodec[T]{kinds: slices.Clone(kinds), decode: decode}
}

type streamFuncCodec[T any] struct {
	decode func(*StreamValueReader, *T) error
	kinds  []Kind
}
type streamFuncPlan[T any] struct {
	typ    DataType
	decode func(*StreamValueReader, *T) error
}

func (c streamFuncCodec[T]) Compile(t DataType) (CompiledStreamValue[T], error) {
	if c.decode == nil {
		return nil, typeValidation("stream codec", "nil decode function")
	}
	if err := validateDataType(t); err != nil {
		return nil, err
	}
	if !slices.Contains(c.kinds, t.Kind()) {
		return nil, typeValidation("type", "stream decoder of %v cannot decode %s", c.kinds, t)
	}
	return streamFuncPlan[T]{typ: t, decode: c.decode}, nil
}
func (streamFuncCodec[T]) Reset(dst *T) {
	if dst != nil {
		var zero T
		*dst = zero
	}
}
func (streamFuncPlan[T]) Reset(dst *T) {
	if dst != nil {
		var zero T
		*dst = zero
	}
}
func (p streamFuncPlan[T]) DecodeInto(r *StreamValueReader, dst *T) error {
	if dst == nil {
		return r.fail(typeValidation("destination", "nil scalar destination"))
	}
	if err := r.present(); err != nil {
		return err
	}
	if !r.matches(p.typ) {
		return r.fail(typeValidation("type", "compiled streaming scalar metadata changed"))
	}
	if err := p.decode(r, dst); err != nil {
		return r.fail(err)
	}
	return r.RequireEnd()
}
