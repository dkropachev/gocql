// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"math"

	"github.com/scylladb/gocql/v2/internal/wire"
)

// EncodedValue contains one checked value body, its complete type, and cell
// state. Borrowed payloads remain subject to their source lifetime. The zero
// EncodedValue has the invalid zero DataType, which DecodeValue rejects with a
// ValidationError; NewEncodedValue and EncodeValue make valid ones.
type EncodedValue struct {
	typ   DataType
	body  Bytes
	state CellState
}

// NewEncodedValue checks the descriptor and state/body framing of body, the
// value's encoded bytes, which it borrows: keep them unchanged while the
// value is used. Scalar content is checked by the selected decoder when
// DecodeValue is called.
func NewEncodedValue(typ DataType, state CellState, body []byte) (EncodedValue, error) {
	return newEncodedValue(typ, state, BorrowBytes(body))
}

// newEncodedValue is NewEncodedValue for a body view, which may borrow a
// response.
func newEncodedValue(typ DataType, state CellState, body Bytes) (EncodedValue, error) {
	if err := validateDataType(typ); err != nil {
		return EncodedValue{}, err
	}
	if err := checkBytesAlive(body); err != nil {
		return EncodedValue{}, err
	}
	if body.Len() > math.MaxInt32 {
		return EncodedValue{}, typeValidation("value", "cell body exceeds signed 32-bit length")
	}
	if state > CellEmpty {
		return EncodedValue{}, typeValidation("state", "unknown cell state %v", state)
	}
	if state != CellPresent && body.Len() != 0 {
		return EncodedValue{}, typeValidation("value", "state %v cannot contain payload bytes", state)
	}
	if state == CellEmpty && !emptySupported(typ) {
		return EncodedValue{}, typeValidation("type", "%s does not support empty values", typ)
	}
	return EncodedValue{typ: typ, state: state, body: body}, nil
}

// Type returns the value's type.
func (v EncodedValue) Type() DataType { return v.typ }

// State returns the value's cell state.
func (v EncodedValue) State() CellState { return v.state }

// Bytes returns the value's body. A borrowed body has the lifetime of its
// source.
func (v EncodedValue) Bytes() Bytes { return v.body }

// Clone detaches all encoded storage. It panics with ErrReleased after release.
func (v EncodedValue) Clone() EncodedValue {
	return EncodedValue{typ: v.typ, state: v.state, body: v.body.Clone()}
}

// encodeValueBorrowed encodes one value without copying borrowed input
// payloads. The caller must keep those payloads immutable while the encoded
// value is used.
func encodeValueBorrowed[T any](typ DataType, encoder Encoder[T], value T) (EncodedValue, error) {
	return encodeValue(typ, encoder, value, false)
}

// EncodeValue encodes one value and copies every borrowed input payload, so the
// result does not depend on the caller's buffers.
func EncodeValue[T any](typ DataType, encoder Encoder[T], value T) (EncodedValue, error) {
	return encodeValue(typ, encoder, value, true)
}
func encodeValue[T any](typ DataType, encoder Encoder[T], value T, owned bool) (EncodedValue, error) {
	if err := validateDataType(typ); err != nil {
		return EncodedValue{}, err
	}
	if encoder == nil {
		return EncodedValue{}, typeValidation("encoder", "nil encoder")
	}
	compiled, err := compileValueEncoder(encoder, typ)
	if err != nil {
		return EncodedValue{}, err
	}
	builder := wire.NewBuilder(0)
	writer := newValueWriter(builder, typ, true)
	writer.ownBorrowed = owned
	if err := compiled.Encode(writer, value); err != nil {
		abortValueWriter(writer)
		return EncodedValue{}, err
	}
	if err := finishValueWriter(writer); err != nil {
		return EncodedValue{}, err
	}
	chain, err := builder.Freeze()
	if err != nil {
		return EncodedValue{}, err
	}
	// Slice skips only the enclosing length, retaining the existing payload spans.
	body, err := chain.Slice(4, chain.Len()-4)
	if err != nil {
		return EncodedValue{}, err
	}
	return EncodedValue{typ: typ, state: writer.state, body: bytesView(body, wire.Ref{})}, nil
}

// DecodeValue decodes value with decoder; the value comes first, as in
// ValueAs. It checks the requested type before invoking the decoder. CellUnset is
// an input-binding state and is never admitted as a result value. The decoder
// sees a CellEmpty value as a response holds it: CellPresent, with an empty body.
func DecodeValue[T any](value EncodedValue, decoder Decoder[T]) (T, error) {
	var zero T
	if err := validateDataType(value.typ); err != nil {
		return zero, err
	}
	if decoder == nil {
		return zero, typeValidation("decoder", "nil decoder")
	}
	compiled, err := compileValueDecoder(decoder, value.typ)
	if err != nil {
		return zero, err
	}
	if err := checkBytesAlive(value.body); err != nil {
		return zero, err
	}
	if value.state == CellUnset {
		return zero, typeValidation("state", "unset cannot be decoded as a result")
	}
	state := value.state
	if state == CellEmpty {
		state = CellPresent
	}
	return compiled.Decode(newValueReader(value.typ, state, bytesChain(value.body), bytesLease(value.body)))
}

// ValueAs decodes the dynamic value v with dec, as a column of v's type
// would decode: ValueAs(v, StringCodec) reads a text Value as a string, and
// ValueAs(v, MustCodecOf[[]int32]()) a list. A NULL v goes to dec under the
// NullDecoder rule, so a non-nullable decoder fails with ErrNull. It fails
// for an untyped Value, such as NullValue(), and with ErrReleased for a
// decoded value whose response was released. The result does not borrow v.
func ValueAs[T any](v Value, dec Decoder[T]) (T, error) {
	var zero T
	encoded, err := EncodeValue(v.Type(), DynamicCodec, v)
	if err != nil {
		return zero, err
	}
	return DecodeValue(encoded, dec)
}

// ValueOf encodes v with enc as a value of type t and returns it as a
// dynamic Value, such as ValueOf(TextType, StringCodec, "a") or a list from
// a []int32 with MustCodecOf. The Value owns its bytes: it does not borrow
// v. A value enc encodes as NULL is a NULL Value of t.
func ValueOf[T any](t DataType, enc Encoder[T], v T) (Value, error) {
	encoded, err := EncodeValue(t, enc, v)
	if err != nil {
		return Value{}, err
	}
	if encoded.state == CellUnset {
		return Value{}, typeValidation("value", "unset is not a value")
	}
	return DecodeValue(encoded, DynamicCodec)
}
