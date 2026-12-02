// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"math"
	"reflect"
	"slices"
	"sync"

	"github.com/scylladb/gocql/v2/internal/wire"
)

// encodedValue contains one checked value body, its complete type, and cell
// state. Borrowed payloads remain subject to their source lifetime. The zero
// encodedValue has the invalid zero DataType, which decodeValue rejects with
// a ValidationError.
type encodedValue struct {
	typ   DataType
	body  Bytes
	state CellState
}

// encodedBody checks the descriptor and state/body framing of body, the
// value's encoded bytes, which it borrows. Scalar content is checked by the
// decoder decodeValue is called with.
func encodedBody(typ DataType, state CellState, body []byte) (encodedValue, error) {
	return newEncodedValue(typ, state, BorrowBytes(body))
}

// newEncodedValue is encodedBody for a body view, which may borrow a
// response.
func newEncodedValue(typ DataType, state CellState, body Bytes) (encodedValue, error) {
	if err := validateDataType(typ); err != nil {
		return encodedValue{}, err
	}
	if err := checkBytesAlive(body); err != nil {
		return encodedValue{}, err
	}
	if body.Len() > math.MaxInt32 {
		return encodedValue{}, typeValidation("value", "cell body exceeds signed 32-bit length")
	}
	if state > CellEmpty {
		return encodedValue{}, typeValidation("state", "unknown cell state %v", state)
	}
	if state != CellPresent && body.Len() != 0 {
		return encodedValue{}, typeValidation("value", "state %v cannot contain payload bytes", state)
	}
	if state == CellEmpty && !emptySupported(typ) {
		return encodedValue{}, typeValidation("type", "%s does not support empty values", typ)
	}
	return encodedValue{typ: typ, state: state, body: body}, nil
}

// Type returns the value's type.
func (v encodedValue) Type() DataType { return v.typ }

// State returns the value's cell state.
func (v encodedValue) State() CellState { return v.state }

// Bytes returns the value's body. A borrowed body has the lifetime of its
// source.
func (v encodedValue) Bytes() Bytes { return v.body }

// Clone detaches all encoded storage. It panics with ErrReleased after release.
func (v encodedValue) Clone() encodedValue {
	return encodedValue{typ: v.typ, state: v.state, body: v.body.Clone()}
}

// encodeValueBorrowed encodes one value without copying borrowed input
// payloads. The caller must keep those payloads immutable while the encoded
// value is used.
func encodeValueBorrowed[T any](typ DataType, encoder Encoder[T], value T) (encodedValue, error) {
	return encodeValue(typ, encoder, value, false)
}

// encodeValueOwned encodes one value and copies every borrowed input
// payload, so the result does not depend on the caller's buffers.
func encodeValueOwned[T any](typ DataType, encoder Encoder[T], value T) (encodedValue, error) {
	return encodeValue(typ, encoder, value, true)
}
func encodeValue[T any](typ DataType, encoder Encoder[T], value T, owned bool) (encodedValue, error) {
	if err := validateDataType(typ); err != nil {
		return encodedValue{}, err
	}
	if encoder == nil {
		return encodedValue{}, typeValidation("encoder", "nil encoder")
	}
	compiled, err := compileValueEncoder(encoder, typ)
	if err != nil {
		return encodedValue{}, err
	}
	builder := wire.NewBuilder(0)
	writer := newValueWriter(builder, typ, true)
	writer.ownBorrowed = owned
	if err := compiled.Encode(writer, value); err != nil {
		abortValueWriter(writer)
		return encodedValue{}, err
	}
	if err := finishValueWriter(writer); err != nil {
		return encodedValue{}, err
	}
	chain, err := builder.Freeze()
	if err != nil {
		return encodedValue{}, err
	}
	// Slice skips only the enclosing length, retaining the existing payload spans.
	body, err := chain.Slice(4, chain.Len()-4)
	if err != nil {
		return encodedValue{}, err
	}
	return encodedValue{typ: typ, state: writer.state, body: bytesView(body, wire.Ref{})}, nil
}

// decodeValue decodes value with decoder. It checks the requested type
// before invoking the decoder. CellUnset is an input-binding state and is
// never admitted as a result value. The decoder sees a CellEmpty value as a
// response holds it: CellPresent, with an empty body.
func decodeValue[T any](value encodedValue, decoder Decoder[T]) (T, error) {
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
// ValueAs(v, CodecOf[[]int32]()) a list. A NULL v goes to dec under the
// NullDecoder rule, so a non-nullable decoder fails with ErrNull. The
// untyped NULL, NullValue(), which binds to any marker, decodes as a NULL
// of the first type dec accepts, a scalar or a list, set or map of
// scalars: ValueAs(NullValue(), PointerCodec(Int64Codec)) returns nil, a
// Value decoder returns NullValue() itself, and a decoder that accepts none
// of those types fails with a ValidationError that suggests NullValueOf.
// It fails for UnsetValue(), and with ErrReleased for a decoded value
// whose response was released. The result does not borrow v. On failure it
// returns the zero T, never a partly decoded one.
func ValueAs[T any](v Value, dec Decoder[T]) (T, error) {
	var zero T
	if v.state == CellNull && untypedMarker(v) && v.Err() == nil && dec != nil {
		return untypedNullAs(dec)
	}
	if err := v.Err(); err != nil {
		return zero, err
	}
	encoded, err := encodeValueOwned(v.Type(), ValueCodec, v)
	if err != nil {
		return zero, err
	}
	out, err := decodeValue(encoded, dec)
	if err != nil {
		return zero, err
	}
	return out, nil
}

// ValueOf encodes v with enc as a value of type t and returns it as a
// dynamic Value, such as ValueOf(TextType, StringCodec, "a") or a list from
// a []int32 with CodecOf. The Value owns its bytes: it does not borrow
// v. A value enc encodes as NULL is a NULL Value of t.
//
// As the other Value constructors do, it defers its error: a value enc
// cannot encode as t, one it encodes as UNSET, or a set or map whose
// encoding repeats an element or key, as SetValue and MapValue reject,
// returns a Value whose Err reports why, which binding it and every
// accessor also return.
func ValueOf[T any](t DataType, enc Encoder[T], v T) Value {
	encoded, err := encodeValueOwned(t, enc, v)
	if err != nil {
		return failedValue(err)
	}
	if encoded.state == CellUnset {
		return failedValue(typeValidation("value", "unset is not a value"))
	}
	if encoded.state == CellPresent {
		if err := repeatedMember(t, encoded.body); err != nil {
			return failedValue(err)
		}
	}
	return builtValue(decodeValue(encoded, ValueCodec))
}

// untypedNullAs decodes the untyped NULL with dec: as a NULL Value for a
// Value decoder, and otherwise as a NULL of the first type dec accepts
// among nullProbeTypes, which goes to dec's DecodeNull as a NULL cell of
// that type would. A NULL decodes to the same value whatever its type for
// the driver's decoders: nil, an invalid Nullable or ErrNull.
func untypedNullAs[T any](dec Decoder[T]) (T, error) {
	var zero T
	if _, ok := any(dec).(Decoder[Value]); ok {
		return any(NullValue()).(T), nil
	}
	for _, t := range nullProbeTypes() {
		if dec.CheckType(t) == nil {
			return ValueAs(NullValueOf(t), dec)
		}
	}
	return zero, typeValidation("type", "the untyped NullValue() has no type %s accepts; decode NullValueOf(t) with the column type t", reflect.TypeFor[T]())
}

// nullProbeTypes are the types untypedNullAs tries: the scalars, then
// lists, sets and maps of them.
var nullProbeTypes = sync.OnceValue(func() []DataType {
	var scalars []DataType
	for k := KindASCII; k <= KindDuration; k++ {
		if t := scalarTypes[k]; descriptorOf(t) != nil {
			scalars = append(scalars, t)
		}
	}
	out := slices.Clone(scalars)
	for _, s := range scalars {
		out = append(out, ListType(s), SetType(s))
	}
	for _, k := range scalars {
		for _, v := range scalars {
			out = append(out, MapType(k, v))
		}
	}
	return out
})
