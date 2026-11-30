// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

// StreamStatement pairs CQL and typed parameters with a decoder that writes rows
// into caller-owned storage. Session.PrepareStream prepares it; streaming is
// always prepared. No buffered row decoder is required.
//
// Its fields are ordered for memory layout, not as Statement's are.
//
// The zero StreamStatement has no CQL or decoder, which preparation rejects
// with a ValidationError. NewStreamStatement builds one with its type
// arguments inferred.
type StreamStatement[P, R any] struct {
	// Params encodes P. It may be nil when P is cql.EmptyParams.
	Params ParamEncoder[P]
	// Rows decodes into caller storage and must not be nil.
	Rows StreamRowDecoder[R]
	// CQL is the statement's text.
	CQL string
	// Idempotent marks the statement safe to run more than once, as
	// Statement.Idempotent does. NewStreamStatement sets it; a literal
	// leaves it false.
	Idempotent bool
}

// NewStreamStatement returns a streaming statement of text with params and
// rows, its type arguments inferred from them. A stream reads rows, so, as
// Select's, the statement is Idempotent; WithIdempotent(false) clears it for
// one whose CQL changes something, such as a conditional write.
func NewStreamStatement[P, R any](text string, params ParamEncoder[P], rows StreamRowDecoder[R]) StreamStatement[P, R] {
	return StreamStatement[P, R]{CQL: text, Params: params, Rows: rows, Idempotent: true}
}

// WithIdempotent returns a copy of s with Idempotent set to idempotent.
func (s StreamStatement[P, R]) WithIdempotent(idempotent bool) StreamStatement[P, R] {
	s.Idempotent = idempotent
	return s
}

// StreamRowOf decodes streamed rows into struct R by column name, mapped like
// cql.RowOf but with the streaming decoders, which have their own Go types:
// text, ascii, blob and varint columns decode into []byte (blob by default;
// pick another with `cql:"name,stream=Text"`), and slices decode a list, a
// set or a vector, whichever the column is (`stream=List`, `stream=Set` or
// `stream=Vector` requires one). A named type maps like its underlying type,
// also inside a slice or a Nullable.
// A [][]byte field decodes a sequence of blobs, or with `stream=Text` or
// `stream=Varint` one of those. Storage of []byte and slice fields, nested
// lists' elements included, is reused across rows and grows within the
// row's budget, execopt.StreamOptions.MaxGrowBytes (1 MiB unless set); a
// value beyond it fails the row with a StreamCapacityError. A string, time.Time, time.Duration,
// Decimal or pointer field decodes with an allocating decoder (StreamString,
// StreamTimestampTime, StreamTimeDuration, StreamDecimal, StreamPointer),
// a new value for each row. A MaybeEmpty field of a type whose column has
// an empty value decodes it as Empty. A struct field with no decoder of its
// own decodes a UDT or a tuple, whichever the column is, as RowOf maps it.
//
// Any other field type is derived from its parts, as RowOf derives a
// codec: []V decodes a list, a set or a vector, reusing its elements'
// storage, map[K]V a map and map[K]struct{} a set, as StreamMap does
// (NULL as nil), *V a new value or nil, Nullable[V] V or invalid, and a
// struct a UDT or a tuple, nested to any depth, as in [][]string,
// map[string][]Address or []*int32. A `stream=List`, `stream=Set` or
// `stream=Vector` tag picks the outermost slice's kind. A type with no
// decoder, built-in, derived or given by WithStreamDecoder, at any depth,
// fails with an error naming the cql.StreamDecoder to pass. A field whose
// type has a CQLCodec method needs WithStreamDecoder or a `stream=` tag:
// that codec decodes whole values, so StreamRowOf rejects the field rather
// than decode it as its underlying type. Every column needs a field, unless
// IgnoreUnknownFields is given, and a field whose column is not selected
// is reset, keeping its storage. A NULL cell resets a field that cannot
// hold it to its zero value, as RowOf reads it, unless the field's tag has
// notnull or NullAsError is given: then it fails with an error matching
// ErrNull. A map field decodes NULL as nil.
//
// When R or *R is a FieldMapper whose StreamColumns are set, as cmd/cqlgen
// generates, that mapping is used; otherwise R is reflected once, here.
// StreamRowOf applies WithStreamDecoder, IgnoreUnknownFields,
// AllowMissingFields (its default) and NullAsError, and the parts of a Types
// group it uses, and rejects other options. Like RowOf, it never fails: its
// errors surface when the decoder is compiled, at PrepareStream.
func StreamRowOf[R any](opts ...StructOption) StreamRowDecoder[R] {
	dec, err := generatedStreamRow(generatedFields[R](), opts...)
	if err != nil {
		return streamRowsCodec[R]{err: err}
	}
	return dec
}
