// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"encoding"
	"slices"
	"unicode/utf8"
)

// ScalarCodec returns a codec of T for a scalar column of one of kinds,
// built from two functions, so a custom scalar needs neither a type nor its
// four methods. The codec checks the column's kind, at compile time and on
// each value; fails to decode NULL with an error matching ErrNull (wrap it
// in NullableCodec or PointerCodec for a nullable column); and clones a
// value as it is.
//
// encode writes the value's body with the ValueWriter, such as with Write or
// Uint64; ValueWriter.Type tells which of kinds the column is. decode gets
// the column's type, which tells the same, and the body as a slice that
// borrows the response, as UnmarshalText and
// UnmarshalBinary get theirs: it must copy any part of it the value keeps,
// since the response's storage is reused. It is called for an empty value
// too. Decoding copies the body only when the response holds it in more
// than one piece. It fails at CheckType for an empty kinds or a nil
// function.
func ScalarCodec[T any](kinds []Kind, encode func(*ValueWriter, T) error, decode func(t DataType, b []byte) (T, error)) Codec[T] {
	return funcScalarCodec[T]{name: "ScalarCodec", kinds: slices.Clone(kinds), encode: encode, decode: decode}
}

// TextMarshalerCodec returns a codec of T for a text or ascii column that
// writes the text of T's MarshalText and reads it with UnmarshalText on a
// new T, as encoding/json does for such a type. The text must be valid
// UTF-8 for text and ASCII for ascii.
//
// It also maps a decimal, varint, uuid, timeuuid, inet, date, time,
// timestamp or duration column through the value's canonical text, as v1
// converted such types: encoding parses the text as ParseDecimal,
// ParseVarint, ParseUUID, netip.ParseAddr, ParseDate, ParseTimeOfDay,
// ParseTimestamp or ParseDuration does, and decoding passes UnmarshalText
// the decimal in plain notation (no exponent), the varint in base 10, the
// uuid in its hyphenated form, the address as netip.Addr prints it, or the
// String form of Date, TimeOfDay, Timestamp (RFC 3339 in UTC) or Duration.
// So inf.Dec, shopspring's decimal.Decimal, google/uuid's UUID or
// civil.Date bind and scan their natural columns. NULL fails with ErrNull and a value
// clones as it is, as for ScalarCodec. UnmarshalText gets a slice that
// borrows the response, so it must copy what it keeps, as the
// encoding.TextUnmarshaler contract says.
func TextMarshalerCodec[T any, PT interface {
	*T
	encoding.TextMarshaler
	encoding.TextUnmarshaler
}]() Codec[T] {
	return funcScalarCodec[T]{
		name:  "TextMarshalerCodec",
		kinds: textMarshalerKinds,
		encode: func(w *ValueWriter, v T) error {
			text, err := PT(&v).MarshalText()
			if err != nil {
				return err
			}
			if textFormKind(w.Type().Kind()) {
				return encodeTextForm(w, text)
			}
			if err := validTextBytes(text, w.Type().Kind() == KindASCII); err != nil {
				return invalidText(err)
			}
			_, err = w.Write(text)
			return err
		},
		decode: func(t DataType, b []byte) (T, error) {
			var v T
			if textFormKind(t.Kind()) {
				var err error
				if b, err = textFormOf(t.Kind(), b); err != nil {
					return v, err
				}
			}
			err := PT(&v).UnmarshalText(b)
			return v, err
		},
		text: true,
	}
}

// BinaryMarshalerCodec returns a codec of T for a blob column that writes
// the bytes of T's MarshalBinary and reads them with UnmarshalBinary on a
// new T, as TextMarshalerCodec does for text. NULL fails with ErrNull and a
// value clones as it is, as for ScalarCodec. UnmarshalBinary gets a slice
// that borrows the response, so it must copy what it keeps, as the
// encoding.BinaryUnmarshaler contract says.
func BinaryMarshalerCodec[T any, PT interface {
	*T
	encoding.BinaryMarshaler
	encoding.BinaryUnmarshaler
}]() Codec[T] {
	return funcScalarCodec[T]{
		name:  "BinaryMarshalerCodec",
		kinds: []Kind{KindBlob},
		encode: func(w *ValueWriter, v T) error {
			b, err := PT(&v).MarshalBinary()
			if err != nil {
				return err
			}
			_, err = w.Write(b)
			return err
		},
		decode: func(_ DataType, b []byte) (T, error) {
			var v T
			err := PT(&v).UnmarshalBinary(b)
			return v, err
		},
	}
}

// validTextBytes checks b for a text column, or an ascii one.
func validTextBytes(b []byte, ascii bool) error {
	if !ascii {
		if !utf8.Valid(b) {
			return errInvalidUTF8
		}
		return nil
	}
	for _, c := range b {
		if c >= utf8.RuneSelf {
			return errInvalidASCII
		}
	}
	return nil
}

// funcScalarCodec is the codec ScalarCodec and TextMarshalerCodec build.
type funcScalarCodec[T any] struct {
	encode func(*ValueWriter, T) error
	decode func(DataType, []byte) (T, error)
	// name is the constructor's name, which type errors print.
	name  string
	kinds []Kind
	// text validates the decoded bytes of a text or ascii column.
	text bool
}

func (c funcScalarCodec[T]) CheckType(t DataType) error {
	perfCheckType()
	if len(c.kinds) == 0 || c.encode == nil || c.decode == nil {
		return typeValidation("codec", "ScalarCodec needs kinds and both functions")
	}
	if err := validateDataType(t); err != nil {
		return err
	}
	if !slices.Contains(c.kinds, t.Kind()) {
		return codecTypeError(c.name, c.kinds, t)
	}
	return nil
}

func (c funcScalarCodec[T]) Encode(w *ValueWriter, v T) error {
	if err := c.CheckType(w.Type()); err != nil {
		return err
	}
	return c.encode(w, v)
}

func (c funcScalarCodec[T]) Decode(r ValueReader) (T, error) {
	var zero T
	if err := c.CheckType(r.Type()); err != nil {
		return zero, err
	}
	if err := requirePresent(r); err != nil {
		return zero, nullInto[T](err)
	}
	// decode borrows the response's bytes; only a body in more than one
	// piece is copied.
	b, ok := r.body.Contiguous()
	if !ok {
		b = make([]byte, r.body.Len())
		if _, err := r.body.CopyTo(b); err != nil {
			return zero, err
		}
	}
	if k := r.typ.Kind(); c.text && (k == KindText || k == KindASCII) {
		if err := validTextBytes(b, k == KindASCII); err != nil {
			return zero, malformedText(err)
		}
	}
	return c.decode(r.typ, b)
}

// Clone returns v: a scalar holds no borrowed storage.
func (c funcScalarCodec[T]) Clone(v T) T { return v }

// compileValueDecoder marks the codec as one that handles NULL itself.
func (c funcScalarCodec[T]) compileValueDecoder(t DataType) (Decoder[T], error) {
	if err := c.CheckType(t); err != nil {
		return nil, err
	}
	return c, nil
}

func (c funcScalarCodec[T]) fieldCodec() derived { return deriveCodec[T](c) }
