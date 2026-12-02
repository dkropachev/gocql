// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import "unicode/utf8"

// TextBytesCodec maps text and ascii to a []byte, the buffered twin of
// StreamTextBytes, validating UTF-8 for text and ASCII for ascii both when it
// encodes and decodes. It decodes into caller-owned storage, as
// ByteSliceCodec does a blob: NULL decodes to nil and an empty value to a
// non-nil empty slice, and a nil slice encodes NULL. RowOf applies it to a
// []byte field tagged `codec=TextBytesCodec` or `stream=TextBytes`, so one
// row struct whose text fields are []byte serves both RowOf and the
// allocation-free StreamRowOf.
var TextBytesCodec Codec[[]byte] = textBytesCodec{}

type textBytesCodec struct{}

func (textBytesCodec) CheckType(t DataType) error {
	perfCheckType()
	return checkTextType("TextBytesCodec", t)
}
func (c textBytesCodec) Encode(w *ValueWriter, v []byte) error {
	if e := c.CheckType(w.Type()); e != nil {
		return e
	}
	if v == nil && !w.element {
		return w.Null()
	}
	if e := validateTextSlice(v, w.Type().Kind() == KindASCII); e != nil {
		return invalidText(e)
	}
	return w.BorrowBytes(v)
}
func (c textBytesCodec) Decode(r ValueReader) ([]byte, error) {
	var dst []byte
	err := c.DecodeInto(r, &dst)
	return dst, err
}
func (textBytesCodec) DecodeInto(r ValueReader, dst *[]byte) error {
	if dst == nil {
		return typeValidation("destination", "nil text destination")
	}
	if err := checkTextType("TextBytesCodec", r.Type()); err != nil {
		return err
	}
	if r.err == nil && r.state == CellNull {
		if err := checkBytesAlive(r.Bytes()); err != nil {
			return err
		}
		*dst = nil
		return nil
	}
	if err := requirePresent(r); err != nil {
		return err
	}
	if err := malformedText(validateText(r.Bytes(), r.Type().Kind() == KindASCII)); err != nil {
		return err
	}
	sizeBlob(dst, int(r.body.Len()))
	_, err := r.body.CopyTo(*dst)
	return err
}

// Clone copies value, keeping nil apart from a non-nil empty slice.
func (textBytesCodec) Clone(value []byte) []byte { return byteSliceCodec{}.Clone(value) }

// DecodeNull returns a nil slice.
func (c textBytesCodec) DecodeNull(t DataType) ([]byte, error) { return c.Decode(nullReader(t)) }

// compileValueDecoder marks the codec as this package's, which handles a
// NULL cell itself.
func (c textBytesCodec) compileValueDecoder(t DataType) (Decoder[[]byte], error) {
	if err := c.CheckType(t); err != nil {
		return nil, err
	}
	return c, nil
}

func (c textBytesCodec) fieldCodec() derived { return deriveCodec[[]byte](c) }

// validateTextSlice is validateText for a []byte.
func validateTextSlice(b []byte, ascii bool) error {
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
