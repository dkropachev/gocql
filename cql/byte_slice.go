// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

// ByteSliceCodec encodes a []byte and decodes a blob into caller-owned
// storage, the []byte counterpart of StringCodec. A nil slice encodes NULL
// and a non-nil empty one, such as []byte{}, an empty blob; NULL decodes to
// nil and an empty blob to a non-nil empty slice, so the two round-trip.
// A list, set, vector or map element cannot be NULL, so there a nil slice
// encodes an empty blob; a tuple or UDT field keeps nil as NULL.
// RowWithReset and ReuseBuffers preserve a seeded slice when its capacity is
// sufficient. The decoded bytes survive response release, including One
// returning. Use BytesViewCodec to decode without copying. It also reads
// and writes a custom type (see CustomType) as its opaque bytes.
//
// It maps a text or ascii column too, as TextBytesCodec does, validating
// UTF-8 for text and ASCII for ascii: whichever the column is when the plan
// compiles, as ByteArrayCodec picks a blob or a uuid. So an untagged []byte
// field, or a json.RawMessage, the usual type of JSON kept in a text
// column, maps a blob or a text column with no tag; a
// `codec=TextBytesCodec` tag still limits one to text.
var ByteSliceCodec Codec[[]byte] = byteSliceCodec{}

type byteSliceCodec struct{ compiled bool }

func (byteSliceCodec) CheckType(t DataType) error {
	perfCheckType()

	if textKind(t.Kind()) {
		return nil
	}
	if err := checkBlobType(t); err != nil {
		return codecTypeError("ByteSliceCodec", byteSliceKinds, t)
	}
	return nil
}

// byteSliceKinds are the kinds ByteSliceCodec maps.
var byteSliceKinds = []Kind{KindBlob, KindCustom, KindText, KindASCII}

// textKind reports whether k is text or ascii.
func textKind(k Kind) bool { return k == KindText || k == KindASCII }

// checkBlobType accepts a blob or a custom type, which the bytes codecs
// read as opaque bytes.
func checkBlobType(t DataType) error {
	if k := t.Kind(); k != KindBlob && k != KindCustom {
		return codecTypeError("ByteSliceCodec", blobKinds, t)
	}
	return nil
}

// blobKinds are the kinds ByteSliceCodec and BytesViewCodec map.
var blobKinds = []Kind{KindBlob, KindCustom}

func (c byteSliceCodec) Encode(w *ValueWriter, v []byte) error {
	if textKind(w.Type().Kind()) {
		return textBytesCodec{}.Encode(w, v)
	}
	if e := c.typeGuard(w.Type()); e != nil {
		return e
	}
	if v == nil && !w.element {
		return w.Null()
	}
	return w.BorrowBytes(v)
}
func (c byteSliceCodec) typeGuard(t DataType) error {
	if c.compiled {
		return checkBlobType(t)
	}
	return c.CheckType(t)
}
func (c byteSliceCodec) compileValueEncoder(t DataType) (Encoder[[]byte], error) {
	if e := c.CheckType(t); e != nil {
		return nil, e
	}
	if textKind(t.Kind()) {
		return textBytesCodec{}, nil
	}
	c.compiled = true
	return c, nil
}
func (c byteSliceCodec) Decode(r ValueReader) ([]byte, error) {
	var dst []byte
	err := c.DecodeInto(r, &dst)
	return dst, err
}
func (c byteSliceCodec) DecodeInto(r ValueReader, dst *[]byte) error {
	if dst == nil {
		return typeValidation("destination", "nil blob destination")
	}
	if textKind(r.Type().Kind()) {
		return textBytesCodec{}.DecodeInto(r, dst)
	}
	if err := checkBlobType(r.Type()); err != nil {
		return codecTypeError("ByteSliceCodec", byteSliceKinds, r.Type())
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
	n := int(r.body.Len())
	sizeBlob(dst, n)
	_, err := r.body.CopyTo(*dst)
	return err
}

// sizeBlob sets *dst to n bytes, in its own storage when it has the
// capacity. An empty blob is a non-nil empty slice, which nil, NULL,
// does not equal.
func sizeBlob(dst *[]byte, n int) {
	switch {
	case cap(*dst) < n:
		*dst = make([]byte, n)
	case *dst == nil:
		*dst = []byte{}
	default:
		*dst = (*dst)[:n]
	}
}
func (byteSliceCodec) decodeColumnInto(r *RowReader, dst *[]byte) error {
	if column, ok := r.columns.At(r.index); ok && (column.Type.Kind() == KindCustom || textKind(column.Type.Kind())) {
		value, err := r.nextValue()
		if err != nil {
			return err
		}
		return byteSliceCodec{}.DecodeInto(value, dst)
	}
	n, err := r.scalarColumn(KindBlob, 0, true, 0)
	if err != nil {
		// scalarColumnSlow returns the bare nullCellError, and moved past
		// the NULL cell; errors.As would allocate per cell.
		if _, ok := err.(nullCellError); ok { //nolint:errorlint // bare value; hot path
			*dst = nil
			return nil
		}
		return err
	}
	sizeBlob(dst, int(n))
	_, err = r.cursor.Read(*dst)
	return err
}

// Clone copies value, keeping nil apart from a non-nil empty slice.
func (byteSliceCodec) Clone(value []byte) []byte {
	if value == nil {
		return nil
	}
	return append([]byte{}, value...)
}
