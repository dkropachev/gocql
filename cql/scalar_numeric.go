// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"math/big"
)

func canonicalVarint(b Bytes) (Varint, error) { return varintFromCanonical(b) }
func encodeVarint(w *ValueWriter, v Varint) error {
	if len(v.b) == 0 {
		return w.Uint8(0)
	}
	// A Varint's string never changes, so the writer may borrow it.
	_, err := w.WriteString(v.b)
	return err
}
func decodeVarint(r ValueReader) (Varint, error) { return canonicalVarint(r.Bytes()) }

// VarintCodec maps varint to Varint. A decoded Varint owns its bytes;
// VarintViewCodec reads them without copying. It also maps tinyint,
// smallint, int, bigint and counter, as the integer codecs map varint:
// decoding one is lossless, and encoding into one fails with a
// ValidationError for a value outside its range.
var VarintCodec Codec[Varint] = scalarCodec[Varint]{name: "VarintCodec", kind: KindVarint, narrow: narrowVarint, encode: encodeVarint, decode: decodeVarint}

// narrowVarint returns the Varint codec of the integer kind k.
func narrowVarint(k Kind) (scalarCodec[Varint], bool) {
	width := integerKindWidth(k)
	if width == 0 {
		return scalarCodec[Varint]{}, false
	}
	n := exactIntegerCodec[int64](k, width)
	return scalarCodec[Varint]{kind: k,
		encode: func(w *ValueWriter, v Varint) error {
			i, err := v.Int64()
			if err != nil || !integerFits(i, width) {
				return varintRangeError(v, k)
			}
			return n.encode(w, i)
		},
		decode: func(r ValueReader) (Varint, error) {
			i, err := n.decode(r)
			if err != nil {
				return Varint{}, err
			}
			return VarintFromInt64(i), nil
		},
	}, true
}

// VarintViewCodec maps varint to Bytes holding its two's-complement
// big-endian body, as the server sent it. A decoded Bytes borrows the
// response, and encoding borrows the Bytes, as BytesViewCodec does; Clone
// detaches it. Encoding rejects an empty Bytes, which is no varint;
// VarintFromBytes converts the bytes to a Varint.
var VarintViewCodec Codec[Bytes] = varintViewScalar

// VarintBigIntCodec maps varint to *big.Int. A nil *big.Int encodes NULL,
// and NULL decodes to nil, as PointerCodec does; a present value decodes
// into a new big.Int that does not borrow the response. It maps the integer
// kinds as VarintCodec does.
var VarintBigIntCodec Codec[*big.Int] = varintBigIntCodec{}

type varintBigIntCodec struct{}

func (c varintBigIntCodec) CheckType(t DataType) error {
	if err := VarintCodec.CheckType(t); err != nil {
		return codecTypeError("VarintBigIntCodec", VarintCodec.(scalarCodec[Varint]).accepts(), t)
	}
	return nil
}
func (c varintBigIntCodec) Encode(w *ValueWriter, v *big.Int) error {
	if v == nil {
		if err := c.CheckType(w.Type()); err != nil {
			return err
		}
		return w.Null()
	}
	if err := c.CheckType(w.Type()); err != nil {
		return err
	}
	return VarintCodec.Encode(w, VarintFromBigInt(v))
}
func (c varintBigIntCodec) Decode(r ValueReader) (*big.Int, error) {
	if err := c.CheckType(r.Type()); err != nil {
		return nil, err
	}
	if r.err != nil {
		return nil, r.err
	}
	if r.State() == CellNull {
		return nil, checkBytesAlive(r.Bytes())
	}
	v, err := VarintCodec.Decode(r)
	if err != nil {
		return nil, err
	}
	return v.BigInt(), nil
}
func (varintBigIntCodec) Clone(v *big.Int) *big.Int {
	if v == nil {
		return nil
	}
	return new(big.Int).Set(v)
}

// DecimalCodec maps decimal to Decimal. A decoded Decimal owns its value.
var DecimalCodec Codec[Decimal] = decimalScalar

// varintViewScalar is VarintViewCodec.
var varintViewScalar = scalarCodec[Bytes]{name: "VarintViewCodec", kind: KindVarint,
	encode: func(w *ValueWriter, v Bytes) error {
		if err := checkBytesAlive(v); err != nil {
			return err
		}
		if v.Len() == 0 {
			return invalidValue("varint requires at least one byte")
		}
		return w.borrowView(v)
	},
	decode: func(r ValueReader) (Bytes, error) {
		if r.Bytes().Len() == 0 {
			return Bytes{}, malformedValue("varint requires at least one byte")
		}
		return r.Bytes(), nil
	},
	clone: func(v Bytes) Bytes { return v.Clone() },
}

// decimalScalar is DecimalCodec.
var decimalScalar = scalarCodec[Decimal]{name: "DecimalCodec", kind: KindDecimal,
	encode: func(w *ValueWriter, v Decimal) error {
		if err := w.Uint32(uint32(v.Scale)); err != nil {
			return err
		}
		return encodeVarint(w, v.Unscaled)
	},
	decode: func(r ValueReader) (Decimal, error) {
		if r.Bytes().Len() < 5 {
			return Decimal{}, malformedValue("decimal requires a scale and nonempty varint, got %d bytes", r.Bytes().Len())
		}
		c := r.cursorValue()
		scale, err := c.Uint32()
		if err != nil {
			return Decimal{}, err
		}
		b, err := c.Take(c.Remaining())
		if err != nil {
			return Decimal{}, err
		}
		v, err := canonicalVarint(b)
		if err != nil {
			return Decimal{}, err
		}
		return Decimal{Scale: int32(scale), Unscaled: v}, nil
	},
}
