// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package tests

import "github.com/scylladb/gocql/v2/cql"

// EncodeValue encodes v with enc as one value of typ and returns its body,
// nil for NULL, and its state. It goes through cql.ValueOf, so the body is
// the canonical encoding a dynamic Value of typ writes.
func EncodeValue[T any](typ cql.DataType, enc cql.Encoder[T], v T) ([]byte, cql.CellState, error) {
	value := cql.ValueOf(typ, enc, v)
	if err := value.Err(); err != nil {
		return nil, 0, err
	}
	raw, err := cql.ValueAs(value, cql.Decoder[rawValue](rawDecoder{}))
	return raw.body, raw.state, err
}

// DecodeValue decodes body, one value of typ, NULL when body is nil, with
// dec. It goes through cql.ValueOf, which checks body as a dynamic Value of
// typ, and cql.ValueAs.
func DecodeValue[T any](typ cql.DataType, body []byte, dec cql.Decoder[T]) (T, error) {
	value := cql.ValueOf(typ, cql.Encoder[[]byte](rawEncoder{}), body)
	if err := value.Err(); err != nil {
		var zero T
		return zero, err
	}
	return cql.ValueAs(value, dec)
}

type rawValue struct {
	body  []byte
	state cql.CellState
}

type rawDecoder struct{}

func (rawDecoder) CheckType(cql.DataType) error { return nil }
func (rawDecoder) Decode(r cql.ValueReader) (rawValue, error) {
	body, err := r.Bytes().Copy()
	if body == nil && r.State() == cql.CellPresent {
		body = []byte{}
	}
	return rawValue{body: body, state: r.State()}, err
}
func (rawDecoder) DecodeNull(cql.DataType) (rawValue, error) {
	return rawValue{state: cql.CellNull}, nil
}
func (rawDecoder) Clone(v rawValue) rawValue { return v }

type rawEncoder struct{}

func (rawEncoder) CheckType(cql.DataType) error { return nil }
func (rawEncoder) Encode(w *cql.ValueWriter, body []byte) error {
	if body == nil {
		return w.Null()
	}
	_, err := w.Write(body)
	return err
}
