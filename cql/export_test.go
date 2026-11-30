// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import "github.com/scylladb/gocql/v2/internal/wire"

// The writer and reader a compiled plan runs on are unexported. These let
// the external tests drive a plan, so that their generic instantiations
// compile with package cql_test instead of adding to package cql's
// compile, which is already the largest of the module.

// EncodeParamsForTest encodes value with plan and freezes the parameters.
func EncodeParamsForTest[P any](columns Columns, plan CompiledParams[P], value P, allowUnset bool) (wire.Chain, error) {
	builder := wire.NewBuilder(8)
	w := newParamWriter(builder, columns, allowUnset)
	if err := plan.Encode(w, value); err != nil {
		return wire.Chain{}, err
	}
	if err := finishParamWriter(w); err != nil {
		return wire.Chain{}, err
	}
	return builder.Freeze()
}

// DecodeRowForTest decodes one row of chain with plan and checks that the
// plan read every column.
func DecodeRowForTest[R any](columns Columns, plan CompiledRow[R], chain wire.Chain) (R, error) {
	reader := newRowReader(columns, chain, wire.NewLease(chain, nil))
	row, err := decodeRow(plan, reader)
	if err == nil {
		err = finishRowReader(reader)
	}
	return row, err
}

// EncodedStateForTest returns the cell state enc writes for value.
func EncodedStateForTest[T any](typ DataType, enc Encoder[T], value T) (CellState, error) {
	encoded, err := encodeValueOwned(typ, enc, value)
	return encoded.state, err
}

// DecodeBodyForTest decodes body, a value of typ in state, with dec.
func DecodeBodyForTest[T any](typ DataType, state CellState, body []byte, dec Decoder[T]) (T, error) {
	encoded, err := encodedBody(typ, state, body)
	if err != nil {
		var zero T
		return zero, err
	}
	return decodeValue(encoded, dec)
}

// MappingErrForTest returns the error ParamsOf, RowOf or StreamRowOf
// deferred to compilation for mapping, or nil when it was built.
func MappingErrForTest(mapping any) error { return mappingErr(mapping) }

// mappingErr returns the error a struct mapping deferred to compilation.
func mappingErr(mapping any) error {
	if m, ok := mapping.(interface{ deferredErr() error }); ok {
		return m.deferredErr()
	}
	return nil
}

func (c paramsCodec[P]) deferredErr() error     { return c.err }
func (c rowCodec[R]) deferredErr() error        { return c.err }
func (c streamRowsCodec[R]) deferredErr() error { return c.err }
