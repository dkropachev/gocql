// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"bytes"
	"context"
	"fmt"
	"reflect"

	"github.com/scylladb/gocql/v2/internal/wire"
)

// DecodeRow decodes one row of columns with dec, as a query's result row
// decodes: it compiles dec against columns named and typed as the values
// are, which reports what Prepare would, and decodes the values through the
// same row path, so a test or an example can check a RowDecoder, such as
// RowOf, without a cluster. A NULL column needs a typed NULL Value, such as
// NullValueOf(TextType): NullValue has no type for its column. Fields the decoder borrows, such as a Text,
// share storage with the values.
func DecodeRow[R any](dec RowDecoder[R], columns ...ValueField) (R, error) {
	var row R
	if dec == nil {
		return row, typeValidation("decoder", "nil row decoder")
	}
	cols, values, err := valueColumns(columns)
	if err != nil {
		return row, err
	}
	plan, err := dec.Compile(cols)
	if err != nil {
		return row, err
	}
	if plan == nil {
		return row, typeValidation("decoder", "Compile returned a nil row plan")
	}
	body, err := encodeValueRow(cols, values)
	if err != nil {
		return row, err
	}
	reader := newRowReader(cols, body, nil)
	if err := plan.DecodeInto(reader, &row); err != nil {
		return row, err
	}
	if err := finishRowReader(reader); err != nil {
		return row, err
	}
	return row, nil
}

// EncodeParams encodes v with enc for a statement whose bind markers are
// markers, as a statement binds it: it compiles enc against markers, which
// reports what Prepare would, and encodes v through the same parameter
// path, returning one ValueField per marker, named after it and in its
// order, so that a test or an example can check a ParamEncoder, such as
// ParamsOf, without a cluster. It is DecodeRow's counterpart: a NULL
// parameter is a typed NULL Value, as NullValueOf(type) builds it, an
// UNSET one is UnsetValue(), and a Value may share storage with v.
func EncodeParams[P any](enc ParamEncoder[P], markers Columns, v P) ([]ValueField, error) {
	if enc == nil {
		return nil, typeValidation("encoder", "nil parameter encoder")
	}
	plan, err := enc.Compile(markers)
	if err != nil {
		return nil, err
	}
	if plan == nil {
		return nil, typeValidation("encoder", "Compile returned a nil parameter plan")
	}
	builder := wire.NewBuilder(0)
	w := newParamWriter(builder, markers, true)
	if err := plan.Encode(w, v); err != nil {
		return nil, err
	}
	if err := finishParamWriter(w); err != nil {
		return nil, err
	}
	body, err := builder.Freeze()
	if err != nil {
		return nil, err
	}
	cursor := wire.NewCursor(body)
	fields := make([]ValueField, markers.Len())
	for i := range fields {
		marker, _ := markers.At(i)
		r, err := readFramedValue(cursor, marker.Type, wire.Ref{}, true, false)
		if err != nil {
			return nil, columnError(CodecStageEncode, i, marker.Name, err)
		}
		value := UnsetValue()
		if r.State() != CellUnset {
			if value, err = ValueCodec.Decode(r); err != nil {
				return nil, columnError(CodecStageEncode, i, marker.Name, err)
			}
		}
		fields[i] = ValueField{Name: marker.Name, Value: value}
	}
	return fields, nil
}

// decodeStreamRowGrowBytes is the growth budget DecodeStreamRow gives the
// row: the default of execopt.StreamOptions.MaxGrowBytes.
const decodeStreamRowGrowBytes = 1 << 20

// DecodeStreamRow decodes one row of columns into dst with dec, as a
// stream's row decodes, so a test or an example can check a
// StreamRowDecoder, such as StreamRowOf, without a cluster. It compiles dec
// against columns named and typed as the values are, as DecodeRow does,
// resets dst with the plan and decodes the values into it, reusing its
// storage. The row's growth budget is 1 MiB, the default of
// execopt.StreamOptions.MaxGrowBytes, so a value beyond the destination's
// capacity and that budget fails with a StreamCapacityError. A NULL column
// needs a typed NULL Value, such as NullValueOf(TextType). A decode that
// fails may leave dst partially written.
func DecodeStreamRow[R any](dec StreamRowDecoder[R], dst *R, columns ...ValueField) error {
	if dec == nil {
		return typeValidation("decoder", "nil stream row decoder")
	}
	if dst == nil {
		return typeValidation("destination", "nil stream row destination")
	}
	cols, values, err := valueColumns(columns)
	if err != nil {
		return err
	}
	plan, err := dec.Compile(cols)
	if err != nil {
		return err
	}
	if plan == nil {
		return typeValidation("decoder", "Compile returned a nil stream row plan")
	}
	body, err := encodeValueRow(cols, values)
	if err != nil {
		return err
	}
	data := make([]byte, body.Len())
	if _, err := body.CopyTo(data); err != nil {
		return err
	}
	scope, err := wire.NewStream(context.Background(), bytes.NewReader(data), int64(len(data)), wire.StreamLimits{GrowBytes: decodeStreamRowGrowBytes})
	if err != nil {
		return err
	}
	reader, err := newStreamRowReader(cols, scope)
	if err != nil {
		return err
	}
	beginStreamRow(reader)
	plan.Reset(dst)
	if err := plan.DecodeInto(reader, dst); err != nil {
		return err
	}
	if err := reader.requireEnd(); err != nil {
		return err
	}
	return scope.RequireEnd()
}

// valueColumns returns the columns named and typed as the values of
// columns are, and the values, rejecting a value without a type.
func valueColumns(columns []ValueField) (Columns, []Value, error) {
	specs := make([]ColumnSpec, len(columns))
	values := make([]Value, len(columns))
	for i, c := range columns {
		if untypedMarker(c.Value) || c.Value.State() == CellUnset {
			return Columns{}, nil, typeValidation("column", "column %d (%s) is %v without a type; build a typed NULL with NullValueOf(TextType)", i, c.Name, c.Value.State())
		}
		specs[i] = ColumnSpec{Name: c.Name, Type: c.Value.Type()}
		values[i] = c.Value
	}
	return NewColumns(specs...), values, nil
}

// encodeValueRow encodes values as a row of cols is framed in a response.
func encodeValueRow(cols Columns, values []Value) (wire.Chain, error) {
	params, err := DynamicParams.Compile(cols)
	if err != nil {
		return wire.Chain{}, err
	}
	builder := wire.NewBuilder(0)
	w := newParamWriter(builder, cols, false)
	if err := params.Encode(w, values); err != nil {
		return wire.Chain{}, err
	}
	if err := finishParamWriter(w); err != nil {
		return wire.Chain{}, err
	}
	return builder.Freeze()
}

// CheckMapping reports the struct-level error of a mapping RowOf, ParamsOf
// or StreamRowOf returned, such as a bad tag or a field type the mapping
// cannot map, which otherwise surfaces when the mapping is compiled, at
// Prepare. It needs no columns, so a package can check its mappings in an
// init function or a unit test:
//
//	var userRows = cql.RowOf[User]()
//
//	func TestMappings(t *testing.T) {
//		if err := cql.CheckMapping(userRows); err != nil {
//			t.Fatal(err)
//		}
//	}
//
// Given a Statement or StreamStatement, it checks its Params and Rows. It
// looks inside the package's wrappers, CASDecoder, PairRows, PairParams,
// ConvertRows and ConvertParams, the fields of Params, Row, RowWithReset,
// StreamRow and StreamRowWithReset and the codecs of TupleCodec, UDTCodec,
// TupleEncoder, UDTEncoder, TupleDecoder, UDTDecoder, StreamTuple and
// StreamUDT, and reports the error OneColumnOf or OneParamOf deferred for
// a type it cannot map, and, given a codec CodecOf returned, the error
// CodecOf deferred, at any depth: a Column of a CodecOf that failed, or the
// UDTCodec(ParamsOf[T](), RowOf[T]()) of a struct T that does not map,
// fails it too. A column-level mismatch, such as a field whose type does
// not decode its column's, needs the columns: compile the mapping, or use
// DecodeRow or DecodeStreamRow. CheckMapping returns nil for a custom ParamEncoder,
// RowDecoder, StreamRowDecoder, Encoder, Decoder or StreamDecoder, whose
// errors only its Compile or CheckType knows, and a ValidationError for nil
// or a value that has neither a Compile nor a CheckType method.
func CheckMapping(m any) error {
	if c, ok := m.(interface{ deferredErr() error }); ok {
		return c.deferredErr()
	}
	if m != nil {
		t := reflect.TypeOf(m)
		if _, ok := t.MethodByName("Compile"); ok {
			return nil
		}
		if _, ok := t.MethodByName("CheckType"); ok {
			return nil
		}
	}
	return typeValidation("mapping", "%s is not a ParamEncoder, RowDecoder, StreamRowDecoder or codec", typeName(m))
}

// checkNested is CheckMapping of a wrapped mapping, nil for an opaque one.
func checkNested(m any) error {
	if c, ok := m.(interface{ deferredErr() error }); ok {
		return c.deferredErr()
	}
	return nil
}

func typeName(v any) string {
	if v == nil {
		return "nil"
	}
	return fmt.Sprintf("%T", v)
}

func (c paramsCodec[P]) deferredErr() error {
	if c.err != nil {
		return c.err
	}
	return checkEach(len(c.fields), func(i int) any { return c.fields[i] })
}
func (c rowCodec[R]) deferredErr() error {
	if c.err != nil {
		return c.err
	}
	return checkEach(len(c.fields), func(i int) any { return c.fields[i] })
}
func (c streamRowsCodec[R]) deferredErr() error {
	if c.err != nil {
		return c.err
	}
	return checkEach(len(c.fields), func(i int) any {
		if c.fields[i] == nil {
			return nil
		}
		return c.fields[i].decoder
	})
}

// checkEach is checkNested of n fields, reporting every one that fails
// (see MappingError) or the first error that is not a CodecError.
func checkEach(n int, field func(int) any) error {
	var problems mappingProblems
	for i := range n {
		if err := checkNested(field(i)); err != nil {
			if err := problems.add(err); err != nil {
				return err
			}
		}
	}
	return problems.err()
}
func (f outputField[R, V]) deferredErr() error { return checkNested(f.codec) }
func (f erasedColumn[R]) deferredErr() error   { return checkNested(f.inner) }
func (f erasedParam[P]) deferredErr() error    { return checkNested(f.inner) }
func (f nullZeroField[R]) deferredErr() error  { return checkNested(f.OutputField) }
func (f nilUnsetField[P]) deferredErr() error  { return checkNested(f.InputField) }
func (c recordEncoder[T]) deferredErr() error {
	if c.optErr != nil {
		return c.optErr
	}
	return checkNested(c.codec)
}
func (c recordDecoder[T]) deferredErr() error {
	if c.optErr != nil {
		return c.optErr
	}
	return checkNested(c.codec)
}
func (c recordCodec[T]) deferredErr() error {
	if err := c.recordEncoder.deferredErr(); err != nil {
		return err
	}
	return c.recordDecoder.deferredErr()
}
func (c streamRecordCodec[R]) deferredErr() error {
	if c.optErr != nil {
		return c.optErr
	}
	return checkNested(c.decoder)
}
func (s Statement[P, R]) deferredErr() error {
	if err := checkNested(s.Params); err != nil {
		return err
	}
	return checkNested(s.Rows)
}
func (s StreamStatement[P, R]) deferredErr() error {
	if err := checkNested(s.Params); err != nil {
		return err
	}
	return checkNested(s.Rows)
}
func (c singleColumnRows[T]) deferredErr() error {
	return checkNested(c.decoder)
}
func (f inputField[P, V]) deferredErr() error { return checkNested(f.codec) }
func (c casRows[R]) deferredErr() error {
	if c.decoder == nil {
		return nil
	}
	return checkNested(c.decoder)
}
func (c pairedRows[A, B]) deferredErr() error {
	if err := checkNested(c.a); err != nil {
		return err
	}
	return checkNested(c.b)
}
func (c pairedParams[A, B]) deferredErr() error {
	if err := checkNested(c.a); err != nil {
		return err
	}
	return checkNested(c.b)
}
func (c mappedRows[A, B]) deferredErr() error   { return checkNested(c.codec) }
func (c mappedParams[A, B]) deferredErr() error { return checkNested(c.codec) }
