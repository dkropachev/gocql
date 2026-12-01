// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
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
	specs := make([]ColumnSpec, len(columns))
	values := make([]Value, len(columns))
	for i, c := range columns {
		if untypedMarker(c.Value) || c.Value.State() == CellUnset {
			return row, typeValidation("column", "column %d (%s) is %v without a type; build a typed NULL with NullValueOf(TextType)", i, c.Name, c.Value.State())
		}
		specs[i] = ColumnSpec{Name: c.Name, Type: c.Value.Type()}
		values[i] = c.Value
	}
	cols := NewColumns(specs...)
	plan, err := dec.Compile(cols)
	if err != nil {
		return row, err
	}
	if plan == nil {
		return row, typeValidation("decoder", "Compile returned a nil row plan")
	}
	params, err := DynamicParams.Compile(cols)
	if err != nil {
		return row, err
	}
	builder := wire.NewBuilder(0)
	w := newParamWriter(builder, cols, false)
	if err := params.Encode(w, values); err != nil {
		return row, err
	}
	if err := finishParamWriter(w); err != nil {
		return row, err
	}
	body, err := builder.Freeze()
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
// It looks inside the package's wrappers, CASRows, PairRows, PairParams,
// ConvertRows and ConvertParams, and reports the error OneColumnOf or
// OneParamOf deferred for a type it cannot map, and, given a codec CodecOf
// returned, the error CodecOf deferred. A column-level mismatch,
// such as a field whose type does not decode its column's, needs the
// columns: compile the mapping, or use DecodeRow. CheckMapping returns nil
// for a mapping built from explicit fields, such as Row or Params, for
// a custom ParamEncoder, RowDecoder or StreamRowDecoder, whose errors only
// its Compile knows, and for any other Encoder or Decoder, whose errors
// only its CheckType knows, and a ValidationError for nil or a value that
// has neither a Compile nor a CheckType method.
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
	for _, f := range c.fields {
		if err := checkNested(f); err != nil {
			return err
		}
	}
	return nil
}
func (c rowCodec[R]) deferredErr() error        { return c.err }
func (c streamRowsCodec[R]) deferredErr() error { return c.err }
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
