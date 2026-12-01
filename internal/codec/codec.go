// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

// Package codec is the engine's entry to package cql's codec runtime: the
// parameter writers, row readers and plan checks the engine drives but users
// never call. cql registers the implementations in internal/link from its
// init, which runs before this package's variables are initialized, because
// this package imports cql.
package codec

import (
	"net/netip"
	"reflect"
	"unsafe"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/cqltype"
	"github.com/scylladb/gocql/v2/internal/link"
	"github.com/scylladb/gocql/v2/internal/wire"
)

var (
	newParamWriter          = link.Get[func(*wire.Builder, cql.Columns, bool) *cql.ParamWriter](link.NewParamWriter)
	resetParamWriter        = link.Get[func(*cql.ParamWriter, *wire.Builder, cql.Columns, bool)](link.ResetParamWriter)
	finishParamWriter       = link.Get[func(*cql.ParamWriter) error](link.FinishParamWriter)
	captureParamCells       = link.Get[func(*cql.ParamWriter, unsafe.Pointer, int)](link.CaptureParamCells)
	paramCellType           = link.Get[func() reflect.Type](link.ParamCellType)
	setParamOwnership       = link.Get[func(*cql.ParamWriter, bool)](link.SetParamOwnership)
	readValue               = link.Get[func(*wire.Cursor, cql.DataType, *wire.Lease, bool) (cql.ValueReader, error)](link.ReadValue)
	newValueReader          = link.Get[func(cql.DataType, cql.CellState, wire.Chain, *wire.Lease) cql.ValueReader](link.NewValueReader)
	rowReaderFromCursor     = link.Get[func(cql.Columns, *wire.Cursor, *wire.Lease) cql.RowReader](link.RowReaderFromCursor)
	newRowReader            = link.Get[func(cql.Columns, wire.Chain, *wire.Lease) *cql.RowReader](link.NewRowReader)
	finishRowReader         = link.Get[func(*cql.RowReader) error](link.FinishRowReader)
	beginStreamRow          = link.Get[func(*cql.StreamRowReader)](link.BeginStreamRow)
	finishStreamRow         = link.Get[func(*cql.StreamRowReader) error](link.FinishStreamRow)
	newStreamRowReader      = link.Get[func(cql.Columns, *wire.Stream, *cql.StreamRowReader) (*cql.StreamRowReader, error)](link.NewStreamRowReader)
	streamReaderBytes       = link.Get[func(*cql.StreamRowReader) int64](link.StreamReaderStorageBytes)
	detachRow               = link.Get[func(any, any) bool](link.DetachRow)
	managesRowDestination   = link.Get[func(any) bool](link.ManagesRowDestination)
	preservesRowDestination = link.Get[func(any) bool](link.PreservesRowDestination)
	conditionalRows         = link.Get[func(any) bool](link.ConditionalRows)
	dynamicParams           = link.Get[func(any) bool](link.DynamicParams)
	builtinCodec            = link.Get[func(reflect.Type) any](link.BuiltinCodec)
	repeatedMarkers         = link.Get[func(any, cql.Columns) error](link.RepeatedMarkers)
	inferBindMarkers        = link.Get[func(any, bool) (cql.Columns, bool, error)](link.InferBindMarkers)
	cloneResult             = link.Get[func(cql.Result) cql.Result](link.CloneResult)
	mergeResult             = link.Get[func(cql.Result, cql.Result) cql.Result](link.MergeResult)
	addWarnings             = link.Get[func(cql.Result, []string) cql.Result](link.ResultAddWarnings)
	addCQLTrace             = link.Get[func(cql.Result, cql.CQLTraceRef) cql.Result](link.ResultAddCQLTrace)
	addCustomPayload        = link.Get[func(cql.Result, cql.PayloadEntry) cql.Result](link.ResultAddCustomPayload)
	setDiagnostics          = link.Get[func(cql.Result, []string, []cql.CQLTraceRef, []cql.PayloadEntry) cql.Result](link.ResultSetDiagnostics)
)

// ParamCell is where one encoded parameter landed in a writer's buffer.
type ParamCell struct {
	Start, End int64
	State      cql.CellState
}

// NewParamWriter returns a writer that encodes parameters for columns into
// builder.
func NewParamWriter(builder *wire.Builder, columns cql.Columns, allowUnset bool) *cql.ParamWriter {
	return newParamWriter(builder, columns, allowUnset)
}

// ResetParamWriter prepares w for another statement, keeping its storage.
func ResetParamWriter(w *cql.ParamWriter, builder *wire.Builder, columns cql.Columns, allowUnset bool) {
	resetParamWriter(w, builder, columns, allowUnset)
}

// FinishParamWriter checks that every column was written.
func FinishParamWriter(w *cql.ParamWriter) error { return finishParamWriter(w) }

// CaptureParamCells makes w record where each column's value lands, one cell
// per column.
func CaptureParamCells(w *cql.ParamWriter, cells []ParamCell) {
	// unsafe: ParamCell mirrors cql's paramCell (TestParamCellLayout), and
	// w keeps a typed slice of cells' array, so the array stays reachable.
	captureParamCells(w, unsafe.Pointer(unsafe.SliceData(cells)), len(cells))
}

// SetParamOwnership tells w whether the values it borrows are owned by the
// statement, so it need not copy them.
func SetParamOwnership(w *cql.ParamWriter, owned bool) { setParamOwnership(w, owned) }

// ReadValue reads one framed value of typ from cursor.
func ReadValue(cursor *wire.Cursor, typ cql.DataType, lease *wire.Lease, allowUnset bool) (cql.ValueReader, error) {
	return readValue(cursor, typ, lease, allowUnset)
}

// NewValueReader returns a reader over one value's body.
func NewValueReader(typ cql.DataType, state cql.CellState, body wire.Chain, lease *wire.Lease) cql.ValueReader {
	return newValueReader(typ, state, body, lease)
}

// RowReaderFromCursor returns a reader over the row at cursor.
func RowReaderFromCursor(columns cql.Columns, cursor *wire.Cursor, lease *wire.Lease) cql.RowReader {
	return rowReaderFromCursor(columns, cursor, lease)
}

// NewRowReader returns a reader over a row body.
func NewRowReader(columns cql.Columns, body wire.Chain, lease *wire.Lease) *cql.RowReader {
	return newRowReader(columns, body, lease)
}

// FinishRowReader checks that the row's columns were all consumed.
func FinishRowReader(r *cql.RowReader) error { return finishRowReader(r) }

// BeginStreamRow starts the next row of r.
func BeginStreamRow(r *cql.StreamRowReader) { beginStreamRow(r) }

// FinishStreamRow checks that the row's columns were all read or skipped.
func FinishStreamRow(r *cql.StreamRowReader) error { return finishStreamRow(r) }

// NewStreamRowReader returns a streaming reader over scope's rows.
func NewStreamRowReader(columns cql.Columns, scope *wire.Stream) (*cql.StreamRowReader, error) {
	return newStreamRowReader(columns, scope, nil)
}

// NewStreamRowReaderReusingValidation is NewStreamRowReader that shares the
// validation plans of prior, a reader of a preceding page whose columns share
// their backing storage with columns.
func NewStreamRowReaderReusingValidation(columns cql.Columns, scope *wire.Stream, prior *cql.StreamRowReader) (*cql.StreamRowReader, error) {
	return newStreamRowReader(columns, scope, prior)
}

// StreamReaderWorkingStorageBytes reports the working storage r holds.
func StreamReaderWorkingStorageBytes(r *cql.StreamRowReader) int64 { return streamReaderBytes(r) }

// CheckRepeatedMarkers rejects encoder, when it is a built-in mapping by
// name, such as ParamsOf, binding one field to two of markers that share a
// name, as the server names a statement's ? markers after their columns.
func CheckRepeatedMarkers[P any](encoder cql.ParamEncoder[P], markers cql.Columns) error {
	return repeatedMarkers(encoder, markers)
}

// InferBindMarkers returns the bind markers of an unprepared execution of
// encoder, a built-in positional mapping such as cql.OneParam or cql.OneParamOf,
// from its fields' default CQL types; with byName, a mapping by name such as
// cql.ParamsOf infers one marker per field, named after it, for a request
// that sends its values with their names. It reports false for an encoder
// that cannot infer them, and a cql.ValidationError for a mapping it
// rejects.
func InferBindMarkers[P any](encoder cql.ParamEncoder[P], byName bool) (cql.Columns, bool, error) {
	return inferBindMarkers(encoder, byName)
}

// CompileParams compiles encoder's plan for columns.
func CompileParams[P any](encoder cql.ParamEncoder[P], columns cql.Columns) (cql.CompiledParams[P], error) {
	if encoder == nil {
		return nil, cqltype.TypeValidation("encoder", "nil parameter encoder")
	}
	plan, err := encoder.Compile(columns)
	if err == nil && plan == nil {
		err = cqltype.TypeValidation("encoder", "Compile returned a nil parameter plan")
	}
	return plan, err
}

// CompileRow compiles decoder's plan for columns.
func CompileRow[R any](decoder cql.RowDecoder[R], columns cql.Columns) (cql.CompiledRow[R], error) {
	if decoder == nil {
		return nil, cqltype.TypeValidation("decoder", "nil row decoder")
	}
	plan, err := decoder.Compile(columns)
	if err == nil && plan == nil {
		err = cqltype.TypeValidation("decoder", "Compile returned a nil row plan")
	}
	return plan, err
}

// DetachRow makes the fields of the row at dst independent of the response
// before its page is released. Built-in plans detach only borrowed fields and
// keep owned buffers; other plans use the Clone of decoder, which compiled
// plan.
func DetachRow[R any](plan cql.CompiledRow[R], decoder cql.RowDecoder[R], dst *R) {
	if !detachRow(plan, dst) {
		*dst = decoder.Clone(*dst)
	}
}

// ManagedRowDestination marks an engine row plan whose DecodeInto overwrites
// the whole destination. Embed it in such a plan.
type ManagedRowDestination struct{}

func (ManagedRowDestination) managesRowDestination() {}

// ManagesRowDestination reports whether plan clears, or resets, the whole
// destination itself before decoding a row: a built-in plan of package cql or
// an engine plan that embeds ManagedRowDestination.
func ManagesRowDestination[R any](plan cql.CompiledRow[R]) bool {
	if _, ok := plan.(interface{ managesRowDestination() }); ok {
		return true
	}
	return managesRowDestination(plan)
}

// PreservesRowDestination reports whether plan resets the destination with a
// caller's reset function, which may keep owned slices.
func PreservesRowDestination[R any](plan cql.CompiledRow[R]) bool {
	return preservesRowDestination(plan)
}

// ConditionalRows reports whether decoder is a cql.CASRows decoder, which
// decodes a conditional statement's result.
func ConditionalRows(decoder any) bool { return conditionalRows(decoder) }

// DynamicParams reports whether encoder is cql.DynamicParams. It checks the
// encoder's type, so it does not depend on what the variable now holds.
func DynamicParams(encoder any) bool { return dynamicParams(encoder) }

// The driver's own copies of package cql's predeclared values. The engine
// reads these, never the exported variables, which an application may
// reassign.
var (
	// CASApplied is cql.CASApplied.
	CASApplied = link.Get[func() cql.RowDecoder[cql.CASResult[cql.EmptyRow]]](link.CASApplied)()
	// Bool is cql.BoolCodec.
	Bool = builtin[bool]()
	// Int32 is cql.Int32Codec.
	Int32 = builtin[int32]()
	// Float64 is cql.Float64Codec.
	Float64 = builtin[float64]()
	// String is cql.StringCodec.
	String = builtin[string]()
	// TextView is cql.TextViewCodec.
	TextView = builtin[cql.Text]()
	// BytesView is cql.BytesViewCodec.
	BytesView = builtin[cql.Bytes]()
	// UUID is cql.UUIDCodec.
	UUID = builtin[cql.UUID]()
	// TimeUUID is cql.TimeUUIDCodec.
	TimeUUID = builtin[cql.TimeUUID]()
	// Inet is cql.AddrCodec.
	Inet = builtin[netip.Addr]()
	// Timestamp is cql.TimestampCodec.
	Timestamp = builtin[cql.Timestamp]()
	// Dynamic is cql.ValueCodec.
	Dynamic = builtin[cql.Value]()
)

// The driver's own copies of package cql's predeclared scalar types.
var (
	// BlobType is cql.BlobType.
	BlobType = scalarType(cql.KindBlob)
	// TextType is cql.TextType.
	TextType = scalarType(cql.KindText)
	// UUIDType is cql.UUIDType.
	UUIDType = scalarType(cql.KindUUID)
)

// builtin returns the driver's own copy of cql's predeclared codec for T.
func builtin[T any]() cql.Codec[T] {
	c, ok := builtinCodec(reflect.TypeFor[T]()).(cql.Codec[T])
	if !ok {
		panic("gocql: no built-in codec for " + reflect.TypeFor[T]().String())
	}
	return c
}

// scalarType returns cql.ScalarType(kind), which is valid for a scalar kind.
func scalarType(kind cql.Kind) cql.DataType {
	t := cql.ScalarType(kind)
	if err := t.Err(); err != nil {
		panic(err)
	}
	return t
}

// CloneResult returns a copy of result that shares nothing mutable with it.
func CloneResult(result cql.Result) cql.Result { return cloneResult(result) }

// MergeResult adds src's counters and diagnostics to dst.
func MergeResult(dst *cql.Result, src cql.Result) { *dst = mergeResult(*dst, src) }

// AddWarnings appends server warnings to r.
func AddWarnings(r *cql.Result, warnings []string) {
	if len(warnings) > 0 {
		*r = addWarnings(*r, warnings)
	}
}

// AddCQLTrace appends a CQL trace reference to r.
func AddCQLTrace(r *cql.Result, trace cql.CQLTraceRef) { *r = addCQLTrace(*r, trace) }

// AddCustomPayload appends a custom payload entry to r.
func AddCustomPayload(r *cql.Result, entry cql.PayloadEntry) { *r = addCustomPayload(*r, entry) }

// SetDiagnostics replaces r's warnings, traces and custom payload, taking
// ownership of the slices.
func SetDiagnostics(r *cql.Result, warnings []string, traces []cql.CQLTraceRef, payload []cql.PayloadEntry) {
	*r = setDiagnostics(*r, warnings, traces, payload)
}
