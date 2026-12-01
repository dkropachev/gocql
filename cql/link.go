// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"net/netip"
	"reflect"
	"unsafe"

	"github.com/scylladb/gocql/v2/internal/link"
	"github.com/scylladb/gocql/v2/internal/structmap"
)

// The engine drives the codec runtime through internal/link; see package
// internal/codec, which calls these.
func init() {
	link.Set(link.NewParamWriter, newParamWriter)
	link.Set(link.ResetParamWriter, resetParamWriter)
	link.Set(link.FinishParamWriter, finishParamWriter)
	// unsafe: cells is the first of n internal/codec.ParamCell values, which
	// mirror paramCell (internal/codec's TestParamCellLayout checks the
	// layout). The slice keeps the engine's array reachable while w holds it.
	link.Set(link.CaptureParamCells, func(w *ParamWriter, cells unsafe.Pointer, n int) {
		captureParamCells(w, unsafe.Slice((*paramCell)(cells), n))
	})
	link.Set(link.ParamCellType, func() reflect.Type { return reflect.TypeFor[paramCell]() })
	link.Set(link.SetParamOwnership, setParamOwnership)
	link.Set(link.ReadValue, readValue)
	link.Set(link.EncodeDynamicBorrowed, func(typ DataType, v Value) (Bytes, CellState, error) {
		encoded, err := encodeValueBorrowed(typ, ValueCodec, v)
		return encoded.body, encoded.state, err
	})
	link.Set(link.NewValueReader, valueReaderFromLease)
	link.Set(link.RowReaderFromCursor, rowReaderFromCursor)
	link.Set(link.NewRowReader, newRowReader)
	link.Set(link.FinishRowReader, finishRowReader)
	link.Set(link.BeginStreamRow, beginStreamRow)
	link.Set(link.FinishStreamRow, (*StreamRowReader).requireEnd)
	link.Set(link.NewStreamRowReader, newStreamRowReaderReusingValidation)
	link.Set(link.StreamReaderStorageBytes, streamReaderWorkingStorageBytes)
	link.Set(link.DetachRow, func(plan any, dst any) bool {
		p, ok := plan.(interface{ detachRowAt(any) })
		if ok {
			p.detachRowAt(dst)
		}
		return ok
	})
	link.Set(link.ManagesRowDestination, func(plan any) bool {
		_, ok := plan.(rowDestinationManager)
		return ok
	})
	link.Set(link.RepeatedMarkers, func(encoder any, markers Columns) error {
		if c, ok := encoder.(interface{ repeatedMarkers(Columns) error }); ok {
			return c.repeatedMarkers(markers)
		}
		return nil
	})
	link.Set(link.InferBindMarkers, inferBindMarkers)
	link.Set(link.ConditionalRows, func(decoder any) bool {
		_, ok := decoder.(interface{ conditionalRows() })
		return ok
	})
	link.Set(link.DynamicParams, func(encoder any) bool {
		_, ok := encoder.(interface{ dynamicParams() })
		return ok
	})
	link.Set(link.CASApplied, func() RowDecoder[CASResult[EmptyRow]] { return casApplied })
	link.Set(link.BuiltinCodec, func(t reflect.Type) any { return builtinCodecs[t] })
	link.Set(link.PreservesRowDestination, func(plan any) bool {
		p, ok := plan.(interface{ preserveDestination() bool })
		return ok && p.preserveDestination()
	})
	link.Set(link.BuiltinFieldTypes, func(stream bool) []structmap.BuiltinFieldType {
		if stream {
			return streamBuiltinFieldTypes()
		}
		return builtinFieldTypes()
	})
	link.Set(link.CloneResult, cloneResult)
	link.Set(link.MergeResult, func(dst, src Result) Result { mergeResult(&dst, src); return dst })
	link.Set(link.ResultAddWarnings, func(r Result, warnings []string) Result { r.addWarnings(warnings...); return r })
	link.Set(link.ResultAddCQLTrace, func(r Result, trace CQLTraceRef) Result { r.addCQLTraces(trace); return r })
	link.Set(link.ResultAddCustomPayload, func(r Result, entry PayloadEntry) Result { r.addCustomPayload(entry); return r })
	link.Set(link.ResultSetDiagnostics, func(r Result, warnings []string, traces []CQLTraceRef, payload []PayloadEntry) Result {
		r.setDiagnostics(warnings, traces, payload)
		return r
	})
}

// builtinBool is the driver's own BoolCodec, which CASRows reads.
var builtinBool = BoolCodec

// builtinCodecs holds the driver's own copies of the predeclared codecs the
// engine reads, keyed by Go type. They are taken when this package is
// initialized, before any package that imports it runs, so reassigning a
// codec variable does not change the driver.
var builtinCodecs = map[reflect.Type]any{
	reflect.TypeFor[bool]():       BoolCodec,
	reflect.TypeFor[int32]():      Int32Codec,
	reflect.TypeFor[float64]():    Float64Codec,
	reflect.TypeFor[string]():     StringCodec,
	reflect.TypeFor[Text]():       TextViewCodec,
	reflect.TypeFor[Bytes]():      BytesViewCodec,
	reflect.TypeFor[UUID]():       UUIDCodec,
	reflect.TypeFor[TimeUUID]():   TimeUUIDCodec,
	reflect.TypeFor[netip.Addr](): AddrCodec,
	reflect.TypeFor[Timestamp]():  TimestampCodec,
	reflect.TypeFor[Value]():      ValueCodec,
}
