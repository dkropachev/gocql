// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package protocol

import (
	"bytes"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/codec"
	"github.com/scylladb/gocql/v2/internal/cqltype"
	frm "github.com/scylladb/gocql/v2/internal/frame"
	"github.com/scylladb/gocql/v2/internal/wire"
)

// TestTypedFrameCustomColumns parses a ROWS result whose columns are custom
// types: an application class, which becomes cql.CustomType with its bytes
// readable as a blob, and the classes of native types and vectors, which keep
// their mapping.
func TestTypedFrameCustomColumns(t *testing.T) {
	const class = "com.example.MyType"
	custom := func(e *TypedEnvelope, name string) {
		e.U16(uint16(cql.KindCustom))
		e.Str(name, false)
	}
	e := NewTypedEnvelope()
	e.U32(frm.ResultKindRows)
	e.U32(uint32(frm.FlagGlobalTableSpec))
	e.U32(3)
	e.Str("ks", false)
	e.Str("t", false)
	e.Str("app", false)
	custom(e, class)
	e.Str("dur", false)
	custom(e, cqltype.ApacheCassandraTypePrefix+"DurationType")
	e.Str("vec", false)
	custom(e, cqltype.ApacheCassandraTypePrefix+"VectorType("+cqltype.ApacheCassandraTypePrefix+"FloatType, 2)")
	e.U32(1) // one row
	e.Bytes([]byte{1, 2, 3}, false)
	e.Bytes([]byte{0, 0, 2}, false)
	e.Bytes([]byte{0, 0, 0, 0, 0x3f, 0x80, 0, 0}, false)
	body, err := e.Freeze()
	if err != nil {
		t.Fatal(err)
	}
	owner := wire.NewLease(body, nil)
	defer owner.Release()
	page, err := protocolSettings(4).ParseTypedResponse(frm.FrameHeader{Version: 0x84, Op: frm.OpResult}, body, owner)
	if err != nil {
		t.Fatal(err)
	}
	want := []cql.DataType{cql.CustomType(class), cql.DurationType, cql.MustParseDataType("vector<float, 2>")}
	if page.Columns.Len() != len(want) {
		t.Fatalf("columns = %d", page.Columns.Len())
	}
	for i, w := range want {
		col, _ := page.Columns.At(i)
		if !col.Type.Equal(w) {
			t.Fatalf("column %d: %s, want %s", i, col.Type, w)
		}
	}
	type row struct {
		App []byte
		Dur cql.Duration
		Vec []float32
	}
	plan, err := codec.CompileRow(cql.MustRowOf[row](), page.Columns)
	if err != nil {
		t.Fatal(err)
	}
	reader := codec.NewRowReader(page.Columns, page.Rows, owner)
	var got row
	if err := plan.DecodeInto(reader, &got); err != nil {
		t.Fatal(err)
	}
	if err := codec.FinishRowReader(reader); err != nil {
		t.Fatal(err)
	}
	if page.RowCount != 1 || !bytes.Equal(got.App, []byte{1, 2, 3}) || got.Dur.Nanoseconds != 1 || len(got.Vec) != 2 || got.Vec[1] != 1 {
		t.Fatalf("row = %+v", got)
	}
}
