// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import "testing"

// TestStatementConstructors checks that NewStatement, Select and Write infer
// their type arguments from the codecs, NoParams included, and set the kind
// and idempotence each documents, and that WithIdempotent copies.
func TestStatementConstructors(t *testing.T) {
	params := OneParam(Int32Codec)
	rows := OneColumn(StringCodec)

	var s Statement[int32, string] = NewStatement("SELECT v FROM t WHERE k=?", params, rows)
	if s.CQL != "SELECT v FROM t WHERE k=?" || s.Params == nil || s.Rows == nil || s.Idempotent {
		t.Errorf("NewStatement = %+v", s)
	}

	var sel Statement[EmptyParams, string] = Select("SELECT v FROM t", NoParams, rows)
	if sel.Params == nil || sel.Rows == nil || !sel.Idempotent {
		t.Errorf("Select = %+v", sel)
	}

	var w Statement[int32, EmptyRow] = Write("DELETE FROM t WHERE k=?", params)
	if w.Params == nil || w.Rows == nil || w.Idempotent {
		t.Errorf("Write = %+v", w)
	}
	if _, err := w.Rows.Compile(Columns{}); err != nil {
		t.Errorf("Write rows: %v", err)
	}

	if i := w.WithIdempotent(true); !i.Idempotent || w.Idempotent || i.CQL != w.CQL {
		t.Errorf("WithIdempotent = %+v, original %+v", i, w)
	}
	if m := w.WithBindMarkers(ColumnSpec{Name: "k", Type: IntType}); m.BindMarkers.Len() != 1 || w.BindMarkers.Len() != 0 {
		t.Errorf("WithBindMarkers = %+v, original %+v", m, w)
	}
	// Specs copies metadata the driver returned into another statement's
	// markers, and changing the copy leaves the Columns unchanged.
	markers := NewColumns(ColumnSpec{Keyspace: "ks", Table: "t", Name: "k", Type: IntType}, ColumnSpec{Name: "v", Type: TextType})
	if m := w.WithBindMarkers(markers.Specs()...); !m.BindMarkers.Equal(markers) {
		t.Errorf("WithBindMarkers(Specs()) = %+v, want %+v", m.BindMarkers, markers)
	}
	specs := markers.Specs()
	specs[0].Name = "changed"
	if c, _ := markers.At(0); c.Name != "k" {
		t.Errorf("changing Specs() changed the Columns: %+v", c)
	}
	if got := (Columns{}).Specs(); len(got) != 0 {
		t.Errorf("zero Columns Specs() = %+v", got)
	}
	stream := StreamSelect("SELECT v FROM t WHERE k=?", params, StreamOneColumn(StreamInt32))
	// A stream of a SELECT reads rows, so StreamSelect marks it idempotent,
	// as Select does; NewStreamStatement does not, as NewStatement does not.
	if stream.CQL != "SELECT v FROM t WHERE k=?" || stream.Params == nil || stream.Rows == nil || !stream.Idempotent || !stream.selectBuilt {
		t.Errorf("StreamSelect = %+v", stream)
	}
	if i := stream.WithIdempotent(false); i.Idempotent || !stream.Idempotent || !i.selectBuilt {
		t.Errorf("StreamStatement.WithIdempotent = %+v", i)
	}
	if n := NewStreamStatement("UPDATE c SET n = n + 1 WHERE k=?", params, StreamOneColumn(StreamInt32)); n.Idempotent || n.selectBuilt {
		t.Errorf("NewStreamStatement = %+v", n)
	}
	if _, err := NoParams.Compile(Columns{}); err != nil {
		t.Errorf("NoParams: %v", err)
	}
	if _, err := NoParams.Compile(NewColumns(ColumnSpec{Name: "k", Type: IntType})); err == nil {
		t.Error("NoParams compiled against a bind marker")
	}
	// NoParams is the encoder and the value: both infer P = EmptyParams.
	var noParams Statement[EmptyParams, EmptyRow] = Write("TRUNCATE t", NoParams)
	var value EmptyParams = NoParams
	if noParams.Params == nil || value != (EmptyParams{}) {
		t.Errorf("Write with NoParams = %+v", noParams)
	}
}
