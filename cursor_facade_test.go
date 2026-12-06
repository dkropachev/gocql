// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql

import (
	"context"
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/execopt"
)

// wantColumns fails t unless columns are exactly the named columns of
// ks.tbl with the given types.
func wantColumns(t *testing.T, what string, columns cql.Columns, want ...cql.ColumnSpec) {
	t.Helper()
	if columns.Len() != len(want) {
		t.Fatalf("%s: %d columns, want %d", what, columns.Len(), len(want))
	}
	for i, w := range want {
		got, _ := columns.At(i)
		if got.Keyspace != w.Keyspace || got.Table != w.Table || got.Name != w.Name || !got.Type.Equal(w.Type) {
			t.Fatalf("%s: column %d = %s.%s.%s %s, want %s.%s.%s %s", what, i, got.Keyspace, got.Table, got.Name, got.Type, w.Keyspace, w.Table, w.Name, w.Type)
		}
	}
}

var (
	gridKeyColumn   = cql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "k", Type: cql.IntType}
	gridValueColumn = cql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "value", Type: cql.BlobType}
)

// TestCursorColumns checks that Rows, Page and RowStream report the result
// metadata of the page they read, and PreparedStream the metadata it was
// prepared with.
func TestCursorColumns(t *testing.T) {
	f := newLifetimeFixture(t)
	t.Run("Rows", func(t *testing.T) {
		rows, err := f.p.Run(f.ctx, gridKey, f.options)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = rows.Close() }()
		var dst []byte
		if !rows.NextInto(&dst) {
			t.Fatal(rows.Err())
		}
		wantColumns(t, "Rows.Columns", rows.Columns(), gridValueColumn)
	})
	t.Run("Page", func(t *testing.T) {
		page, err := f.p.RunPage(f.ctx, gridKey, cql.PageState{}, f.options)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = page.Close() }()
		wantColumns(t, "Page.Columns", page.Columns(), gridValueColumn)
	})
	t.Run("RowStream", func(t *testing.T) {
		q, err := f.ps.Worker(execopt.StreamOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer q.Close()
		stream, err := q.Run(f.ctx, gridKey)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = stream.Close() }()
		dst := make([]byte, 0, 16)
		if !stream.NextInto(&dst) {
			t.Fatal(stream.Err())
		}
		wantColumns(t, "RowStream.Columns", stream.Columns(), gridValueColumn)
	})
	t.Run("PreparedStream", func(t *testing.T) {
		wantColumns(t, "PreparedStream.BindMarkers", f.ps.BindMarkers(), gridKeyColumn)
		wantColumns(t, "PreparedStream.Columns", f.ps.Columns(), gridValueColumn)
		info := f.ps.Info()
		if info.Keyspace != "ks" || info.Table != "tbl" {
			t.Fatalf("PreparedStream.Info = %+v, want the statement's table ks.tbl", info)
		}
		if s := f.ps.Statement(); s.CQL != gridSelect().CQL || s.Rows == nil || s.Params == nil {
			t.Fatalf("PreparedStream.Statement = %+v, want the statement prepared", s)
		}
	})
}

// casBatchRowsBody is a v4 ROWS result of [applied] and a blob value, one
// row per value, none of them applied.
func casBatchRowsBody(values ...string) []byte {
	b := binary.BigEndian.AppendUint32(nil, 2)
	b = binary.BigEndian.AppendUint32(b, 1) // global table spec
	b = binary.BigEndian.AppendUint32(b, 2)
	for _, name := range []string{"ks", "tbl"} {
		b = binary.BigEndian.AppendUint16(b, uint16(len(name)))
		b = append(b, name...)
	}
	for _, column := range []struct {
		name string
		kind cql.Kind
	}{{"[applied]", cql.KindBoolean}, {"value", cql.KindBlob}} {
		b = binary.BigEndian.AppendUint16(b, uint16(len(column.name)))
		b = append(b, column.name...)
		b = binary.BigEndian.AppendUint16(b, uint16(column.kind))
	}
	b = binary.BigEndian.AppendUint32(b, uint32(len(values)))
	for _, value := range values {
		b = binary.BigEndian.AppendUint32(b, 1)
		b = append(b, 0)
		b = binary.BigEndian.AppendUint32(b, uint32(len(value)))
		b = append(b, value...)
	}
	return b
}

// TestCASBatchRows reads the rows of a conditional batch that did not apply:
// their metadata, an owned Clone and a Retain lease outlive Close, and Result
// reports the execution.
func TestCASBatchRows(t *testing.T) {
	s, _, peers := runtimeTestSession(t, 1)
	srv := newGridServer(t, peers[0], func(r gridRequest) []byte {
		if r.batch {
			return typedTestResponse(t, 4, r.stream, casBatchRowsBody("first", "second"))
		}
		return gridError(t, r.stream, 0)
	})
	defer srv.stop(t, peers[0])
	defer func() { _ = s.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	update, err := s.Prepare(ctx, gridUpdate(cql.ConditionalStatement))
	if err != nil {
		t.Fatal(err)
	}
	var batch Batch
	for range 2 {
		if err := batch.Add(update, gridKey); err != nil {
			t.Fatal(err)
		}
	}
	if batch.Len() != 2 || batch.Size() == 0 {
		t.Fatalf("batch of 2 members: Len %d, Size %d", batch.Len(), batch.Size())
	}
	rows, err := batch.RunConditional(ctx, cql.CASRows(cql.OneColumn(cql.BytesViewCodec)), execopt.CompiledOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	wantColumns(t, "CASBatchRows.Columns", rows.Columns(),
		cql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "[applied]", Type: cql.BooleanType}, gridValueColumn)
	var dst cql.CASRow[cql.Bytes]
	if !rows.NextInto(&dst) {
		t.Fatal(rows.Err())
	}
	if dst.Applied || !dst.Previous.Set || string(ownedBytesForTest(dst.Previous.Value)) != "first" {
		t.Fatalf("first row = %+v", dst)
	}
	cloned, err := rows.CloneRow()
	if err != nil {
		t.Fatal(err)
	}
	lease, err := rows.Retain()
	if err != nil {
		t.Fatal(err)
	}
	var second, end cql.CASRow[cql.Bytes]
	if !rows.NextInto(&second) || rows.NextInto(&end) {
		t.Fatal("want exactly two rows", rows.Err())
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	if info := rows.Result(); info.FetchedRows != 2 || info.Attempts != 1 || info.HostID != (cql.UUID{15: 1}) {
		t.Fatalf("Result = %+v, want two rows from one attempt on the fake node", info)
	}
	if cloned.Applied || !cloned.Previous.Set || string(ownedBytesForTest(cloned.Previous.Value)) != "first" {
		t.Fatalf("Clone = %+v, want the first row", cloned)
	}
	// The lease keeps the page, and so the borrowed second row, alive after
	// Close; the clone owns its bytes.
	if b, err := second.Previous.Value.Copy(); err != nil || string(b) != "second" {
		t.Fatalf("retained row = %q, %v", b, err)
	}
	lease.Close()
	if _, err := second.Previous.Value.Copy(); !errors.Is(err, cql.ErrReleased) {
		t.Fatalf("borrowed row after the lease closed: %v, want cql.ErrReleased", err)
	}
	if string(ownedBytesForTest(cloned.Previous.Value)) != "first" {
		t.Fatal("the cloned row borrowed the released page")
	}
	// NextInto reported the end before Close, so Applied still answers.
	if applied, err := rows.Applied(); err != nil || applied {
		t.Fatalf("Applied = %v, %v; want a batch that did not apply", applied, err)
	}
	if sent := srv.sent(); len(sent) != 1 || !sent[0].batch {
		t.Fatalf("sent %+v, want one BATCH", sent)
	}
}

// TestCursorAll reads Rows, a Page and CASBatchRows through All: Rows
// fetches every page, a Page stops at its own and keeps its State, and
// CASBatchRows still answers Applied once the loop ran to the end.
func TestCursorAll(t *testing.T) {
	t.Run("Rows", func(t *testing.T) {
		f := newLifetimeFixture(t)
		rows, err := f.p.Run(f.ctx, gridKey, f.options)
		if err != nil {
			t.Fatal(err)
		}
		var got string
		for row, err := range rows.All(nil) {
			if err != nil {
				t.Fatal(err)
			}
			got += string(*row)
		}
		if got != "abc" {
			t.Fatalf("Rows.All = %q, want every page's rows", got)
		}
		if err := rows.Close(); err != nil {
			t.Fatalf("Close after All = %v", err)
		}
	})
	t.Run("Page", func(t *testing.T) {
		f := newLifetimeFixture(t)
		page, err := f.p.RunPage(f.ctx, gridKey, cql.PageState{}, f.options)
		if err != nil {
			t.Fatal(err)
		}
		var dst []byte
		var got string
		for row, err := range page.All(&dst) {
			if err != nil {
				t.Fatal(err)
			}
			if row != &dst {
				t.Fatal("Page.All did not yield dst")
			}
			got += string(*row)
		}
		if got != "ab" {
			t.Fatalf("Page.All = %q, want the first page's rows", got)
		}
		if page.State().Complete() {
			t.Fatal("the page's State is complete, want a state to resume from")
		}
	})
	t.Run("CASBatchRows", func(t *testing.T) {
		s, _, peers := runtimeTestSession(t, 1)
		srv := newGridServer(t, peers[0], func(r gridRequest) []byte {
			return typedTestResponse(t, 4, r.stream, casBatchRowsBody("first", "second"))
		})
		defer srv.stop(t, peers[0])
		defer func() { _ = s.Close() }()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		update, err := s.Prepare(ctx, gridUpdate(cql.ConditionalStatement))
		if err != nil {
			t.Fatal(err)
		}
		var batch Batch
		for range 2 {
			if err := batch.Add(update, gridKey); err != nil {
				t.Fatal(err)
			}
		}
		rows, err := batch.RunConditional(ctx, cql.CASRows(cql.OneColumn(cql.BytesViewCodec)), execopt.CompiledOptions{})
		if err != nil {
			t.Fatal(err)
		}
		var got string
		for row, err := range rows.All(nil) {
			if err != nil {
				t.Fatal(err)
			}
			if row.Applied {
				t.Fatalf("row %+v applied", row)
			}
			got += string(ownedBytesForTest(row.Previous.Value)) + ","
		}
		if got != "first,second," {
			t.Fatalf("CASBatchRows.All = %q", got)
		}
		if applied, err := rows.Applied(); err != nil || applied {
			t.Fatalf("Applied after All = %v, %v; want a batch that did not apply", applied, err)
		}
	})
}

// TestCollect gathers the rows of a sequence, copying each yielded row, and
// stops at the first error with the rows read before it, or at a row yielded
// through the same pointer as the one before it, as All with a dst yields.
func TestCollect(t *testing.T) {
	seq := func(n int, fail error) func(func(*int, error) bool) {
		return func(yield func(*int, error) bool) {
			for i := range n {
				if !yield(&i, nil) {
					return
				}
			}
			if fail != nil {
				yield(nil, fail)
			}
		}
	}
	got, err := Collect(seq(3, nil))
	if err != nil || len(got) != 3 || got[0] != 0 || got[2] != 2 {
		t.Fatalf("Collect = %v, %v; want [0 1 2]", got, err)
	}
	boom := errors.New("boom")
	got, err = Collect(seq(2, boom))
	if !errors.Is(err, boom) || len(got) != 2 {
		t.Fatalf("Collect with an error = %v, %v; want [0 1] and boom", got, err)
	}
	if got, err = Collect(seq(0, nil)); err != nil || got != nil {
		t.Fatalf("Collect of nothing = %v, %v; want nil", got, err)
	}
	shared := func(yield func(*int, error) bool) {
		var dst int
		for i := range 3 {
			dst = i
			if !yield(&dst, nil) {
				return
			}
		}
	}
	got, err = Collect(shared)
	var v *cql.ValidationError
	if !errors.As(err, &v) || v.Field != "dst" || len(got) != 1 || got[0] != 0 {
		t.Fatalf("Collect through one destination = %v, %v; want [0] and a dst cql.ValidationError", got, err)
	}
	// One row has no row before it to compare, so a shared dst goes unnoticed.
	one := func(yield func(*int, error) bool) {
		var dst int
		yield(&dst, nil)
	}
	if got, err = Collect(one); err != nil || len(got) != 1 {
		t.Fatalf("Collect of one row through a destination = %v, %v; want one row and no error", got, err)
	}
	// Values of a zero-size row may share an address without aliasing.
	empty := func(yield func(*cql.EmptyRow, error) bool) {
		var row cql.EmptyRow
		for range 3 {
			if !yield(&row, nil) {
				return
			}
		}
	}
	if rows, err := Collect(empty); err != nil || len(rows) != 3 {
		t.Fatalf("Collect of empty rows = %d rows, %v; want 3", len(rows), err)
	}
}
