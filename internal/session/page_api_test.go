// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session_test

import (
	"context"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/cqltype"
	"github.com/scylladb/gocql/v2/internal/wire"
)

func TestPageAPI(t *testing.T) {
	t.Run("FutureClose", func(t *testing.T) {
		t.Run("RetiresLatePage", func(t *testing.T) {
			future := &pageFuture{InternalDone: make(chan struct{})}
			future.InternalClose()
			released := false
			future.InternalComplete(&responsePage{ResponseData: responseData{Owner: wire.NewLease(wire.Chain{}, func() { released = true })}}, nil)
			if !released {
				t.Fatal("late page leaked")
			}
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			future = &pageFuture{InternalDone: make(chan struct{})}
			if _, err := future.InternalTake(ctx); !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
		})
	})

	t.Run("Lease", func(t *testing.T) {
		t.Run("Clone", func(t *testing.T) {
			typ := cql.BlobType
			columns := cql.NewColumns(cql.ColumnSpec{Name: "v", Type: typ})
			body := append(binary.BigEndian.AppendUint32(nil, 5), []byte("value")...)
			chain, _ := wire.NewChain(wire.Borrow(body))
			released := false
			owner := wire.NewLease(chain, func() { released = true })
			response := &responsePage{ResponseData: responseData{Columns: columns, Rows: chain, RowCount: 1, Owner: owner, State: cql.PageState(cqltype.PageStateOwned([]byte{1}))}}
			page, err := newPage(response, cql.OneColumn(cql.BytesViewCodec), nil)
			if err != nil {
				t.Fatal(err)
			}
			if n := page.Remaining(); n != 1 {
				t.Fatalf("Remaining before reading = %d, want 1", n)
			}
			var view cql.Bytes
			if !page.NextInto(&view) {
				t.Fatal(page.Err())
			}
			if n := page.Remaining(); n != 0 {
				t.Fatalf("Remaining after reading = %d, want 0", n)
			}
			if n := (publicPage[cql.Bytes]{}).Remaining(); n != 0 {
				t.Fatalf("Remaining of the zero Page = %d, want 0", n)
			}
			clone, err := page.CloneRow()
			if err != nil {
				t.Fatal(err)
			}
			lease, err := page.Retain()
			if err != nil {
				t.Fatal(err)
			}
			page.Close()
			if released {
				t.Fatal("page recycled despite lease")
			}
			if b, err := view.At(0); err != nil || b != 'v' {
				t.Fatal(b, err)
			}
			lease.Close()
			if !released {
				t.Fatal("page not released")
			}
			if _, err = view.At(0); !errors.Is(err, cql.ErrReleased) {
				t.Fatal(err)
			}
			if string(ownedBytesForTest(clone)) != "value" {
				t.Fatal("clone changed")
			}
			if cqltype.PageToken(page.State())[0] != 1 {
				t.Fatal("page state lost")
			}
		})
	})

	t.Run("Validation", func(t *testing.T) {
		t.Run("CASMetadataAndEmptyPage", func(t *testing.T) {
			boolean := cql.BooleanType
			integer := cql.IntType
			codec := cql.CASRows(cql.OneColumn(cql.Int32Codec))
			columns := cql.NewColumns(cql.ColumnSpec{Name: "[applied]", Type: boolean})
			plan, err := codec.Compile(columns)
			if err != nil {
				t.Fatal(err)
			}
			chain, _ := wire.NewChain(wire.Borrow([]byte{0, 0, 0, 1, 1}))
			reader := newRowReader(columns, chain, nil)
			var result cql.CASResult[int32]
			err = plan.DecodeInto(reader, &result)
			if err != nil || !result.Applied || result.Previous.Set {
				t.Fatal(result, err)
			}
			columns = cql.NewColumns(cql.ColumnSpec{Name: "[applied]", Type: boolean}, cql.ColumnSpec{Name: "previous", Type: integer})
			plan, err = codec.Compile(columns)
			if err != nil {
				t.Fatal(err)
			}
			chain, _ = wire.NewChain(wire.Borrow([]byte{0, 0, 0, 1, 0, 0, 0, 0, 4, 0, 0, 0, 7}))
			result = cql.CASResult[int32]{}
			err = plan.DecodeInto(newRowReader(columns, chain, nil), &result)
			if err != nil || result.Applied || !result.Previous.Set || result.Previous.Value != 7 {
				t.Fatal(result, err)
			}
			bad := cql.BlobType
			response := &responsePage{ResponseData: responseData{Columns: cql.NewColumns(cql.ColumnSpec{Name: "bad", Type: bad}), Owner: wire.NewLease(wire.Chain{}, nil)}}
			if _, err := newPage(response, cql.OneColumn(cql.Int32Codec), nil); err == nil {
				t.Fatal("empty page skipped metadata validation")
			}
		})
	})
}
