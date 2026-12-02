// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"strings"
	"testing"

	"github.com/scylladb/gocql/v2/internal/wire"
)

// TestStreamMaxGrowBytes checks execopt.StreamOptions.MaxGrowBytes, carried
// to the reader as wire.StreamLimits.GrowBytes: without it a value larger
// than its seeded storage fails the row; with it []byte and slice fields at
// any depth grow, within a budget per row, keeping their seeded slots.
func TestStreamMaxGrowBytes(t *testing.T) {
	type download struct {
		Payload []byte
		Pieces  [][]byte
	}
	listType := ListType(BlobType)
	columns := NewColumns(ColumnSpec{Name: "payload", Type: BlobType}, ColumnSpec{Name: "pieces", Type: listType})
	plan, err := StreamRow(
		StreamColumn("payload", StreamByteSlice, func(d *download) *[]byte { return &d.Payload }),
		StreamColumn("pieces", StreamList(StreamByteSlice), func(d *download) *[][]byte { return &d.Pieces }),
	).Compile(columns)
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte{7}, 100)
	pieces := [][]byte{[]byte("first"), []byte("second piece")}
	list := binary.BigEndian.AppendUint32(nil, uint32(len(pieces)))
	for _, p := range pieces {
		list = append(list, streamCellBytes(p)...)
	}
	row := append(streamCellBytes(payload), streamCellBytes(list)...)

	// decode decodes rows, each one row, into the destinations, with a grow
	// budget, returning the first error.
	decode := func(t *testing.T, grow int64, dsts ...*download) error {
		t.Helper()
		data := bytes.Repeat(row, len(dsts))
		scope, err := wire.NewStream(context.Background(), bytes.NewReader(data), int64(len(data)), wire.StreamLimits{MaxDepth: 130, DiscardBytes: 127, GrowBytes: grow})
		if err != nil {
			t.Fatal(err)
		}
		r, err := newStreamRowReader(columns, scope)
		if err != nil {
			t.Fatal(err)
		}
		for _, dst := range dsts {
			beginStreamRow(r)
			plan.Reset(dst)
			if err := plan.DecodeInto(r, dst); err != nil {
				return err
			}
		}
		return nil
	}
	seeded := func() *download {
		return &download{Payload: make([]byte, 0, 10), Pieces: [][]byte{make([]byte, 0, 32)}}
	}
	// Growth: 90 payload bytes, one 24-byte slice header for the second
	// piece, and its 12 bytes.
	const need = 90 + 24 + 12

	t.Run("Off", func(t *testing.T) {
		err := decode(t, 0, seeded())
		if _, ok := errors.AsType[*StreamCapacityError](err); !ok {
			t.Fatalf("decode without MaxGrowBytes: %v, want a StreamCapacityError", err)
		}
	})
	t.Run("Grows", func(t *testing.T) {
		dst := seeded()
		first := &dst.Pieces[0][:1][0]
		if err := decode(t, need, dst); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(dst.Payload, payload) || len(dst.Pieces) != 2 || string(dst.Pieces[0]) != "first" || string(dst.Pieces[1]) != "second piece" {
			t.Fatalf("decoded %q, %q", dst.Payload, dst.Pieces)
		}
		if &dst.Pieces[0][0] != first {
			t.Fatal("growing the list dropped the seeded element storage")
		}
		// The grown storage stays: the next row needs no budget.
		if err := decode(t, 1, dst); err != nil {
			t.Fatalf("second row into grown storage: %v", err)
		}
	})
	t.Run("Budget", func(t *testing.T) {
		err := decode(t, need-1, seeded())
		capErr, ok := errors.AsType[*StreamCapacityError](err)
		if !ok {
			t.Fatalf("decode over budget: %v, want a StreamCapacityError", err)
		}
		// The error carries the budget and names the option; the
		// CodecError around it names the column.
		codecErr, ok := errors.AsType[*CodecError](err)
		// The payload's 90 bytes and the second piece's 24-byte header
		// leave 11 bytes, short of the piece's 12.
		want := "need 12 elements (12 bytes), have 0; row growth budget 125 bytes, 114 already used (execopt.StreamOptions.MaxGrowBytes)"
		if capErr.BudgetBytes != need-1 || capErr.UsedBytes != 114 || capErr.ElementBytes != 1 || !strings.Contains(capErr.Error(), want) || !ok || codecErr.Column != "pieces" {
			t.Fatalf("decode over budget: %+v, %v", capErr, err)
		}
	})
	t.Run("PerRow", func(t *testing.T) {
		// Each row grows by need; the budget covers one row at a time.
		if err := decode(t, need, seeded(), seeded()); err != nil {
			t.Fatalf("budget not reset per row: %v", err)
		}
	})
}
