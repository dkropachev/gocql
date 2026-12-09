// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	frm "github.com/scylladb/gocql/v2/internal/frame"
)

// pagingBody is a v4 ROWS result of one int column v, with the paging state
// next when it is not empty.
func pagingBody(next string, values ...int32) []byte {
	flags := uint32(1) // global tables spec
	if next != "" {
		flags |= 2 // more pages
	}
	b := binary.BigEndian.AppendUint32(nil, 2)
	b = binary.BigEndian.AppendUint32(b, flags)
	b = binary.BigEndian.AppendUint32(b, 1)
	if next != "" {
		b = binary.BigEndian.AppendUint32(b, uint32(len(next)))
		b = append(b, next...)
	}
	for _, text := range []string{"ks", "t", "v"} {
		b = binary.BigEndian.AppendUint16(b, uint16(len(text)))
		b = append(b, text...)
	}
	b = binary.BigEndian.AppendUint16(b, uint16(cql.KindInt))
	b = binary.BigEndian.AppendUint32(b, uint32(len(values)))
	for _, v := range values {
		b = binary.BigEndian.AppendUint32(b, 4)
		b = binary.BigEndian.AppendUint32(b, uint32(v))
	}
	return b
}

// pagingNode is a fake node for SELECT v FROM ks.t: the first page holds 1 and
// 2 and the paging state "p1", and a request that carries "p1" gets the last
// page, 3. requests counts the QUERY and EXECUTE frames, and prepares the
// PREPARE frames.
type pagingNode struct {
	done     chan struct{}
	requests int
	prepares int
}

func newPagingNode(t *testing.T, peer net.Conn) *pagingNode {
	n := &pagingNode{done: make(chan struct{})}
	go func() {
		defer close(n.done)
		for {
			var h [9]byte
			if _, err := io.ReadFull(peer, h[:]); err != nil {
				return
			}
			body := make([]byte, binary.BigEndian.Uint32(h[5:]))
			if _, err := io.ReadFull(peer, body); err != nil {
				return
			}
			stream := int(binary.BigEndian.Uint16(h[2:4]))
			var response []byte
			switch frm.Op(h[4]) {
			case frm.OpPrepare:
				n.prepares++
				columns := cql.NewColumns(cql.ColumnSpec{Keyspace: "ks", Table: "t", Name: "v", Type: cql.IntType})
				response = typedTestResponse(t, 4, stream, gridPreparedBody(cql.NewColumns(), columns))
			case frm.OpQuery, frm.OpExecute:
				n.requests++
				if bytes.Contains(body, []byte("p1")) {
					response = typedTestResponse(t, 4, stream, pagingBody("", 3))
				} else {
					response = typedTestResponse(t, 4, stream, pagingBody("p1", 1, 2))
				}
			default:
				return
			}
			if _, err := peer.Write(response); err != nil {
				return
			}
		}
	}()
	return n
}

func pagingSession(t *testing.T) (*Session, *pagingNode, func()) {
	t.Helper()
	s, _, peers := runtimeTestSession(t, 1)
	n := newPagingNode(t, peers[0])
	return s, n, func() {
		_ = s.Close()
		_ = peers[0].Close()
		select {
		case <-n.done:
		case <-time.After(5 * time.Second):
			t.Fatal("the fake node did not stop")
		}
	}
}

// pageRows reads a page's rows, which closes the page.
func pageRows(t *testing.T, page Page[int32]) []int32 {
	t.Helper()
	var rows []int32
	for row, err := range page.All(nil) {
		if err != nil {
			t.Fatal(err)
		}
		rows = append(rows, *row)
	}
	return rows
}

// TestSelectPaging checks RunPage and Pages on a prepared and on an
// Unprepared Select: the first page carries a state that resumes at the next,
// the last state is complete, and a complete state reads nothing and sends
// nothing.
func TestSelectPaging(t *testing.T) {
	for _, unprepared := range []bool{false, true} {
		name := "prepared"
		if unprepared {
			name = "unprepared"
		}
		t.Run(name, func(t *testing.T) {
			s, node, stop := pagingSession(t)
			defer stop()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			b := s.Query().Select("SELECT v FROM ks.t").Returns[int32]()
			if unprepared {
				b = b.Unprepared()
			}
			q, err := b.Build(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if (node.prepares == 0) != unprepared {
				t.Fatalf("prepares = %d for unprepared = %v", node.prepares, unprepared)
			}

			first, err := q.RunPage(ctx, cql.PageState{})
			if err != nil {
				t.Fatal(err)
			}
			state := first.State()
			if got := pageRows(t, first); !slices.Equal(got, []int32{1, 2}) || !state.More() {
				t.Fatalf("first page = %v, more = %v", got, state.More())
			}
			last, err := q.RunPage(ctx, state)
			if err != nil {
				t.Fatal(err)
			}
			end := last.State()
			if got := pageRows(t, last); !slices.Equal(got, []int32{3}) || end.More() || !end.Complete() {
				t.Fatalf("last page = %v, state %+v", got, end)
			}
			sent := node.requests
			none, err := q.RunPage(ctx, end)
			if err != nil || len(pageRows(t, none)) != 0 || node.requests != sent {
				t.Fatalf("complete state: err %v, requests %d -> %d", err, sent, node.requests)
			}

			if m := s.Metrics(); m.Errors != 0 {
				t.Fatalf("successful pages counted %d errors", m.Errors)
			}
			// A failed call returns a page that keeps the state it was given,
			// and leaves no query open.
			dead, stop := context.WithCancel(ctx)
			stop()
			failed, err := q.RunPage(dead, state)
			if err == nil || failed.Err() == nil || failed.State().Cursor() != state.Cursor() {
				t.Fatalf("canceled RunPage: err %v, page err %v, state kept %v", err, failed.Err(), failed.State().Cursor() == state.Cursor())
			}
			var all []int32
			pages := 0
			for page, err := range q.Pages(ctx, cql.PageState{}) {
				if err != nil {
					t.Fatal(err)
				}
				pages++
				all = append(all, pageRows(t, page)...)
			}
			if !slices.Equal(all, []int32{1, 2, 3}) || pages != 2 {
				t.Fatalf("Pages read %v in %d pages", all, pages)
			}
			pages = 0
			for page, err := range q.Pages(ctx, state) {
				if err != nil {
					t.Fatal(err)
				}
				pages++
				_ = pageRows(t, page)
			}
			if pages != 1 {
				t.Fatalf("Pages from the first state read %d pages", pages)
			}
			for range q.Pages(ctx, end) {
				t.Fatal("Pages yielded for a complete state")
			}
			for range q.Pages(ctx, cql.PageState{}) {
				break // stops after the first page
			}
			func() {
				defer func() {
					if recover() == nil {
						t.Error("the panic of a loop body did not propagate")
					}
				}()
				for range q.Pages(ctx, cql.PageState{}) {
					panic("body")
				}
			}()
			if m := s.Metrics(); m.Errors != 0 {
				t.Fatalf("pages ended early counted %d errors", m.Errors)
			}
			// A closed query's session must close at once: no page left open.
			done := make(chan struct{})
			go func() { _ = s.Close(); close(done) }()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("Session.Close waits for a page that was left open")
			}
		})
	}
}

// TestSelectPagingWithoutSession checks the zero Select fails every paging
// call without sending, with a page whose State is the one it was given.
func TestSelectPagingWithoutSession(t *testing.T) {
	var q Select[int32]
	page, err := q.RunPage(context.Background(), cql.PageState{})
	if err == nil || page.Err() == nil {
		t.Fatalf("RunPage: err %v, page err %v", err, page.Err())
	}
	n := 0
	for _, err := range q.Pages(context.Background(), cql.PageState{}) {
		if err == nil {
			t.Fatal("Pages yielded a page without an error")
		}
		n++
	}
	if n != 1 {
		t.Fatalf("Pages yielded %d times, want 1", n)
	}
}
