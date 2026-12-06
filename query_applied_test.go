// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	frm "github.com/scylladb/gocql/v2/internal/frame"
)

const (
	appliedInsert  = "INSERT INTO ks.t (k, v) VALUES (1, 1) IF NOT EXISTS"
	appliedPlain   = "INSERT INTO ks.t (k, v) VALUES (1, 1)"
	appliedDelete  = "DELETE FROM ks.t WHERE k = 1 IF EXISTS"
	appliedCounter = "UPDATE ks.t SET n = n + 1 WHERE k = 1"
)

// casColumns are the result columns of a lightweight transaction on
// ks.t(k int PRIMARY KEY, v int): [applied], then the existing row.
func casColumns() cql.Columns {
	return cql.NewColumns(
		cql.ColumnSpec{Keyspace: "ks", Table: "t", Name: "[applied]", Type: cql.BooleanType},
		cql.ColumnSpec{Keyspace: "ks", Table: "t", Name: "k", Type: cql.IntType},
		cql.ColumnSpec{Keyspace: "ks", Table: "t", Name: "v", Type: cql.IntType},
	)
}

// casRowsBody is a v4 ROWS result of one row: [applied] and the existing
// row, with a null in each of its columns when previous is nil.
func casRowsBody(applied bool, previous *[2]int32) []byte {
	b := binary.BigEndian.AppendUint32(nil, 2)
	b = binary.BigEndian.AppendUint32(b, 1) // global tables spec
	b = binary.BigEndian.AppendUint32(b, 3)
	for _, text := range []string{"ks", "t"} {
		b = binary.BigEndian.AppendUint16(b, uint16(len(text)))
		b = append(b, text...)
	}
	for _, c := range []struct {
		name string
		kind cql.Kind
	}{{"[applied]", cql.KindBoolean}, {"k", cql.KindInt}, {"v", cql.KindInt}} {
		b = binary.BigEndian.AppendUint16(b, uint16(len(c.name)))
		b = append(b, c.name...)
		b = binary.BigEndian.AppendUint16(b, uint16(c.kind))
	}
	b = binary.BigEndian.AppendUint32(b, 1)
	b = binary.BigEndian.AppendUint32(b, 1)
	if applied {
		b = append(b, 1)
	} else {
		b = append(b, 0)
	}
	for i := range 2 {
		if previous == nil {
			b = binary.BigEndian.AppendUint32(b, ^uint32(0))
			continue
		}
		b = binary.BigEndian.AppendUint32(b, 4)
		b = binary.BigEndian.AppendUint32(b, uint32(previous[i]))
	}
	return b
}

// appliedNode is a fake node for the lightweight transaction texts above. It
// prepares them like Cassandra does when conditional, with no result columns,
// or, with metadata, like ScyllaDB, which lists [applied] among them, and it
// answers a conditional text with an [applied] row and any other with a void
// result.
type appliedNode struct {
	metadata bool
	done     chan struct{}
}

func (n *appliedNode) conditional(text string) bool { return strings.Contains(text, " IF ") }

func newAppliedNode(t *testing.T, peer net.Conn, metadata bool) *appliedNode {
	n := &appliedNode{metadata: metadata, done: make(chan struct{})}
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
				text := string(body[4 : 4+binary.BigEndian.Uint32(body)])
				columns := cql.NewColumns()
				if n.conditional(text) && n.metadata {
					columns = casColumns()
				}
				id := "wrt"
				if n.conditional(text) {
					id = "cas"
				}
				prepared := gridPreparedBody(cql.NewColumns(), columns)
				prepared = append(append(binary.BigEndian.AppendUint16(binary.BigEndian.AppendUint32(nil, 4), 3), id...), prepared[10:]...)
				response = typedTestResponse(t, 4, stream, prepared)
			case frm.OpQuery, frm.OpExecute:
				cas := false
				if frm.Op(h[4]) == frm.OpExecute {
					cas = strings.HasPrefix(string(body[2:]), "cas")
				} else {
					cas = n.conditional(string(body[4 : 4+binary.BigEndian.Uint32(body)]))
				}
				if cas {
					response = typedTestResponse(t, 4, stream, casRowsBody(false, &[2]int32{1, 7}))
				} else {
					response = typedTestResponse(t, 4, stream, binary.BigEndian.AppendUint32(nil, 1))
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

func appliedSession(t *testing.T, metadata bool) (*Session, func()) {
	t.Helper()
	s, _, peers := runtimeTestSession(t, 1)
	n := newAppliedNode(t, peers[0], metadata)
	return s, func() {
		_ = s.Close()
		_ = peers[0].Close()
		select {
		case <-n.done:
		case <-time.After(5 * time.Second):
			t.Fatal("the fake node did not stop")
		}
	}
}

type previousRow struct {
	K int32
	V int32
}

// TestReturnsAppliedDecodes checks an unprepared ReturnsApplied statement
// decodes the [applied] row into the row type it declares.
func TestReturnsAppliedDecodes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s, stop := appliedSession(t, false)
	defer stop()
	q := s.Query()

	empty, err := q.Insert(appliedInsert).ReturnsApplied[cql.EmptyRow]().Unprepared().Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got, _, err := empty.Execute(ctx)
	if err != nil || got.Applied || got.Previous.Set {
		t.Fatalf("EmptyRow: %+v, %v", got, err)
	}

	dynamic, err := q.Delete(appliedDelete).ReturnsApplied[cql.DynamicRow]().Unprepared().Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	gotDynamic, _, err := dynamic.Execute(ctx)
	if err != nil || gotDynamic.Applied || !gotDynamic.Previous.Set {
		t.Fatalf("DynamicRow: %+v, %v", gotDynamic, err)
	}

	typed, err := q.Update("UPDATE ks.t SET v = 2 WHERE k = 1 IF v = 1").ReturnsApplied[previousRow]().Unprepared().Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	gotTyped, _, err := typed.Execute(ctx)
	if err != nil || gotTyped.Applied {
		t.Fatalf("struct: %+v, %v", gotTyped, err)
	}
	if prev, ok := gotTyped.Previous.Get(); !ok || prev != (previousRow{K: 1, V: 7}) {
		t.Fatalf("struct Previous = %+v, %v", gotTyped.Previous, ok)
	}

	typedArgs, err := q.Insert(appliedInsert).ReturnsApplied[previousRow]().Args1[int32]().Unprepared().Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got, _, err := typedArgs.Execute(ctx, 1); err != nil || got.Applied {
		t.Fatalf("Args1: %+v, %v", got, err)
	}
}

// TestReturnsAppliedOnPlainWrite checks the response-based errors: a
// ReturnsApplied statement that is not conditional, and a plain write that
// is, each fail on their first response when no metadata said so before.
func TestReturnsAppliedOnPlainWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s, stop := appliedSession(t, false)
	defer stop()
	q := s.Query()

	notConditional, err := q.Insert(appliedPlain).ReturnsApplied[cql.EmptyRow]().Unprepared().Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var validation *cql.ValidationError
	if _, _, err := notConditional.Execute(ctx); !errors.As(err, &validation) {
		t.Fatalf("ReturnsApplied on a plain write = %v, want a ValidationError", err)
	}

	plain, err := q.Insert(appliedInsert).Unprepared().Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, err = plain.Execute(ctx)
	if !errors.As(err, &validation) || !strings.Contains(err.Error(), "statement returns [applied]; use ReturnsApplied") {
		t.Fatalf("plain Write of a conditional statement = %v, want a ValidationError naming ReturnsApplied", err)
	}
	if _, _, err := notConditional.Execute(ctx); !strings.Contains(err.Error(), "statement is not conditional") {
		t.Fatalf("ReturnsApplied on a plain write = %v, want \"statement is not conditional\"", err)
	}
}

// TestBuildAppliedMetadata checks Build against prepared metadata that lists
// [applied], as ScyllaDB's does, in both directions.
func TestBuildAppliedMetadata(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s, stop := appliedSession(t, true)
	defer stop()
	q := s.Query()

	if _, err := q.Insert(appliedInsert).ReturnsApplied[cql.EmptyRow]().Build(ctx); err != nil {
		t.Fatalf("ReturnsApplied of a conditional statement: %v", err)
	}
	// The fake does not flag a lightweight transaction, as Cassandra does
	// not, so a statement with no result columns is not known to be ordinary
	// at Build: ReturnsApplied builds, and its first response fails it.
	notConditional, err := q.Insert(appliedPlain).ReturnsApplied[cql.EmptyRow]().Build(ctx)
	if err != nil {
		t.Fatalf("ReturnsApplied of a statement the server does not describe: %v", err)
	}
	if _, _, err := notConditional.Execute(ctx); !errors.As(err, new(*cql.ValidationError)) {
		t.Fatalf("Execute of ReturnsApplied on a plain statement = %v, want a ValidationError", err)
	}
	_, err = q.Insert(appliedInsert).Build(ctx)
	if err == nil {
		t.Fatal("a plain Write of a statement that returns [applied] built")
	}
	if !errors.As(err, new(*cql.ValidationError)) {
		t.Fatalf("plain Write of a conditional statement = %v, want a ValidationError", err)
	}
	t.Logf("plain write of an [applied] statement: %v", err)
}

// TestReturnsAppliedRows checks appliedRows chooses the decoder of the row
// type.
func TestReturnsAppliedRows(t *testing.T) {
	for name, rows := range map[string]cql.RowDecoder[cql.CASRow[cql.EmptyRow]]{"EmptyRow": appliedRows[cql.EmptyRow]()} {
		if rows == nil {
			t.Errorf("%s: nil decoder", name)
		}
	}
	if appliedRows[cql.DynamicRow]() == nil || appliedRows[previousRow]() == nil {
		t.Error("nil decoder")
	}
}
