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
	"sync"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	frm "github.com/scylladb/gocql/v2/internal/frame"
)

// casBatchBody is a v4 ROWS result of n rows of ks.t's lightweight
// transaction columns, each [applied] and the existing row: ScyllaDB's
// answer, one row for each member.
func casBatchBody(n int, applied bool, previous [2]int32) []byte {
	b := binary.BigEndian.AppendUint32(nil, 2)
	b = binary.BigEndian.AppendUint32(b, 1)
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
	b = binary.BigEndian.AppendUint32(b, uint32(n))
	for range n {
		b = binary.BigEndian.AppendUint32(b, 1)
		if applied {
			b = append(b, 1)
		} else {
			b = append(b, 0)
		}
		for _, v := range previous {
			b = binary.BigEndian.AppendUint32(b, 4)
			b = binary.BigEndian.AppendUint32(b, uint32(v))
		}
	}
	return b
}

// batchNode is a fake node that prepares every statement without result
// columns and answers a BATCH: a void result, or, when rows is set, a
// lightweight transaction's rows, one for each member, or, when fail is set,
// that error. It records the kind and member count of each batch.
type batchNode struct {
	done    chan struct{}
	kinds   []byte
	counts  []int
	applied bool
	rows    bool
	fail    cqlerr.ErrorCode
	mu      sync.Mutex
}

func newBatchNode(t *testing.T, peer net.Conn, n *batchNode) {
	n.done = make(chan struct{})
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
				id := "wrt"
				if strings.Contains(text, " IF ") {
					id = "cas"
				}
				prepared := gridPreparedBody(cql.NewColumns(), cql.NewColumns())
				prepared = append(append(binary.BigEndian.AppendUint16(binary.BigEndian.AppendUint32(nil, 4), 3), id...), prepared[10:]...)
				response = typedTestResponse(t, 4, stream, prepared)
			case frm.OpBatch:
				members := int(binary.BigEndian.Uint16(body[1:3]))
				n.mu.Lock()
				n.kinds = append(n.kinds, body[0])
				n.counts = append(n.counts, members)
				n.mu.Unlock()
				switch {
				case n.fail != 0:
					response = gridError(t, stream, n.fail)
				case n.rows:
					response = typedTestResponse(t, 4, stream, casBatchBody(members, n.applied, [2]int32{1, 7}))
				default:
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
}

func batchSession(t *testing.T, n *batchNode) (*Session, func()) {
	t.Helper()
	s, _, peers := runtimeTestSession(t, 1)
	newBatchNode(t, peers[0], n)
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

func wantBatchError(t *testing.T, what string, err error, contains string) {
	t.Helper()
	var validation *cql.ValidationError
	if !errors.As(err, &validation) || !strings.Contains(err.Error(), contains) {
		t.Fatalf("%s = %v, want a ValidationError containing %q", what, err, contains)
	}
}

// TestBatchPlain checks a batch of ordinary writes sends one logged or
// unlogged BATCH of its members and returns no rows.
func TestBatchPlain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	node := &batchNode{}
	s, stop := batchSession(t, node)
	defer stop()
	q := s.Query()

	put, err := q.Insert(appliedPlain).Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	other, err := q.Insert("INSERT INTO ks.t (k, v) VALUES (2, 2)").Unprepared().Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	builder := q.Batch().Add(put, other)
	logged, err := builder.Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	unlogged, err := builder.Unlogged().Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := logged.Execute(ctx, nil, nil); err != nil {
		t.Fatalf("logged: %v", err)
	}
	if _, err := unlogged.Execute(ctx, nil, nil); err != nil {
		t.Fatalf("unlogged: %v", err)
	}
	if len(node.kinds) != 2 || node.kinds[0] != byte(cql.LoggedBatch) || node.kinds[1] != byte(cql.UnloggedBatch) || node.counts[0] != 2 || node.counts[1] != 2 {
		t.Fatalf("batches sent: kinds %v counts %v, want a logged and an unlogged batch of two", node.kinds, node.counts)
	}
	// Add on a builder leaves the builder it was called on alone.
	if three := builder.Add(put); len(three.members) != 3 || len(builder.members) != 2 {
		t.Fatalf("Add changed the receiver: %d and %d members", len(three.members), len(builder.members))
	}
	_, err = logged.Execute(ctx, nil)
	wantBatchError(t, "Execute with one list for two members", err, "one list each")
}

// TestBatchReturnsApplied checks a conditional batch decodes every row of the
// response into the row type it declares, and Applied is true only when every
// row says so.
func TestBatchReturnsApplied(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	node := &batchNode{rows: true}
	s, stop := batchSession(t, node)
	defer stop()
	q := s.Query()

	claim, err := q.Insert(appliedInsert).ReturnsApplied[cql.EmptyRow]().Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	swap, err := q.Update("UPDATE ks.t SET v = 2 WHERE k = 1 IF v = 1").ReturnsApplied[previousRow]().Unprepared().Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	plain, err := q.Insert(appliedPlain).Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	members := []BatchMember{claim, swap, plain}

	empty, err := q.Batch().Add(members...).ReturnsApplied[cql.EmptyRow]().Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	rows, res, err := empty.Execute(ctx, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if applied, err := rows.Applied(); err != nil || applied {
		t.Fatalf("Applied = %v, %v, want false", applied, err)
	}
	if res.Attempts == 0 {
		t.Fatalf("Result = %+v, want the execution's", res)
	}
	count := 0
	for row, err := range rows.All(nil) {
		if err != nil {
			t.Fatal(err)
		}
		if row.Applied || row.Previous.Set {
			t.Fatalf("EmptyRow row = %+v", row)
		}
		count++
	}
	if count != 3 {
		t.Fatalf("EmptyRow rows = %d, want one for each of the 3 members", count)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}

	dynamic, err := q.Batch().Add(members...).ReturnsApplied[cql.DynamicRow]().Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	dynRows, _, err := dynamic.Execute(ctx, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	count = 0
	for row, err := range dynRows.All(nil) {
		if err != nil {
			t.Fatal(err)
		}
		if row.Applied || !row.Previous.Set {
			t.Fatalf("DynamicRow row = %+v", row)
		}
		count++
	}
	if count != 3 {
		t.Fatalf("DynamicRow rows = %d, want 3", count)
	}
	_ = dynRows.Close()

	typed, err := q.Batch().Add(claim, swap).ReturnsApplied[previousRow]().Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	typedRows, _, err := typed.Execute(ctx, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	count = 0
	for row, err := range typedRows.All(nil) {
		if err != nil {
			t.Fatal(err)
		}
		if prev, ok := row.Previous.Get(); !ok || prev != (previousRow{K: 1, V: 7}) {
			t.Fatalf("struct Previous = %+v, %v", row.Previous, ok)
		}
		count++
	}
	if count != 2 {
		t.Fatalf("struct rows = %d, want 2", count)
	}
	_ = typedRows.Close()

	node.applied = true
	appliedRows, _, err := typed.Execute(ctx, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if applied, err := appliedRows.Applied(); err != nil || !applied {
		t.Fatalf("Applied = %v, %v, want true when every row applied", applied, err)
	}
	_ = appliedRows.Close()
}

// TestBatchBuildChecks checks the server-neutral checks of Build, each of
// which fails with a ValidationError before anything is sent.
func TestBatchBuildChecks(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	node := &batchNode{}
	s, stop := batchSession(t, node)
	defer stop()
	q := s.Query()

	plain, err := q.Insert(appliedPlain).Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	claim, err := q.Insert(appliedInsert).ReturnsApplied[cql.EmptyRow]().Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	counter, err := q.Update(appliedCounter).AsCounterUpdate().Unprepared().Build(ctx)
	if err != nil {
		t.Fatal(err)
	}

	_, err = q.Batch().Add(plain, claim).Build(ctx)
	wantBatchError(t, "conditional member without ReturnsApplied", err, "batch contains conditional statements; use ReturnsApplied")
	_, err = q.Batch().Add(plain).ReturnsApplied[cql.EmptyRow]().Build(ctx)
	wantBatchError(t, "ReturnsApplied with no conditional member", err, "batch is not conditional")
	_, err = q.Batch().Add(plain, counter).Build(ctx)
	wantBatchError(t, "counter mixed with an ordinary write", err, "counter updates cannot be mixed")
	_, err = q.Batch().Add(claim, counter).ReturnsApplied[cql.EmptyRow]().Build(ctx)
	wantBatchError(t, "counter mixed with a conditional write", err, "counter updates cannot be mixed")
	_, err = q.Batch().Add(counter).ReturnsApplied[cql.EmptyRow]().Build(ctx)
	wantBatchError(t, "counter in a ReturnsApplied batch", err, "no [applied]")
	_, err = q.Batch().Add(counter).Unlogged().Build(ctx)
	wantBatchError(t, "unlogged counter batch", err, "counter batch")
	_, err = q.Batch().Build(ctx)
	wantBatchError(t, "empty batch", err, "no members")
	_, err = q.Batch().Add(nil).Build(ctx)
	wantBatchError(t, "nil member", err, "not a built write")
	_, err = q.Batch().Add((*Write)(nil)).Build(ctx)
	wantBatchError(t, "nil *Write member", err, "not a built write")
	_, err = BatchBuilder{}.Add(plain).Build(ctx)
	wantBatchError(t, "zero builder", err, "no session")

	other, otherStop := batchSession(t, &batchNode{})
	defer otherStop()
	_, err = other.Query().Batch().Add(plain).Build(ctx)
	wantBatchError(t, "member of another session", err, "another session")

	if len(node.kinds) != 0 {
		t.Fatalf("a failed Build sent %d batches", len(node.kinds))
	}

	// A batch of counter updates is a counter batch.
	counters, err := q.Batch().Add(counter, counter).Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := counters.Execute(ctx, nil, nil); err != nil {
		t.Fatal(err)
	}
	if len(node.kinds) != 1 || node.kinds[0] != byte(cql.CounterBatch) {
		t.Fatalf("counter batch kinds = %v", node.kinds)
	}
	var zero *WriteBatch
	if _, err := zero.Execute(ctx); !errors.As(err, new(*cql.ValidationError)) {
		t.Fatalf("nil WriteBatch.Execute = %v", err)
	}
}

// TestBatchServerError checks the server's refusal of a batch, such as one
// that spans partitions, is returned unchanged, for both kinds.
func TestBatchServerError(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	node := &batchNode{fail: cqlerr.CodeInvalid}
	s, stop := batchSession(t, node)
	defer stop()
	q := s.Query()
	plain, err := q.Insert(appliedPlain).Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	claim, err := q.Insert(appliedInsert).ReturnsApplied[cql.EmptyRow]().Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	b, err := q.Batch().Add(plain).Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, err = b.Execute(ctx, nil)
	var server cqlerr.ServerError
	if !errors.As(err, &server) || server.Code() != cqlerr.CodeInvalid {
		t.Fatalf("plain batch error = %v, want the server's CodeInvalid", err)
	}
	c, err := q.Batch().Add(claim).ReturnsApplied[cql.EmptyRow]().Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, res, err := c.Execute(ctx, nil)
	if !errors.As(err, &server) || server.Code() != cqlerr.CodeInvalid {
		t.Fatalf("conditional batch error = %v, want the server's CodeInvalid", err)
	}
	if res.Attempts == 0 {
		t.Fatalf("Result of a failed execution = %+v, want the execution's", res)
	}
}
