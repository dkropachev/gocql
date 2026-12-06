// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/execopt"
	frm "github.com/scylladb/gocql/v2/internal/frame"
	"github.com/scylladb/gocql/v2/internal/gen/queryargs"
)

// The typed queries' shapes are checked by the compiler.
var (
	_ func(context.Context, int32) (cql.Result, error)                                         = (*Write1[int32])(nil).Execute
	_ func(context.Context, int32, string, int64, bool) (cql.Result, error)                    = (*Write4[int32, string, int64, bool])(nil).Execute
	_ func(context.Context, int32, string) (string, bool, cql.Result, error)                   = (*Select2[int32, string, string])(nil).One
	_ func(*Batch, int32, string) error                                                        = (*Write2[int32, string])(nil).AddTo
	_ func(context.Context, int32, int32) (cql.CASRow[cql.DynamicRow], cql.Result, error)      = (*WriteReturning2[int32, int32, cql.DynamicRow])(nil).Execute
	_ func(Select1Builder[int32, cql.DynamicRow]) Select1Builder[int32, string]                = Select1Builder[int32, cql.DynamicRow].Returns[string]
	_ func(SelectBuilder[cql.DynamicRow]) Select3Builder[int32, string, int64, cql.DynamicRow] = SelectBuilder[cql.DynamicRow].Args3[int32, string, int64]
	_ func(CounterUpdateBuilder) Write1Builder[int64]                                          = CounterUpdateBuilder.Args1[int64]
)

// TestArgsGeneratedUpToDate fails when query_args_gen.go is not what the
// generator writes now: run go generate.
func TestArgsGeneratedUpToDate(t *testing.T) {
	want, err := queryargs.Generate()
	if err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile("query_args_gen.go")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("query_args_gen.go is stale: run go generate .")
	}
}

// argsNode is a fake node that prepares every statement with the parameters
// of its table below, answers a SELECT with one row and anything else with a
// void result, and records the body of each QUERY, EXECUTE and BATCH.
type argsNode struct {
	mu       sync.Mutex
	prepares int
	bodies   [][]byte // the request bodies, in arrival order
	ops      []frm.Op
	done     chan struct{}
}

func argsColumns(types ...cql.DataType) cql.Columns {
	specs := make([]cql.ColumnSpec, len(types))
	for i, typ := range types {
		specs[i] = cql.ColumnSpec{Keyspace: "ks", Table: "t", Name: string(rune('a' + i)), Type: typ}
	}
	return cql.NewColumns(specs...)
}

// newArgsNode serves peer; params maps a statement's text to the types of its
// bind markers, and a text it does not list has none.
func newArgsNode(t *testing.T, peer net.Conn, params map[string][]cql.DataType) *argsNode {
	n := &argsNode{done: make(chan struct{})}
	value := cql.NewColumns(cql.ColumnSpec{Keyspace: "ks", Table: "t", Name: "value", Type: cql.BlobType})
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
			op := frm.Op(h[4])
			var response []byte
			switch op {
			case frm.OpPrepare:
				text := string(body[4 : 4+binary.BigEndian.Uint32(body)])
				columns := cql.NewColumns()
				if strings.HasPrefix(text, "SELECT") {
					columns = value
				}
				n.mu.Lock()
				n.prepares++
				n.mu.Unlock()
				// The statement id says whether an EXECUTE is a SELECT: "sel" or "wrt".
				prepared := gridPreparedBody(argsColumns(params[text]...), columns)
				id := "wrt"
				if strings.HasPrefix(text, "SELECT") {
					id = "sel"
				}
				prepared = append(append(binary.BigEndian.AppendUint16(binary.BigEndian.AppendUint32(nil, 4), 3), id...), prepared[10:]...)
				response = typedTestResponse(t, 4, stream, prepared)
			case frm.OpQuery, frm.OpExecute, frm.OpBatch:
				n.mu.Lock()
				n.bodies = append(n.bodies, body)
				n.ops = append(n.ops, op)
				n.mu.Unlock()
				if (op == frm.OpExecute && bytes.HasPrefix(body[2:], []byte("sel"))) ||
					(op == frm.OpQuery && bytes.HasPrefix(body[4:], []byte("SELECT"))) {
					response = typedTestResponse(t, 4, stream, runtimeRowsBody(nil, "row"))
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

func (n *argsNode) stop(t *testing.T, peer net.Conn) {
	t.Helper()
	_ = peer.Close()
	select {
	case <-n.done:
	case <-time.After(5 * time.Second):
		t.Fatal("the fake node did not stop")
	}
}

func (n *argsNode) sent() [][]byte {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([][]byte(nil), n.bodies...)
}

func argsSession(t *testing.T, params map[string][]cql.DataType) (*Session, *argsNode, func()) {
	t.Helper()
	s, _, peers := runtimeTestSession(t, 1)
	n := newArgsNode(t, peers[0], params)
	return s, n, func() {
		_ = s.Close()
		n.stop(t, peers[0])
	}
}

const (
	argsUpdate1 = "UPDATE ks.t SET v = 1 WHERE a = ?"
	argsInsert2 = "INSERT INTO ks.t (a, b) VALUES (?, ?)"
	argsInsert4 = "INSERT INTO ks.t (a, b, c, d) VALUES (?, ?, ?, ?)"
	argsSelect2 = "SELECT value FROM ks.t WHERE a = ? AND b = ?"
)

var argsTypes = map[string][]cql.DataType{
	argsUpdate1: {cql.IntType},
	argsInsert2: {cql.IntType, cql.TextType},
	argsInsert4: {cql.IntType, cql.TextType, cql.BigIntType, cql.BooleanType},
	argsSelect2: {cql.IntType, cql.TextType},
}

// TestArgsWireEqualsUntyped checks a typed query sends the same request bytes
// as the untyped query given the same values, prepared and unprepared.
func TestArgsWireEqualsUntyped(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, unprepared := range []bool{false, true} {
		name := "prepared"
		if unprepared {
			name = "unprepared"
		}
		t.Run(name, func(t *testing.T) {
			s, node, stop := argsSession(t, argsTypes)
			defer stop()
			w1 := s.Query().Update(argsUpdate1).Args1[int32]()
			w2 := s.Query().Insert(argsInsert2).Args2[int32, string]()
			w4 := s.Query().Insert(argsInsert4).Args4[int32, string, int64, bool]()
			u1 := s.Query().Update(argsUpdate1)
			u2 := s.Query().Insert(argsInsert2)
			u4 := s.Query().Insert(argsInsert4)
			if unprepared {
				w1, w2, w4 = w1.Unprepared(), w2.Unprepared(), w4.Unprepared()
				u1, u2, u4 = u1.Unprepared(), u2.Unprepared(), u4.Unprepared()
			}
			t1, err := w1.Build(ctx)
			if err != nil {
				t.Fatal(err)
			}
			t2, err := w2.Build(ctx)
			if err != nil {
				t.Fatal(err)
			}
			t4, err := w4.Build(ctx)
			if err != nil {
				t.Fatal(err)
			}
			x1, err := u1.Build(ctx)
			if err != nil {
				t.Fatal(err)
			}
			x2, err := u2.Build(ctx)
			if err != nil {
				t.Fatal(err)
			}
			x4, err := u4.Build(ctx)
			if err != nil {
				t.Fatal(err)
			}
			calls := []struct {
				name           string
				typed, untyped func() error
			}{
				{"1", func() error { _, err := t1.Execute(ctx, 7); return err },
					func() error { _, err := x1.Execute(ctx, cql.IntValue(7)); return err }},
				{"2", func() error { _, err := t2.Execute(ctx, 7, "seven"); return err },
					func() error { _, err := x2.Execute(ctx, cql.IntValue(7), cql.TextValue("seven")); return err }},
				{"4", func() error { _, err := t4.Execute(ctx, 7, "seven", 77, true); return err },
					func() error {
						_, err := x4.Execute(ctx, cql.IntValue(7), cql.TextValue("seven"), cql.BigIntValue(77), cql.BooleanValue(true))
						return err
					}},
			}
			for _, c := range calls {
				before := len(node.sent())
				if err := c.typed(); err != nil {
					t.Fatalf("%s typed: %v", c.name, err)
				}
				if err := c.untyped(); err != nil {
					t.Fatalf("%s untyped: %v", c.name, err)
				}
				got := node.sent()[before:]
				if len(got) != 2 {
					t.Fatalf("%s: %d requests, want 2", c.name, len(got))
				}
				if !bytes.Equal(got[0], got[1]) {
					t.Errorf("%s: typed and untyped bodies differ\n typed   %x\n untyped %x", c.name, got[0], got[1])
				}
			}
		})
	}
}

// TestArgsEncodeEquality checks the encoders for 1 to 4 arguments of mixed
// types write the values untyped Values write.
func TestArgsEncodeEquality(t *testing.T) {
	check := func(name string, got []cql.ValueField, err error, want ...cql.Value) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if len(got) != len(want) {
			t.Fatalf("%s: %d fields, want %d", name, len(got), len(want))
		}
		for i := range want {
			if !reflect.DeepEqual(got[i].Value, want[i]) {
				t.Errorf("%s[%d] = %v, want %v", name, i, got[i].Value, want[i])
			}
		}
	}
	f, err := cql.EncodeParams(args1[int32](), argsColumns(cql.IntType), 5)
	check("1", f, err, cql.IntValue(5))
	f, err = cql.EncodeParams(args2[int32, string](), argsColumns(cql.IntType, cql.TextType), cql.Pair[int32, string]{First: 5, Second: "x"})
	check("2", f, err, cql.IntValue(5), cql.TextValue("x"))
	f, err = cql.EncodeParams(args4[int32, string, int64, bool](), argsColumns(cql.IntType, cql.TextType, cql.BigIntType, cql.BooleanType),
		cql.Pair[int32, cql.Pair[string, cql.Pair[int64, bool]]]{First: 5, Second: cql.Pair[string, cql.Pair[int64, bool]]{First: "x", Second: cql.Pair[int64, bool]{First: 6, Second: true}}})
	check("4", f, err, cql.IntValue(5), cql.TextValue("x"), cql.BigIntValue(6), cql.BooleanValue(true))
}

// TestArgsCountMismatchAtBuild checks a wrong number of arguments fails Build,
// with the count the server reports, and sends no request.
func TestArgsCountMismatchAtBuild(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s, node, stop := argsSession(t, argsTypes)
	defer stop()
	_, err := s.Query().Insert(argsInsert2).Args1[int32]().Build(ctx)
	if err == nil || !strings.Contains(err.Error(), "2 bind markers") || !strings.Contains(err.Error(), "Args2") {
		t.Errorf("Args1 on two markers: %v", err)
	}
	_, err = s.Query().Insert(argsInsert2).Args4[int32, string, int64, bool]().Build(ctx)
	if err == nil || !strings.Contains(err.Error(), "2 bind markers") {
		t.Errorf("Args4 on two markers: %v", err)
	}
	_, err = s.Query().Update("UPDATE ks.t SET v = 1").Args1[int32]().Build(ctx)
	if err == nil || !strings.Contains(err.Error(), "no bind markers") {
		t.Errorf("Args1 on no markers: %v", err)
	}
	if got := node.sent(); len(got) != 0 {
		t.Errorf("Build sent %d requests", len(got))
	}
}

// TestArgsTypeMismatchAtBuild checks a Go type the column cannot hold fails
// Build.
func TestArgsTypeMismatchAtBuild(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s, _, stop := argsSession(t, argsTypes)
	defer stop()
	if _, err := s.Query().Insert(argsInsert2).Args2[string, string]().Build(ctx); err == nil {
		t.Error("a string argument for an int column built")
	}
	if _, err := s.Query().Insert(argsInsert2).Args2[int32, string]().Build(ctx); err != nil {
		t.Errorf("matching types: %v", err)
	}
}

// TestArgsUnpreparedNoDefaultTypeAtBuild checks an argument type with no
// default CQL type fails Build of an unprepared query, not its first call.
func TestArgsUnpreparedNoDefaultTypeAtBuild(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s, node, stop := argsSession(t, argsTypes)
	defer stop()
	type opaque struct{ x chan int }
	_, err := s.Query().Update(argsUpdate1).Args1[opaque]().Unprepared().Build(ctx)
	if err == nil {
		t.Fatal("an argument type with no default CQL type built unprepared")
	}
	if got := node.sent(); len(got) != 0 {
		t.Errorf("Build sent %d requests", len(got))
	}
	// A type with a default builds.
	if _, err := s.Query().Update(argsUpdate1).Args1[int32]().Unprepared().Build(ctx); err != nil {
		t.Errorf("int32: %v", err)
	}
}

// TestArgsReturnsAndSelect checks Returns before and after Args, and that a
// typed select reads its row.
func TestArgsReturnsAndSelect(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s, _, stop := argsSession(t, argsTypes)
	defer stop()
	after, err := s.Query().Select(argsSelect2).Args2[int32, string]().Returns[[]byte]().Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	before, err := s.Query().Select(argsSelect2).Returns[[]byte]().Args2[int32, string]().Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for name, q := range map[string]*Select2[int32, string, []byte]{"after": after, "before": before} {
		row, found, _, err := q.One(ctx, 1, "k")
		if err != nil || !found || string(row) != "row" {
			t.Errorf("%s: One = %q, %v, %v", name, row, found, err)
		}
		n := 0
		for row, err := range q.All(ctx, 1, "k") {
			if err != nil || string(row) != "row" {
				t.Errorf("%s: All = %q, %v", name, row, err)
			}
			n++
		}
		if n != 1 {
			t.Errorf("%s: All yielded %d rows", name, n)
		}
		if _, err := q.Status(ctx, 1, "k"); err != nil {
			t.Errorf("%s: Status: %v", name, err)
		}
	}
}

// TestArgsAddToBatch checks typed queries add themselves to a Batch, which
// sends them in one request.
func TestArgsAddToBatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s, node, stop := argsSession(t, argsTypes)
	defer stop()
	w1, err := s.Query().Update(argsUpdate1).Args1[int32]().Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	w2, err := s.Query().Insert(argsInsert2).Args2[int32, string]().Unprepared().Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var batch Batch
	if err := w1.AddTo(&batch, 1); err != nil {
		t.Fatal(err)
	}
	if err := w2.AddTo(&batch, 2, "two"); err != nil {
		t.Fatal(err)
	}
	if batch.Len() != 2 {
		t.Fatalf("batch has %d members", batch.Len())
	}
	if _, err := batch.Exec(ctx, execopt.CompiledOptions{}); err != nil {
		t.Fatal(err)
	}
	got := node.sent()
	if len(got) != 1 {
		t.Fatalf("%d requests, want one BATCH", len(got))
	}
	node.mu.Lock()
	op := node.ops[0]
	node.mu.Unlock()
	if op != frm.OpBatch {
		t.Errorf("op = %v, want BATCH", op)
	}
}

// TestArgsConcurrent runs typed queries from many goroutines, for -race.
func TestArgsConcurrent(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	s, _, stop := argsSession(t, argsTypes)
	defer stop()
	w, err := s.Query().Insert(argsInsert2).Args2[int32, string]().Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sel, err := s.Query().Select(argsSelect2).Args2[int32, string]().Returns[[]byte]().Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 8*20)
	for g := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 20 {
				if _, err := w.Execute(ctx, int32(g), "v"); err != nil {
					errs <- err
				}
				if _, _, _, err := sel.One(ctx, int32(i), "v"); err != nil {
					errs <- err
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

// TestArgsAllocs reports the allocations of a typed call against the untyped
// one and the Prepared handle's, and checks the typed call does not allocate
// more than either.
func TestArgsAllocs(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	s, _, stop := argsSession(t, argsTypes)
	defer stop()
	typed, err := s.Query().Insert(argsInsert2).Args2[int32, string]().Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	untyped, err := s.Query().Insert(argsInsert2).Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	direct, err := s.Prepare(ctx, cql.Write(argsInsert2, cql.PairParams(cql.OneParamOf[int32](), cql.OneParamOf[string]())))
	if err != nil {
		t.Fatal(err)
	}
	run := func(f func()) float64 {
		f() // warm
		return testing.AllocsPerRun(50, f)
	}
	a := run(func() { _, _ = typed.Execute(ctx, 1, "x") })
	b := run(func() { _, _ = untyped.Execute(ctx, cql.IntValue(1), cql.TextValue("x")) })
	c := run(func() {
		_, _ = direct.Exec(ctx, cql.Pair[int32, string]{First: 1, Second: "x"}, execopt.CompiledOptions{})
	})
	t.Logf("allocs per Execute: typed %.0f, untyped %.0f, Prepared %.0f", a, b, c)
	if a > b {
		t.Errorf("typed %.0f allocs > untyped %.0f", a, b)
	}
}
