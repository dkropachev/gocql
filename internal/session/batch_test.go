/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements. See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership. The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package session

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/internal/binding"
	implCluster "github.com/scylladb/gocql/v2/internal/cluster"
	frm "github.com/scylladb/gocql/v2/internal/frame"
	"github.com/scylladb/gocql/v2/internal/model"
	"github.com/scylladb/gocql/v2/observe"
	"github.com/scylladb/gocql/v2/routing"
)

func batchTestQuery(t testing.TB, s *implCluster.Core) *Query[[]byte, cql.EmptyRow] {
	return batchTestQueryOf(t, s, "INSERT INTO ks.t(v) VALUES(?)")
}

// batchTestUpdate is batchTestQuery with an UPDATE, which the driver cannot
// tell from a counter update, so a batch of any kind takes it.
func batchTestUpdate(t testing.TB, s *implCluster.Core) *Query[[]byte, cql.EmptyRow] {
	return batchTestQueryOf(t, s, "UPDATE ks.t SET v = ? WHERE k = 1")
}

func batchTestQueryOf(t testing.TB, s *implCluster.Core, text string) *Query[[]byte, cql.EmptyRow] {
	t.Helper()
	typ := cql.BlobType
	q, err := unpreparedQuery(s, binding.Statement[[]byte, cql.EmptyRow]{Kind: cql.OrdinaryStatement, CQL: text, Params: cql.OneParam(cql.ByteSliceCodec), BindMarkers: cql.NewColumns(cql.ColumnSpec{Name: "v", Type: typ})}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(q.Close)
	return q
}

// batchTestServe answers one protocol v4 request with a void result and
// returns its opcode and body.
func batchTestServe(t testing.TB, server net.Conn) (byte, []byte) {
	t.Helper()
	var header [9]byte
	if _, err := io.ReadFull(server, header[:]); err != nil {
		t.Error(err)
		return 0, nil
	}
	body := make([]byte, binary.BigEndian.Uint32(header[5:]))
	if _, err := io.ReadFull(server, body); err != nil {
		t.Error(err)
		return 0, nil
	}
	stream := int(binary.BigEndian.Uint16(header[2:4]))
	if _, err := server.Write(typedTestResponse(t, 4, stream, binary.BigEndian.AppendUint32(nil, frm.ResultKindVoid))); err != nil {
		t.Error(err)
	}
	return header[4], body
}

// batchBenchSession returns a session whose one connection answers every
// request with a void result.
func batchBenchSession(b testing.TB) *implCluster.Core {
	return batchServeSession(b, binary.BigEndian.AppendUint32(nil, frm.ResultKindVoid))
}

// batchServeSession returns a session whose one connection answers every
// request with a protocol v4 RESULT of body.
func batchServeSession(b testing.TB, body []byte) *implCluster.Core {
	s, _, peers := runtimeTestSession(b, 1)
	go func() {
		var header [9]byte
		response := typedTestResponse(b, 4, 0, body)
		body := make([]byte, 1<<16)
		for {
			if _, err := io.ReadFull(peers[0], header[:]); err != nil {
				return
			}
			n := binary.BigEndian.Uint32(header[5:])
			if _, err := io.ReadFull(peers[0], body[:n]); err != nil {
				return
			}
			response[2], response[3] = header[2], header[3]
			if _, err := peers[0].Write(response); err != nil {
				return
			}
		}
	}()
	return s
}

func TestBatch(t *testing.T) {
	t.Run("AddBound", func(t *testing.T) {
		t.Run("CopiesBindings", func(t *testing.T) {
			s, _, _ := runtimeTestSession(t, 0)
			a := runtimeQuery(t)
			b := runtimeQuery(t)
			b.Close()
			var batch Batch
			if err := InternalAddBound(&batch, s, b); !errors.Is(err, cqlerr.ErrClosed) {
				t.Fatal(err)
			}
			if batch.Len() != 0 {
				t.Fatal("closed binding added")
			}
			if err := InternalAddBound(&batch, s, a); err != nil {
				t.Fatal(err)
			}
			a.Close()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if err := a.Wait(ctx); err != nil {
				t.Fatal("batch retained its binding", err)
			}
			if batch.Len() != 1 {
				t.Fatal(batch.Len())
			}
		})
	})

	// A batch may write tables of several keyspaces. It routes by its first
	// member with a token, taking that member's keyspace and table.
	t.Run("SpansKeyspaces", func(t *testing.T) {
		s, _, _ := runtimeTestSession(t, 0)
		var batch Batch
		members := []routing.Info{
			{Keyspace: "a", Table: "untokened", StatementKind: cql.OrdinaryStatement},
			{Keyspace: "b", Table: "first", Token: cql.Some[int64](7), StatementKind: cql.OrdinaryStatement},
			{Keyspace: "c", Table: "second", Token: cql.Some[int64](9), StatementKind: cql.OrdinaryStatement},
		}
		for i := range members {
			if err := batch.admit(s, &members[i]); err != nil {
				t.Fatalf("member %d: %v", i, err)
			}
			batch.appendEntry(s, cqlText{}, "UPDATE", &members[i], false, false, model.EncodedValues{}, 0)
			if i == 0 && batch.routing.Keyspace != "a" {
				t.Fatalf("keyspace before a routable member = %q, want a", batch.routing.Keyspace)
			}
		}
		if got := batch.requestRouting(); got.Keyspace != "b" || got.Table != "first" || got.Token != cql.Some[int64](7) {
			t.Fatalf("routing = %+v, want keyspace b, table first, token 7", got)
		}
		batch.Reset()
		if batch.routing != (routing.Info{}) {
			t.Fatalf("Reset kept routing %+v", batch.routing)
		}
	})

	// A member that binds a counter cannot be in a logged batch, an INSERT
	// cannot be in a counter batch, and the two cannot share a batch; a
	// member the driver cannot tell, such as an UPDATE adding a literal, goes
	// in any batch. A counter member makes the batch a
	// counter write, which takes no client timestamp and is not idempotent
	// through the profile.
	t.Run("CounterMembers", func(t *testing.T) {
		s, _, _ := runtimeTestSession(t, 0)
		counter := model.EncodedValues{Columns: cql.NewColumns(cql.ColumnSpec{Name: "n", Type: cql.CounterType}, cql.ColumnSpec{Name: "k", Type: cql.IntType})}
		plain := model.EncodedValues{Columns: cql.NewColumns(cql.ColumnSpec{Name: "v", Type: cql.IntType})}
		r := routing.Info{StatementKind: cql.OrdinaryStatement}
		for _, c := range []struct {
			name      string
			kind      cql.BatchKind
			members   []string
			valid     bool
			isCounter bool
		}{
			{"CounterInCounterBatch", cql.CounterBatch, []string{"UPDATE ks.c SET n = n + ? WHERE k = ?", "UPDATE ks.c SET n = n + 1 WHERE k = 1"}, true, true},
			{"CounterInLoggedBatch", cql.LoggedBatch, []string{"UPDATE ks.c SET n = n + ? WHERE k = ?"}, false, true},
			{"CounterInUnloggedBatch", cql.UnloggedBatch, []string{"UPDATE ks.t SET v = ? WHERE k = 1", "UPDATE ks.c SET n = n + ? WHERE k = ?"}, true, true},
			{"CounterAndInsertInUnloggedBatch", cql.UnloggedBatch, []string{"INSERT INTO ks.t (v) VALUES (?)", "UPDATE ks.c SET n = n + ? WHERE k = ?"}, false, true},
			{"InsertInCounterBatch", cql.CounterBatch, []string{"UPDATE ks.c SET n = n + 1 WHERE k = 1", "insert INTO ks.t (v) VALUES (?)"}, false, false},
			{"LiteralCounterInCounterBatch", cql.CounterBatch, []string{"UPDATE ks.c SET n = n + 1 WHERE k = 1"}, true, false},
			{"InsertInLoggedBatch", cql.LoggedBatch, []string{"INSERT INTO ks.t (v) VALUES (?)"}, true, false},
		} {
			t.Run(c.name, func(t *testing.T) {
				batch := Batch{Kind: c.kind}
				for _, member := range c.members {
					values := plain
					if strings.Contains(member, "n + ?") {
						values = counter
					}
					batch.appendEntry(s, cqlText{}, member, &r, true, false, values, 0)
				}
				err := validateBatch(s, &batch)
				if c.valid != (err == nil) {
					t.Fatalf("validateBatch = %v, want valid %v", err, c.valid)
				}
				if err != nil && (!errors.As(err, new(*cql.ValidationError)) || !strings.Contains(err.Error(), "cql.CounterBatch")) {
					t.Fatalf("validateBatch = %v, want a ValidationError naming cql.CounterBatch", err)
				}
				var request InternalExecutionRequest
				batch.queryExec(&request, new(queryState))
				if request.hasCounter != (c.isCounter || c.kind == cql.CounterBatch) {
					t.Fatalf("hasCounter = %v", request.hasCounter)
				}
				batch.Reset()
				if batch.counterMember || batch.plainMember {
					t.Fatal("Reset kept the counter flags")
				}
			})
		}
	})

	t.Run("AddToBatch", func(t *testing.T) {
		// Size counts each value with its 4-byte length prefix.
		t.Run("Size", func(t *testing.T) {
			q := testOwnedQuery(t)
			var batch Batch
			if batch.Size() != 0 || (*Batch)(nil).Size() != 0 {
				t.Fatal("empty batch has a size")
			}
			want := 0
			for _, value := range [][]byte{[]byte("a"), []byte("batch entry"), nil} {
				if err := q.AddToBatch(&batch, value); err != nil {
					t.Fatal(err)
				}
				want += 4 + len(value)
				if got := batch.Size(); got != want {
					t.Fatalf("Size() = %d, want %d", got, want)
				}
			}
			batch.Reset()
			if batch.Size() != 0 {
				t.Fatalf("Size() = %d after Reset", batch.Size())
			}
		})

		t.Run("DoesNotAllocate", func(t *testing.T) {
			q := testOwnedQuery(t)
			var batch Batch
			value := []byte("batch entry")
			fill := func() {
				for i := 0; i < 16; i++ {
					if err := q.AddToBatch(&batch, value); err != nil {
						t.Fatal(err)
					}
				}
				batch.Reset()
			}
			fill() // grow the batch to its working size
			if n := testing.AllocsPerRun(100, fill); n != 0 {
				t.Fatalf("AddToBatch and Reset allocate %v times per batch", n)
			}
		})

		// TestBatch/AddToBatch/EncodesIntoBatchStorage checks that each entry's
		// values are encoded into the batch's own storage, back to back, and
		// that later input mutation leaves them alone.
		t.Run("EncodesIntoBatchStorage", func(t *testing.T) {
			q := testOwnedQuery(t)
			var batch Batch
			first, second := []byte("first"), []byte("second value")
			for _, v := range [][]byte{first, second} {
				if err := q.AddToBatch(&batch, v); err != nil {
					t.Fatal(err)
				}
			}
			first[0], second[0] = 'X', 'X'
			var want []byte
			for _, v := range []string{"first", "second value"} {
				want = binary.BigEndian.AppendUint32(want, uint32(len(v)))
				want = append(want, v...)
			}
			if !bytes.Equal(batch.values, want) {
				t.Fatalf("batch values %q, want %q", batch.values, want)
			}
			if e := batch.entries[1]; e.start != 9 || e.end != len(want) || e.count != 1 {
				t.Fatalf("second entry %+v", e)
			}
			if n := q.buffer.RetainedBytes(); n != 0 {
				t.Fatalf("AddToBatch used the query's buffer: %d bytes retained", n)
			}
		})

		// TestBatch/AddToBatch/FailedEncodingKeepsBatch checks that an encoding
		// error leaves the batch as it was.
		t.Run("FailedEncodingKeepsBatch", func(t *testing.T) {
			s, _ := attachmentSession()
			q, err := unpreparedQuery(s, binding.Statement[[]byte, cql.EmptyRow]{Kind: cql.OrdinaryStatement, CQL: "INSERT INTO ks.t(v) VALUES(?)", Params: cql.OneParam[[]byte](failingBlobEncoder{}), BindMarkers: cql.NewColumns(cql.ColumnSpec{Name: "v", Type: cql.BlobType})}, Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer q.Close()
			var batch Batch
			if err := q.AddToBatch(&batch, []byte("kept")); err != nil {
				t.Fatal(err)
			}
			values := bytes.Clone(batch.values)
			// The encoder writes its value before failing.
			if err := q.AddToBatch(&batch, []byte("fail")); !errors.Is(err, errFailingBlob) {
				t.Fatal(err)
			}
			if batch.Len() != 1 || !bytes.Equal(batch.values, values) {
				t.Fatalf("failed append changed the batch: %d entries, %q", batch.Len(), batch.values)
			}
		})

		// TestBatch/AddToBatch/BusyQuery checks that a query that is executing,
		// or holds an open handle, still appends.
		t.Run("BusyQuery", func(t *testing.T) {
			q := testOwnedQuery(t)
			if err := q.state.begin(context.Background()); err != nil {
				t.Fatal(err)
			}
			defer q.state.owner.InternalRelease()
			var batch Batch
			if err := q.AddToBatch(&batch, []byte("v")); err != nil {
				t.Fatal(err)
			}
			if batch.Len() != 1 {
				t.Fatal(batch.Len())
			}
		})

		// TestBatch/AddToBatch/PreparedTakesNoPooledQuery checks that
		// Prepared.AddToBatch encodes without creating the statement's pool.
		t.Run("PreparedTakesNoPooledQuery", func(t *testing.T) {
			s, _, peers := runtimeTestSession(t, 1)
			defer s.Close()
			defer peers[0].Close()
			p := oneShotPrepareWrite(t, s, peers[0], make(chan oneShotRequest, 1))
			var batch Batch
			for i := range int32(3) {
				if err := p.AddToBatch(&batch, i); err != nil {
					t.Fatal(err)
				}
			}
			if batch.Len() != 3 {
				t.Fatal(batch.Len())
			}
			if p.privateStorage.pool != nil || queryPools(s) != 0 {
				t.Fatal("AddToBatch created a query pool")
			}
			fill := func() {
				batch.Reset()
				for i := range int32(16) {
					if err := p.AddToBatch(&batch, i); err != nil {
						t.Fatal(err)
					}
				}
			}
			fill()
			if n := testing.AllocsPerRun(100, fill); n != 0 {
				t.Fatalf("Prepared.AddToBatch and Reset allocate %v times per batch", n)
			}
		})

		// TestBatch/AddToBatch/ResultColumnsRejected checks that a prepared
		// statement with result columns, such as a SELECT, is refused as a
		// member with the ValidationError Exec would return, leaving the
		// batch unchanged.
		t.Run("ResultColumnsRejected", func(t *testing.T) {
			s, _, peers := runtimeTestSession(t, 1)
			defer s.Close()
			defer peers[0].Close()
			p := oneShotPrepare(t, s, peers[0], make(chan oneShotRequest, 1))
			var batch Batch
			err := p.AddToBatch(&batch, 1)
			if ve, ok := errors.AsType[*cql.ValidationError](err); !ok || ve.Field != "Add" {
				t.Fatalf("AddToBatch of a SELECT = %v, want a ValidationError of Add", err)
			}
			if batch.Len() != 0 || batch.Size() != 0 {
				t.Fatalf("rejected member changed the batch: %d statements, %d bytes", batch.Len(), batch.Size())
			}
		})
	})

	t.Run("Exec", func(t *testing.T) {
		t.Run("AttemptReusesWireBatch", func(t *testing.T) {
			s, conns, _ := runtimeTestSession(t, 1)
			q := batchTestQuery(t, s)
			var batch Batch
			if err := q.AddToBatch(&batch, []byte("v")); err != nil {
				t.Fatal(err)
			}
			state := batch.begin()
			rt := InternalRuntimeFor(s)
			ctx := context.Background()
			first, err := rt.prepareBatchAttempt(ctx, conns[0], state, nil, prepareCaller{})
			if err != nil || first != &state.attempt {
				t.Fatal("first attempt did not take the state's wire batch", err)
			}
			// A concurrent, speculative attempt builds its own.
			second, err := rt.prepareBatchAttempt(ctx, conns[0], state, nil, prepareCaller{})
			if err != nil || second == first || len(second.Items) != 1 {
				t.Fatal("concurrent attempt shared the wire batch", err)
			}
			// A repair refills the attempt's own wire batch.
			if again, err := rt.prepareBatchAttempt(ctx, conns[0], state, first, prepareCaller{}); err != nil || again != first {
				t.Fatal("repair did not refill the wire batch", err)
			}
			state.releaseAttempt(second)
			if !state.attemptBusy.Load() {
				t.Fatal("another attempt's release freed the wire batch")
			}
			state.releaseAttempt(first)
			if next, _ := rt.prepareBatchAttempt(ctx, conns[0], state, nil, prepareCaller{}); next != &state.attempt {
				t.Fatal("released wire batch not reused")
			}
		})

		// The server names one missing statement per UNPREPARED response, and under
		// prepared cache pressure it can have evicted several of a batch's
		// statements. The batch is repaired once per missing statement.
		t.Run("RepairsEveryEvictedStatement", func(t *testing.T) {
			s, _, peers := runtimeTestSession(t, 1)
			implCluster.SessionData(s).InternalCfg.Keyspace = "ks"
			typ := cql.BlobType
			columns := cql.NewColumns(cql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "value", Type: typ})
			query := func(id string) *Query[[]byte, cql.EmptyRow] {
				state, hp := preparedState(t, s, cql.NewColumns())
				hp.InternalId = []byte(id)
				state.InternalStatement = "INSERT INTO ks.tbl(value) VALUES(?) -- " + id
				state.InternalParameters = columns
				state.InternalInfo.PartitionKeyIndexes = []int{0}
				handle := new(Prepared[[]byte, cql.EmptyRow])
				PreparedData(handle).InternalState = state
				PreparedData(handle).params = codecTestMust(cql.OneParam(cql.ByteSliceCodec).Compile(columns))
				PreparedData(handle).rows = cql.Row[cql.EmptyRow]()
				PreparedData(handle).plans = &InternalResultPlanCache[cql.EmptyRow]{}
				q := codecTestMust(handle.Query(Options{}))
				t.Cleanup(q.Close)
				return q
			}
			first, second := query("id1"), query("id2")
			var batch Batch
			if err := first.AddToBatch(&batch, []byte("a")); err != nil {
				t.Fatal(err)
			}
			if err := second.AddToBatch(&batch, []byte("b")); err != nil {
				t.Fatal(err)
			}
			serverDone := make(chan error, 1)
			go func() {
				// BATCH -> UNPREPARED id1, PREPARE, BATCH -> UNPREPARED id2, PREPARE, BATCH -> void.
				responses := []func(stream int) []byte{
					func(stream int) []byte { return errorResponse(t, stream, cqlerr.CodeUnprepared, []byte("id1")) },
					func(stream int) []byte {
						return typedTestResponse(t, 4, stream, preparedBody([]byte("id1"), columns, cql.NewColumns(), 0))
					},
					func(stream int) []byte { return errorResponse(t, stream, cqlerr.CodeUnprepared, []byte("id2")) },
					func(stream int) []byte {
						return typedTestResponse(t, 4, stream, preparedBody([]byte("id2"), columns, cql.NewColumns(), 0))
					},
					func(stream int) []byte {
						return typedTestResponse(t, 4, stream, binary.BigEndian.AppendUint32(nil, frm.ResultKindVoid))
					},
				}
				for _, respond := range responses {
					_, stream, _, err := readRequest(peers[0])
					if err == nil {
						_, err = peers[0].Write(respond(stream))
					}
					if err != nil {
						serverDone <- err
						return
					}
				}
				serverDone <- nil
			}()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if _, err := InternalWrapSession(s).ExecBatch(ctx, &batch, CompiledOptions{}); err != nil {
				t.Fatal(err)
			}
			if err := <-serverDone; err != nil {
				t.Fatal(err)
			}
		})

		t.Run("SendsEntriesAndReusesStorage", func(t *testing.T) {
			s, _, peers := runtimeTestSession(t, 1)
			q := batchTestQuery(t, s)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			type request struct {
				op   byte
				body []byte
			}
			requests := make(chan request, 3)
			go func() {
				for i := 0; i < 3; i++ {
					op, body := batchTestServe(t, peers[0])
					requests <- request{op, body}
				}
			}()
			var batch Batch
			for _, v := range []string{"first", "second"} {
				if err := q.AddToBatch(&batch, []byte(v)); err != nil {
					t.Fatal(err)
				}
			}
			if batch.Len() != 2 {
				t.Fatal(batch.Len())
			}
			// A batch may be sent again unchanged.
			for i := 0; i < 2; i++ {
				if _, err := InternalWrapSession(s).ExecBatch(ctx, &batch, CompiledOptions{}); err != nil {
					t.Fatal(err)
				}
				r := <-requests
				if r.op != byte(frm.OpBatch) || r.body[0] != byte(cql.LoggedBatch) || !bytes.Contains(r.body, []byte("first")) || !bytes.Contains(r.body, []byte("second")) {
					t.Fatalf("request %d: op %#x body %q", i, r.op, r.body)
				}
			}
			if !batch.drained() || batch.shared {
				t.Fatal("a completed execution did not drain")
			}
			values := &batch.values[0]
			batch.Kind = cql.UnloggedBatch
			batch.Reset()
			if batch.Len() != 0 || batch.Kind != cql.UnloggedBatch {
				t.Fatal(batch.Len(), batch.Kind)
			}
			if err := q.AddToBatch(&batch, []byte("third")); err != nil {
				t.Fatal(err)
			}
			if &batch.values[0] != values {
				t.Fatal("Reset did not keep the storage")
			}
			// The Request hook learns the batch's kind.
			var started observe.RequestStart
			observed, err := NewCompiledOptions(s, Options{Hooks: observe.Hooks{Request: func(ctx context.Context, start observe.RequestStart) context.Context {
				started = start
				return ctx
			}}})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := InternalWrapSession(s).ExecBatch(ctx, &batch, observed); err != nil {
				t.Fatal(err)
			}
			if started.Batch != cql.Some(cql.UnloggedBatch) || len(started.BatchStatements) != 1 {
				t.Fatalf("RequestStart.Batch = %v with %d statements, want an unlogged batch of 1", started.Batch, len(started.BatchStatements))
			}
			r := <-requests
			if r.body[0] != byte(cql.UnloggedBatch) || !bytes.Contains(r.body, []byte("third")) || bytes.Contains(r.body, []byte("first")) {
				t.Fatalf("body %q", r.body)
			}
		})
	})

	t.Run("Reset", func(t *testing.T) {
		t.Run("LeavesStorageToUndrainedExecution", func(t *testing.T) {
			q := testOwnedQuery(t)
			for _, tc := range []struct {
				name string
				// start models an execution that was cancelled while its writer
				// still reads the batch; it returns the writer's release.
				start func(*Batch) func()
			}{
				{"query", func(batch *Batch) func() {
					sender := testOwnedQuery(t)
					if err := sender.state.begin(context.Background()); err != nil {
						t.Fatal(err)
					}
					var request InternalExecutionRequest
					batch.queryExec(&request, &sender.state)
					return sender.state.owner.InternalRelease
				}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					var batch Batch
					if err := q.AddToBatch(&batch, []byte("in flight")); err != nil {
						t.Fatal(err)
					}
					release := tc.start(&batch)
					inflight, entry := batch.values, batch.entries[0]
					batch.Reset()
					if err := q.AddToBatch(&batch, []byte("next batch")); err != nil {
						t.Fatal(err)
					}
					if got := string(inflight[entry.start+4 : entry.end]); got != "in flight" {
						t.Fatalf("in-flight values overwritten: %q", got)
					}
					// The writer finishing drains the execution; the next Reset
					// reuses the storage again.
					release()
					if !batch.drained() {
						t.Fatal("execution did not drain")
					}
					values := &batch.values[0]
					batch.Reset()
					if err := q.AddToBatch(&batch, []byte("reused")); err != nil {
						t.Fatal(err)
					}
					if &batch.values[0] != values {
						t.Fatal("Reset did not reuse drained storage")
					}
				})
			}
		})
	})

	// TestBatch/MaxStatements checks that a batch takes MaxBatchStatements
	// statements, the native protocol's limit, and refuses the next without
	// changing.
	t.Run("MaxStatements", func(t *testing.T) {
		s, _, _ := runtimeTestSession(t, 0)
		var batch Batch
		for i := range implCluster.MaxBatchStatements {
			if err := batch.add(s, cqlText{}, "UPDATE t SET v=1", &routing.Info{StatementKind: cql.OrdinaryStatement}, false, false, model.EncodedValues{}); err != nil {
				t.Fatalf("statement %d: %v", i+1, err)
			}
		}
		err := batch.add(s, cqlText{}, "UPDATE t SET v=1", &routing.Info{StatementKind: cql.OrdinaryStatement}, false, false, model.EncodedValues{})
		if _, ok := errors.AsType[*cql.ValidationError](err); !ok {
			t.Fatalf("statement %d: %v, want a cql.ValidationError", implCluster.MaxBatchStatements+1, err)
		}
		if batch.Len() != implCluster.MaxBatchStatements {
			t.Fatalf("batch holds %d statements", batch.Len())
		}
	})

	// TestBatch/KindOnWire checks that each batch kind is sent as its native
	// protocol type byte, counter batches included.
	t.Run("KindOnWire", func(t *testing.T) {
		for _, kind := range []cql.BatchKind{cql.LoggedBatch, cql.UnloggedBatch, cql.CounterBatch} {
			t.Run(kind.String(), func(t *testing.T) {
				s, _, peers := runtimeTestSession(t, 1)
				q := batchTestUpdate(t, s)
				served := make(chan []byte, 1)
				go func() {
					_, body := batchTestServe(t, peers[0])
					served <- body
				}()
				batch := Batch{Kind: kind}
				if err := q.AddToBatch(&batch, []byte("v")); err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if _, err := InternalWrapSession(s).ExecBatch(ctx, &batch, CompiledOptions{}); err != nil {
					t.Fatal(err)
				}
				if body := <-served; len(body) == 0 || body[0] != byte(kind) {
					t.Fatalf("batch type byte %v, want %d", body[:min(len(body), 1)], kind)
				}
			})
		}
	})

	t.Run("StatementKind", func(t *testing.T) {
		s, _, _ := runtimeTestSession(t, 0)
		for _, tc := range []struct {
			kinds []cql.StatementKind
			want  cql.StatementKind
		}{
			// Members join with their kind resolved, so a batch is ordinary
			// unless one member is conditional.
			{[]cql.StatementKind{cql.OrdinaryStatement, cql.OrdinaryStatement}, cql.OrdinaryStatement},
			{[]cql.StatementKind{cql.ConditionalStatement}, cql.ConditionalStatement},
			{[]cql.StatementKind{cql.OrdinaryStatement, cql.ConditionalStatement, cql.OrdinaryStatement}, cql.ConditionalStatement},
		} {
			var batch Batch
			for _, kind := range tc.kinds {
				if err := batch.add(s, cqlText{}, "UPDATE t SET v=1", &routing.Info{StatementKind: kind}, false, false, model.EncodedValues{}); err != nil {
					t.Fatal(err)
				}
			}
			if batch.routing.StatementKind != tc.want {
				t.Errorf("%v: kind %v, want %v", tc.kinds, batch.routing.StatementKind, tc.want)
			}
		}
	})

	t.Run("Validation", func(t *testing.T) {
		s, _, _ := runtimeTestSession(t, 0)
		q := batchTestQuery(t, s)
		session := InternalWrapSession(s)
		other := testOwnedQuery(t)
		otherSession := InternalWrapSession(other.state.runtime.Core)
		ctx := context.Background()
		var batch Batch
		if _, err := session.ExecBatch(ctx, &batch, CompiledOptions{}); err == nil {
			t.Fatal("empty batch sent")
		}
		if err := q.AddToBatch(nil, []byte("v")); err == nil {
			t.Fatal("nil batch accepted")
		}
		if err := q.AddToBatch(&batch, []byte("v")); err != nil {
			t.Fatal(err)
		}
		if err := other.AddToBatch(&batch, []byte("v")); err == nil || batch.Len() != 1 {
			t.Fatal("statement of another session added", err)
		}
		if _, err := otherSession.ExecBatch(ctx, &batch, CompiledOptions{}); err == nil {
			t.Fatal("batch sent on another session")
		}
		batch.Kind = cql.BatchKind(42)
		if _, err := session.ExecBatch(ctx, &batch, CompiledOptions{}); err == nil {
			t.Fatal("unknown batch kind sent")
		}
		batch.Kind = cql.LoggedBatch
		if err := q.state.begin(ctx); err != nil {
			t.Fatal(err)
		}
		// AddToBatch uses none of the query's execution state.
		if err := q.AddToBatch(&batch, []byte("v")); err != nil {
			t.Fatal("busy query did not append", err)
		}
		q.state.owner.InternalRelease()
		closeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		q.Close()
		if err := q.Wait(closeCtx); err != nil {
			t.Fatal(err)
		}
		if err := q.AddToBatch(&batch, []byte("v")); !errors.Is(err, cqlerr.ErrClosed) {
			t.Fatal("closed query appended", err)
		}
		if batch.Len() != 2 {
			t.Fatal(batch.Len())
		}
	})
}
