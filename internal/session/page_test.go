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
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	implCluster "github.com/scylladb/gocql/v2/internal/cluster"
	"github.com/scylladb/gocql/v2/internal/cqltype"
	implModel "github.com/scylladb/gocql/v2/internal/model"
	"github.com/scylladb/gocql/v2/internal/transport"
	"github.com/scylladb/gocql/v2/internal/wire"
)

func TestPage(t *testing.T) {
	t.Run("Close", func(t *testing.T) {
		t.Run("CompletionCanInspect", func(t *testing.T) {
			p := testPage(t)
			pageObserved := false
			PageData(p).release = func() { _ = p.Err(); _ = p.Close(); pageObserved = true }
			p.Close()
			if !pageObserved {
				t.Fatal("page completion missing")
			}
			rows := func() Rows[cql.Bytes] {
				opaqueStorageValuexxxxxxxx := newRows[cql.Bytes]()
				RowsData(opaqueStorageValuexxxxxxxx).page = testPage(t)
				RowsData(opaqueStorageValuexxxxxxxx).ctx = context.Background()
				return opaqueStorageValuexxxxxxxx
			}()
			rowsObserved := false
			RowsData(rows).release = func() { _ = rows.Err(); _ = rows.Info(); _ = rows.Close(); rowsObserved = true }
			rows.Close()
			if !rowsObserved {
				t.Fatal("rows completion missing")
			}
		})

		t.Run("ReleasesExactlyOnce", func(t *testing.T) {
			p := testPage(t, "value")
			var releases atomic.Int32
			PageData(p).release = func() { releases.Add(1); _ = p.Err(); _ = p.Close() }
			// A Page is not safe for concurrent use: Close is idempotent, also from
			// its own completion callback.
			for i := 0; i < 32; i++ {
				_ = p.Close()
			}
			if releases.Load() != 1 {
				t.Fatal("page release count", releases.Load())
			}
			var wg sync.WaitGroup
			rows := func() Rows[cql.Bytes] {
				opaqueStorageValuexxxxxxxxx := newRows[cql.Bytes]()
				RowsData(opaqueStorageValuexxxxxxxxx).page = testPage(t)
				RowsData(opaqueStorageValuexxxxxxxxx).ctx = context.Background()
				return opaqueStorageValuexxxxxxxxx
			}()
			releases.Store(0)
			RowsData(rows).release = func() { releases.Add(1); _ = rows.Info(); _ = rows.Close() }
			for i := 0; i < 32; i++ {
				wg.Add(1)
				go func() { defer wg.Done(); _ = rows.Close() }()
			}
			wg.Wait()
			if releases.Load() != 1 {
				t.Fatal("rows release count", releases.Load())
			}
		})

		// A closed handle gave its pooled query back, and the query's cancel
		// would finish the execution another goroutine runs on it before its
		// generation shows: closing again must not cancel.
		t.Run("AgainLeavesTheQueryAlone", func(t *testing.T) {
			var cancels atomic.Int32
			p := testPage(t, "value")
			PageData(p).cancel = func() { cancels.Add(1) }
			_ = p.Close()
			_ = p.Close()
			if cancels.Load() != 1 {
				t.Fatal("page cancels", cancels.Load())
			}
			cancels.Store(0)
			rows := newRows[cql.Bytes]()
			RowsData(rows).page = testPage(t)
			RowsData(rows).ctx = context.Background()
			RowsData(rows).cancel = func() { cancels.Add(1) }
			_ = rows.Close()
			after := cancels.Load()
			_ = rows.Close()
			if cancels.Load() != after {
				t.Fatal("rows cancelled again on a second Close")
			}
		})
	})

	t.Run("NextInto", func(t *testing.T) {
		t.Run("MixedCurrentAndRetention", func(t *testing.T) {
			p := testPage(t, "one", "two", "three")
			defer p.Close()
			var first, second cql.Bytes
			if !p.NextInto(&first) || string(ownedBytesForTest(first)) != "one" {
				t.Fatal(p.Err())
			}
			retained := codecTestMust(p.Retain())
			defer retained.Close()
			original := first
			first = cql.BorrowBytes([]byte("edited"))
			if string(ownedBytesForTest(codecTestMust(p.Clone()))) != "edited" {
				t.Fatal("current destination not observed")
			}
			if !p.NextInto(&second) || string(ownedBytesForTest(second)) != "two" || string(ownedBytesForTest(first)) != "edited" {
				t.Fatal("NextInto modified old destination")
			}
			if !p.NextInto(&second) || string(ownedBytesForTest(second)) != "three" {
				t.Fatal(p.Err())
			}
			if p.NextInto(&second) || second.Len() != 0 || p.Err() != nil {
				t.Fatal("exhaustion", p.Err())
			}
			if p.NextInto(nil) || p.Err() != nil {
				t.Fatal("terminal nil replaced exhaustion", p.Err())
			}
			if string(ownedBytesForTest(original)) != "one" {
				t.Fatal("retention lost")
			}
			p.Close()
			if string(ownedBytesForTest(original)) != "one" {
				t.Fatal("close lost retained page")
			}
			retained.Close()
			if _, err := original.At(0); !errors.Is(err, cql.ErrReleased) {
				t.Fatal(err)
			}
		})

		t.Run("PartialErrorClears", func(t *testing.T) {
			integer := cql.ScalarType(cql.KindInt)
			blob := cql.ScalarType(cql.KindBlob)
			type row struct {
				Number int32
				Value  cql.Bytes
				Unused int
			}
			cols := cql.NewColumns(cql.ColumnSpec{Name: "n", Type: integer}, cql.ColumnSpec{Name: "v", Type: blob})
			body := typedTestChain(t, []byte{0, 0, 0, 4, 0, 0, 0, 7, 0, 0, 0, 5, 1})
			decoder := cql.Row(cql.Column("n", cql.Int32Codec, func(r *row) *int32 { return &r.Number }), cql.Column("v", cql.BytesViewCodec, func(r *row) *cql.Bytes { return &r.Value }))
			p := codecTestMust(InternalNewPage(&transport.InternalResponsePage{ResponseData: implModel.ResponseData{Columns: cols, Rows: body, RowCount: 1, Owner: wire.NewLease(body, nil)}}, decoder, nil))
			defer p.Close()
			dst := row{Unused: 8}
			if p.NextInto(&dst) || dst.Number != 0 || dst.Unused != 0 || p.Err() == nil {
				t.Fatal("partial row published", dst, p.Err())
			}
		})

		t.Run("TerminalClearing", func(t *testing.T) {
			for _, mode := range []string{"empty", "nil", "closed", "malformed", "cancelled"} {
				t.Run(mode, func(t *testing.T) {
					p := testPage(t, "one")
					defer p.Close()
					dst := cql.BorrowBytes([]byte("stale"))
					switch mode {
					case "empty":
						p = testPage(t)
						defer p.Close()
					case "nil":
						if p.NextInto(nil) {
							t.Fatal("nil accepted")
						}
						if _, ok := errors.AsType[*cql.ValidationError](p.Err()); !ok || PageData(p).index != 0 {
							t.Fatal(p.Err())
						}
					case "closed":
						p.Close()
					case "malformed":
						PageData(p).response.Rows = typedTestChain(t, []byte{0, 0, 0, 5, 1})
						PageData(p).InternalCursor = wire.CursorOver(PageData(p).response.Rows)
					case "cancelled":
						ctx, cancel := context.WithCancel(context.Background())
						cancel()
						PageData(p).ctx = ctx
					}
					if p.NextInto(&dst) || dst.Len() != 0 {
						t.Fatal("false did not clear destination")
					}
					previous := p.Err()
					if p.NextInto(nil) || p.Err() != previous {
						t.Fatal("terminal error changed", p.Err())
					}
				})
			}
		})
	})

	t.Run("SessionClose", func(t *testing.T) {
		t.Run("DeliveredSurvivesUntilAdvance", func(t *testing.T) {
			for _, manual := range []bool{false, true} {
				t.Run(fmt.Sprint(manual), func(t *testing.T) {
					s, conns, peers := runtimeTestSession(t, 1)
					serverDone := make(chan struct{})
					go func() {
						defer close(serverDone)
						stream := typedTestReadRequest(t, conns[0], peers[0])
						_, _ = peers[0].Write(typedTestResponse(t, 4, stream, runtimeRowsBody([]byte("more"), "delivered")))
					}()
					b := runtimeQuery(t)
					defer b.Close()
					var dst cql.Bytes
					if manual {
						p := codecTestMust(RunPage(context.Background(), s, b, cql.PageState{}, 0, CompiledOptions{}))
						defer p.Close()
						if !p.NextInto(&dst) {
							t.Fatal(p.Err())
						}
						before := dst
						_ = s.Close()
						if string(ownedBytesForTest(before)) != "delivered" {
							t.Fatal("shutdown recycled delivered page")
						}
						if p.NextInto(&dst) || dst.Len() != 0 || !errors.Is(p.Err(), cqlerr.ErrClosed) {
							t.Fatal("closed page advance", p.Err())
						}
					} else {
						r := codecTestMust(Run(context.Background(), s, b, CompiledOptions{}))
						defer r.Close()
						if !r.NextInto(&dst) {
							t.Fatal(r.Err())
						}
						before := dst
						_ = s.Close()
						if string(ownedBytesForTest(before)) != "delivered" {
							t.Fatal("shutdown recycled delivered rows")
						}
						if r.NextInto(&dst) || dst.Len() != 0 || !errors.Is(r.Err(), cqlerr.ErrClosed) {
							t.Fatal("closed rows advance", r.Err())
						}
					}
					<-serverDone
				})
			}
		})

		t.Run("PreservesDeliveredAndDrains", func(t *testing.T) {
			for _, automatic := range []bool{false, true} {
				t.Run(map[bool]string{false: "page", true: "rows"}[automatic], func(t *testing.T) {
					s, cs, ps := runtimeTestSession(t, 1)
					implCluster.SessionData(s).InternalCtx, implCluster.SessionData(s).InternalCancel = context.WithCancel(context.Background())
					go func() {
						stream := typedTestReadRequest(t, cs[0], ps[0])
						_, _ = ps[0].Write(typedTestResponse(t, 4, stream, runtimeRowsBody(nil, "retained")))
					}()
					b := runtimeQuery(t)
					var view cql.Bytes
					var advance func() bool
					var closeRows func() error
					var retain func() (*PageLease, error)
					if automatic {
						r, err := Run(context.Background(), s, b, CompiledOptions{})
						if err != nil {
							t.Fatal(err)
						}
						if !r.NextInto(&view) {
							t.Fatal(r.Err())
						}
						advance = func() bool { var next cql.Bytes; return r.NextInto(&next) }
						closeRows = r.Close
						retain = r.Retain
					} else {
						p, err := RunPage(context.Background(), s, b, cql.PageState{}, 0, CompiledOptions{})
						if err != nil {
							t.Fatal(err)
						}
						if !p.NextInto(&view) {
							t.Fatal(p.Err())
						}
						advance = func() bool { var next cql.Bytes; return p.NextInto(&next) }
						closeRows = p.Close
						retain = p.Retain
					}
					lease, err := retain()
					if err != nil {
						t.Fatal(err)
					}
					defer lease.Close()
					b.Close()
					var wg sync.WaitGroup
					for i := 0; i < 4; i++ {
						wg.Add(1)
						go func() { defer wg.Done(); s.Close() }()
					}
					wg.Wait()
					ctx, cancel := context.WithTimeout(context.Background(), time.Second)
					defer cancel()
					if err := b.Wait(ctx); err != nil {
						t.Fatal(err)
					}
					if string(ownedBytesForTest(view)) != "retained" {
						t.Fatal("shutdown invalidated current row")
					}
					if advance() {
						t.Fatal("advance after shutdown")
					}
					closeRows()
					if string(ownedBytesForTest(view)) != "retained" {
						t.Fatal("retained lease lost")
					}
					if _, err := Run(context.Background(), s, b, CompiledOptions{}); !errors.Is(err, cqlerr.ErrClosed) {
						t.Fatal(err)
					}
				})
			}
		})
	})

	t.Run("State", func(t *testing.T) {
		t.Run("EmptyContinuationSurvivesClose", func(t *testing.T) {
			p := testPage(t)
			PageData(p).response.State = cqltype.PageStateOwned([]byte{})
			state := p.State()
			p.Close()
			if !state.More() || state.Complete() || cqltype.PageToken(state) == nil || len(cqltype.PageToken(state)) != 0 {
				t.Fatal("empty continuation collapsed")
			}
			if !p.State().More() {
				t.Fatal("close lost state")
			}
		})
	})
}

// newRows returns a handle over new, empty iterator storage, for tests
// that assemble an iterator directly.
func newRows[R any]() Rows[R] { return newRowsHandle(new(rowsImpl[R])) }
