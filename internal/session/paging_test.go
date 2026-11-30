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
	"errors"
	"fmt"
	"hash/maphash"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/internal/cqltype"
	"github.com/scylladb/gocql/v2/internal/paging"
	implPaging "github.com/scylladb/gocql/v2/internal/paging"
	"github.com/scylladb/gocql/v2/internal/settings"
)

func TestPaging(t *testing.T) {
	t.Run("History", func(t *testing.T) {
		t.Run("CyclesLimitsAndTokenIdentity", func(t *testing.T) {
			h := implPaging.InternalPagingHistory{InternalMaxCount: 4, InternalMaxBytes: 4}
			a, b := cqltype.PageStateOwned([]byte("a")), cqltype.PageStateOwned([]byte("b"))
			if h.InternalAdd(a) != nil || h.InternalAdd(b) != nil || !errors.Is(h.InternalAdd(a), cqlerr.ErrPagingNoProgress) {
				t.Fatal("nonconsecutive cycle")
			}
			if h.InternalCount != 2 || h.InternalBytes != 2 {
				t.Fatal("cycle stored twice")
			}
			entry := h.InternalEntries
			found := false
			for _, v := range entry {
				if bytes.Equal(cqltype.PageToken(v.InternalState), cqltype.PageToken(a)) {
					found = &cqltype.PageToken(v.InternalState)[0] == &cqltype.PageToken(a)[0]
				}
			}
			if !found {
				t.Fatal("history copied payload")
			}
			if h.InternalAdd(cqltype.PageStateOwned([]byte{})) != nil || !errors.Is(h.InternalAdd(cqltype.PageStateOwned([]byte{})), cqlerr.ErrPagingNoProgress) {
				t.Fatal("empty cycle")
			}
			if !errors.Is(h.InternalAdd(cqltype.PageStateOwned([]byte("long"))), cqlerr.ErrPagingStateLimit) || h.InternalCount != 3 {
				t.Fatal("byte limit")
			}
			h = implPaging.InternalPagingHistory{InternalMaxCount: 1, InternalMaxBytes: 100}
			if h.InternalAdd(a) != nil || !errors.Is(h.InternalAdd(b), cqlerr.ErrPagingStateLimit) {
				t.Fatal("count limit")
			}
		})

		t.Run("HashCollisionComparesFullBytes", func(t *testing.T) {
			a, b := cqltype.PageStateOwned([]byte("a")), cqltype.PageStateOwned([]byte("b"))
			h := implPaging.InternalPagingHistory{InternalMaxCount: 4, InternalMaxBytes: 8}
			_ = h.InternalAdd(b)
			h.InternalSpill()
			hash := maphash.Bytes(h.InternalSeed, cqltype.PageToken(b))
			h.InternalEntries[hash] = implPaging.InternalPagingHistoryEntry{InternalState: a}
			h.InternalCount = 1
			h.InternalBytes = 1
			if err := h.InternalAdd(b); err != nil {
				t.Fatal("hash collision mistaken for equality", err)
			}
			if h.InternalCount != 2 || h.InternalEntries[hash].InternalNext == nil {
				t.Fatal("collision entry lost")
			}
			if !errors.Is(h.InternalAdd(b), cqlerr.ErrPagingNoProgress) {
				t.Fatal("exact duplicate lost")
			}
		})

		// The inline history and its spill into the hashed map detect the same
		// repeats and enforce the same limits on either side of the spill.
		t.Run("InlineSpill", func(t *testing.T) {
			token := func(i int) cql.PageState { return cqltype.PageStateOwned([]byte{byte(i), 0xff}) }
			inline := new([paging.InternalInlineHistory]cql.PageState)
			h := implPaging.InternalPagingHistory{InternalMaxCount: 100, InternalMaxBytes: 1000, InternalInline: inline}
			for i := 0; i < 12; i++ {
				if err := h.InternalAdd(token(i)); err != nil {
					t.Fatal(i, err)
				}
				if (h.InternalEntries != nil) != (i >= paging.InternalInlineHistory) {
					t.Fatal("spill at wrong entry", i)
				}
				for j := 0; j <= i; j++ {
					if !errors.Is(h.InternalAdd(token(j)), cqlerr.ErrPagingNoProgress) {
						t.Fatal("repeat lost", i, j)
					}
				}
			}
			if h.InternalCount != 12 || h.InternalBytes != 24 {
				t.Fatal(h.InternalCount, h.InternalBytes)
			}
			for _, held := range inline {
				if cqltype.PageToken(held) != nil {
					t.Fatal("spilled history kept an inline token")
				}
			}
			for _, limit := range []int{3, paging.InternalInlineHistory, paging.InternalInlineHistory + 2} {
				h = implPaging.InternalPagingHistory{InternalMaxCount: limit, InternalMaxBytes: 1000, InternalInline: new([paging.InternalInlineHistory]cql.PageState)}
				for i := 0; i < limit; i++ {
					if err := h.InternalAdd(token(i)); err != nil {
						t.Fatal(limit, i, err)
					}
				}
				if !errors.Is(h.InternalAdd(token(limit)), cqlerr.ErrPagingStateLimit) || !errors.Is(h.InternalAdd(token(0)), cqlerr.ErrPagingNoProgress) {
					t.Fatal("count limit", limit)
				}
				h = implPaging.InternalPagingHistory{InternalMaxCount: 100, InternalMaxBytes: int64(2 * limit), InternalInline: new([paging.InternalInlineHistory]cql.PageState)}
				for i := 0; i < limit; i++ {
					if err := h.InternalAdd(token(i)); err != nil {
						t.Fatal(limit, i, err)
					}
				}
				if !errors.Is(h.InternalAdd(token(limit)), cqlerr.ErrPagingStateLimit) {
					t.Fatal("byte limit", limit)
				}
			}
			h = implPaging.InternalPagingHistory{InternalMaxCount: 100, InternalMaxBytes: 1000, InternalInline: inline}
			_ = h.InternalAdd(token(0))
			h.InternalClear()
			if h.InternalCount != 0 || h.InternalEntries != nil || cqltype.PageToken(inline[0]) != nil || h.InternalAdd(token(0)) != nil {
				t.Fatal("clear")
			}
			// Without inline storage every token goes to the map.
			h = implPaging.InternalPagingHistory{InternalMaxCount: 100, InternalMaxBytes: 1000}
			if h.InternalAdd(token(0)) != nil || h.InternalEntries == nil || !errors.Is(h.InternalAdd(token(0)), cqlerr.ErrPagingNoProgress) {
				t.Fatal("history without inline storage")
			}
		})
	})

	t.Run("Limits", func(t *testing.T) {
		t.Run("ConfigurationAndCompleteState", func(t *testing.T) {
			c := settings.DefaultConfig("localhost")
			c.Limits.MaxPagingStates = 0
			if c.Validate() == nil {
				t.Fatal("zero state budget")
			}
			c = settings.DefaultConfig("localhost")
			c.Limits.MaxPagingStateBytes = -1
			if c.Validate() == nil {
				t.Fatal("negative byte budget")
			}
			// A complete state has nothing left to read: RunPage returns an
			// empty, complete page without touching the session or binding.
			page, err := RunPage[cql.EmptyRow](nil, nil, nil, cqltype.CompletePageState(), 0, CompiledOptions{})
			if err != nil || !page.State().Complete() || page.NextInto(new(cql.EmptyRow)) || page.Close() != nil {
				t.Fatal("complete state did not return an empty complete page", err)
			}
		})
	})

	t.Run("Rows", func(t *testing.T) {
		t.Run("ActiveNilDoesNotPage", func(t *testing.T) {
			s, conns, peers := runtimeTestSession(t, 1)
			go func() {
				stream := typedTestReadRequest(t, conns[0], peers[0])
				_, _ = peers[0].Write(typedTestResponse(t, 4, stream, runtimeRowsBody([]byte("more"))))
			}()
			b := runtimeQuery(t)
			defer b.Close()
			rows := codecTestMust(Run(context.Background(), s, b, CompiledOptions{}))
			defer rows.Close()
			if rows.NextInto(nil) {
				t.Fatal("nil accepted")
			}
			if _, ok := errors.AsType[*cql.ValidationError](rows.Err()); !ok {
				t.Fatal(rows.Err())
			}
			if PageData(RowsData(rows).page).index != 0 {
				t.Fatal("nil consumed row")
			}
		})

		// TestPaging/Rows/PrefetchStaysOnePageAhead checks that prefetch asks
		// for the next page once and only once per page: while the caller
		// reads page one, page two is requested, but page three is not until
		// the caller moves on to page two.
		t.Run("PrefetchStaysOnePageAhead", func(t *testing.T) {
			s, conns, peers := runtimeTestSession(t, 1)
			var requests atomic.Int32
			go func() {
				for i, body := range [][]byte{runtimeRowsBody([]byte("p2"), "a"), runtimeRowsBody([]byte("p3"), "b"), runtimeRowsBody(nil, "c")} {
					stream := typedTestReadRequest(t, conns[0], peers[0])
					requests.Store(int32(i + 1))
					if _, err := peers[0].Write(typedTestResponse(t, 4, stream, body)); err != nil {
						return
					}
				}
			}()
			profile := settings.InternalDefaultProfile()
			profile.Prefetch = 1
			b := runtimeQuery(t)
			defer b.Close()
			rows := codecTestMust(Run(context.Background(), s, b, testOptions(withProfile(Options{}, new(profile)))))
			defer rows.Close()
			var row cql.Bytes
			waitRequests := func(want int32) {
				t.Helper()
				deadline := time.Now().Add(5 * time.Second)
				for requests.Load() < want {
					if time.Now().After(deadline) {
						t.Fatalf("%d requests, want %d", requests.Load(), want)
					}
					time.Sleep(time.Millisecond)
				}
				time.Sleep(20 * time.Millisecond)
				if got := requests.Load(); got != want {
					t.Fatalf("%d requests, want %d", got, want)
				}
			}
			waitRequests(2) // page one, and page two prefetched
			for i, want := range []string{"a", "b", "c"} {
				if !rows.NextInto(&row) || string(ownedBytesForTest(row)) != want {
					t.Fatalf("row %d: %v", i, rows.Err())
				}
				if i == 0 {
					waitRequests(2) // reading page one asks for nothing more
				}
			}
			if rows.NextInto(&row) || rows.Err() != nil {
				t.Fatal(rows.Err())
			}
		})

		t.Run("CycleAndBudgetBeforePrefetch", func(t *testing.T) {
			for _, prefetch := range []int{0, 1} {
				for _, mode := range []string{"cycle", "budget"} {
					t.Run(fmt.Sprintf("prefetch=%v/%s", prefetch, mode), func(t *testing.T) {
						s, conns, peers := runtimeTestSession(t, 1)
						rt := InternalRuntimeFor(s)
						rt.config.Limits.MaxPagingStates = 2
						rt.config.Limits.MaxPagingStateBytes = 2
						profile := settings.InternalDefaultProfile()
						profile.Prefetch = prefetch
						handle := new(profile)
						tokens := []string{"a", "b", "a"}
						if mode == "budget" {
							tokens = tokens[:2]
						}
						serverDone := make(chan struct{})
						go func() {
							defer close(serverDone)
							for _, token := range tokens {
								stream := typedTestReadRequest(t, conns[0], peers[0])
								_, _ = peers[0].Write(typedTestResponse(t, 4, stream, runtimeRowsBody([]byte(token), token)))
							}
						}()
						b := runtimeQuery(t)
						defer b.Close()
						rows := codecTestMust(Run(context.Background(), s, b, testOptions(withProfile(Options{}, handle))))
						defer rows.Close()
						if mode == "budget" {
							RowsData(rows).history.InternalMaxCount = 1
						}
						count := 0
						var row cql.Bytes
						for rows.NextInto(&row) {
							count++
						}
						want := cqlerr.ErrPagingNoProgress
						if mode == "budget" {
							want = cqlerr.ErrPagingStateLimit
						}
						if !errors.Is(rows.Err(), want) {
							t.Fatal(count, rows.Err())
						}
						<-serverDone
					})
				}
			}
		})

		// TestPaging/Rows/RetainedViewSurvivesSessionClose checks that a view
		// borrowed from a row stays readable through Session.Close while a
		// PageLease retains its page, and that the rows report ErrClosed.
		t.Run("RetainedViewSurvivesSessionClose", func(t *testing.T) {
			s, conns, peers := runtimeTestSession(t, 1)
			go func() {
				stream := typedTestReadRequest(t, conns[0], peers[0])
				if _, err := peers[0].Write(typedTestResponse(t, 4, stream, runtimeRowsBody(nil, "kept", "more"))); err != nil {
					t.Error(err)
				}
			}()
			b := runtimeQuery(t)
			defer b.Close()
			rows := codecTestMust(Run(context.Background(), s, b, CompiledOptions{}))
			var view cql.Bytes
			if !rows.NextInto(&view) {
				t.Fatal(rows.Err())
			}
			lease := codecTestMust(rows.Retain())
			s.Close()
			var next cql.Bytes
			if rows.NextInto(&next) || !errors.Is(rows.Err(), cqlerr.ErrClosed) {
				t.Fatalf("rows after Session.Close: %v", rows.Err())
			}
			_ = rows.Close()
			if got := string(ownedBytesForTest(view)); got != "kept" {
				t.Fatalf("retained view reads %q after Session.Close", got)
			}
			lease.Close()
		})

		// TestPaging/Rows/NextIntoPagingAndCloseInterrupt checks that Close
		// interrupts a NextInto blocked on a continuation page, fetched by
		// NextInto itself (prefetch=0) or by the prefetcher (prefetch=1). Close
		// starts only once the blocked NextInto holds the rows' lock: before
		// that, Close would find nothing to interrupt and close idle rows,
		// which reports no error.
		t.Run("NextIntoPagingAndCloseInterrupt", func(t *testing.T) {
			for _, prefetch := range []int{0, 1} {
				t.Run(fmt.Sprintf("prefetch=%d", prefetch), func(t *testing.T) {
					s, conns, peers := runtimeTestSession(t, 1)
					profile := settings.InternalDefaultProfile()
					profile.Prefetch = prefetch
					handle := new(profile)
					nextRequested := make(chan struct{})
					stopped := make(chan struct{})
					go func() {
						defer close(stopped)
						for _, body := range [][]byte{runtimeRowsBody([]byte{}), runtimeRowsBody([]byte("next"), "one")} {
							stream := typedTestReadRequest(t, conns[0], peers[0])
							if _, err := peers[0].Write(typedTestResponse(t, 4, stream, body)); err != nil {
								t.Error(err)
								return
							}
						}
						typedTestReadRequest(t, conns[0], peers[0])
						close(nextRequested)
					}()
					b := runtimeQuery(t)
					defer b.Close()
					rows := codecTestMust(Run(context.Background(), s, b, testOptions(withProfile(Options{}, handle))))
					defer rows.Close()
					var dst cql.Bytes
					if !rows.NextInto(&dst) || string(ownedBytesForTest(dst)) != "one" {
						t.Fatal(rows.Err())
					}
					retained := codecTestMust(rows.Retain())
					defer retained.Close()
					copyView := dst
					done := make(chan bool)
					go func() { done <- rows.NextInto(&dst) }()
					select {
					case <-nextRequested:
					case <-time.After(5 * time.Second):
						t.Fatal("next page never requested")
					}
					deadline := time.Now().Add(5 * time.Second)
					for RowsData(rows).mu.TryLock() {
						RowsData(rows).mu.Unlock()
						if time.Now().After(deadline) {
							t.Fatal("NextInto never took the rows' lock")
						}
						runtime.Gosched()
					}
					closed := make(chan error)
					go func() { closed <- rows.Close() }()
					select {
					case ok := <-done:
						if ok || dst.Len() != 0 {
							t.Fatal("cancelled NextInto succeeded")
						}
					case <-time.After(5 * time.Second):
						t.Fatal("close did not interrupt next page")
					}
					if err := <-closed; !errors.Is(err, context.Canceled) {
						t.Fatal(err)
					}
					if string(ownedBytesForTest(copyView)) != "one" {
						t.Fatal("retained view lost")
					}
					<-stopped
					if rows.NextInto(nil) || !errors.Is(rows.Err(), context.Canceled) {
						t.Fatal("terminal error changed")
					}
				})
			}
		})

		// TestPaging/Rows/CancelMidPageKeepsStreamUntilResponse checks that
		// cancelling the caller's context while NextInto waits for a
		// continuation page ends the rows with context.Canceled, and that the
		// page's stream ID stays in use, counted as orphaned, until the late
		// response arrives, then is released.
		t.Run("CancelMidPageKeepsStreamUntilResponse", func(t *testing.T) {
			s, conns, peers := runtimeTestSession(t, 1)
			orphans := new(atomic.Uint64)
			conns[0].InternalCfg.InternalOrphans = orphans
			profile := settings.InternalDefaultProfile()
			profile.Prefetch = 0
			handle := new(profile)
			secondStream := make(chan int, 1)
			go func() {
				stream := typedTestReadRequest(t, conns[0], peers[0])
				if _, err := peers[0].Write(typedTestResponse(t, 4, stream, runtimeRowsBody([]byte("next"), "one"))); err != nil {
					t.Error(err)
					return
				}
				secondStream <- typedTestReadRequest(t, conns[0], peers[0])
			}()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			b := runtimeQuery(t)
			defer b.Close()
			rows := codecTestMust(Run(ctx, s, b, testOptions(withProfile(Options{}, handle))))
			defer rows.Close()
			var dst cql.Bytes
			if !rows.NextInto(&dst) {
				t.Fatal(rows.Err())
			}
			done := make(chan bool, 1)
			go func() { done <- rows.NextInto(&dst) }()
			var stream int
			select {
			case stream = <-secondStream:
			case <-time.After(5 * time.Second):
				t.Fatal("continuation page never requested")
			}
			cancel()
			select {
			case ok := <-done:
				if ok {
					t.Fatal("NextInto returned a row after cancellation")
				}
			case <-time.After(5 * time.Second):
				t.Fatal("cancellation did not interrupt NextInto")
			}
			if !errors.Is(rows.Err(), context.Canceled) {
				t.Fatalf("rows ended with %v, want context.Canceled", rows.Err())
			}
			if n := conns[0].InternalStreams.InUse(); n != 1 {
				t.Fatalf("%d streams in use before the late response, want 1", n)
			}
			if n := orphans.Load(); n != 1 {
				t.Fatalf("%d orphaned streams, want 1", n)
			}
			if _, err := peers[0].Write(typedTestResponse(t, 4, stream, runtimeRowsBody(nil, "late"))); err != nil {
				t.Fatal(err)
			}
			deadline := time.Now().Add(5 * time.Second)
			for conns[0].InternalStreams.InUse() != 0 {
				if time.Now().After(deadline) {
					t.Fatal("late response did not release the stream")
				}
				time.Sleep(time.Millisecond)
			}
		})
	})

	t.Run("RunPage", func(t *testing.T) {
		// TestPaging/RunPage/RejectsOversizedToken checks that RunPage refuses a
		// page state whose token is longer than the session's paging state
		// size limit before sending anything, and sends one at the limit.
		t.Run("RejectsOversizedToken", func(t *testing.T) {
			s, conns, peers := runtimeTestSession(t, 1)
			InternalRuntimeFor(s).config.Limits.MaxPagingStateBytes = 4
			sent := make(chan []byte, 1)
			go func() {
				_, stream, body, err := readRequest(peers[0])
				if err != nil {
					t.Error(err)
					return
				}
				sent <- body
				if _, err := peers[0].Write(typedTestResponse(t, 4, stream, runtimeRowsBody(nil, "row"))); err != nil {
					t.Error(err)
				}
			}()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			bound := runtimeQuery(t)
			defer bound.Close()
			if page, err := RunPage(ctx, s, bound, cqltype.PageStateOwned([]byte("12345")), 0, CompiledOptions{}); !errors.Is(err, cqlerr.ErrPagingStateLimit) {
				if page != nil {
					page.Close()
				}
				t.Fatalf("oversized token: %v, want cqlerr.ErrPagingStateLimit", err)
			}
			if n := conns[0].InternalStreams.InUse(); n != 0 {
				t.Fatalf("%d streams in use after a refused token", n)
			}
			page, err := RunPage(ctx, s, bound, cqltype.PageStateOwned([]byte("1234")), 0, CompiledOptions{})
			if err != nil {
				t.Fatal(err)
			}
			page.Close()
			select {
			case body := <-sent:
				if !bytes.Contains(body, []byte("1234")) {
					t.Fatalf("request does not carry the token: %q", body)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("token at the limit was not sent")
			}
		})

		// A page deadline cancels accepted attempts and drains their input without
		// cancelling the caller's context or releasing an orphan's stream too early.
		t.Run("DeadlinePreservesCaller", func(t *testing.T) {
			s, conns, peers := runtimeTestSession(t, 1)
			requestRead := make(chan int, 1)
			go func() {
				requestRead <- typedTestReadRequest(t, conns[0], peers[0])
			}()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			bound := runtimeQuery(t)
			page, err := RunPage(ctx, s, bound, cql.StartPage(), 0, testOptions(Options{
				PageTimeout: cql.Option[time.Duration]{Set: true, Value: 20 * time.Millisecond},
			}))
			if page != nil {
				page.Close()
				t.Fatal("page returned without a response")
			}
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("page deadline: %v", err)
			}
			if ctx.Err() != nil {
				t.Fatalf("page deadline cancelled caller: %v", ctx.Err())
			}
			stream := <-requestRead
			bound.Close()
			go func() {
				_, _ = peers[0].Write(typedTestResponse(t, 4, stream, runtimeRowsBody(nil, "late")))
			}()
			if err := bound.Wait(ctx); err != nil {
				t.Fatalf("accepted attempt did not drain: %v", err)
			}
		})

		t.Run("EmptyContinuationAndProfileSnapshot", func(t *testing.T) {
			s, conns, peers := runtimeTestSession(t, 1)
			done := make(chan struct{})
			go func() {
				defer close(done)
				for _, body := range [][]byte{runtimeRowsBody([]byte{}), runtimeRowsBody([]byte{1}, "row"), runtimeRowsBody(nil)} {
					stream := typedTestReadRequest(t, conns[0], peers[0])
					if _, err := peers[0].Write(typedTestResponse(t, 4, stream, body)); err != nil {
						t.Error(err)
						return
					}
				}
			}()
			p := settings.InternalDefaultProfile()
			p.PageSize = 7
			profile := new(p)
			bound := runtimeQuery(t)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			rows, err := Run(ctx, s, bound, testOptions(withProfile(Options{}, profile)))
			if err != nil {
				t.Fatal(err)
			}
			profile.PageSize = 11
			if RowsData(rows).request.options.InternalProfile.PageSize != 7 {
				t.Fatal("profile changed after admission")
			}
			bound.Close()
			var view cql.Bytes
			if !rows.NextInto(&view) || string(ownedBytesForTest(view)) != "row" {
				t.Fatal(rows.Err())
			}
			retained, err := rows.Retain()
			if err != nil {
				t.Fatal(err)
			}
			var tail cql.Bytes
			if rows.NextInto(&tail) {
				t.Fatal("unexpected row")
			}
			if err = rows.Err(); err != nil {
				t.Fatal(err)
			}
			if err = bound.Wait(ctx); err != nil {
				t.Fatal(err)
			}
			if string(ownedBytesForTest(view)) != "row" {
				t.Fatal("retained page lost")
			}
			retained.Close()
			<-done
		})

		t.Run("RepeatedState", func(t *testing.T) {
			s, conns, peers := runtimeTestSession(t, 1)
			go func() {
				for _, value := range []string{"a", "b"} {
					stream := typedTestReadRequest(t, conns[0], peers[0])
					_, _ = peers[0].Write(typedTestResponse(t, 4, stream, runtimeRowsBody([]byte{1}, value)))
				}
			}()
			bound := runtimeQuery(t)
			defer bound.Close()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			rows, err := Run(ctx, s, bound, CompiledOptions{})
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			count := 0
			var row cql.Bytes
			for rows.NextInto(&row) {
				count++
			}
			if count != 2 || !errors.Is(rows.Err(), cqlerr.ErrPagingNoProgress) {
				t.Fatal(count, rows.Err())
			}
		})
	})
}
