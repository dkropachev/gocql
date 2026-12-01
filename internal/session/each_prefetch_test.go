// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/binding"
)

// TestEachPrefetch checks that Each requests the next page while its
// callback reads the current one, as Rows do, keeps one page in flight, and
// that a stop with a page in flight leaves the query reusable.
func TestEachPrefetch(t *testing.T) {
	statement := binding.Statement[cql.EmptyParams, []byte]{Kind: cql.OrdinaryStatement, CQL: "SELECT value FROM ks.tbl", Params: cql.NoParams, Rows: cql.RowWithReset(func(*[]byte) {}, cql.Column("value", cql.ByteSliceCodec, func(dst *[]byte) *[]byte { return dst }))}
	// requestsAfter waits until requests reaches want, then a little more,
	// and returns the count, which is above want if more were sent.
	requestsAfter := func(t *testing.T, requests *atomic.Int32, want int32) int32 {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for requests.Load() < want {
			if time.Now().After(deadline) {
				t.Errorf("%d requests, want %d", requests.Load(), want)
				return requests.Load()
			}
			time.Sleep(time.Millisecond)
		}
		time.Sleep(20 * time.Millisecond)
		return requests.Load()
	}
	for _, prefetch := range []int{0, 1} {
		// TestEachPrefetch/StaysOnePageAhead/prefetch=N checks that, with
		// prefetch, page two is requested while the callback reads page
		// one, and page three only once it reads page two; without, each
		// page is requested only when the previous one is read.
		t.Run(fmt.Sprintf("StaysOnePageAhead/prefetch=%d", prefetch), func(t *testing.T) {
			s, conns, peers := runtimeTestSession(t, 1)
			defer s.Close()
			q := codecTestMust(unpreparedQuery(s, statement, Options{Prefetch: cql.Some(prefetch)}))
			defer q.Close()
			var requests atomic.Int32
			served := make(chan struct{})
			go func() {
				defer close(served)
				for _, body := range [][]byte{runtimeRowsBody([]byte("p2"), "a"), runtimeRowsBody([]byte("p3"), "b"), runtimeRowsBody(nil, "c")} {
					stream := typedTestReadRequest(t, conns[0], peers[0])
					requests.Add(1)
					if _, err := peers[0].Write(typedTestResponse(t, 4, stream, body)); err != nil {
						return
					}
				}
			}()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			var dst []byte
			var rows []string
			_, err := q.Each(ctx, cql.NoParams, &dst, func(row *[]byte) error {
				rows = append(rows, string(*row))
				page := int32(len(rows))
				want := page // the pages read so far
				if prefetch == 1 && page < 3 {
					want++ // and the next one, in flight
				}
				if got := requestsAfter(t, &requests, want); got != want {
					t.Errorf("reading page %d: %d requests, want %d", page, got, want)
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			<-served
			if fmt.Sprint(rows) != "[a b c]" {
				t.Fatalf("rows %v", rows)
			}
		})
	}

	// TestEachPrefetch/StopWithPageInFlight checks that a callback that
	// stops while the next page is in flight returns without waiting for
	// that page, and that the query then runs again.
	t.Run("StopWithPageInFlight", func(t *testing.T) {
		s, conns, peers := runtimeTestSession(t, 1)
		defer s.Close()
		q := codecTestMust(unpreparedQuery(s, statement, Options{Prefetch: cql.Some(1)}))
		defer q.Close()
		prefetched := make(chan int)
		release := make(chan struct{})
		served := make(chan struct{})
		go func() {
			defer close(served)
			stream := typedTestReadRequest(t, conns[0], peers[0])
			if _, err := peers[0].Write(typedTestResponse(t, 4, stream, runtimeRowsBody([]byte("p2"), "a"))); err != nil {
				return
			}
			prefetched <- typedTestReadRequest(t, conns[0], peers[0])
			<-release
		}()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		var dst []byte
		var late int
		start := time.Now()
		_, err := q.Each(ctx, cql.NoParams, &dst, func(*[]byte) error {
			late = <-prefetched
			return StopIteration
		})
		if err != nil {
			t.Fatal(err)
		}
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Fatalf("Each waited %v for the page in flight", elapsed)
		}
		// The late response of the stopped page is discarded.
		if _, err := peers[0].Write(typedTestResponse(t, 4, late, runtimeRowsBody(nil, "late"))); err != nil {
			t.Fatal(err)
		}
		close(release)
		<-served
		go func() {
			stream := typedTestReadRequest(t, conns[0], peers[0])
			_, _ = peers[0].Write(typedTestResponse(t, 4, stream, runtimeRowsBody(nil, "again")))
		}()
		var rows []string
		if _, err := q.Each(ctx, cql.NoParams, &dst, func(row *[]byte) error {
			rows = append(rows, string(*row))
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if fmt.Sprint(rows) != "[again]" {
			t.Fatalf("rows after the stop %v", rows)
		}
	})
}
