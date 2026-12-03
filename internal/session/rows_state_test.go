// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"bytes"
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/internal/cqltype"
)

// answerPages answers each EXECUTE by its paging state: no state with rows
// a and b and state p2, p2 with c and state p3, and p3 with d and no state,
// except that the first p3 fails with a non-retryable server error when
// failP3 is set.
func answerPages(t *testing.T, peer net.Conn, requests chan oneShotRequest, failP3 bool) {
	go func() {
		for r := range requests {
			var response []byte
			switch string(r.pagingState) {
			case "":
				response = typedTestResponse(t, 4, r.stream, runtimeRowsBody([]byte("p2"), "a", "b"))
			case "p2":
				response = typedTestResponse(t, 4, r.stream, runtimeRowsBody([]byte("p3"), "c"))
			case "p3":
				if failP3 {
					failP3 = false
					response = errorResponse(t, r.stream, cqlerr.CodeInvalid, nil)
				} else {
					response = typedTestResponse(t, 4, r.stream, runtimeRowsBody(nil, "d"))
				}
			default:
				t.Errorf("unexpected paging state %q", r.pagingState)
				return
			}
			if _, err := peer.Write(response); err != nil {
				return
			}
		}
	}()
}

func pageStateIs(state cql.PageState, token string) bool {
	if token == "" {
		return state.IsZero()
	}
	return state.More() && bytes.Equal(cqltype.PageToken(state), []byte(token))
}

// TestRowsStateResume checks that Rows.State names the page being read,
// stays valid after an error, and that RunFrom resumes from it, with and
// without prefetch, reading the failed page again and skipping no row.
func TestRowsStateResume(t *testing.T) {
	for _, prefetch := range []int{0, 1} {
		s, _, peers := runtimeTestSession(t, 1)
		requests := make(chan oneShotRequest)
		p := oneShotPrepare(t, s, peers[0], requests)
		answerPages(t, peers[0], requests, true)
		options := testOptions(Options{Prefetch: cql.Option[int]{Set: true, Value: prefetch}})
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		rows, err := p.Run(ctx, 1, options)
		if err != nil {
			t.Fatal(err)
		}
		var row []byte
		var got []string
		var states []cql.PageState
		for rows.NextInto(&row) {
			got = append(got, string(row))
			states = append(states, rows.PageStart())
		}
		if len(got) != 3 || !pageStateIs(states[0], "") || !pageStateIs(states[1], "") || !pageStateIs(states[2], "p2") {
			t.Fatalf("prefetch %d: rows %q, states %v", prefetch, got, states)
		}
		if rows.Err() == nil {
			t.Fatalf("prefetch %d: rows ended without the p3 error", prefetch)
		}
		_ = rows.Close()
		resume := rows.PageStart()
		if !pageStateIs(resume, "p3") {
			t.Fatalf("prefetch %d: State after the error = %v, want p3", prefetch, resume)
		}
		rows, err = p.RunFrom(ctx, 1, resume, options)
		if err != nil {
			t.Fatal(err)
		}
		if !pageStateIs(rows.PageStart(), "p3") {
			t.Fatalf("prefetch %d: RunFrom State = %v, want p3", prefetch, rows.PageStart())
		}
		got = got[:0]
		for rows.NextInto(&row) {
			got = append(got, string(row))
		}
		if err := rows.Close(); err != nil || len(got) != 1 || got[0] != "d" {
			t.Fatalf("prefetch %d: resumed rows %q, %v", prefetch, got, err)
		}
		if !rows.PageStart().Complete() {
			t.Fatalf("prefetch %d: State after the last row = %v, want complete", prefetch, rows.PageStart())
		}
		cancel()
		_ = peers[0].Close()
	}
}

// TestRunFromStartAndComplete checks that RunFrom from the start state runs
// the whole statement, and from a complete state returns no rows without
// sending a request.
func TestRunFromStartAndComplete(t *testing.T) {
	s, _, peers := runtimeTestSession(t, 1)
	defer peers[0].Close()
	requests := make(chan oneShotRequest)
	p := oneShotPrepare(t, s, peers[0], requests)
	answerPages(t, peers[0], requests, false)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rows, err := p.RunFrom(ctx, 1, cql.PageState{}, CompiledOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var row []byte
	n := 0
	for rows.NextInto(&row) {
		n++
	}
	if err := rows.Close(); err != nil || n != 4 || !rows.PageStart().Complete() {
		t.Fatalf("RunFrom(start) read %d rows, %v, State %v", n, err, rows.PageStart())
	}
	rows, err = p.RunFrom(ctx, 1, cqltype.CompletePageState(), CompiledOptions{})
	if err != nil || rows.NextInto(&row) || !rows.PageStart().Complete() {
		t.Fatalf("RunFrom(complete) = %v, State %v", err, rows.PageStart())
	}
	InternalRuntimeFor(s).config.Limits.MaxPagingStateBytes = 16
	if _, err := p.RunFrom(ctx, 1, cqltype.PageStateOwned(make([]byte, 17)), CompiledOptions{}); !errors.Is(err, cqlerr.ErrPagingStateLimit) {
		t.Fatalf("RunFrom with an oversized token = %v, want ErrPagingStateLimit", err)
	}
}
