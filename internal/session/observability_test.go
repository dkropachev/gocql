// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/internal/cluster"
	"github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/retry"
	routing2 "github.com/scylladb/gocql/v2/routing"
)

// TestCQLTraceReadOptions checks that the options package cqltrace reads a
// trace with, untracked, idempotent, CQLTrace false and NoSpeculation, keep
// the profile's CQL trace sampler and speculation away from the read, while
// the same profile samples and speculates an ordinary idempotent execution.
func TestCQLTraceReadOptions(t *testing.T) {
	s, _, peers := runtimeTestSession(t, 2)
	defer s.Close()
	var sent atomic.Int32
	for _, peer := range peers {
		go serveLoopback(peer, func([]byte) []byte {
			sent.Add(1)
			// A slow answer lets the zero-delay speculation start.
			time.Sleep(20 * time.Millisecond)
			return runtimeRowsBody(nil, "row")
		}, nil)
	}
	var sampled atomic.Int32
	profile := settings.InternalDefaultProfile()
	profile.CQLTraceSampler = func(context.Context, routing2.Info) bool { sampled.Add(1); return true }
	profile.Speculation = zeroSpeculation{}
	run := func(options Options) {
		t.Helper()
		b := runtimeQuery(t)
		defer b.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		page, err := RunPage(ctx, s, b, cql.PageState{}, 0, testOptions(withProfile(options, &profile)))
		if err != nil {
			t.Fatal(err)
		}
		page.Close()
		b.Close()
		if err := b.Wait(ctx); err != nil {
			t.Fatal(err)
		}
	}
	read := Options{Idempotent: cql.Some(true), CQLTrace: cql.Some(false), Speculation: retry.NoSpeculation{}, SessionHooks: cql.Some(false)}
	OptionsData(&read).InternalUntracked = true
	run(read)
	if sampled.Load() != 0 || sent.Load() != 1 {
		t.Fatalf("the trace read was offered to the sampler %d times and sent %d times, want 0 and 1", sampled.Load(), sent.Load())
	}
	run(Options{Idempotent: cql.Some(true)})
	if sampled.Load() != 1 || sent.Load() < 3 {
		t.Fatalf("an ordinary read was offered to the sampler %d times and sent %d times in all, want 1 and a speculative attempt", sampled.Load(), sent.Load())
	}
}

// TestSpeculationLoserHostMetrics checks that a speculative attempt the
// driver cancels because another one won counts in its host's Errors and
// Canceled, as an attempt that failed, while the session's metrics, which
// count executions, record no error.
func TestSpeculationLoserHostMetrics(t *testing.T) {
	s, conns, peers := runtimeTestSession(t, 2)
	defer s.Close()
	for _, p := range cluster.SessionData(s).InternalPool.InternalHostConnPools {
		for _, conn := range conns {
			if conn.InternalHost == p.InternalHost {
				conn.InternalErrorHandler = p
			}
		}
	}
	type request struct{ peer, stream int }
	requests := make(chan request, 4)
	done := make(chan struct{})
	t.Cleanup(func() { close(done) })
	for i := range peers {
		go func() {
			for {
				stream := readRequestStream(peers[i])
				if stream < 0 {
					return
				}
				select {
				case requests <- request{peer: i, stream: stream}:
				case <-done:
					return
				}
			}
		}()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// The first attempt never gets an answer; the speculative one does.
	go func() {
		for n := 0; ; n++ {
			select {
			case r := <-requests:
				if n == 1 {
					_, _ = peers[r.peer].Write(typedTestResponse(t, 4, r.stream, runtimeRowsBody(nil, "winner")))
				}
			case <-ctx.Done():
				return
			}
		}
	}()
	profile := settings.InternalDefaultProfile()
	profile.Speculation = scheduleSpeculation{}
	before := s.Metrics()
	bound := runtimeQuery(t)
	page, err := RunPage(ctx, s, bound, cql.PageState{}, 0, testOptions(withProfile(Options{Idempotent: cql.Some(true)}, &profile)))
	if err != nil {
		t.Fatal(err)
	}
	page.Close()
	bound.Close()
	if err := bound.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	var attempts, errs, canceled, timeouts uint64
	for _, h := range s.HostMetrics(nil) {
		attempts += h.Attempts
		errs += h.Errors
		canceled += h.ErrorsOf(cqlerr.KindCanceled)
		timeouts += h.ErrorsOf(cqlerr.KindTimeout)
	}
	if attempts != 2 || errs != 1 || canceled != 1 || timeouts != 0 {
		t.Fatalf("hosts counted %d attempts, %d errors, %d canceled, %d timeouts; want 2, 1, 1, 0", attempts, errs, canceled, timeouts)
	}
	if after := s.Metrics(); after.Errors != before.Errors || after.ErrorsOf(cqlerr.KindCanceled) != before.ErrorsOf(cqlerr.KindCanceled) {
		t.Fatalf("session counted the loser as an execution error: before %+v, after %+v", before, after)
	}
}

// TestExecResultWithError checks that a failed Exec returns, alongside its
// error, the Result its ExecutionError carries, so that its failed
// attempts' CQL trace sessions are read without unwrapping the error.
func TestExecResultWithError(t *testing.T) {
	s, conns, peers := runtimeTestSession(t, 1)
	defer s.Close()
	id := cql.UUID{15: 3}
	go func() {
		stream := typedTestReadRequest(t, conns[0], peers[0])
		_, _ = peers[0].Write(tracedServerError(t, stream, cqlerr.CodeUnavailable, unavailableBody(), id))
	}()
	b := runtimeWrite(t)
	defer b.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	profile := settings.InternalDefaultProfile()
	profile.Retry = &recordingRetry{limit: 1}
	result, err := Exec(ctx, s, b, testOptions(withProfile(Options{CQLTrace: cql.Some(true)}, &profile)))
	failure, ok := errors.AsType[*cqlerr.ExecutionError](err)
	if !ok {
		t.Fatalf("Exec error %v, want an ExecutionError", err)
	}
	traces := result.CQLTraces()
	if len(traces) != 1 || traces[0].ID != id || !traces[0].Failed || !slices.Equal(traces, failure.Result.CQLTraces()) {
		t.Fatalf("Exec result traces %+v, error's %+v; want the failed attempt's %v in both", traces, failure.Result.CQLTraces(), id)
	}
}
