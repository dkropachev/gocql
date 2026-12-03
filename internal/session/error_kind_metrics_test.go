// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	implCql "github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	implCluster "github.com/scylladb/gocql/v2/internal/cluster"
	routing2 "github.com/scylladb/gocql/v2/routing"
)

// TestErrorKindMetrics checks that the metrics count a timeout apart from a
// cancellation, and every failed execution by kind.
func TestErrorKindMetrics(t *testing.T) {
	t.Run("Executions", func(t *testing.T) {
		s, _, peers := runtimeTestSession(t, 1)
		defer s.Close()
		// The node reads every request and never answers.
		go func() { _, _ = io.Copy(io.Discard, peers[0]) }()
		b := runtimeWrite(t)
		defer b.Close()

		// The driver's own timeout is a timeout.
		_, err := Exec(context.Background(), s, b, testOptions(Options{ExecutionTimeout: implCql.Option[time.Duration]{Value: 20 * time.Millisecond, Set: true}}))
		if cqlerr.KindOf(err) != cqlerr.KindTimeout {
			t.Fatalf("driver timeout: %v (%v)", err, cqlerr.KindOf(err))
		}
		// The caller's deadline and cancellation are cancellations.
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		_, err = Exec(ctx, s, b, CompiledOptions{})
		cancel()
		if cqlerr.KindOf(err) != cqlerr.KindCanceled {
			t.Fatalf("deadline: %v (%v)", err, cqlerr.KindOf(err))
		}
		ctx, cancel = context.WithCancel(context.Background())
		time.AfterFunc(20*time.Millisecond, cancel)
		_, err = Exec(ctx, s, b, CompiledOptions{})
		if cqlerr.KindOf(err) != cqlerr.KindCanceled {
			t.Fatalf("cancel: %v (%v)", err, cqlerr.KindOf(err))
		}
		m := s.Metrics()
		timeouts, canceled := m.ErrorsOf(cqlerr.KindTimeout), m.ErrorsOf(cqlerr.KindCanceled)
		if m.Errors != 3 || timeouts != 1 || canceled != 2 {
			t.Fatalf("Errors %d, timeouts %d, canceled %d; want 3, 1, 2", m.Errors, timeouts, canceled)
		}
		var total uint64
		for kind := range cqlerr.Kinds() {
			total += m.ErrorsOf(kind)
		}
		if total != 3 {
			t.Fatalf("errors by kind sum to %d, want 3", total)
		}
	})

	t.Run("Attempts", func(t *testing.T) {
		unavailable := &cqlerr.UnavailableError{}
		for _, tc := range []struct {
			err                error
			partial            bool
			canceled, timedOut bool
			status             cqlerr.ExecutionStatus
		}{
			{nil, false, false, false, cqlerr.Executed},
			{context.Canceled, false, true, false, cqlerr.NotExecuted},
			{context.DeadlineExceeded, false, true, false, cqlerr.NotExecuted},
			{cqlerr.ErrRequestTimeout, false, false, true, cqlerr.NotExecuted},
			{errors.New("other"), false, false, false, cqlerr.MaybeExecuted},
			{unavailable, false, false, false, cqlerr.NotExecuted},
			// An unlogged batch the server rejected may have applied some
			// partitions, as AttemptFailure reports.
			{unavailable, true, false, false, cqlerr.MaybeExecuted},
		} {
			err := tc.err
			if tc.partial {
				err = partialBatchError(err, &InternalExecutionRequest{batch: &batchState{kind: implCql.UnloggedBatch}})
			}
			event := routing2.AttemptEvent{Err: err}
			attemptEnded(&event)
			if canceled, timedOut := event.Kind == cqlerr.KindCanceled, event.Kind == cqlerr.KindTimeout; canceled != tc.canceled || timedOut != tc.timedOut || event.ExecutionStatus != tc.status {
				t.Errorf("%v: Kind %v, ExecutionStatus %v", tc.err, event.Kind, event.ExecutionStatus)
			}
			if event.Kind != cqlerr.KindOf(tc.err) {
				t.Errorf("%v: Kind %v, want %v", tc.err, event.Kind, cqlerr.KindOf(tc.err))
			}
		}
	})

	t.Run("ZeroSnapshot", func(t *testing.T) {
		rt := new(InternalSessionRuntime)
		m := rt.metricsSnapshot()
		for kind := range cqlerr.Kinds() {
			if m.ErrorsOf(kind) != 0 {
				t.Fatalf("a runtime without errors counts %v: %+v", kind, m)
			}
		}
		if allocs := testing.AllocsPerRun(100, func() { m = rt.metricsSnapshot() }); allocs != 0 {
			t.Fatalf("metricsSnapshot allocates %v times", allocs)
		}
	})
}

// TestConnectionsMetric checks that Metrics counts the connections of every
// host's pool.
func TestConnectionsMetric(t *testing.T) {
	s, _, _ := runtimeTestSession(t, 3)
	if got := s.Metrics().Connections; got != 3 {
		t.Fatalf("Connections = %d, want 3", got)
	}
	var zero *implCluster.Core
	if got := zero.Metrics().Connections; got != 0 {
		t.Fatalf("zero Connections = %d", got)
	}
}
