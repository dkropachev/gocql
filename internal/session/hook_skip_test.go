// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"encoding/binary"
	"sync/atomic"
	"testing"

	"github.com/scylladb/gocql/v2/observe"
	routing2 "github.com/scylladb/gocql/v2/routing"
)

// TestStartHookNilSkipsEnd checks that a start hook that returns nil skips
// its own end hook for that request, attempt or PREPARE, while a start hook
// that panics does not, and that skipping a request leaves its attempts'
// hooks to decide for themselves.
func TestStartHookNilSkipsEnd(t *testing.T) {
	s, conns, peers := runtimeTestSession(t, 1)
	defer s.Close()
	void := binary.BigEndian.AppendUint32(nil, 1)
	go serveLoopback(peers[0], func([]byte) []byte { return void }, nil)
	b := runtimeWrite(t)
	defer b.Close()

	var requestEnds, attempts, attemptEnds atomic.Int32
	run := func(request func(context.Context, observe.RequestStart) context.Context, attempt func(context.Context, routing2.AttemptStart) context.Context) {
		t.Helper()
		requestEnds.Store(0)
		attempts.Store(0)
		attemptEnds.Store(0)
		hooks := observe.Hooks{
			Request:    request,
			RequestEnd: func(context.Context, observe.RequestEvent) { requestEnds.Add(1) },
			Attempt: func(ctx context.Context, start routing2.AttemptStart) context.Context {
				attempts.Add(1)
				return attempt(ctx, start)
			},
			AttemptEnd: func(context.Context, routing2.AttemptEvent) { attemptEnds.Add(1) },
		}
		if _, err := Exec(context.Background(), s, b, testOptions(Options{Hooks: hooks})); err != nil {
			t.Fatal(err)
		}
	}
	keep := func(ctx context.Context, _ observe.RequestStart) context.Context { return ctx }
	keepAttempt := func(ctx context.Context, _ routing2.AttemptStart) context.Context { return ctx }
	skipAttempt := func(context.Context, routing2.AttemptStart) context.Context { return nil }

	run(keep, keepAttempt)
	if requestEnds.Load() != 1 || attempts.Load() != 1 || attemptEnds.Load() != 1 {
		t.Fatalf("kept: %d request ends, %d attempts, %d attempt ends; want 1 each", requestEnds.Load(), attempts.Load(), attemptEnds.Load())
	}
	run(func(context.Context, observe.RequestStart) context.Context { return nil }, keepAttempt)
	if requestEnds.Load() != 0 || attempts.Load() != 1 || attemptEnds.Load() != 1 {
		t.Fatalf("request skipped: %d request ends, %d attempts, %d attempt ends; want 0, 1, 1", requestEnds.Load(), attempts.Load(), attemptEnds.Load())
	}
	run(keep, skipAttempt)
	if requestEnds.Load() != 1 || attempts.Load() != 1 || attemptEnds.Load() != 0 {
		t.Fatalf("attempt skipped: %d request ends, %d attempts, %d attempt ends; want 1, 1, 0", requestEnds.Load(), attempts.Load(), attemptEnds.Load())
	}
	// A start hook that panics skips nothing: its end hook still sees the
	// request end.
	run(func(context.Context, observe.RequestStart) context.Context { panic("request") }, func(context.Context, routing2.AttemptStart) context.Context { panic("attempt") })
	if requestEnds.Load() != 1 || attemptEnds.Load() != 1 {
		t.Fatalf("start hooks panicked: %d request ends, %d attempt ends; want 1, 1", requestEnds.Load(), attemptEnds.Load())
	}

	t.Run("Prepare", func(t *testing.T) {
		rt := InternalRuntimeFor(s)
		var ends atomic.Int32
		for _, tc := range []struct {
			name  string
			start func(context.Context, observe.PrepareStart) context.Context
			want  int32
		}{
			{"Kept", func(ctx context.Context, _ observe.PrepareStart) context.Context { return ctx }, 1},
			{"Skipped", func(context.Context, observe.PrepareStart) context.Context { return nil }, 0},
			{"Panicked", func(context.Context, observe.PrepareStart) context.Context { panic("prepare") }, 1},
		} {
			ends.Store(0)
			hooks := observe.Hooks{Prepare: tc.start, PrepareEnd: func(context.Context, observe.PrepareEvent) { ends.Add(1) }}
			rt.startPrepare(context.Background(), &hooks, conns[0], "SELECT 1", "ks", false, 0)(nil)
			if got := ends.Load(); got != tc.want {
				t.Errorf("%s: PrepareEnd called %d times, want %d", tc.name, got, tc.want)
			}
		}
	})
}
