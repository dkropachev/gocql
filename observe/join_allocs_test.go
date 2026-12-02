//go:build !race

// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package observe_test

import (
	"context"
	"testing"

	"github.com/scylladb/gocql/v2/observe"
	"github.com/scylladb/gocql/v2/routing"
)

// TestJoinAllocs checks what calling joined hooks allocates of Join's own:
// nothing when each kind of start hook is set by one argument, and one
// context per request, attempt and PREPARE when two arguments set it. It
// runs without the race detector, whose instrumentation allocates on its
// own.
func TestJoinAllocs(t *testing.T) {
	var ended int
	starts := observe.Hooks{
		Request: func(ctx context.Context, _ observe.RequestStart) context.Context { return ctx },
		Attempt: func(ctx context.Context, _ routing.AttemptStart) context.Context { return ctx },
		Prepare: func(ctx context.Context, _ observe.PrepareStart) context.Context { return ctx },
	}
	ends := observe.Hooks{
		RequestEnd: func(context.Context, observe.RequestEvent) { ended++ },
		AttemptEnd: func(context.Context, routing.AttemptEvent) { ended++ },
		PrepareEnd: func(context.Context, observe.PrepareEvent) { ended++ },
		Retry:      func(context.Context, observe.RetryEvent) { ended++ },
	}
	both := starts
	both.RequestEnd, both.AttemptEnd, both.PrepareEnd, both.Retry = ends.RequestEnd, ends.AttemptEnd, ends.PrepareEnd, ends.Retry
	run := func(o observe.Hooks) float64 {
		ctx := context.Background()
		start := observe.RequestStart{RequestID: 1}
		return testing.AllocsPerRun(100, func() {
			requestCtx := o.Request(ctx, start)
			attemptCtx := o.Attempt(requestCtx, routing.AttemptStart{Attempt: 1})
			o.AttemptEnd(attemptCtx, routing.AttemptEvent{})
			o.Retry(requestCtx, observe.RetryEvent{})
			prepareCtx := o.Prepare(requestCtx, observe.PrepareStart{})
			o.PrepareEnd(prepareCtx, observe.PrepareEvent{})
			o.RequestEnd(requestCtx, observe.RequestEvent{RequestStart: start})
		})
	}
	if allocs := run(observe.Join(starts, ends, ends)); allocs != 0 {
		t.Fatalf("joined hooks with one start hook each allocate %v times per request, want 0", allocs)
	}
	// One joined context each for the request, the attempt and the PREPARE.
	if allocs := run(observe.Join(both, both)); allocs != 3 {
		t.Fatalf("joined hooks with two start hooks each allocate %v times per request, want 3", allocs)
	}
	if ended == 0 {
		t.Fatal("the joined end hooks were not called")
	}
}
