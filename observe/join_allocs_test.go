//go:build !race

// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package observe_test

import (
	"context"
	"testing"

	"github.com/scylladb/gocql/v2/observe"
	"github.com/scylladb/gocql/v2/retry"
	"github.com/scylladb/gocql/v2/routing"
)

// TestJoinAllocs checks that calling joined hooks allocates nothing of
// Join's own: Join builds the joined functions once, and a request, an
// attempt, a PREPARE and a retry through them allocate nothing when the
// hooks they join allocate nothing. It runs without the race detector,
// whose instrumentation allocates on its own.
func TestJoinAllocs(t *testing.T) {
	var ended int
	hooks := observe.Hooks{
		Request:    func(ctx context.Context, _ observe.RequestStart) context.Context { return ctx },
		RequestEnd: func(context.Context, observe.RequestEvent) { ended++ },
		Attempt:    func(ctx context.Context, _ routing.AttemptStart) context.Context { return ctx },
		AttemptEnd: func(context.Context, routing.AttemptEvent) { ended++ },
		Prepare:    func(ctx context.Context, _ observe.PrepareStart) context.Context { return ctx },
		PrepareEnd: func(context.Context, observe.PrepareEvent) { ended++ },
		Retry:      func(context.Context, retry.Attempt, retry.Decision, retry.Decision) { ended++ },
	}
	o := observe.Join(hooks, hooks, hooks)
	ctx := context.Background()
	start := observe.RequestStart{RequestID: 1}
	allocs := testing.AllocsPerRun(100, func() {
		requestCtx := o.Request(ctx, start)
		attemptCtx := o.Attempt(requestCtx, routing.AttemptStart{Attempt: 1})
		o.AttemptEnd(attemptCtx, routing.AttemptEvent{})
		o.Retry(requestCtx, retry.Attempt{}, retry.Decision{}, retry.Decision{})
		prepareCtx := o.Prepare(requestCtx, observe.PrepareStart{})
		o.PrepareEnd(prepareCtx, observe.PrepareEvent{})
		o.RequestEnd(requestCtx, observe.RequestEvent{RequestStart: start})
	})
	if allocs != 0 {
		t.Fatalf("joined hooks allocate %v times per request, want 0", allocs)
	}
	if ended == 0 {
		t.Fatal("the joined end hooks were not called")
	}
}
