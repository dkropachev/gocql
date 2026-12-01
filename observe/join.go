// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package observe

import (
	"context"

	"github.com/scylladb/gocql/v2/retry"
	"github.com/scylladb/gocql/v2/routing"
)

// Join returns Hooks that call every hooks' functions, in the order given,
// and the end functions Request, Attempt and Prepare return in the reverse
// order, as deferred calls run, so a span the first hooks start ends after
// the spans of later hooks that it parents. Each field of the result calls
// the same field of every argument that sets it, is that function when one
// argument sets it, and is nil when none does.
//
// The joined Request passes each Request the context the one before it
// returned, and Attempt gets the context the last one returned. A panic in
// one hook does not keep the others from being called: Join raises the
// first panic again once they have been, for the driver to log. A panic in
// Request, Attempt or Prepare is raised from the end function they return,
// so every hook still sees its request, attempt or PREPARE end, and the
// driver logs it as that one ends. That end function is returned even when no hook
// returned one, for the panic to be raised. The joined Retry calls every
// Retry with the same arguments and raises the first panic after the last.
func Join(hooks ...Hooks) Hooks {
	var requests []func(context.Context, RequestStart) (context.Context, func(RequestEvent))
	var attempts []func(context.Context, routing.AttemptStart) func(routing.AttemptEvent)
	var prepares []func(context.Context, PrepareStart) func(PrepareEvent)
	var retries []func(context.Context, retry.Attempt, retry.Decision)
	for _, h := range hooks {
		if h.Retry != nil {
			retries = append(retries, h.Retry)
		}
		if h.Request != nil {
			requests = append(requests, h.Request)
		}
		if h.Attempt != nil {
			attempts = append(attempts, h.Attempt)
		}
		if h.Prepare != nil {
			prepares = append(prepares, h.Prepare)
		}
	}
	var joined Hooks
	switch len(requests) {
	case 0:
	case 1:
		joined.Request = requests[0]
	default:
		joined.Request = func(ctx context.Context, start RequestStart) (context.Context, func(RequestEvent)) {
			return startRequest(requests, ctx, start)
		}
	}
	switch len(attempts) {
	case 0:
	case 1:
		joined.Attempt = attempts[0]
	default:
		joined.Attempt = func(ctx context.Context, start routing.AttemptStart) func(routing.AttemptEvent) {
			return startEach(attempts, ctx, start)
		}
	}
	switch len(prepares) {
	case 0:
	case 1:
		joined.Prepare = prepares[0]
	default:
		joined.Prepare = func(ctx context.Context, start PrepareStart) func(PrepareEvent) {
			return startEach(prepares, ctx, start)
		}
	}
	switch len(retries) {
	case 0:
	case 1:
		joined.Retry = retries[0]
	default:
		joined.Retry = func(ctx context.Context, attempt retry.Attempt, decision retry.Decision) {
			var called hookPanic
			for _, r := range retries {
				called.call(func() { r(ctx, attempt, decision) })
			}
			called.raise()
		}
	}
	return joined
}

// hookPanic records the first panic of the hooks it guards.
type hookPanic struct {
	value any
	set   bool
}

// call calls fn, recording its panic, if it is the first.
func (p *hookPanic) call(fn func()) {
	defer func() {
		if v := recover(); v != nil && !p.set {
			p.value, p.set = v, true
		}
	}()
	fn()
}

// raise panics with the recorded panic, if any.
func (p *hookPanic) raise() {
	if p.set {
		panic(p.value)
	}
}

func startRequest(requests []func(context.Context, RequestStart) (context.Context, func(RequestEvent)), ctx context.Context, start RequestStart) (context.Context, func(RequestEvent)) {
	var started hookPanic
	ends := make([]func(RequestEvent), 0, len(requests))
	for _, r := range requests {
		started.call(func() {
			next, end := r(ctx, start)
			if next != nil {
				ctx = next
			}
			if end != nil {
				ends = append(ends, end)
			}
		})
	}
	if len(ends) == 0 && !started.set {
		return ctx, nil
	}
	return ctx, func(e RequestEvent) {
		ended := started
		for i := len(ends) - 1; i >= 0; i-- {
			ended.call(func() { ends[i](e) })
		}
		ended.raise()
	}
}

// startEach calls each hook with ctx and start and returns a function that
// calls the end functions they returned, last first, as Join's Attempt and
// Prepare do.
func startEach[S, E any](hooks []func(context.Context, S) func(E), ctx context.Context, start S) func(E) {
	var started hookPanic
	ends := make([]func(E), 0, len(hooks))
	for _, h := range hooks {
		started.call(func() {
			if end := h(ctx, start); end != nil {
				ends = append(ends, end)
			}
		})
	}
	if len(ends) == 0 && !started.set {
		return nil
	}
	return func(e E) {
		ended := started
		for i := len(ends) - 1; i >= 0; i-- {
			ended.call(func() { ends[i](e) })
		}
		ended.raise()
	}
}
