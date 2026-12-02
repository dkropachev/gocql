// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package observe

import (
	"context"

	"github.com/scylladb/gocql/v2/retry"
	"github.com/scylladb/gocql/v2/routing"
)

// Join returns Hooks that call every hooks' functions: the start hooks,
// Request, Attempt and Prepare, and Retry in the order given, and the end
// hooks, RequestEnd, AttemptEnd and PrepareEnd, in the reverse order, as
// deferred calls run, so a span the first hooks start ends after the spans
// of later hooks that it parents. Each field of the result calls the same
// field of every argument that sets it, is that function when one argument
// sets it, and is nil when none does. Join builds the result's functions
// once: calling them allocates nothing of Join's own.
//
// The joined start hook passes each start hook the context the one before
// it returned, and returns the last one's. Every end hook receives that
// context, the one the last start hook returned, which carries the values
// of every start hook's context, so hooks joined together keep values in
// the context under keys of their own.
//
// A panic in one hook does not keep the others from being called. The
// joined end hook and Retry raise the first panic again once every hook has
// been called, for the driver to log. A panic in a start hook is raised
// from the joined end hook, after the end hooks ran, so every hook still
// sees its request, attempt or PREPARE end: the joined start hook keeps it
// in the context it returns, and the joined end hook is set, even when no
// argument sets one, whenever several arguments set the start hook.
func Join(hooks ...Hooks) Hooks {
	var requests []func(context.Context, RequestStart) context.Context
	var requestEnds []func(context.Context, RequestEvent)
	var attempts []func(context.Context, routing.AttemptStart) context.Context
	var attemptEnds []func(context.Context, routing.AttemptEvent)
	var prepares []func(context.Context, PrepareStart) context.Context
	var prepareEnds []func(context.Context, PrepareEvent)
	var retries []func(context.Context, retry.Attempt, retry.Decision, retry.Decision)
	for _, h := range hooks {
		if h.Request != nil {
			requests = append(requests, h.Request)
		}
		if h.RequestEnd != nil {
			requestEnds = append(requestEnds, h.RequestEnd)
		}
		if h.Attempt != nil {
			attempts = append(attempts, h.Attempt)
		}
		if h.AttemptEnd != nil {
			attemptEnds = append(attemptEnds, h.AttemptEnd)
		}
		if h.Prepare != nil {
			prepares = append(prepares, h.Prepare)
		}
		if h.PrepareEnd != nil {
			prepareEnds = append(prepareEnds, h.PrepareEnd)
		}
		if h.Retry != nil {
			retries = append(retries, h.Retry)
		}
	}
	var joined Hooks
	joined.Request, joined.RequestEnd = joinPair[RequestStart, RequestEvent, requestPanic](requests, requestEnds)
	joined.Attempt, joined.AttemptEnd = joinPair[routing.AttemptStart, routing.AttemptEvent, attemptPanic](attempts, attemptEnds)
	joined.Prepare, joined.PrepareEnd = joinPair[PrepareStart, PrepareEvent, preparePanic](prepares, prepareEnds)
	switch len(retries) {
	case 0:
	case 1:
		joined.Retry = retries[0]
	default:
		joined.Retry = func(ctx context.Context, attempt retry.Attempt, requested, applied retry.Decision) {
			var p hookPanic
			for _, r := range retries {
				callRetry(&p, r, ctx, attempt, requested, applied)
			}
			p.raise()
		}
	}
	return joined
}

// The context keys under which a joined start hook keeps the panic of a
// start hook for its end hook. Each pair has its own, since an attempt's or
// a PREPARE's context carries its request's.
type (
	requestPanic struct{}
	attemptPanic struct{}
	preparePanic struct{}
)

// startPanic is the value kept under a panic key.
type startPanic struct{ value any }

// joinPair joins the start hooks starts and the end hooks ends of one kind,
// K being the key of that kind's start panics.
func joinPair[S, E any, K comparable](starts []func(context.Context, S) context.Context, ends []func(context.Context, E)) (func(context.Context, S) context.Context, func(context.Context, E)) {
	var start func(context.Context, S) context.Context
	var end func(context.Context, E)
	switch len(starts) {
	case 0:
	case 1:
		start = starts[0]
	default:
		start = func(ctx context.Context, s S) context.Context {
			var p hookPanic
			for _, h := range starts {
				if next := callStart(&p, h, ctx, s); next != nil {
					ctx = next
				}
			}
			if p.set {
				var key K
				ctx = context.WithValue(ctx, key, startPanic{p.value})
			}
			return ctx
		}
	}
	if len(ends) == 1 && len(starts) < 2 {
		end = ends[0]
	} else if len(ends) > 0 || len(starts) > 1 {
		end = func(ctx context.Context, e E) {
			var p hookPanic
			for i := len(ends) - 1; i >= 0; i-- {
				callEnd(&p, ends[i], ctx, e)
			}
			if len(starts) > 1 {
				var key K
				if started, ok := ctx.Value(key).(startPanic); ok {
					panic(started.value)
				}
			}
			p.raise()
		}
	}
	return start, end
}

// hookPanic records the first panic of the hooks it guards.
type hookPanic struct {
	value any
	set   bool
}

// catch records the panic in flight, if it is the first; it is deferred.
func (p *hookPanic) catch() {
	if v := recover(); v != nil && !p.set {
		p.value, p.set = v, true
	}
}

// raise panics with the recorded panic, if any.
func (p *hookPanic) raise() {
	if p.set {
		panic(p.value)
	}
}

func callStart[S any](p *hookPanic, h func(context.Context, S) context.Context, ctx context.Context, start S) context.Context {
	defer p.catch()
	return h(ctx, start)
}

func callEnd[E any](p *hookPanic, h func(context.Context, E), ctx context.Context, event E) {
	defer p.catch()
	h(ctx, event)
}

func callRetry(p *hookPanic, h func(context.Context, retry.Attempt, retry.Decision, retry.Decision), ctx context.Context, attempt retry.Attempt, requested, applied retry.Decision) {
	defer p.catch()
	h(ctx, attempt, requested, applied)
}
