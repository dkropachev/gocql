// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"

	"github.com/scylladb/gocql/v2/observe"
	"github.com/scylladb/gocql/v2/routing"
)

// hooksOf returns the observe.Hooks of a test observer: its StartRequest
// and StartAttempt methods, each when it has one. The end function a method
// returns travels to the end hook in the context, under a key of the
// adapted hook's own, as hooks joined together must keep theirs.
func hooksOf(o any) observe.Hooks {
	var h observe.Hooks
	if r, ok := o.(interface {
		StartRequest(context.Context, observe.RequestStart) (context.Context, func(observe.RequestEvent))
	}); ok {
		h.Request, h.RequestEnd = adaptHook(r.StartRequest)
	}
	if a, ok := o.(interface {
		StartAttempt(context.Context, routing.AttemptStart) func(routing.AttemptEvent)
	}); ok {
		h.Attempt, h.AttemptEnd = adaptHook(func(ctx context.Context, s routing.AttemptStart) (context.Context, func(routing.AttemptEvent)) {
			return ctx, a.StartAttempt(ctx, s)
		})
	}
	return h
}

// endOf is the end function adaptHook keeps in a context.
type endOf[E any] struct{ end func(E) }

// adaptHook turns a start function that returns its end function into a
// start and an end hook.
func adaptHook[S, E any](start func(context.Context, S) (context.Context, func(E))) (func(context.Context, S) context.Context, func(context.Context, E)) {
	key := new(int)
	return func(ctx context.Context, s S) context.Context {
			next, end := start(ctx, s)
			if next == nil {
				next = ctx
			}
			return context.WithValue(next, key, endOf[E]{end})
		}, func(ctx context.Context, e E) {
			if end, ok := ctx.Value(key).(endOf[E]); ok && end.end != nil {
				end.end(e)
			}
		}
}

// hooksPtr returns the hooks of o as an execution or session holds them,
// nil when o has none.
func hooksPtr(o any) *observe.Hooks {
	h := hooksOf(o)
	if h.IsZero() {
		return nil
	}
	return &h
}
