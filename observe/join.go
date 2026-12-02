// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package observe

import (
	"context"

	"github.com/scylladb/gocql/v2/routing"
)

// Join returns Hooks that call every hooks' functions: the start hooks,
// Request, Attempt and Prepare, and Retry in the order given, and the end
// hooks, RequestEnd, AttemptEnd and PrepareEnd, in the reverse order, as
// deferred calls run, so a span the first hooks start ends after the spans
// of later hooks that it parents. Each field of the result calls the same
// field of every argument that sets it, is that function when one argument
// sets it and nothing needs translating, and is nil when none does.
//
// Each argument's hooks see the contexts they would see installed alone:
// an argument's end hook receives the context its own start hook returned,
// and its Attempt, Prepare and Retry the context its own Request returned,
// whatever the other arguments return. Two hooks that keep a span under
// the same context key, as every OpenTelemetry hook does, therefore each
// end their own span, and an argument's attempt span is a child of its own
// request span. The joined Request passes each Request the context the one
// before it returned, so a later argument's request span is a child of an
// earlier one's, and returns a context that carries the last one's values
// and every argument's context. An argument that does not set a start hook
// gets, for the hooks that would receive its context, the context the
// joined start hook returned: for an argument without Request, that is
// the last Request's context.
//
// The joined start hook of two or more arguments allocates the context it
// returns, once per request, attempt or PREPARE; a joined hook that calls
// one start hook allocates nothing of Join's own.
//
// A panic in one hook does not keep the others from being called. The
// joined end hook and Retry raise the first panic again once every hook has
// been called, for the driver to log. A panic in a start hook is raised
// from the joined end hook, after the end hooks ran, so every hook still
// sees its request, attempt or PREPARE end: the joined start hook keeps it
// in the context it returns, and the joined end hook is set, even when no
// argument sets one, whenever several arguments set the start hook.
func Join(hooks ...Hooks) Hooks {
	requests := newStarts(hooks, func(h *Hooks) bool { return h.Request != nil })
	attempts := newStarts(hooks, func(h *Hooks) bool { return h.Attempt != nil })
	prepares := newStarts(hooks, func(h *Hooks) bool { return h.Prepare != nil })
	var joined Hooks
	joined.Request, joined.RequestEnd = joinPair(hooks, requests, nil,
		func(h *Hooks) func(context.Context, RequestStart) context.Context { return h.Request },
		func(h *Hooks) func(context.Context, RequestEvent) { return h.RequestEnd })
	joined.Attempt, joined.AttemptEnd = joinPair(hooks, attempts, requests,
		func(h *Hooks) func(context.Context, routing.AttemptStart) context.Context { return h.Attempt },
		func(h *Hooks) func(context.Context, routing.AttemptEvent) { return h.AttemptEnd })
	joined.Prepare, joined.PrepareEnd = joinPair(hooks, prepares, requests,
		func(h *Hooks) func(context.Context, PrepareStart) context.Context { return h.Prepare },
		func(h *Hooks) func(context.Context, PrepareEvent) { return h.PrepareEnd })
	joined.Retry = joinCalls(hooks, requests, func(h *Hooks) func(context.Context, RetryEvent) { return h.Retry })
	return joined
}

// joinKey is the context key under which a joined start hook keeps its
// joinedContext. Join allocates one for each kind of start hook, so that
// joins of joins, and an attempt's context that carries its request's, find
// their own. It is not empty, so that two keys never share an address.
type joinKey struct{ _ byte }

// starts describes the arguments of a Join that set one kind of start hook.
type starts struct {
	key *joinKey
	// pos is, for each argument, its position among the arguments that set
	// the start hook, or -1 when it does not set it.
	pos []int
	// n is the number of arguments that set the start hook.
	n int
}

func newStarts(hooks []Hooks, sets func(*Hooks) bool) *starts {
	s := &starts{key: new(joinKey), pos: make([]int, len(hooks))}
	for i := range hooks {
		s.pos[i] = -1
		if sets(&hooks[i]) {
			s.pos[i] = s.n
			s.n++
		}
	}
	return s
}

// joined reports whether a joined start hook of s returns a joinedContext.
func (s *starts) joined() bool { return s != nil && s.n > 1 }

// contextOf returns the context argument i's start hook returned, found in
// ctx, the context the joined start hook returned, or ctx when argument i
// sets no start hook or ctx does not come from a joined start hook.
func (s *starts) contextOf(ctx context.Context, i int) context.Context {
	if !s.joined() || s.pos[i] < 0 || ctx == nil {
		return ctx
	}
	if j, ok := ctx.Value(s.key).(*joinedContext); ok {
		return j.at(s.pos[i])
	}
	return ctx
}

// joinedContext is the context a joined start hook of two or more start
// hooks returns. It is the last start hook's context, and keeps the others'
// for their end hooks, and the first panic of a start hook for the joined
// end hook to raise.
type joinedContext struct {
	context.Context // the last start hook's
	key             *joinKey
	panic           hookPanic
	first           context.Context   // the first start hook's
	rest            []context.Context // the others', between the first and the last
}

// Value returns c for c's key and the last start hook's value otherwise.
func (c *joinedContext) Value(key any) any {
	if k, ok := key.(*joinKey); ok && k == c.key {
		return c
	}
	return c.Context.Value(key)
}

// at returns the context of the start hook at position i.
func (c *joinedContext) at(i int) context.Context {
	switch {
	case i == 0:
		return c.first
	case i <= len(c.rest):
		return c.rest[i-1]
	default:
		return c.Context
	}
}

// set records the context of the start hook at position i of n.
func (c *joinedContext) set(i, n int, ctx context.Context) {
	switch {
	case i == n-1:
		c.Context = ctx
	case i == 0:
		c.first = ctx
	default:
		c.rest[i-1] = ctx
	}
}

// indexed is a hook of one argument of a Join, with the argument's index.
type indexed[F any] struct {
	fn  F
	arg int
}

func collect[F any](hooks []Hooks, field func(*Hooks) F, set func(F) bool) []indexed[F] {
	var out []indexed[F]
	for i := range hooks {
		if f := field(&hooks[i]); set(f) {
			out = append(out, indexed[F]{fn: f, arg: i})
		}
	}
	return out
}

// joinPair joins the start and end hooks of one kind. own describes the
// arguments that set the start hook; parent, the request starts for the
// hooks that receive a request's context, is nil for the request's own
// hooks, whose start hooks are chained instead.
func joinPair[S, E any](hooks []Hooks, own, parent *starts, startOf func(*Hooks) func(context.Context, S) context.Context, endOf func(*Hooks) func(context.Context, E)) (func(context.Context, S) context.Context, func(context.Context, E)) {
	starts := collect(hooks, startOf, func(f func(context.Context, S) context.Context) bool { return f != nil })
	ends := collect(hooks, endOf, func(f func(context.Context, E)) bool { return f != nil })
	var start func(context.Context, S) context.Context
	switch {
	case len(starts) == 0:
	case len(starts) == 1 && !parent.joined():
		start = starts[0].fn
	case len(starts) == 1:
		h := starts[0]
		start = func(ctx context.Context, s S) context.Context {
			in := parent.contextOf(ctx, h.arg)
			if out := h.fn(in, s); out != nil {
				return out
			}
			return in
		}
	default:
		n := len(starts)
		start = func(ctx context.Context, s S) context.Context {
			j := &joinedContext{key: own.key}
			if n > 2 {
				j.rest = make([]context.Context, n-2)
			}
			next := ctx
			for i, h := range starts {
				in := next
				if parent != nil {
					in = parent.contextOf(ctx, h.arg)
				}
				out := callStart(&j.panic, h.fn, in, s)
				if out == nil {
					out = in
				}
				j.set(i, n, out)
				next = out
			}
			return j
		}
	}
	var end func(context.Context, E)
	switch {
	case len(ends) == 0 && !own.joined():
	case len(ends) == 1 && !own.joined():
		end = ends[0].fn
	default:
		end = func(ctx context.Context, e E) {
			var p hookPanic
			for i := len(ends) - 1; i >= 0; i-- {
				callEnd(&p, ends[i].fn, own.contextOf(ctx, ends[i].arg), e)
			}
			if own.joined() && ctx != nil {
				if j, ok := ctx.Value(own.key).(*joinedContext); ok && j.panic.set {
					panic(j.panic.value)
				}
			}
			p.raise()
		}
	}
	return start, end
}

// joinCalls joins hooks that start nothing, such as Retry, which receive
// the context their argument's Request returned.
func joinCalls[E any](hooks []Hooks, requests *starts, field func(*Hooks) func(context.Context, E)) func(context.Context, E) {
	calls := collect(hooks, field, func(f func(context.Context, E)) bool { return f != nil })
	switch {
	case len(calls) == 0:
		return nil
	case len(calls) == 1 && !requests.joined():
		return calls[0].fn
	}
	return func(ctx context.Context, e E) {
		var p hookPanic
		for _, h := range calls {
			callEnd(&p, h.fn, requests.contextOf(ctx, h.arg), e)
		}
		p.raise()
	}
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
