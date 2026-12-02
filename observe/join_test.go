// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package observe_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/scylladb/gocql/v2/observe"
	"github.com/scylladb/gocql/v2/retry"
	"github.com/scylladb/gocql/v2/routing"
)

type ctxKey string

// requestHook and attemptHook append what the hooks named name see to *log.
// Each start hook puts name in the context under a key of its own, which
// its end hook reads back.
func requestHook(name string, log *[]string) observe.Hooks {
	return observe.Hooks{
		Request: func(ctx context.Context, start observe.RequestStart) context.Context {
			*log = append(*log, fmt.Sprintf("%s start %d parent=%v", name, start.RequestID, ctx.Value(ctxKey("span"))))
			return context.WithValue(context.WithValue(ctx, ctxKey("span"), name), ctxKey(name), name)
		},
		RequestEnd: func(ctx context.Context, e observe.RequestEvent) {
			*log = append(*log, fmt.Sprintf("%s end %d own=%v", name, e.RequestID, ctx.Value(ctxKey(name))))
		},
	}
}

func attemptHook(name string, log *[]string) observe.Hooks {
	return observe.Hooks{
		Attempt: func(ctx context.Context, start routing.AttemptStart) context.Context {
			*log = append(*log, fmt.Sprintf("%s attempt %d parent=%v", name, start.Attempt, ctx.Value(ctxKey("span"))))
			return ctx
		},
		AttemptEnd: func(_ context.Context, e routing.AttemptEvent) {
			*log = append(*log, fmt.Sprintf("%s attempt end %d", name, e.Attempt))
		},
	}
}

func both(name string, log *[]string) observe.Hooks {
	r, a := requestHook(name, log), attemptHook(name, log)
	r.Attempt, r.AttemptEnd = a.Attempt, a.AttemptEnd
	return r
}

// TestJoin checks that the joined hooks call every argument's start hooks in
// order and their end hooks in reverse order, pass each start hook the
// context the one before returned and every end hook the last one's, and
// raise the first panic after all ran.
func TestJoin(t *testing.T) {
	t.Run("Union", func(t *testing.T) {
		var log []string
		o := observe.Join(requestHook("a", &log), observe.Hooks{}, attemptHook("b", &log), both("c", &log))
		if o.Request == nil || o.RequestEnd == nil || o.Attempt == nil || o.AttemptEnd == nil || o.Prepare != nil || o.PrepareEnd != nil {
			t.Fatal("joined hooks lack a hook or have one no argument has")
		}
		ctx := o.Request(context.Background(), observe.RequestStart{RequestID: 7})
		attemptCtx := o.Attempt(ctx, routing.AttemptStart{Attempt: 1})
		o.AttemptEnd(attemptCtx, routing.AttemptEvent{AttemptStart: routing.AttemptStart{Attempt: 1}})
		o.RequestEnd(ctx, observe.RequestEvent{RequestStart: observe.RequestStart{RequestID: 7}})
		want := []string{
			"a start 7 parent=<nil>",
			"c start 7 parent=a",
			"b attempt 1 parent=c",
			"c attempt 1 parent=c",
			"c attempt end 1",
			"b attempt end 1",
			"c end 7 own=c",
			"a end 7 own=a",
		}
		if !slices.Equal(log, want) {
			t.Fatalf("calls\n%q\nwant\n%q", log, want)
		}
	})

	t.Run("OnlyRequest", func(t *testing.T) {
		var log []string
		o := observe.Join(requestHook("a", &log), requestHook("b", &log))
		if o.Attempt != nil || o.AttemptEnd != nil || o.Request == nil || o.RequestEnd == nil {
			t.Fatal("a join of request hooks has an attempt hook or no request hook")
		}
		ctx := o.Request(context.Background(), observe.RequestStart{RequestID: 3})
		o.RequestEnd(ctx, observe.RequestEvent{RequestStart: observe.RequestStart{RequestID: 3}})
		want := []string{"a start 3 parent=<nil>", "b start 3 parent=a", "b end 3 own=b", "a end 3 own=a"}
		if !slices.Equal(log, want) {
			t.Fatalf("calls\n%q\nwant\n%q", log, want)
		}
	})

	t.Run("OnlyAttempt", func(t *testing.T) {
		var log []string
		o := observe.Join(attemptHook("a", &log), attemptHook("b", &log))
		if o.Request != nil || o.RequestEnd != nil || o.Attempt == nil || o.AttemptEnd == nil {
			t.Fatal("a join of attempt hooks has a request hook or no attempt hook")
		}
		ctx := o.Attempt(context.Background(), routing.AttemptStart{Attempt: 2})
		o.AttemptEnd(ctx, routing.AttemptEvent{AttemptStart: routing.AttemptStart{Attempt: 2}})
		want := []string{"a attempt 2 parent=<nil>", "b attempt 2 parent=<nil>", "b attempt end 2", "a attempt end 2"}
		if !slices.Equal(log, want) {
			t.Fatalf("calls\n%q\nwant\n%q", log, want)
		}
	})

	t.Run("OnlyPrepare", func(t *testing.T) {
		var log []string
		prepareHook := func(name string) observe.Hooks {
			return observe.Hooks{
				Prepare: func(ctx context.Context, start observe.PrepareStart) context.Context {
					log = append(log, fmt.Sprintf("%s prepare %s reprepare=%v", name, start.Statement, start.Reprepare))
					return context.WithValue(ctx, ctxKey(name), name)
				},
				PrepareEnd: func(ctx context.Context, e observe.PrepareEvent) {
					log = append(log, fmt.Sprintf("%s prepare end %v own=%v", name, e.Err, ctx.Value(ctxKey(name))))
				},
			}
		}
		o := observe.Join(prepareHook("a"), observe.Hooks{}, prepareHook("b"))
		if o.Request != nil || o.Attempt != nil || o.Prepare == nil || o.PrepareEnd == nil || o.IsZero() {
			t.Fatal("a join of prepare hooks has another hook or no prepare hook")
		}
		ctx := o.Prepare(context.Background(), observe.PrepareStart{Statement: "S", Reprepare: true})
		o.PrepareEnd(ctx, observe.PrepareEvent{})
		want := []string{"a prepare S reprepare=true", "b prepare S reprepare=true", "b prepare end <nil> own=b", "a prepare end <nil> own=a"}
		if !slices.Equal(log, want) {
			t.Fatalf("calls\n%q\nwant\n%q", log, want)
		}
	})

	t.Run("Skip", func(t *testing.T) {
		// A start hook that returns nil skips its own end hook, and no
		// other argument's.
		var log []string
		skipping := func(name string) observe.Hooks {
			return observe.Hooks{
				Request: func(ctx context.Context, start observe.RequestStart) context.Context {
					log = append(log, fmt.Sprintf("%s skips %d", name, start.RequestID))
					return nil
				},
				RequestEnd: func(context.Context, observe.RequestEvent) {
					log = append(log, name+" end called")
				},
			}
		}
		endOnly := func(name string) observe.Hooks {
			return observe.Hooks{RequestEnd: func(ctx context.Context, e observe.RequestEvent) {
				log = append(log, fmt.Sprintf("%s end %d span=%v", name, e.RequestID, ctx.Value(ctxKey("span"))))
			}}
		}
		startOnly := observe.Hooks{Request: func(context.Context, observe.RequestStart) context.Context {
			log = append(log, "start-only skips")
			return nil
		}}
		caller := context.WithValue(context.Background(), ctxKey("span"), "caller")
		for _, tc := range []struct {
			name   string
			hooks  []observe.Hooks
			nilCtx bool
			want   []string
		}{
			{"Alone", []observe.Hooks{skipping("a")}, true, []string{"a skips 1"}},
			{"WithEndOnly", []observe.Hooks{skipping("a"), endOnly("b")}, false, []string{"a skips 1", "b end 1 span=caller"}},
			{"StartOnlyWithEndOnly", []observe.Hooks{startOnly, endOnly("b")}, false, []string{"start-only skips", "b end 1 span=caller"}},
			{"WithStartHooks", []observe.Hooks{skipping("a"), requestHook("b", &log)}, false, []string{"a skips 1", "b start 1 parent=caller", "b end 1 own=b"}},
			{"Last", []observe.Hooks{requestHook("b", &log), skipping("a")}, false, []string{"b start 1 parent=caller", "a skips 1", "b end 1 own=b"}},
			{"All", []observe.Hooks{skipping("a"), skipping("b")}, false, []string{"a skips 1", "b skips 1"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				log = nil
				o := observe.Join(tc.hooks...)
				ctx := o.Request(caller, observe.RequestStart{RequestID: 1})
				if (ctx == nil) != tc.nilCtx {
					t.Fatalf("joined Request returned %v, want nil %v", ctx, tc.nilCtx)
				}
				// The driver skips the joined end hook on nil, as it does
				// an argument's alone.
				if ctx != nil && o.RequestEnd != nil {
					o.RequestEnd(ctx, observe.RequestEvent{RequestStart: observe.RequestStart{RequestID: 1}})
				}
				if !slices.Equal(log, tc.want) {
					t.Fatalf("calls\n%q\nwant\n%q", log, tc.want)
				}
			})
		}
	})

	t.Run("EndsOnly", func(t *testing.T) {
		// End hooks without start hooks receive the context they are
		// given.
		var log []string
		end := func(name string) observe.Hooks {
			return observe.Hooks{RequestEnd: func(ctx context.Context, e observe.RequestEvent) {
				log = append(log, fmt.Sprintf("%s end %d span=%v", name, e.RequestID, ctx.Value(ctxKey("span"))))
			}}
		}
		o := observe.Join(end("a"), end("b"))
		if o.Request != nil || o.RequestEnd == nil {
			t.Fatal("a join of end hooks has a start hook or no end hook")
		}
		o.RequestEnd(context.WithValue(context.Background(), ctxKey("span"), "s"), observe.RequestEvent{RequestStart: observe.RequestStart{RequestID: 5}})
		want := []string{"b end 5 span=s", "a end 5 span=s"}
		if !slices.Equal(log, want) {
			t.Fatalf("calls\n%q\nwant\n%q", log, want)
		}
	})

	t.Run("Degenerate", func(t *testing.T) {
		if !observe.Join().IsZero() || !observe.Join(observe.Hooks{}, observe.Hooks{}).IsZero() {
			t.Fatal("a join of no hooks has a hook")
		}
		// One hook is kept as it is, without a wrapper.
		var log []string
		calls := 0
		single := observe.Hooks{Request: func(ctx context.Context, start observe.RequestStart) context.Context {
			calls++
			return requestHook("a", &log).Request(ctx, start)
		}}
		o := observe.Join(observe.Hooks{}, single, attemptHook("b", &log))
		if o.Request == nil || o.Attempt == nil {
			t.Fatal("Join lost a hook")
		}
		if o.RequestEnd != nil {
			t.Fatal("Join added an end hook to a single start hook")
		}
		o.Request(context.Background(), observe.RequestStart{RequestID: 1})
		if calls != 1 || len(log) != 1 {
			t.Fatalf("single request hook: %d calls, log %q", calls, log)
		}
	})

	t.Run("Panic", func(t *testing.T) {
		var log []string
		bad := observe.Hooks{Request: func(context.Context, observe.RequestStart) context.Context {
			panic("start")
		}}
		badEnd := observe.Hooks{AttemptEnd: func(context.Context, routing.AttemptEvent) { panic("end") }}
		o := observe.Join(bad, requestHook("a", &log), badEnd, attemptHook("b", &log))
		// A panic in a start hook still starts the others, which see the
		// context they would have, and is raised from the end hook, after
		// every end ran.
		var ctx context.Context
		if v := recovered(func() { ctx = o.Request(context.Background(), observe.RequestStart{RequestID: 1}) }); v != nil {
			t.Fatalf("the joined start hook raised %v", v)
		}
		// The attempts of a request whose start panicked do not raise it.
		attemptCtx := o.Attempt(ctx, routing.AttemptStart{Attempt: 2})
		// A panic in an end hook still ends the others.
		if v := recovered(func() { o.AttemptEnd(attemptCtx, routing.AttemptEvent{AttemptStart: routing.AttemptStart{Attempt: 2}}) }); v != "end" {
			t.Fatalf("attempt end raised %v, want the end panic", v)
		}
		if v := recovered(func() { o.RequestEnd(ctx, observe.RequestEvent{RequestStart: observe.RequestStart{RequestID: 1}}) }); v != "start" {
			t.Fatalf("end raised %v, want the start panic", v)
		}
		want := []string{"a start 1 parent=<nil>", "b attempt 2 parent=a", "b attempt end 2", "a end 1 own=a"}
		if !slices.Equal(log, want) {
			t.Fatalf("calls\n%q\nwant\n%q", log, want)
		}
	})

	t.Run("PanicWithoutEndHooks", func(t *testing.T) {
		// Start hooks alone get an end hook from Join, to raise a start
		// panic from.
		ok := observe.Hooks{Prepare: func(context.Context, observe.PrepareStart) context.Context { return nil }}
		bad := observe.Hooks{Prepare: func(context.Context, observe.PrepareStart) context.Context { panic("prepare") }}
		o := observe.Join(ok, bad)
		if o.PrepareEnd == nil {
			t.Fatal("no end hook to raise a start panic from")
		}
		ctx := o.Prepare(context.Background(), observe.PrepareStart{})
		if v := recovered(func() { o.PrepareEnd(ctx, observe.PrepareEvent{}) }); v != "prepare" {
			t.Fatalf("end raised %v, want the start panic", v)
		}
		if v := recovered(func() { o.PrepareEnd(context.Background(), observe.PrepareEvent{}) }); v != nil {
			t.Fatalf("end of a PREPARE whose start did not panic raised %v", v)
		}
	})

	t.Run("NestedPanic", func(t *testing.T) {
		// A start panic of a join within a join is raised once, as the
		// outer end hook ends.
		var log []string
		bad := observe.Hooks{Request: func(context.Context, observe.RequestStart) context.Context { panic("inner") }}
		o := observe.Join(observe.Join(bad, requestHook("a", &log)), requestHook("b", &log))
		ctx := o.Request(context.Background(), observe.RequestStart{RequestID: 4})
		if v := recovered(func() { o.RequestEnd(ctx, observe.RequestEvent{RequestStart: observe.RequestStart{RequestID: 4}}) }); v != "inner" {
			t.Fatalf("end raised %v, want the inner start panic", v)
		}
		want := []string{"a start 4 parent=<nil>", "b start 4 parent=a", "b end 4 own=b", "a end 4 own=a"}
		if !slices.Equal(log, want) {
			t.Fatalf("calls\n%q\nwant\n%q", log, want)
		}
	})
}

func recovered(fn func()) (v any) {
	defer func() { v = recover() }()
	fn()
	return nil
}

// TestJoinRetry checks that the joined Retry calls every Retry, in order,
// with the same arguments, and raises the first panic after the last.
func TestJoinRetry(t *testing.T) {
	var log []string
	hook := func(name string, panics bool) observe.Hooks {
		return observe.Hooks{Retry: func(ctx context.Context, e observe.RetryEvent) {
			log = append(log, fmt.Sprintf("%s %d %v %v %v", name, e.Attempt.Attempt, e.Requested.Action, e.Applied.Action, ctx.Value(ctxKey("span"))))
			if panics {
				panic(name)
			}
		}}
	}
	if j := observe.Join(hook("a", false)); j.Retry == nil || j.IsZero() {
		t.Fatal("Join of one Retry lost it")
	}
	joined := observe.Join(hook("a", true), observe.Hooks{}, hook("b", true), hook("c", false))
	ctx := context.WithValue(context.Background(), ctxKey("span"), "s")
	func() {
		defer func() {
			if r := recover(); r != "a" {
				t.Errorf("joined Retry raised %v, want the first panic", r)
			}
		}()
		joined.Retry(ctx, observe.RetryEvent{Attempt: retry.Attempt{AttemptStart: routing.AttemptStart{Attempt: 2}}, Requested: retry.Decision{Action: retry.Next}})
	}()
	want := []string{"a 2 next stop s", "b 2 next stop s", "c 2 next stop s"}
	if !slices.Equal(log, want) {
		t.Fatalf("calls %q, want %q", log, want)
	}
}

// TestHooksIsZero checks that IsZero sees every hook.
func TestHooksIsZero(t *testing.T) {
	start := func(ctx context.Context, _ observe.RequestStart) context.Context { return ctx }
	for name, h := range map[string]observe.Hooks{
		"Request":    {Request: start},
		"RequestEnd": {RequestEnd: func(context.Context, observe.RequestEvent) {}},
		"Attempt":    {Attempt: func(context.Context, routing.AttemptStart) context.Context { return nil }},
		"AttemptEnd": {AttemptEnd: func(context.Context, routing.AttemptEvent) {}},
		"Prepare":    {Prepare: func(context.Context, observe.PrepareStart) context.Context { return nil }},
		"PrepareEnd": {PrepareEnd: func(context.Context, observe.PrepareEvent) {}},
		"Retry":      {Retry: func(context.Context, observe.RetryEvent) {}},
	} {
		if h.IsZero() {
			t.Errorf("Hooks with %s is zero", name)
		}
	}
	if !(observe.Hooks{}).IsZero() {
		t.Error("the zero Hooks is not zero")
	}
}

// TestEventsCarryStart checks that RequestEvent and PrepareEvent embed the
// start their hook received, so one end hook serves every request.
func TestEventsCarryStart(t *testing.T) {
	e := observe.RequestEvent{RequestStart: observe.RequestStart{RequestID: 3, Statement: "SELECT 1"}, Pages: 1}
	if e.RequestID != 3 || e.Statement != "SELECT 1" || e.Pages != 1 {
		t.Fatalf("RequestEvent fields: %+v", e)
	}
	p := observe.PrepareEvent{PrepareStart: observe.PrepareStart{Statement: "SELECT 2", Reprepare: true}}
	if p.Statement != "SELECT 2" || !p.Reprepare {
		t.Fatalf("PrepareEvent fields: %+v", p)
	}
}

// spanKey is the one key the tracers below keep their span under, as every
// OpenTelemetry hook keeps it under trace's.
type spanKey struct{}

// spanHooks returns hooks that start a span named name for each request,
// attempt and PREPARE, under spanKey, and log the span each end hook and
// Retry find there.
func spanHooks(name string, log *[]string) observe.Hooks {
	span := func(ctx context.Context) any { return ctx.Value(spanKey{}) }
	return observe.Hooks{
		Request: func(ctx context.Context, _ observe.RequestStart) context.Context {
			return context.WithValue(ctx, spanKey{}, name+".request")
		},
		RequestEnd: func(ctx context.Context, _ observe.RequestEvent) {
			*log = append(*log, fmt.Sprintf("%s ends %v", name, span(ctx)))
		},
		Attempt: func(ctx context.Context, _ routing.AttemptStart) context.Context {
			*log = append(*log, fmt.Sprintf("%s attempt parent %v", name, span(ctx)))
			return context.WithValue(ctx, spanKey{}, name+".attempt")
		},
		AttemptEnd: func(ctx context.Context, _ routing.AttemptEvent) {
			*log = append(*log, fmt.Sprintf("%s ends %v", name, span(ctx)))
		},
		Prepare: func(ctx context.Context, _ observe.PrepareStart) context.Context {
			*log = append(*log, fmt.Sprintf("%s prepare parent %v", name, span(ctx)))
			return context.WithValue(ctx, spanKey{}, name+".prepare")
		},
		PrepareEnd: func(ctx context.Context, _ observe.PrepareEvent) {
			*log = append(*log, fmt.Sprintf("%s ends %v", name, span(ctx)))
		},
		Retry: func(ctx context.Context, _ observe.RetryEvent) {
			*log = append(*log, fmt.Sprintf("%s retry in %v", name, span(ctx)))
		},
	}
}

// TestJoinOwnContexts checks that each argument's hooks see the contexts
// its own start hooks returned, also when the arguments keep their spans
// under the same key, and in joins of joins.
func TestJoinOwnContexts(t *testing.T) {
	run := func(o observe.Hooks) {
		ctx := o.Request(context.Background(), observe.RequestStart{})
		if o.Attempt != nil {
			attemptCtx := o.Attempt(ctx, routing.AttemptStart{})
			o.AttemptEnd(attemptCtx, routing.AttemptEvent{})
		}
		if o.Retry != nil {
			o.Retry(ctx, observe.RetryEvent{})
		}
		if o.Prepare != nil {
			prepareCtx := o.Prepare(ctx, observe.PrepareStart{})
			o.PrepareEnd(prepareCtx, observe.PrepareEvent{})
		}
		o.RequestEnd(ctx, observe.RequestEvent{})
	}
	t.Run("Two", func(t *testing.T) {
		var log []string
		run(observe.Join(spanHooks("session", &log), spanHooks("call", &log)))
		want := []string{
			"session attempt parent session.request",
			"call attempt parent call.request",
			"call ends call.attempt",
			"session ends session.attempt",
			"session retry in session.request",
			"call retry in call.request",
			"session prepare parent session.request",
			"call prepare parent call.request",
			"call ends call.prepare",
			"session ends session.prepare",
			"call ends call.request",
			"session ends session.request",
		}
		if !slices.Equal(log, want) {
			t.Fatalf("calls\n%q\nwant\n%q", log, want)
		}
	})
	t.Run("Nested", func(t *testing.T) {
		var log []string
		run(observe.Join(observe.Join(spanHooks("a", &log), spanHooks("b", &log)), spanHooks("c", &log)))
		var ends []string
		for _, l := range log {
			if strings.Contains(l, " ends ") {
				ends = append(ends, l)
			}
		}
		want := []string{
			"c ends c.attempt", "b ends b.attempt", "a ends a.attempt",
			"c ends c.prepare", "b ends b.prepare", "a ends a.prepare",
			"c ends c.request", "b ends b.request", "a ends a.request",
		}
		if !slices.Equal(ends, want) {
			t.Fatalf("ends\n%q\nwant\n%q", ends, want)
		}
	})
	t.Run("OneAttemptHook", func(t *testing.T) {
		// Two request hooks and one attempt hook, of the first argument:
		// it still gets its own request's context, not the last one's.
		var log []string
		a, b := spanHooks("a", &log), spanHooks("b", &log)
		a.Prepare, a.PrepareEnd = nil, nil
		b.Attempt, b.AttemptEnd, b.Retry, b.Prepare, b.PrepareEnd = nil, nil, nil, nil, nil
		run(observe.Join(a, b))
		want := []string{"a attempt parent a.request", "a ends a.attempt", "a retry in a.request", "b ends b.request", "a ends a.request"}
		if !slices.Equal(log, want) {
			t.Fatalf("calls\n%q\nwant\n%q", log, want)
		}
	})
}
