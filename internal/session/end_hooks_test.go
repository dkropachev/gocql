// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"testing"

	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/observe"
	routing2 "github.com/scylladb/gocql/v2/routing"
)

// TestEndHooks checks, on the direct and the general path, that an end hook
// receives the context its start hook returned, or the caller's without a
// start hook, and that the events report their error's kind.
func TestEndHooks(t *testing.T) {
	s, _, peers := runtimeTestSession(t, 1)
	go serveLoopback(peers[0], func([]byte) []byte { return loopbackOverloaded }, nil)
	b := runtimeWrite(t)
	defer b.Close()
	ctx := context.WithValue(context.Background(), observerCtxKey{}, "caller")
	type ended struct {
		ctx  any
		kind cqlerr.Kind
	}
	for _, general := range []bool{false, true} {
		for _, starts := range []bool{false, true} {
			var requests, attempts []ended
			hooks := observe.Hooks{
				RequestEnd: func(ctx context.Context, e observe.RequestEvent) {
					requests = append(requests, ended{ctx.Value(observerCtxKey{}), e.Kind})
				},
				AttemptEnd: func(ctx context.Context, e routing2.AttemptEvent) {
					attempts = append(attempts, ended{ctx.Value(observerCtxKey{}), e.Kind})
				},
			}
			wantRequest, wantAttempt := any("caller"), any("caller")
			if starts {
				hooks.Request = func(ctx context.Context, _ observe.RequestStart) context.Context {
					return context.WithValue(ctx, observerCtxKey{}, "request")
				}
				hooks.Attempt = func(ctx context.Context, _ routing2.AttemptStart) context.Context {
					return context.WithValue(ctx, observerCtxKey{}, ctx.Value(observerCtxKey{}).(string)+" attempt")
				}
				wantRequest, wantAttempt = "request", "request attempt"
			}
			options := Options{Hooks: hooks}
			if general {
				options = withProfile(options, generalPathProfile())
			}
			_, err := Exec(ctx, s, b, testOptions(options))
			if err == nil {
				t.Fatalf("general %t: Exec of an overloaded node succeeded", general)
			}
			if len(requests) != 1 || requests[0] != (ended{wantRequest, cqlerr.KindOf(err)}) {
				t.Errorf("general %t, start hooks %t: RequestEnd saw %v, want once %v with %v", general, starts, requests, wantRequest, cqlerr.KindOf(err))
			}
			if len(attempts) == 0 {
				t.Errorf("general %t, start hooks %t: AttemptEnd not called", general, starts)
			}
			for _, a := range attempts {
				if a != (ended{wantAttempt, cqlerr.KindOverloaded}) {
					t.Errorf("general %t, start hooks %t: AttemptEnd saw %v, want %v with KindOverloaded", general, starts, a, wantAttempt)
				}
			}
		}
	}
}
