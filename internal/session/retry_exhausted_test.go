// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	implEndpoint "github.com/scylladb/gocql/v2/internal/endpoint"
	"github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/observe"
	"github.com/scylladb/gocql/v2/retry"
)

// TestNextWithoutRouteStops checks that a Next decision on the last route of
// the query plan stops with the attempt's own error, not ErrNoConnections,
// on the direct path, the general one and a stream's, that the policy saw
// retry.Attempt.LastRoute set, and that the Retry hook reports the Next the
// policy requested and the Stop the driver applied.
func TestNextWithoutRouteStops(t *testing.T) {
	for _, path := range []string{"direct", "general", "stream"} {
		t.Run(path, func(t *testing.T) {
			s, conns, peers := runtimeTestSession(t, 1)
			defer s.Close()
			go func() {
				stream := typedTestReadRequest(t, conns[0], peers[0])
				_, _ = peers[0].Write(serverError(t, stream, cqlerr.CodeOverloaded, nil))
			}()
			routes := &runtimePolicy{targets: []metadata.Target{{HostID: implEndpoint.InternalHostInfoHostUUID(conns[0].InternalHost)}}}
			profile := settings.InternalDefaultProfile()
			profile.Routing = routes
			var mu sync.Mutex
			var last []bool
			profile.Retry = retry.PolicyFunc(func(a retry.Attempt) retry.Decision {
				mu.Lock()
				defer mu.Unlock()
				last = append(last, a.LastRoute)
				return retry.Decision{Action: retry.Next}
			})
			if path == "general" {
				profile.Speculation = neverSpeculate{}
			}
			var requested, applied []retry.Action
			hooks := observe.Hooks{Retry: func(_ context.Context, e observe.RetryEvent) {
				mu.Lock()
				defer mu.Unlock()
				requested, applied = append(requested, e.Requested.Action), append(applied, e.Applied.Action)
			}}
			options := withProfile(Options{Hooks: hooks}, new(profile))
			bound := runtimeQuery(t)
			defer bound.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			var err error
			if path == "stream" {
				var cursor *RowStream[[]byte]
				cursor, err = RunStream(ctx, s, bound, cql.StreamOneColumn(cql.StreamByteSlice), StreamOptions{Options: options})
				if err == nil {
					dst := make([]byte, 0, 8)
					for cursor.NextInto(&dst) {
					}
					err = cursor.Close()
				}
			} else {
				var page *Page[cql.Bytes]
				page, err = RunPage(ctx, s, bound, cql.PageState{}, 0, testOptions(options))
				if page != nil {
					page.Close()
				}
			}
			if !errors.Is(err, cqlerr.CodeOverloaded) || errors.Is(err, cqlerr.ErrNoConnections) {
				t.Fatalf("error = %v, want the attempt's Overloaded, not ErrNoConnections", err)
			}
			if kind := cqlerr.KindOf(err); kind != cqlerr.KindOverloaded {
				t.Errorf("KindOf = %v, want KindOverloaded", kind)
			}
			mu.Lock()
			defer mu.Unlock()
			if len(requested) != 1 || requested[0] != retry.Next || applied[0] != retry.Stop {
				t.Errorf("Retry hook saw requested %v, applied %v; want [next], [stop]", requested, applied)
			}
			if len(last) != 1 || !last[0] {
				t.Errorf("policy saw LastRoute %v, want [true]", last)
			}
		})
	}
}

// TestLastRouteSafeRetriesSame checks retry.Attempt.LastRoute on the direct
// path, the general one and a stream's: with one route in the plan, Safe
// answers Overloaded with Same, which the node then serves; with a second
// route left, the first failure reports LastRoute false and Safe moves on
// with Next to the other host.
func TestLastRouteSafeRetriesSame(t *testing.T) {
	for _, path := range []string{"direct", "general", "stream"} {
		for _, hosts := range []int{1, 2} {
			t.Run(fmt.Sprintf("%s/%d", path, hosts), func(t *testing.T) {
				s, conns, peers := runtimeTestSession(t, hosts)
				defer s.Close()
				go func() {
					stream := typedTestReadRequest(t, conns[0], peers[0])
					_, _ = peers[0].Write(serverError(t, stream, cqlerr.CodeOverloaded, nil))
					stream = typedTestReadRequest(t, conns[hosts-1], peers[hosts-1])
					_, _ = peers[hosts-1].Write(typedTestResponse(t, 4, stream, typedTestRowsBody([]byte("ok"))))
				}()
				var targets []metadata.Target
				for _, conn := range conns {
					targets = append(targets, metadata.Target{HostID: implEndpoint.InternalHostInfoHostUUID(conn.InternalHost)})
				}
				profile := settings.InternalDefaultProfile()
				profile.Routing = &runtimePolicy{targets: targets}
				var mu sync.Mutex
				var last []bool
				var decided []retry.Action
				profile.Retry = retry.PolicyFunc(func(a retry.Attempt) retry.Decision {
					d := retry.Safe{}.Decide(a)
					mu.Lock()
					defer mu.Unlock()
					last, decided = append(last, a.LastRoute), append(decided, d.Action)
					return d
				})
				if path == "general" {
					profile.Speculation = neverSpeculate{}
				}
				options := withProfile(Options{}, new(profile))
				bound := runtimeQuery(t)
				defer bound.Close()
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				var got string
				if path == "stream" {
					cursor, err := RunStream(ctx, s, bound, cql.StreamOneColumn(cql.StreamByteSlice), StreamOptions{Options: options})
					if err != nil {
						t.Fatal(err)
					}
					dst := make([]byte, 0, 8)
					for cursor.NextInto(&dst) {
						got = string(dst)
					}
					if err := cursor.Close(); err != nil {
						t.Fatal(err)
					}
				} else {
					page, err := RunPage(ctx, s, bound, cql.PageState{}, 0, testOptions(options))
					if err != nil {
						t.Fatal(err)
					}
					var row cql.Bytes
					if page.NextInto(&row) {
						got = string(ownedBytesForTest(row))
					}
					page.Close()
				}
				if got != "ok" {
					t.Fatalf("read %q, want the retry's row", got)
				}
				want := retry.Next
				if hosts == 1 {
					want = retry.Same
				}
				mu.Lock()
				defer mu.Unlock()
				if len(last) != 1 || last[0] != (hosts == 1) || decided[0] != want {
					t.Errorf("policy saw LastRoute %v and decided %v; want [%v], [%v]", last, decided, hosts == 1, want)
				}
			})
		}
	}
}
