// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"errors"
	"net/netip"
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
	routing2 "github.com/scylladb/gocql/v2/routing"
)

// TestAttemptRecordsWhere checks that the retry policy's Attempt and the
// ExecutionError's AttemptFailure name the connection, host location,
// request and page of the failed attempt as the observer's AttemptStart
// does, and that none names a shard on a host that is not shard-aware,
// even for a request pinned to one.
func TestAttemptRecordsWhere(t *testing.T) {
	for _, general := range []bool{false, true} {
		name := "Direct"
		if general {
			name = "General"
		}
		t.Run(name, func(t *testing.T) {
			s, conns, peers := runtimeTestSession(t, 1)
			defer s.Close()
			host := implEndpoint.HostInfoData(conns[0].InternalHost)
			host.InternalDataCenter = "dc1"
			host.InternalRack = "r1"
			conns[0].InternalAddr = "10.0.0.7:9042"
			conns[0].InternalAddrPort = netip.MustParseAddrPort("10.0.0.7:9042")
			var mu sync.Mutex
			var decided []retry.Attempt
			var started []routing2.AttemptStart
			profile := settings.InternalDefaultProfile()
			profile.Retry = retry.PolicyFunc(func(a retry.Attempt) retry.Decision {
				mu.Lock()
				decided = append(decided, a)
				mu.Unlock()
				return retry.Decision{}
			})
			if general {
				profile.Speculation = neverSpeculate{}
			}
			hooks := observe.Hooks{
				Attempt: func(_ context.Context, start routing2.AttemptStart) context.Context {
					mu.Lock()
					started = append(started, start)
					mu.Unlock()
					return nil
				},
			}
			go func() {
				stream := typedTestReadRequest(t, conns[0], peers[0])
				_, _ = peers[0].Write(serverError(t, stream, cqlerr.CodeOverloaded, nil))
			}()
			bound := runtimeQuery(t)
			defer bound.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			page, err := RunPage(ctx, s, bound, cql.PageState{}, 0, testOptions(withProfile(Options{Hooks: hooks, Target: cql.Some(metadata.Target{HostID: conns[0].InternalHostID(), ShardID: cql.Some[uint32](0)})}, &profile)))
			if page != nil {
				page.Close()
			}
			failure, ok := errors.AsType[*cqlerr.ExecutionError](err)
			if !ok || len(failure.Attempts) != 1 {
				t.Fatalf("error %v, want one failed attempt", err)
			}
			mu.Lock()
			defer mu.Unlock()
			if len(decided) != 1 || len(started) != 1 {
				t.Fatalf("%d decisions, %d attempt starts, want 1", len(decided), len(started))
			}
			a, start, recorded := decided[0], started[0], failure.Attempts[0]
			if a.Address != "10.0.0.7:9042" || a.AddrPort != conns[0].InternalAddrPort || a.Datacenter != "dc1" || a.Rack != "r1" {
				t.Errorf("retry.Attempt at %q %v in %q/%q, want 10.0.0.7:9042 in dc1/r1", a.Address, a.AddrPort, a.Datacenter, a.Rack)
			}
			if start.HostID != conns[0].InternalHostID() || start.ShardID.Set {
				t.Errorf("AttemptStart on host %v shard %+v, want %v and no shard", start.HostID, start.ShardID, conns[0].InternalHostID())
			}
			if !start.Routing.Target.Set || start.Routing.Target.Value.HostID != conns[0].InternalHostID() {
				t.Errorf("AttemptStart.Routing %+v, want the request's routing with its target", start.Routing)
			}
			// retry.Attempt embeds the AttemptStart the observer saw.
			if a.RequestID == 0 || a.Page != 1 || a.Started.IsZero() || a.AttemptStart != start {
				t.Errorf("retry.Attempt %+v, AttemptStart %+v", a.AttemptStart, start)
			}
			if recorded.Address != start.Address || recorded.AddrPort != start.AddrPort || recorded.Datacenter != start.Datacenter || recorded.Rack != start.Rack || recorded.HostID != start.HostID || recorded.ShardID != start.ShardID ||
				recorded.RequestID != start.RequestID || recorded.SessionID != start.SessionID || recorded.Page != start.Page {
				t.Errorf("AttemptFailure %+v, AttemptStart %+v", recorded, start)
			}
		})
	}
}
