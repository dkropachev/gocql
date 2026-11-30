// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session_test

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/binding"
	implRouting "github.com/scylladb/gocql/v2/internal/routing"
	"github.com/scylladb/gocql/v2/internal/session"
	"github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/routing"
)

var remoteHostID = cql.MustParseUUID("1b2c3d4e-5f60-4718-8a9b-0c1d2e3f4a5b")

// twoDatacenters starts a node in dc1 and one in dc2 and connects a session
// to both, with dc1 as its local datacenter and the default profile's
// routing policy built from options.
func twoDatacenters(t *testing.T, options routing.Options) (*session.Session, *fakeNode, *fakeNode) {
	t.Helper()
	local := newFakeNodeOn(t, net.IPv4(127, 0, 0, 1), nodeHostID, "dc1", 1, nil)
	remote := newFakeNodeOn(t, net.IPv4(127, 0, 0, 2), remoteHostID, "dc2", 1, nil)
	s := connect(t, local, func(c *settings.Config) {
		c.ContactPoints = []string{local.contact(), remote.contact()}
		c.LocalDatacenter = "dc1"
		profile := *c.DefaultProfile
		policy, err := implRouting.NewRoutingPolicy(options)
		if err != nil {
			t.Fatal(err)
		}
		profile.Routing = policy
		c.DefaultProfile = &profile
	})
	waitFor(t, 10*time.Second, func() string {
		if len(local.poolConns()) == 0 {
			return "the local node has no pool connection"
		}
		return ""
	})
	return s, local, remote
}

// TestRoutableOnlyPools checks that the session opens pools only for the
// hosts its default profile's routing policy uses, and that a request routed
// elsewhere opens the pool it needs.
func TestRoutableOnlyPools(t *testing.T) {
	t.Run("LocalOnly", func(t *testing.T) {
		_, _, remote := twoDatacenters(t, routing.Options{})
		// Give a pool that should not open the time to.
		time.Sleep(200 * time.Millisecond)
		if conns := remote.poolConns(); len(conns) != 0 {
			t.Fatalf("the dc2 node has %d pool connections; the policy keeps requests in dc1", len(conns))
		}
	})

	t.Run("RemoteAllowed", func(t *testing.T) {
		_, _, remote := twoDatacenters(t, routing.Options{Remote: routing.RemoteOptions{Allow: true}})
		waitFor(t, 10*time.Second, func() string {
			if len(remote.poolConns()) == 0 {
				return "the dc2 node has no pool connection with Remote.Allow"
			}
			return ""
		})
	})

	for _, tc := range []struct {
		name    string
		options session.Options
	}{
		{"PerCallRouting", session.Options{Routing: implRouting.EngineOf(routing.NewPolicy(routing.Options{Datacenter: "dc2"}))}},
		{"PerCallSingleTarget", session.Options{Routing: implRouting.EngineOf(routing.SingleTarget(metadata.Target{HostID: remoteHostID}))}},
		{"PinnedHost", session.Options{Target: cql.Some(metadata.Target{HostID: remoteHostID})}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, _, remote := twoDatacenters(t, routing.Options{})
			options, err := session.NewCompiledOptions(s.Core(), tc.options)
			if err != nil {
				t.Fatal(err)
			}
			bound, err := session.BindUnpreparedBorrowed(binding.Statement[cql.EmptyParams, cql.Bytes]{Kind: cql.OrdinaryStatement, CQL: "INSERT INTO ks.t (k) VALUES (1)", Params: cql.NoParams, Rows: cql.OneColumn(cql.BytesViewCodec)}, cql.NewColumns(), cql.NoParams)
			if err != nil {
				t.Fatal(err)
			}
			defer bound.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			result, err := session.Exec(ctx, s.Core(), bound, options)
			if err != nil {
				t.Fatalf("Exec routed to dc2 = %v", err)
			}
			if result.HostID != remoteHostID {
				t.Fatalf("Exec ran on %v, want the dc2 host %v", result.HostID, remoteHostID)
			}
			if len(remote.poolConns()) == 0 {
				t.Fatal("the dc2 node has no pool connection after a request routed there")
			}
			// The default profile still routes to dc1 only.
			result, err = session.Exec(ctx, s.Core(), bound, session.CompiledOptions{})
			if err != nil || result.HostID != nodeHostID {
				t.Fatalf("Exec with the default profile = %v on %v, want dc1", err, result.HostID)
			}
		})
	}
}

// TestRoutableHostSelector checks which hosts the policies use.
func TestRoutableHostSelector(t *testing.T) {
	dc1 := metadata.HostSnapshot{HostID: cql.UUID{15: 1}, Datacenter: "dc1"}
	dc2 := metadata.HostSnapshot{HostID: cql.UUID{15: 2}, Datacenter: "dc2"}
	for _, tc := range []struct {
		name    string
		policy  routing.Policy
		local   string
		uses1   bool
		uses2   bool
		public1 bool
		public2 bool
	}{
		{"SessionLocal", routing.NewPolicy(routing.Options{}), "dc1", true, false, true, true},
		{"NoLocal", routing.NewPolicy(routing.Options{}), "", true, true, true, true},
		{"OwnDatacenter", routing.NewPolicy(routing.Options{Datacenter: "dc2"}), "dc1", false, true, false, true},
		{"RemoteAllowed", routing.NewPolicy(routing.Options{Remote: routing.RemoteOptions{Allow: true}}), "dc1", true, true, true, true},
		{"SingleTarget", routing.SingleTarget(metadata.Target{HostID: dc2.HostID}), "dc1", false, true, false, true},
		{"Filter", routing.Filter(routing.NewPolicy(routing.Options{}), func(metadata.Route) bool { return true }), "dc1", true, false, true, true},
		{"Concat", routing.Concat(routing.NewPolicy(routing.Options{}), routing.SingleTarget(metadata.Target{HostID: dc2.HostID})), "dc1", true, true, true, true},
		{"Custom", routing.PlanFunc(func(routing.Info, *metadata.Snapshot) routing.Plan { return routing.PlanOf() }), "dc1", true, true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine := implRouting.EngineOf(tc.policy)
			if got := implRouting.UsesHost(engine, dc1, tc.local); got != tc.uses1 {
				t.Errorf("uses dc1 host = %v, want %v", got, tc.uses1)
			}
			if got := implRouting.UsesHost(engine, dc2, tc.local); got != tc.uses2 {
				t.Errorf("uses dc2 host = %v, want %v", got, tc.uses2)
			}
			// Before Validate a policy without a datacenter of its own does
			// not know the session's and uses every host.
			if s, ok := tc.policy.(routing.HostSelector); ok {
				if got := s.Uses(dc1); got != tc.public1 {
					t.Errorf("Uses(dc1) = %v, want %v", got, tc.public1)
				}
				if got := s.Uses(dc2); got != tc.public2 {
					t.Errorf("Uses(dc2) = %v, want %v", got, tc.public2)
				}
			} else if tc.name != "Custom" {
				t.Errorf("%T does not implement routing.HostSelector", tc.policy)
			}
		})
	}
}
