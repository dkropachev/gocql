// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session_test

import (
	"context"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/binding"
	implRouting "github.com/scylladb/gocql/v2/internal/routing"
	"github.com/scylladb/gocql/v2/internal/session"
	"github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/routing"
	"github.com/scylladb/gocql/v2/routing/routingtest"
)

var remoteHostID = cql.MustParseUUID("1b2c3d4e-5f60-4718-8a9b-0c1d2e3f4a5b")

// twoDatacenters starts a node in dc1 and one in dc2 and connects a session
// to both, with dc1 as its local datacenter and the default profile's
// routing policy built from options.
func twoDatacenters(t *testing.T, options routing.Options) (*session.Session, *fakeNode, *fakeNode) {
	t.Helper()
	return twoDatacentersAt(t, options, cql.ConsistencyLocalQuorum)
}

// twoDatacentersAt is twoDatacenters with consistency as the default
// profile's consistency.
func twoDatacentersAt(t *testing.T, options routing.Options, consistency cql.Consistency) (*session.Session, *fakeNode, *fakeNode) {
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
		profile.Consistency = consistency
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
		_, _, remote := twoDatacenters(t, routing.Options{Remote: routing.RemoteOptions{Fallback: routing.RemoteAll}})
		waitFor(t, 10*time.Second, func() string {
			if len(remote.poolConns()) == 0 {
				return "the dc2 node has no pool connection with RemoteAll"
			}
			return ""
		})
	})

	t.Run("RemoteNonLocalAtQuorum", func(t *testing.T) {
		_, _, remote := twoDatacentersAt(t, routing.Options{Remote: routing.RemoteOptions{Fallback: routing.RemoteNonLocal}}, cql.ConsistencyQuorum)
		waitFor(t, 10*time.Second, func() string {
			if len(remote.poolConns()) == 0 {
				return "the dc2 node has no pool connection with RemoteNonLocal at QUORUM"
			}
			return ""
		})
	})

	t.Run("RemoteNonLocalAtLocalQuorum", func(t *testing.T) {
		// No request at the default LOCAL_QUORUM falls back, so no pool
		// opens up front.
		_, _, remote := twoDatacenters(t, routing.Options{Remote: routing.RemoteOptions{Fallback: routing.RemoteNonLocal}})
		time.Sleep(200 * time.Millisecond)
		if conns := remote.poolConns(); len(conns) != 0 {
			t.Fatalf("the dc2 node has %d pool connections; RemoteNonLocal at LOCAL_QUORUM never falls back", len(conns))
		}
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
			if !result.AddrPort.IsValid() || result.AddrPort.String() != result.Address {
				t.Fatalf("Result.AddrPort = %v, want the address %q", result.AddrPort, result.Address)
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

// TestFilterHostsPoolsByAddress checks that the session judges a host for a
// pool with every field its snapshot holds: a FilterHosts that keeps hosts by
// Address gets pools for the hosts it keeps, and only for them.
func TestFilterHostsPoolsByAddress(t *testing.T) {
	local := newFakeNodeOn(t, net.IPv4(127, 0, 0, 1), nodeHostID, "dc1", 1, nil)
	remote := newFakeNodeOn(t, net.IPv4(127, 0, 0, 2), remoteHostID, "dc2", 1, nil)
	want := netip.MustParseAddr("127.0.0.2")
	var mu sync.Mutex
	var judged []metadata.HostSnapshot
	keep := func(m *metadata.Snapshot, h metadata.HostSnapshot) bool {
		mu.Lock()
		judged = append(judged, h)
		mu.Unlock()
		return h.AddrPort.Addr() == want
	}
	connect(t, local, func(c *settings.Config) {
		c.ContactPoints = []string{local.contact(), remote.contact()}
		c.LocalDatacenter = "dc1"
		profile := *c.DefaultProfile
		profile.Routing = implRouting.EngineOf(routing.FilterHosts(routing.NewPolicy(routing.Options{Remote: routing.RemoteOptions{Fallback: routing.RemoteNonLocal}}), keep))
		c.DefaultProfile = &profile
	})
	waitFor(t, 10*time.Second, func() string {
		if len(remote.poolConns()) == 0 {
			return "the host keep accepts by Address has no pool connection"
		}
		return ""
	})
	// Give a pool that should not open the time to.
	time.Sleep(200 * time.Millisecond)
	if conns := local.poolConns(); len(conns) != 0 {
		t.Fatalf("the host keep rejects has %d pool connections", len(conns))
	}
	mu.Lock()
	defer mu.Unlock()
	for _, h := range judged {
		if !h.AddrPort.IsValid() || h.Address == "" || !h.RPCAddress.IsValid() {
			t.Fatalf("keep judged a host without its addresses: %+v", h)
		}
	}
}

// TestRoutableHostSelector checks which hosts the policies use, in a
// snapshot whose local datacenter is the session's.
func TestRoutableHostSelector(t *testing.T) {
	dc1 := metadata.HostSnapshot{HostID: cql.UUID{15: 1}, Datacenter: "dc1"}
	dc2 := metadata.HostSnapshot{HostID: cql.UUID{15: 2}, Datacenter: "dc2"}
	for _, tc := range []struct {
		name   string
		policy routing.Policy
		local  string
		uses1  bool
		uses2  bool
	}{
		{"SessionLocal", routing.NewPolicy(routing.Options{}), "dc1", true, false},
		{"NoLocal", routing.NewPolicy(routing.Options{}), "", true, true},
		{"OwnDatacenter", routing.NewPolicy(routing.Options{Datacenter: "dc2"}), "dc1", false, true},
		{"RemoteAllowed", routing.NewPolicy(routing.Options{Remote: routing.RemoteOptions{Fallback: routing.RemoteNonLocal}}), "dc1", true, true},
		{"SingleTarget", routing.SingleTarget(metadata.Target{HostID: dc2.HostID}), "dc1", false, true},
		{"FilterHosts", routing.FilterHosts(routing.NewPolicy(routing.Options{}), func(*metadata.Snapshot, metadata.HostSnapshot) bool { return true }), "dc1", true, false},
		{"Concat", routing.Concat(routing.NewPolicy(routing.Options{}), routing.SingleTarget(metadata.Target{HostID: dc2.HostID})), "dc1", true, true},
		{"Custom", routing.PlanFunc(func(routing.Info, *metadata.Snapshot) routing.Plan { return routing.PlanOf() }), "dc1", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, err := routingtest.NewSnapshot(routingtest.Cluster{Hosts: []metadata.HostSnapshot{dc1, dc2}, LocalDatacenter: tc.local})
			if err != nil {
				t.Fatal(err)
			}
			engine := implRouting.EngineOf(tc.policy)
			if got := implRouting.UsesHost(engine, m, dc1); got != tc.uses1 {
				t.Errorf("uses dc1 host = %v, want %v", got, tc.uses1)
			}
			if got := implRouting.UsesHost(engine, m, dc2); got != tc.uses2 {
				t.Errorf("uses dc2 host = %v, want %v", got, tc.uses2)
			}
			// The policy itself answers as the session does.
			if s, ok := tc.policy.(routing.HostSelector); ok {
				if got := s.Uses(m, dc1); got != tc.uses1 {
					t.Errorf("Uses(dc1) = %v, want %v", got, tc.uses1)
				}
				if got := s.Uses(m, dc2); got != tc.uses2 {
					t.Errorf("Uses(dc2) = %v, want %v", got, tc.uses2)
				}
			} else if tc.name != "Custom" {
				t.Errorf("%T does not implement routing.HostSelector", tc.policy)
			}
		})
	}
	t.Run("PoolsHost", func(t *testing.T) {
		m, err := routingtest.NewSnapshot(routingtest.Cluster{Hosts: []metadata.HostSnapshot{dc1, dc2}, LocalDatacenter: "dc1"})
		if err != nil {
			t.Fatal(err)
		}
		nonLocal := implRouting.EngineOf(routing.NewPolicy(routing.Options{Remote: routing.RemoteOptions{Fallback: routing.RemoteNonLocal}}))
		all := implRouting.EngineOf(routing.NewPolicy(routing.Options{Remote: routing.RemoteOptions{Fallback: routing.RemoteAll}}))
		for _, tc := range []struct {
			policy      implRouting.RoutingPolicy
			consistency cql.Consistency
			want        bool
		}{
			{nonLocal, cql.ConsistencyLocalQuorum, false},
			{nonLocal, cql.ConsistencyLocalOne, false},
			{nonLocal, cql.ConsistencyQuorum, true},
			{all, cql.ConsistencyLocalQuorum, true},
		} {
			if got := implRouting.PoolsHost(tc.policy, tc.consistency, m, dc2); got != tc.want {
				t.Errorf("PoolsHost(%v) of the dc2 host = %v, want %v", tc.consistency, got, tc.want)
			}
			if !implRouting.PoolsHost(tc.policy, tc.consistency, m, dc1) {
				t.Errorf("PoolsHost(%v) of the dc1 host = false", tc.consistency)
			}
			// Connect warns exactly when the fallback never applies.
			if got := implRouting.FallbackNeverApplies(tc.policy, tc.consistency); got != !tc.want {
				t.Errorf("FallbackNeverApplies(%v) = %v, want %v", tc.consistency, got, !tc.want)
			}
		}
		wrapped := implRouting.EngineOf(routing.FilterHosts(routing.NewPolicy(routing.Options{Remote: routing.RemoteOptions{Fallback: routing.RemoteNonLocal}}), func(*metadata.Snapshot, metadata.HostSnapshot) bool { return true }))
		if !implRouting.FallbackNeverApplies(wrapped, cql.ConsistencyLocalQuorum) {
			t.Error("FallbackNeverApplies of a wrapped RemoteNonLocal policy at LOCAL_QUORUM = false")
		}
	})
}
