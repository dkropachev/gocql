// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package routingtest_test

import (
	"errors"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/routing"
	"github.com/scylladb/gocql/v2/routing/routingtest"
)

func host(id byte, dc, rack string) metadata.HostSnapshot {
	return metadata.HostSnapshot{HostID: cql.UUID{15: id}, Datacenter: dc, Rack: rack, Enabled: true, Up: true, Connected: true}
}

// cluster has hosts 1 and 2 in dc a, 3 and 4 in dc b, and one token range
// whose replicas are 3, 1, 4, 2.
func cluster() routingtest.Cluster {
	hosts := []metadata.HostSnapshot{host(1, "a", "r1"), host(2, "a", "r2"), host(3, "b", "r1"), host(4, "b", "r2")}
	var replicas []metadata.Replica
	for _, i := range []int{2, 0, 3, 1} {
		replicas = append(replicas, metadata.Replica{Host: hosts[i]})
	}
	return routingtest.Cluster{
		Hosts:       hosts,
		Keyspaces:   map[string]*metadata.Keyspace{"ks": {Name: "ks", Tables: map[string]*metadata.Table{"t": {Keyspace: "ks", Name: "t"}}}},
		TokenRanges: map[string][]metadata.TokenRange{"ks": {{Start: 0, End: 0, Replicas: replicas}}},
		Generation:  7,
	}
}

var info = routingtest.Request("ks", "t", 42)

// tabletKeyspace replaces c's keyspace ks with a copy whose replication is
// tablet-based, so that c can hold tablets of its tables.
func tabletKeyspace(c *routingtest.Cluster) {
	ks := *c.Keyspaces["ks"]
	ks.Replication.TabletBased = true
	c.Keyspaces = maps.Clone(c.Keyspaces)
	c.Keyspaces["ks"] = &ks
}

// planHosts follows the plan of policy and returns the last byte of each
// host it routes to, once each.
func planHosts(t *testing.T, policy routing.Policy, m *metadata.Snapshot) []byte {
	t.Helper()
	return planHostsFor(t, policy, m, info)
}

// planHostsFor is planHosts for the request info describes.
func planHostsFor(t *testing.T, policy routing.Policy, m *metadata.Snapshot, info routing.Info) []byte {
	t.Helper()
	var out []byte
	if r, ok := policy.Pick(info, m); ok {
		out = append(out, r.HostID()[15])
	}
	plan := policy.Fallback(info, m)
	for {
		r, ok := plan.Next()
		if !ok {
			return out
		}
		if id := r.HostID()[15]; !slices.Contains(out, id) {
			out = append(out, id)
		}
	}
}

// mustSnapshot returns routingtest.NewSnapshot(c), failing t on an error.
func mustSnapshot(t *testing.T, c routingtest.Cluster) *metadata.Snapshot {
	t.Helper()
	m, err := routingtest.NewSnapshot(c)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// hostRoutes returns the routes of routing.HostPlan(m).
func hostRoutes(m *metadata.Snapshot) []metadata.Route {
	return slices.Collect(routing.Routes(routing.HostPlan(m)))
}

// hostIDs returns the host IDs of routes.
func hostIDs(routes []metadata.Route) []cql.UUID {
	out := make([]cql.UUID, len(routes))
	for i, r := range routes {
		out[i] = r.HostID()
	}
	return out
}

// snapshotHostIDs returns the IDs of m.Hosts(), in order.
func snapshotHostIDs(m *metadata.Snapshot) []cql.UUID {
	var out []cql.UUID
	for _, h := range m.Hosts() {
		out = append(out, h.HostID)
	}
	return out
}

// TestNewSnapshotSortsHosts checks that a snapshot lists its hosts sorted
// by the text of their HostID, as metadata.Snapshot.Hosts promises,
// whatever order Cluster.Hosts has, and that HostPlan follows that order.
func TestNewSnapshotSortsHosts(t *testing.T) {
	c := cluster()
	slices.Reverse(c.Hosts)
	c.Hosts = append(c.Hosts, host(0xab, "a", "r1"), metadata.HostSnapshot{HostID: cql.UUID{0: 0x10, 15: 9}})
	m := mustSnapshot(t, c)
	got := snapshotHostIDs(m)
	if !slices.IsSortedFunc(got, func(a, b cql.UUID) int { return strings.Compare(a.String(), b.String()) }) || len(got) != 6 {
		t.Fatalf("Hosts = %v, want 6 sorted by text", got)
	}
	if plan := hostIDs(hostRoutes(m)); !isRotation(plan, got) {
		t.Fatalf("HostPlan = %v, want a rotation of %v", plan, got)
	}
}

// isRotation reports whether got is want, each element once, starting at
// any element and wrapping around.
func isRotation(got, want []cql.UUID) bool {
	if len(got) != len(want) {
		return false
	}
	if len(got) == 0 {
		return true
	}
	start := slices.Index(want, got[0])
	if start < 0 {
		return false
	}
	return slices.Equal(got, append(slices.Clone(want[start:]), want[:start]...))
}

// TestTokenRangesMatchReplicas checks that TokenRanges finds the placement
// Replicas finds: a vnode keyspace's ring for a table the snapshot does not
// hold, under ModeFull and ModeReplication, and for an empty table; and that
// a tablet keyspace rejects both an empty table and a table it does not
// hold with a ValidationError that wraps ErrNoTable.
func TestTokenRangesMatchReplicas(t *testing.T) {
	tablets := func(c routingtest.Cluster) routingtest.Cluster {
		c.Keyspaces["tks"] = &metadata.Keyspace{Name: "tks", Replication: metadata.Replication{TabletBased: true}, Tables: map[string]*metadata.Table{"t": {Keyspace: "tks", Name: "t"}}}
		c.Tablets = map[routingtest.Table][]metadata.TokenRange{{Keyspace: "tks", Name: "t"}: {{Start: math.MinInt64, End: math.MaxInt64, Replicas: []metadata.Replica{{Host: c.Hosts[0]}}}}}
		c.TokenRanges["tks"] = c.TokenRanges["ks"]
		return c
	}
	for _, mode := range []metadata.Mode{metadata.ModeFull, metadata.ModeReplication} {
		c := tablets(cluster())
		c.Mode = mode
		m := mustSnapshot(t, c)
		if m.Mode() != mode {
			t.Fatalf("Mode = %v, want %v", m.Mode(), mode)
		}
		for _, table := range []string{"", "unloaded", "t"} {
			replicas, err := m.Replicas("ks", table, 42)
			if err != nil || len(replicas) != 4 {
				t.Fatalf("%v: Replicas(ks, %q) = %v, %v", mode, table, replicas, err)
			}
			ranges, complete, err := m.TokenRanges("ks", table)
			if err != nil || !complete || len(ranges) != 2 || len(ranges[0].Replicas) != 4 {
				t.Fatalf("%v: TokenRanges(ks, %q) = %v, %v, %v", mode, table, ranges, complete, err)
			}
		}
		for _, table := range []string{"", "unloaded"} {
			_, err := m.Replicas("tks", table, 42)
			if _, ok := errors.AsType[*cql.ValidationError](err); !ok || !errors.Is(err, cqlerr.ErrNoTable) {
				t.Fatalf("%v: Replicas(tks, %q) = %v, want a ValidationError wrapping ErrNoTable", mode, table, err)
			}
			_, _, err = m.TokenRanges("tks", table)
			if _, ok := errors.AsType[*cql.ValidationError](err); !ok || !errors.Is(err, cqlerr.ErrNoTable) {
				t.Fatalf("%v: TokenRanges(tks, %q) = %v, want a ValidationError wrapping ErrNoTable", mode, table, err)
			}
		}
		// Under ModeReplication a tablet table is not loaded, so neither is
		// its placement.
		_, _, err := m.TokenRanges("tks", "t")
		if loaded := err == nil; loaded != (mode == metadata.ModeFull) {
			t.Fatalf("%v: TokenRanges(tks, t) = %v", mode, err)
		}
		for _, lookup := range []func() error{
			func() error { _, err := m.Replicas("missing", "", 1); return err },
			func() error { _, _, err := m.TokenRanges("missing", ""); return err },
		} {
			if err := lookup(); !errors.Is(err, cqlerr.ErrNoKeyspace) {
				t.Fatalf("%v: lookup of a missing keyspace = %v", mode, err)
			}
		}
	}
}

// TestClusterMode checks that Cluster.Mode sets what the snapshot reports
// and loads: unset is ModeFull, ModeReplication drops what is in a keyspace,
// and ModeNone every keyspace and placement.
func TestClusterMode(t *testing.T) {
	if m := mustSnapshot(t, cluster()); m.Mode() != metadata.ModeFull || m.Coverage("ks") != metadata.CoverageFull {
		t.Fatalf("unset Mode: %v, coverage %v", m.Mode(), m.Coverage("ks"))
	}
	c := cluster()
	c.Mode = metadata.ModeReplication
	c.Tables = []routingtest.Table{{Keyspace: "other", Name: "x"}}
	m := mustSnapshot(t, c)
	if _, ok := m.Table("ks", "t"); ok || m.Coverage("ks") != metadata.CoverageReplication {
		t.Fatal("ModeReplication holds a table")
	}
	if _, ok := m.Replication("ks"); !ok {
		t.Fatal("ModeReplication lost the keyspace")
	}
	if _, ok := m.Keyspace("other"); !ok {
		t.Fatal("ModeReplication lost the keyspace of Tables")
	}
	if routes := slices.Collect(routing.ReplicaRoutes(info, m)); len(routes) != 4 {
		t.Fatalf("ModeReplication replica routes = %v", routes)
	}
	c = cluster()
	c.Mode = metadata.ModeNone
	m = mustSnapshot(t, c)
	if m.Mode() != metadata.ModeNone || len(m.KeyspaceNames()) != 0 {
		t.Fatalf("ModeNone: %v, keyspaces %v", m.Mode(), m.KeyspaceNames())
	}
	// The Mode's coverage holds for a keyspace the cluster does not name too.
	if m.Coverage("ks") != metadata.CoverageNone || m.Coverage("unnamed") != metadata.CoverageNone {
		t.Fatalf("ModeNone coverage: ks %v, unnamed %v", m.Coverage("ks"), m.Coverage("unnamed"))
	}
	if _, err := m.Replicas("ks", "t", 42); !errors.Is(err, cqlerr.ErrNoKeyspace) {
		t.Fatalf("ModeNone Replicas = %v", err)
	}
	if routes := slices.Collect(routing.ReplicaRoutes(info, m)); len(routes) != 0 {
		t.Fatalf("ModeNone replica routes = %v", routes)
	}
}

// TestFilterHosts checks that FilterHosts routes only to the hosts keep
// accepts, in Pick and Fallback, uses only the hosts both the policy it
// wraps and keep accept, and keeps the wrapped policy's validation.
func TestFilterHosts(t *testing.T) {
	m := mustSnapshot(t, cluster())
	notHost3 := func(_ *metadata.Snapshot, h metadata.HostSnapshot) bool { return h.HostID[15] != 3 }
	p := routing.FilterHosts(routing.PlanFunc(func(routing.Info, *metadata.Snapshot) routing.Plan { return routing.HostPlan(m) }), notHost3)
	routes, err := routing.RoutesFor(p, info, m)
	if err != nil {
		t.Fatal(err)
	}
	if got := hostIDs(routes); len(got) != 3 || slices.Contains(got, cql.UUID{15: 3}) {
		t.Fatalf("plan = %v, want every host but 3", got)
	}
	selector := p.(routing.HostSelector)
	for _, h := range m.Hosts() {
		if selector.Uses(m, h) != notHost3(m, h) {
			t.Fatalf("Uses(%v) = %v", h.HostID, selector.Uses(m, h))
		}
	}
	// Uses is the wrapped policy's and keep's: a SingleTarget uses its host
	// only, and keep narrows that further.
	single := routing.FilterHosts(routing.SingleTarget(metadata.Target{HostID: cql.UUID{15: 1}}), notHost3)
	if s := single.(routing.HostSelector); !s.Uses(m, host(1, "a", "r1")) || s.Uses(m, host(2, "a", "r2")) {
		t.Fatal("FilterHosts of SingleTarget uses the wrong hosts")
	}
	none := routing.FilterHosts(routing.SingleTarget(metadata.Target{HostID: cql.UUID{15: 3}}), notHost3)
	if none.(routing.HostSelector).Uses(m, host(3, "b", "r1")) {
		t.Fatal("FilterHosts uses a host keep rejects")
	}
	// keep rejects every host the wrapped policy uses: Validate fails, so
	// the policy cannot silently route nowhere.
	if routes, err := routing.RoutesFor(none, info, m); !isField(err, "FilterHosts") || len(routes) != 0 {
		t.Fatalf("FilterHosts of a rejected SingleTarget = %v, %v; want a FilterHosts ValidationError", routes, err)
	}
	// The built-in policy's Pick goes to a replica; one keep rejects sends
	// the request to Fallback, which skips it too.
	builtin := routing.FilterHosts(routing.NewPolicy(routing.Options{Remote: routing.RemoteOptions{Fallback: routing.RemoteNonLocal}}), notHost3)
	for range 20 {
		if r, ok := builtin.Pick(info, m); ok && r.HostID()[15] == 3 {
			t.Fatal("Pick routed to a host keep rejects")
		}
		routes, err := routing.RoutesFor(builtin, info, m)
		if err != nil || len(routes) == 0 || slices.Contains(hostIDs(routes), cql.UUID{15: 3}) {
			t.Fatalf("built-in plan = %v, %v", hostIDs(routes), err)
		}
	}
	bad := routing.FilterHosts(routing.NewPolicy(routing.Options{Datacenter: "missing"}), notHost3)
	if _, err := routing.RoutesFor(bad, info, m); err == nil {
		t.Fatal("FilterHosts dropped the wrapped policy's validation")
	}
	// keep gets the snapshot, whose locality it may read: a keep of the
	// local datacenter's hosts uses them, in Uses and in plans alike.
	c := cluster()
	c.LocalDatacenter = "a"
	local := mustSnapshot(t, c)
	inLocal := func(m *metadata.Snapshot, h metadata.HostSnapshot) bool {
		dc, _ := m.Locality()
		return h.Datacenter == dc
	}
	all := routing.FilterHosts(routing.PlanFunc(func(_ routing.Info, m *metadata.Snapshot) routing.Plan { return routing.HostPlan(m) }), inLocal)
	routes, err = routing.RoutesFor(all, info, local)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range routes {
		if r.Datacenter() != "a" {
			t.Fatalf("plan routes to %v of datacenter %s", r.HostID(), r.Datacenter())
		}
	}
	for _, h := range local.Hosts() {
		if got := all.(routing.HostSelector).Uses(local, h); got != (h.Datacenter == "a") {
			t.Fatalf("Uses(%v of %s) = %v", h.HostID, h.Datacenter, got)
		}
	}
}

// TestBuiltinUsesLocality checks that the built-in policy uses the hosts of
// the snapshot's local datacenter, without a Validate first, and every host
// when the snapshot has none.
func TestBuiltinUsesLocality(t *testing.T) {
	c := cluster()
	c.LocalDatacenter = "b"
	m := mustSnapshot(t, c)
	p := routing.NewPolicy(routing.Options{})
	for _, h := range m.Hosts() {
		if got := p.Uses(m, h); got != (h.Datacenter == "b") {
			t.Fatalf("Uses(%v of %s) = %v", h.HostID, h.Datacenter, got)
		}
		if !p.Uses(nil, h) {
			t.Fatalf("Uses(nil, %v) = false, want every host without a local datacenter", h.HostID)
		}
	}
}

// TestRoutesFor checks that routing.RoutesFor puts the picked route first and
// returns each route once, and rejects a nil policy.
func TestRoutesFor(t *testing.T) {
	m := mustSnapshot(t, cluster())
	p := routing.Concat(routing.SingleTarget(metadata.Target{HostID: cql.UUID{15: 2}}), routing.PlanFunc(func(routing.Info, *metadata.Snapshot) routing.Plan { return routing.HostPlan(m) }))
	got, err := routing.RoutesFor(p, info, m)
	if err != nil {
		t.Fatal(err)
	}
	if ids := hostIDs(got); len(ids) != 4 || ids[0] != (cql.UUID{15: 2}) {
		t.Fatalf("RoutesFor = %v, want host 2 first, each host once", ids)
	}
	pinned := info
	pinned.Target = cql.Some(metadata.Target{HostID: cql.UUID{15: 4}})
	if routes, err := routing.RoutesFor(p, pinned, m); err != nil || len(routes) == 0 || routes[0].HostID() != (cql.UUID{15: 4}) {
		t.Fatalf("pinned RoutesFor = %v, %v", routes, err)
	}
	if _, err := routing.RoutesFor(nil, info, m); err == nil {
		t.Fatal("RoutesFor of a nil policy succeeded")
	}
}

// TestNewSnapshotHostTokens checks that a host's tokens are the Ends of the
// ranges, of every keyspace, whose first replica it is.
func TestNewSnapshotHostTokens(t *testing.T) {
	c := cluster()
	h := c.Hosts
	c.TokenRanges = map[string][]metadata.TokenRange{
		"ks": {
			{Start: 100, End: -50, Replicas: []metadata.Replica{{Host: h[0]}, {Host: h[1]}}},
			{Start: -50, End: 10, Replicas: []metadata.Replica{{Host: h[1]}, {Host: h[0]}}},
			{Start: 10, End: 100, Replicas: []metadata.Replica{{Host: h[0]}, {Host: h[2]}}},
		},
		// Another keyspace's ring repeats a token and adds one.
		"other": {
			{Start: 10, End: 100, Replicas: []metadata.Replica{{Host: h[0]}}},
			{Start: 100, End: 10, Replicas: []metadata.Replica{{Host: h[2]}}},
		},
	}
	m := mustSnapshot(t, c)
	for _, tc := range []struct {
		id   cql.UUID
		want []int64
	}{
		{h[0].HostID, []int64{-50, 100}},
		{h[1].HostID, []int64{10}},
		{h[2].HostID, []int64{10}},
		{h[3].HostID, nil},
	} {
		got, ok := m.HostTokens(tc.id)
		if !ok || !slices.Equal(got, tc.want) {
			t.Errorf("HostTokens(%v) = %v %v, want %v", tc.id, got, ok, tc.want)
		}
	}
	if _, ok := m.HostTokens(cql.UUID{15: 9}); ok {
		t.Error("HostTokens of an unknown host reported it")
	}
}

func TestNewSnapshot(t *testing.T) {
	m := mustSnapshot(t, cluster())
	if m.Generation() != 7 || len(m.Hosts()) != 4 {
		t.Fatalf("generation %d, %d hosts", m.Generation(), len(m.Hosts()))
	}
	replicas, err := m.Replicas("ks", "t", 42)
	if err != nil || len(replicas) != 4 || replicas[0].Host.HostID[15] != 3 || replicas[0].Host.Datacenter != "b" {
		t.Fatalf("Replicas = %v, %v", replicas, err)
	}
	if routes := slices.Collect(routing.ReplicaRoutes(info, m)); len(routes) != 4 {
		t.Fatalf("replica routes = %v", routes)
	}
	if routes := hostRoutes(m); len(routes) != 4 {
		t.Fatalf("host routes = %v", routes)
	}
	if _, ok := mustSnapshot(t, routingtest.Cluster{}).Keyspace("ks"); ok {
		t.Fatal("the zero Cluster has a keyspace")
	}

	c := cluster()
	tabletKeyspace(&c)
	c.Tablets = map[routingtest.Table][]metadata.TokenRange{{Keyspace: "ks", Name: "t"}: {{Start: 100, End: 200, Replicas: []metadata.Replica{{Host: c.Hosts[1]}}}}}
	m = mustSnapshot(t, c)
	if replicas, err := m.Replicas("ks", "t", 150); err != nil || len(replicas) != 1 || replicas[0].Host.HostID[15] != 2 {
		t.Fatalf("tablet Replicas = %v, %v", replicas, err)
	}
	if replicas, err := m.Replicas("ks", "t", 42); !errors.Is(err, cqlerr.ErrPlacementUnknown) || len(replicas) != 0 {
		t.Fatalf("Replicas outside the tablets = %v, %v", replicas, err)
	}
}

// TestLocalDatacenter checks that the built-in policy takes the session's
// locality when its options name no datacenter of their own.
func TestLocalDatacenter(t *testing.T) {
	newPolicy := func(o routing.Options) routing.Policy {
		p := routing.NewPolicy(o)
		return p
	}
	global := mustSnapshot(t, cluster())
	c := cluster()
	c.LocalDatacenter = "a"
	local := mustSnapshot(t, c)
	c.LocalRack = "r2"
	rack := mustSnapshot(t, c)

	for range 20 {
		if got := planHosts(t, newPolicy(routing.Options{}), global); len(got) != 4 {
			t.Fatalf("without a local datacenter: %v", got)
		}
		if got := planHosts(t, newPolicy(routing.Options{}), local); len(got) != 2 || slices.Contains(got, 3) || slices.Contains(got, 4) {
			t.Fatalf("local datacenter a: %v", got)
		}
		if got := planHosts(t, newPolicy(routing.Options{}), rack); !slices.Equal(got, []byte{2, 1}) {
			t.Fatalf("local rack r2: %v", got)
		}
		// Request's default LOCAL_QUORUM keeps the request local.
		if got := planHosts(t, newPolicy(routing.Options{Remote: routing.RemoteOptions{Fallback: routing.RemoteNonLocal}}), local); len(got) != 2 || got[0] > 2 || got[1] > 2 {
			t.Fatalf("local datacenter a, remote allowed, LOCAL_QUORUM: %v", got)
		}
		if got := planHosts(t, newPolicy(routing.Options{Remote: routing.RemoteOptions{Fallback: routing.RemoteAll}}), local); len(got) != 4 || got[0] > 2 || got[1] > 2 {
			t.Fatalf("local datacenter a, remote allowed for local consistency: %v", got)
		}
		quorum := info
		quorum.Consistency = cql.ConsistencyQuorum
		if got := planHostsFor(t, newPolicy(routing.Options{Remote: routing.RemoteOptions{Fallback: routing.RemoteNonLocal}}), local, quorum); len(got) != 4 || got[0] > 2 || got[1] > 2 {
			t.Fatalf("local datacenter a, remote allowed, QUORUM: %v", got)
		}
		// A conditional request at QUORUM runs Paxos at its LOCAL_SERIAL
		// serial consistency, which a remote coordinator would run in its
		// own datacenter.
		lwt := quorum
		lwt.StatementKind = cql.ConditionalStatement
		if got := planHostsFor(t, newPolicy(routing.Options{Remote: routing.RemoteOptions{Fallback: routing.RemoteNonLocal}}), local, lwt); len(got) != 2 || got[0] > 2 || got[1] > 2 {
			t.Fatalf("local datacenter a, remote allowed, LWT at LOCAL_SERIAL: %v", got)
		}
		lwt.SerialConsistency = cql.ConsistencySerial
		if got := planHostsFor(t, newPolicy(routing.Options{Remote: routing.RemoteOptions{Fallback: routing.RemoteNonLocal}}), local, lwt); len(got) != 4 {
			t.Fatalf("local datacenter a, remote allowed, LWT at SERIAL: %v", got)
		}
		// The session's datacenter named as the policy's own keeps the
		// session's rack.
		if got := planHosts(t, newPolicy(routing.Options{Datacenter: "a"}), rack); !slices.Equal(got, []byte{2, 1}) {
			t.Fatalf("own datacenter a, session rack r2: %v", got)
		}
		if got := planHosts(t, newPolicy(routing.Options{Datacenter: "b"}), rack); len(got) != 2 || slices.Contains(got, 1) || slices.Contains(got, 2) {
			t.Fatalf("own datacenter b: %v", got)
		}
	}

	c.LocalDatacenter, c.LocalRack = "x", ""
	missing := mustSnapshot(t, c)
	if err := newPolicy(routing.Options{}).(routing.Validator).Validate(missing); err == nil {
		t.Fatal("a local datacenter without hosts validated")
	}
	if err := newPolicy(routing.Options{Datacenter: "a"}).(routing.Validator).Validate(missing); err != nil {
		t.Fatalf("the policy's own datacenter: %v", err)
	}
}

// TestLocalityValidationFields checks that a local datacenter or rack
// without eligible hosts names the option it came from: the policy's own
// or the session's setter.
func TestLocalityValidationFields(t *testing.T) {
	c := cluster()
	c.LocalDatacenter, c.LocalRack = "a", "r9"
	badRack := mustSnapshot(t, c)
	c.LocalDatacenter, c.LocalRack = "x", ""
	badDC := mustSnapshot(t, c)
	c.LocalDatacenter = ""
	none := mustSnapshot(t, c)
	// A session rack without a datacenter, as WithLocalRack alone leaves
	// it when Connect infers none.
	c.LocalRack = "r1"
	rackOnly := mustSnapshot(t, c)
	for _, test := range []struct {
		name    string
		options routing.Options
		m       *metadata.Snapshot
		field   string
	}{
		{"session datacenter", routing.Options{}, badDC, "WithLocalDatacenter"},
		{"own datacenter", routing.Options{Datacenter: "y"}, badRack, "Options.Datacenter"},
		{"session rack", routing.Options{}, badRack, "WithLocalRack"},
		{"session rack through own datacenter", routing.Options{Datacenter: "a"}, badRack, "WithLocalRack"},
		{"own rack", routing.Options{Datacenter: "b", Rack: "r9"}, badRack, "Options.Rack"},
		{"rack without datacenter", routing.Options{Rack: "r1"}, none, "Options.Rack"},
		{"session rack without datacenter", routing.Options{}, rackOnly, "WithLocalRack"},
		{"no snapshot", routing.Options{}, nil, "RoutingPolicy"},
	} {
		err := routing.NewPolicy(test.options).Validate(test.m)
		var v *cql.ValidationError
		if !errors.As(err, &v) || v.Field != test.field {
			t.Errorf("%s: Validate = %v, want Field %q", test.name, err, test.field)
		}
	}
}

// wrapped overrides only Pick; Validate and Learn come from the embedded
// *routing.Builtin.
type wrapped struct{ *routing.Builtin }

func (w wrapped) Pick(routing.Info, *metadata.Snapshot) (metadata.Route, bool) {
	return metadata.Route{}, false
}

// TestEmbeddedBuiltin checks that a policy embedding *routing.Builtin keeps
// the built-in Validate and Learn, and that the zero Builtin routes as the
// default policy.
func TestEmbeddedBuiltin(t *testing.T) {
	builtin := routing.NewPolicy(routing.Options{})
	var policy routing.Policy = wrapped{builtin}
	validator, ok := policy.(routing.Validator)
	if !ok {
		t.Fatal("the wrapper lost Validate")
	}
	observer, ok := policy.(routing.Learner)
	if !ok {
		t.Fatal("the wrapper lost Learn")
	}
	observer.Learn(routing.AttemptEvent{})

	c := cluster()
	c.LocalDatacenter = "x"
	if err := validator.Validate(mustSnapshot(t, c)); err == nil {
		t.Fatal("the wrapper did not run the built-in validation")
	}
	if err := validator.Validate(mustSnapshot(t, cluster())); err != nil {
		t.Fatal(err)
	}
	if got := planHosts(t, policy, mustSnapshot(t, cluster())); len(got) != 4 {
		t.Fatalf("the wrapper's plan: %v", got)
	}
	if got := planHosts(t, &routing.Builtin{}, mustSnapshot(t, cluster())); len(got) != 4 {
		t.Fatalf("the zero Builtin's plan: %v", got)
	}
	if err := routing.SingleTarget(metadata.Target{HostID: cql.UUID{15: 9}}).Validate(mustSnapshot(t, cluster())); err == nil {
		t.Fatal("SingleTarget validated a host the snapshot does not hold")
	}
}

// TestVnodeReplicaShards checks that vnode replica routes carry the shard
// that owns the token, from the hosts' sharding, and that Route.ShardOf
// works without connections.
func TestVnodeReplicaShards(t *testing.T) {
	c := cluster()
	for i := range c.Hosts {
		c.Hosts[i].Shards = 8
		c.Hosts[i].ShardingIgnoreMSB = 12
	}
	m := mustSnapshot(t, c)
	const token = int64(-4611686018427387904)
	want := hostRoutes(m)[0].ShardOf(token)
	if !want.Set || want.Value >= 8 {
		t.Fatalf("ShardOf without connections = %v", want)
	}
	routes := slices.Collect(routing.ReplicaRoutes(routingtest.Request("ks", "t", token), m))
	if len(routes) != 4 {
		t.Fatalf("replica routes = %v", routes)
	}
	for _, r := range routes {
		if r.ShardID() != want {
			t.Fatalf("vnode replica route to shard %v, want %v", r.ShardID(), want)
		}
	}
	// Without sharding, as on Cassandra, routes go to any shard.
	for _, r := range slices.Collect(routing.ReplicaRoutes(info, mustSnapshot(t, cluster()))) {
		if r.ShardID().Set {
			t.Fatalf("a host without sharding got shard %v", r.ShardID())
		}
		if r.ShardOf(42).Set {
			t.Fatal("ShardOf on a host without sharding is set")
		}
	}
}

// TestReplicaRoutesWithoutTableSchema checks that a vnode keyspace whose
// tables are not loaded, as under metadata.ModeReplication, still routes by the
// keyspace's ring.
func TestReplicaRoutesWithoutTableSchema(t *testing.T) {
	c := cluster()
	c.Keyspaces = map[string]*metadata.Keyspace{"ks": {Name: "ks"}}
	c.TokenRanges = map[string][]metadata.TokenRange{"ks": {{Replicas: []metadata.Replica{{Host: c.Hosts[2]}}}}}
	m := mustSnapshot(t, c)
	if routes := slices.Collect(routing.ReplicaRoutes(info, m)); len(routes) != 1 || routes[0].HostID()[15] != 3 {
		t.Fatalf("replica routes without table schema = %v", routes)
	}
	policy := routing.NewPolicy(routing.Options{})
	for range 10 {
		if got := planHosts(t, policy, m); len(got) == 0 || got[0] != 3 {
			t.Fatalf("built-in plan without table schema: %v", got)
		}
	}
	c.Keyspaces["ks"].Replication.TabletBased = true
	if routes := slices.Collect(routing.ReplicaRoutes(info, mustSnapshot(t, c))); len(routes) != 0 {
		t.Fatalf("a tablet keyspace routed a table it has no placement for: %v", routes)
	}
}

// TestRouteHelpers checks RouteTo, ReplicaRoutes, FilterPlan, Routes,
// Route.Datacenter and Route.Rack, on a snapshot built with Host and Tables.
func TestRouteHelpers(t *testing.T) {
	hosts := []metadata.HostSnapshot{
		routingtest.Host(cql.UUID{15: 1}, "a", "r1"),
		routingtest.Host(cql.UUID{15: 2}, "b", "r2"),
	}
	m := mustSnapshot(t, routingtest.Cluster{
		Hosts:  hosts,
		Tables: []routingtest.Table{{Keyspace: "ks", Name: "t"}},
		TokenRanges: map[string][]metadata.TokenRange{"ks": {{Replicas: []metadata.Replica{
			{Host: hosts[1]}, {Host: hosts[0]},
		}}}},
	})
	if _, ok := m.Table("ks", "t"); !ok {
		t.Fatal("Tables added no table")
	}

	r, ok := routing.RouteTo(m, metadata.Target{HostID: hosts[1].HostID, ShardID: cql.Some[uint32](3)})
	if !ok || r.HostID() != hosts[1].HostID || r.ShardID() != cql.Some[uint32](3) || r.Datacenter() != "b" || r.Rack() != "r2" {
		t.Fatalf("RouteTo = %v %v %v %q %q", ok, r.HostID(), r.ShardID(), r.Datacenter(), r.Rack())
	}
	if r, ok := routing.RouteTo(m, metadata.Target{HostID: hosts[0].HostID}); !ok || r.ShardID().Set {
		t.Fatalf("RouteTo without a shard = %v, %v", r.ShardID(), ok)
	}
	if _, ok := routing.RouteTo(m, metadata.Target{HostID: cql.UUID{15: 9}}); ok {
		t.Fatal("RouteTo found an unknown host")
	}
	if (metadata.Route{}).Datacenter() != "" || (metadata.Route{}).Rack() != "" {
		t.Fatal("the zero Route has a locality")
	}

	buf := make([]metadata.Route, 1, 8)
	routes := slices.AppendSeq(buf, routing.ReplicaRoutes(info, m))
	if len(routes) != 3 || &routes[0] != &buf[0] || routes[1].HostID() != hosts[1].HostID || routes[2].HostID() != hosts[0].HostID {
		t.Fatalf("slices.AppendSeq of ReplicaRoutes = %v", routes)
	}
	if got := slices.AppendSeq(buf[:0], routing.ReplicaRoutes(routing.Info{}, m)); len(got) != 0 {
		t.Fatalf("ReplicaRoutes without a token = %v", got)
	}

	plan := routing.FilterPlan(routing.PlanOf(hostRoutes(m)...), func(r metadata.Route) bool { return r.Datacenter() == "a" })
	var ids []byte
	for r := range routing.Routes(plan) {
		ids = append(ids, r.HostID()[15])
	}
	if !slices.Equal(ids, []byte{1}) {
		t.Fatalf("filtered plan routes to %v", ids)
	}
	// Routes stops consuming the plan when the loop breaks.
	listed := hostRoutes(m)
	all := routing.PlanOf(listed...)
	for range routing.Routes(all) {
		break
	}
	if r, ok := all.Next(); !ok || r.HostID() != listed[1].HostID() {
		t.Fatalf("after a break the plan continues with %v, %v", r.HostID(), ok)
	}
}

// TestNewSnapshotValidates checks that NewSnapshot rejects a cluster no
// session could see.
func TestNewSnapshotValidates(t *testing.T) {
	for name, test := range map[string]struct {
		field string
		edit  func(c *routingtest.Cluster)
	}{
		"nil partitioner": {"Cluster.Partitioners", func(c *routingtest.Cluster) {
			c.Partitioners = map[string]routing.TokenPartitioner{"x": nil}
		}},
		"duplicate host": {"Cluster.Hosts", func(c *routingtest.Cluster) { c.Hosts = append(c.Hosts, c.Hosts[0]) }},
		"unknown replica": {"Cluster.TokenRanges", func(c *routingtest.Cluster) {
			c.TokenRanges["ks"][0].Replicas = append(c.TokenRanges["ks"][0].Replicas, metadata.Replica{Host: metadata.HostSnapshot{HostID: cql.UUID{15: 9}}})
		}},
		"duplicate token": {"Cluster.TokenRanges", func(c *routingtest.Cluster) {
			c.TokenRanges["ks"] = append(c.TokenRanges["ks"], c.TokenRanges["ks"][0])
		}},
		"range not starting at the previous end": {"Cluster.TokenRanges", func(c *routingtest.Cluster) {
			c.TokenRanges["ks"] = []metadata.TokenRange{{Start: 100, End: -100}, {Start: 0, End: 100}}
		}},
		"single range not covering the ring": {"Cluster.TokenRanges", func(c *routingtest.Cluster) {
			c.TokenRanges["ks"] = []metadata.TokenRange{{Start: 0, End: 100}}
		}},
		"empty tablet": {"Cluster.Tablets", func(c *routingtest.Cluster) {
			tabletKeyspace(c)
			c.Tablets = map[routingtest.Table][]metadata.TokenRange{{Keyspace: "ks", Name: "t"}: {{Start: 5, End: 5}}}
		}},
		"overlapping tablets": {"Cluster.Tablets", func(c *routingtest.Cluster) {
			tabletKeyspace(c)
			c.Tablets = map[routingtest.Table][]metadata.TokenRange{{Keyspace: "ks", Name: "t"}: {{Start: 0, End: 10}, {Start: 5, End: 20}}}
		}},
		"tablets of a vnode keyspace": {"Cluster.Tablets", func(c *routingtest.Cluster) {
			c.Tablets = map[routingtest.Table][]metadata.TokenRange{{Keyspace: "ks", Name: "t"}: {{Start: 0, End: 10}}}
		}},
	} {
		c := cluster()
		test.edit(&c)
		var invalid *cql.ValidationError
		if _, err := routingtest.NewSnapshot(c); !errors.As(err, &invalid) || invalid.Field != test.field {
			t.Errorf("%s: NewSnapshot = %v, want a cql.ValidationError of %s", name, err, test.field)
		}
	}
}

// TestNewSnapshotImpliedKeyspaces checks that a TokenRanges key implies a
// vnode keyspace and a Tablets key its table and tablet keyspace, so that
// their placement routes without Keyspaces or Tables.
func TestNewSnapshotImpliedKeyspaces(t *testing.T) {
	c := cluster()
	c.Keyspaces = nil
	c.Tablets = map[routingtest.Table][]metadata.TokenRange{{Keyspace: "tks", Name: "t"}: {{Start: 0, End: 100, Replicas: []metadata.Replica{{Host: c.Hosts[1], ShardID: cql.Some[uint32](2)}}}}}
	m := mustSnapshot(t, c)
	if routes := slices.Collect(routing.ReplicaRoutes(info, m)); len(routes) != 4 {
		t.Fatalf("vnode ReplicaRoutes = %v, want the ring's 4 replicas", routes)
	}
	if ks, ok := m.Keyspace("tks"); !ok || !ks.Replication.TabletBased || ks.Tables["t"] == nil {
		t.Fatalf("tablet keyspace = %+v, want a TabletBased keyspace with table t", ks)
	}
	routes := slices.Collect(routing.ReplicaRoutes(routingtest.Request("tks", "t", 42), m))
	if len(routes) != 1 || routes[0].HostID() != c.Hosts[1].HostID {
		t.Fatalf("tablet ReplicaRoutes = %v, want host 2", routes)
	}
	if got, want := routes[0].String(), c.Hosts[1].HostID.String()+"/shard2 (a/r2)"; got != want {
		t.Fatalf("Route.String = %q, want %q", got, want)
	}
	if got, want := routes[0].WithShardID(cql.Option[uint32]{}).String(), c.Hosts[1].HostID.String()+" (a/r2)"; got != want {
		t.Fatalf("any-shard Route.String = %q, want %q", got, want)
	}
	if got := (metadata.Route{}).String(); got != "<none>" {
		t.Fatalf("zero Route.String = %q", got)
	}
}

// TestCombinedPolicies checks FilterHosts, Prefer and Concat, and that they
// forward Validate and Learn.
func TestCombinedPolicies(t *testing.T) {
	c := cluster()
	c.LocalDatacenter = "a"
	m := mustSnapshot(t, c)
	builtin := routing.NewPolicy(routing.Options{Remote: routing.RemoteOptions{Fallback: routing.RemoteAll}})
	notOne := func(r metadata.Route) bool { return r.HostID()[15] != 1 }
	notHostOne := func(_ *metadata.Snapshot, h metadata.HostSnapshot) bool { return h.HostID[15] != 1 }
	for range 20 {
		if got := planHosts(t, routing.FilterHosts(builtin, notHostOne), m); len(got) != 3 || slices.Contains(got, 1) {
			t.Fatalf("FilterHosts: %v", got)
		}
		inB := func(r metadata.Route) bool { return r.Datacenter() == "b" }
		if got := planHosts(t, routing.Prefer(builtin, inB), m); len(got) != 4 || got[0] < 3 || got[1] < 3 {
			t.Fatalf("Prefer: %v", got)
		}
	}
	first := routing.SingleTarget(metadata.Target{HostID: cql.UUID{15: 4}})
	got := planHosts(t, routing.Concat(first, builtin), m)
	if len(got) != 4 || got[0] != 4 {
		t.Fatalf("Concat: %v", got)
	}
	if got := planHosts(t, routing.Concat(), m); len(got) != 0 {
		t.Fatalf("Concat of nothing: %v", got)
	}

	learned := 0
	learner := &learnerPolicy{Builtin: builtin, learn: func() { learned++ }}
	for _, p := range []routing.Policy{routing.FilterHosts(learner, notHostOne), routing.Prefer(learner, notOne), routing.Concat(first, learner)} {
		p.(routing.Learner).Learn(routing.AttemptEvent{})
		if err := p.(routing.Validator).Validate(m); err != nil {
			t.Fatal(err)
		}
	}
	if learned != 3 {
		t.Fatalf("Learn reached the wrapped policy %d times, want 3", learned)
	}
	bad := routing.SingleTarget(metadata.Target{HostID: cql.UUID{15: 9}})
	if err := routing.FilterHosts(bad, notHostOne).(routing.Validator).Validate(m); err == nil {
		t.Fatal("FilterHosts did not forward Validate")
	}
	// Concat validates when any member does: its requests can take that
	// member's routes. It fails, with every member's error, when none does.
	if err := routing.Concat(builtin, bad).(routing.Validator).Validate(m); err != nil {
		t.Fatalf("Concat with a valid member: %v", err)
	}
	if err := routing.Concat(bad, builtin).(routing.Validator).Validate(m); err != nil {
		t.Fatalf("Concat with a valid later member: %v", err)
	}
	alsoBad := routing.NewPolicy(routing.Options{Datacenter: "nowhere"})
	err := routing.Concat(bad, alsoBad).(routing.Validator).Validate(m)
	if err == nil || !strings.Contains(err.Error(), "nowhere") || strings.Count(err.Error(), "\n") != 1 {
		t.Fatalf("Concat with no valid member: %v, want both errors joined", err)
	}
}

type learnerPolicy struct {
	*routing.Builtin
	learn func()
}

func (p *learnerPolicy) Learn(routing.AttemptEvent) { p.learn() }

// TestRouteEnabledAndRouteTo checks Route.Enabled, that HostPlan includes
// hosts the filter rejects, and that RouteTo honors AnyShardFallback for a
// shard the host does not have.
func TestRouteEnabledAndRouteTo(t *testing.T) {
	c := cluster()
	c.Hosts[1].Enabled = false
	c.Hosts[2].Shards = 4
	m := mustSnapshot(t, c)
	routes := hostRoutes(m)
	if len(routes) != 4 {
		t.Fatalf("host routes = %v", routes)
	}
	for _, r := range routes {
		if want := r.HostID() != c.Hosts[1].HostID; r.Enabled() != want {
			t.Fatalf("route to %v Enabled = %v, want %v", r.HostID(), r.Enabled(), want)
		}
	}
	if (metadata.Route{}).Enabled() {
		t.Fatal("the zero Route is enabled")
	}
	host3 := c.Hosts[2].HostID
	for _, test := range []struct {
		target metadata.Target
		want   cql.Option[uint32]
	}{
		{metadata.Target{HostID: host3, ShardID: cql.Some[uint32](2)}, cql.Some[uint32](2)},
		{metadata.Target{HostID: host3, ShardID: cql.Some[uint32](7)}, cql.Some[uint32](7)},
		{metadata.Target{HostID: host3, ShardID: cql.Some[uint32](2), AnyShardFallback: true}, cql.Some[uint32](2)},
		{metadata.Target{HostID: host3, ShardID: cql.Some[uint32](7), AnyShardFallback: true}, cql.Option[uint32]{}},
		{metadata.Target{HostID: c.Hosts[0].HostID, ShardID: cql.Some[uint32](0), AnyShardFallback: true}, cql.Option[uint32]{}},
	} {
		if r, ok := routing.RouteTo(m, test.target); !ok || r.ShardID() != test.want {
			t.Errorf("RouteTo(%+v) = %v, %v; want shard %v", test.target, r.ShardID(), ok, test.want)
		}
	}
}

// TestSnapshotTopologyLookups checks Snapshot.TableNames, HostTokens,
// PartitionReplicas, the hosts and shards Replicas fills in and TokenRanges'
// replicas and completeness.
func TestSnapshotTopologyLookups(t *testing.T) {
	c := cluster()
	c.Hosts[2].Shards = 4
	id := &metadata.Column{Keyspace: "ks", Table: "t", Name: "id", Type: "int", Kind: metadata.ColumnKindPartitionKey}
	c.Keyspaces["ks"].Tables["t"] = &metadata.Table{Keyspace: "ks", Name: "t", Columns: map[string]*metadata.Column{"id": id}, PartitionKey: []*metadata.Column{id}}
	c.Keyspaces["ks"].Tables["b"] = &metadata.Table{Keyspace: "ks", Name: "b"}
	m := mustSnapshot(t, c)
	if got := m.TableNames("ks"); !slices.Equal(got, []string{"b", "t"}) {
		t.Fatalf("TableNames = %v", got)
	}
	if m.TableNames("missing") != nil {
		t.Fatal("TableNames of a missing keyspace")
	}
	if tokens, ok := m.HostTokens(c.Hosts[0].HostID); !ok || tokens != nil {
		t.Fatalf("HostTokens = %v, %v; want a held host without tokens", tokens, ok)
	}
	if _, ok := m.HostTokens(cql.UUID{15: 9}); ok {
		t.Fatal("HostTokens of a host the snapshot does not hold")
	}
	partition, err := m.PartitionReplicas("ks", "t", cql.IntValue(1))
	if err != nil || len(partition) != 4 || partition[0].Host != c.Hosts[2] || !partition[0].ShardID.Set {
		t.Fatalf("PartitionReplicas = %v, %v", partition, err)
	}
	token, _ := m.Token("ks", "t", cql.IntValue(1))
	replicas, err := m.Replicas("ks", "t", token)
	if err != nil || !replicas[0].ShardID.Set || replicas[1].ShardID.Set {
		t.Fatalf("Replicas = %v, %v; want the shard of the sharded host 3 only", replicas, err)
	}
	if replicas[0].ShardID != slices.Collect(routing.ReplicaRoutes(routing.Info{Keyspace: "ks", Table: "t", Token: cql.Some(token)}, m))[0].ShardID() {
		t.Fatal("Replicas and ReplicaRoutes disagree on the shard")
	}
	// A table the snapshot does not hold is placed by its vnode keyspace's
	// ring, as routing places it.
	if replicas, err := m.Replicas("ks", "unloaded", token); err != nil || len(replicas) != 4 {
		t.Fatalf("Replicas of a table not loaded = %v, %v", replicas, err)
	}
	if ranges, complete, err := m.TokenRanges("ks", "t"); err != nil || !complete || len(ranges) != 2 || ranges[0].Replicas[1].Host != c.Hosts[0] || ranges[0].Replicas[0].ShardID.Set {
		t.Fatalf("token ring %v complete %v, %v", ranges, complete, err)
	}
	tabletKeyspace(&c)
	c.Tablets = map[routingtest.Table][]metadata.TokenRange{{Keyspace: "ks", Name: "t"}: {{Start: math.MinInt64, End: 0}}}
	m = mustSnapshot(t, c)
	if _, complete, err := m.TokenRanges("ks", "t"); err != nil || complete {
		t.Fatalf("half the tablets complete %v, %v", complete, err)
	}
	c.Tablets[routingtest.Table{Keyspace: "ks", Name: "t"}] = append(c.Tablets[routingtest.Table{Keyspace: "ks", Name: "t"}], metadata.TokenRange{Start: 0, End: math.MaxInt64})
	m = mustSnapshot(t, c)
	if _, complete, err := m.TokenRanges("ks", "t"); err != nil || !complete {
		t.Fatalf("every tablet complete %v, %v", complete, err)
	}
}

// TestLazyPlans checks that HostPlan returns a route to every host, each
// once, in the order of Snapshot.Hosts from some host on, and ReplicaPlan
// the routes ReplicaRoutes does, in order.
func TestLazyPlans(t *testing.T) {
	c := cluster()
	for i := range c.Hosts {
		c.Hosts[i].Shards = 8
	}
	m := mustSnapshot(t, c)
	if got, want := hostIDs(slices.Collect(routing.Routes(routing.HostPlan(m)))), snapshotHostIDs(m); !isRotation(got, want) {
		t.Fatalf("HostPlan = %v, want a rotation of %v", got, want)
	}
	for _, request := range []routing.Info{info, routingtest.Request("ks", "t", -4611686018427387904), {}, routingtest.Request("ks", "missing", 1)} {
		got, want := slices.Collect(routing.Routes(routing.ReplicaPlan(request, m))), slices.Collect(routing.ReplicaRoutes(request, m))
		if !slices.Equal(got, want) {
			t.Fatalf("ReplicaPlan(%+v) = %v, want %v", request, got, want)
		}
		if got := slices.Collect(routing.ReplicaRoutes(request, m)); !slices.Equal(got, want) {
			t.Fatalf("ReplicaRoutes(%+v) = %v, want %v", request, got, want)
		}
		// Stopping early stops the iterator.
		for r := range routing.ReplicaRoutes(request, m) {
			if r != want[0] {
				t.Fatalf("ReplicaRoutes first route = %v, want %v", r, want[0])
			}
			break
		}
	}
	if got := slices.Collect(routing.ReplicaRoutes(info, nil)); len(got) != 0 {
		t.Fatalf("ReplicaRoutes of no snapshot = %v", got)
	}
	if _, ok := routing.HostPlan(nil).Next(); ok {
		t.Fatal("HostPlan of no snapshot has a route")
	}
	if _, ok := routing.ReplicaPlan(info, nil).Next(); ok {
		t.Fatal("ReplicaPlan of no snapshot has a route")
	}
}

// TestHostPlanRotates checks that successive HostPlans, also concurrent
// ones, start at every host in turn, so that a policy whose plan is HostPlan
// spreads its requests, while ReplicaPlan keeps placement order.
func TestHostPlanRotates(t *testing.T) {
	m := mustSnapshot(t, cluster())
	hosts := snapshotHostIDs(m)
	first := map[cql.UUID]int{}
	for range 4 * len(hosts) {
		got := hostIDs(hostRoutes(m))
		if !isRotation(got, hosts) {
			t.Fatalf("HostPlan = %v, want a rotation of %v", got, hosts)
		}
		first[got[0]]++
	}
	for _, id := range hosts {
		if first[id] != 4 {
			t.Fatalf("first hosts of successive plans = %v, want each host 4 times", first)
		}
	}
	policy := routing.PlanFunc(func(_ routing.Info, m *metadata.Snapshot) routing.Plan { return routing.HostPlan(m) })
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 50 {
				if routes, err := routing.RoutesFor(policy, info, m); err != nil || !isRotation(hostIDs(routes), hosts) {
					t.Errorf("concurrent RoutesFor = %v, %v", hostIDs(routes), err)
					return
				}
			}
		})
	}
	wg.Wait()
	replicas := slices.Collect(routing.Routes(routing.ReplicaPlan(info, m)))
	for range 3 {
		if again := slices.Collect(routing.Routes(routing.ReplicaPlan(info, m))); !slices.Equal(again, replicas) {
			t.Fatalf("ReplicaPlan = %v, then %v; want placement order each time", replicas, again)
		}
	}
}

// TestCombinedNilArguments checks that FilterHosts, Prefer and Concat given
// a nil policy or function, directly or in a combinator they wrap, fail
// Validate, and so RoutesFor, with a cql.ValidationError naming the
// combinator instead of panicking in Pick.
func TestCombinedNilArguments(t *testing.T) {
	m := mustSnapshot(t, cluster())
	builtin := routing.NewPolicy(routing.Options{Remote: routing.RemoteOptions{Fallback: routing.RemoteNonLocal}})
	badOptions := routing.NewPolicy(routing.Options{Remote: routing.RemoteOptions{MaxHostsPerDC: -1}})
	keep := func(*metadata.Snapshot, metadata.HostSnapshot) bool { return true }
	for _, test := range []struct {
		name   string
		policy routing.Policy
		field  string
	}{
		{"FilterHosts nil policy", routing.FilterHosts(nil, keep), "FilterHosts"},
		{"FilterHosts nil keep", routing.FilterHosts(builtin, nil), "FilterHosts"},
		{"Prefer nil policy", routing.Prefer(nil, metadata.Route.Usable), "Prefer"},
		{"Prefer nil prefer", routing.Prefer(builtin, nil), "Prefer"},
		{"Concat nil policy", routing.Concat(builtin, nil), "Concat"},
		{"nested", routing.Concat(builtin, routing.FilterHosts(builtin, nil)), "FilterHosts"},
		{"Forward nil policy", routing.Forward{}, "Forward.Policy"},
		{"Forward wrapping a nil argument", routing.Forward{Policy: routing.FilterHosts(builtin, nil)}, "FilterHosts"},
		{"FilterHosts of invalid options", routing.FilterHosts(badOptions, keep), "Options.Remote.MaxHostsPerDC"},
		{"Prefer of invalid options", routing.Prefer(badOptions, metadata.Route.Usable), "Options.Remote.MaxHostsPerDC"},
		{"Concat of invalid options and valid ones", routing.Concat(badOptions, builtin), "Options.Remote.MaxHostsPerDC"},
		{"Concat of valid options and invalid ones", routing.Concat(builtin, routing.FilterHosts(badOptions, keep)), "Options.Remote.MaxHostsPerDC"},
		{"Forward of invalid options", routing.Forward{Policy: badOptions}, "Options.Remote.MaxHostsPerDC"},
		{"embedded Forward of invalid options", forwarded{Forward: routing.Forward{Policy: badOptions}}, "Options.Remote.MaxHostsPerDC"},
		{"embedded Forward of a nil policy", forwarded{}, "Forward.Policy"},
		{"embedded Builtin of invalid options", wrapped{badOptions}, "Options.Remote.MaxHostsPerDC"},
		{"Funcs without FallbackFunc", routing.Funcs{}, "Funcs.FallbackFunc"},
		{"Concat of Funcs without FallbackFunc", routing.Concat(builtin, routing.Funcs{PickFunc: firstReplica}), "Funcs.FallbackFunc"},
		{"SingleTarget without host", routing.SingleTarget(metadata.Target{}), "SingleTarget.HostID"},
		{"SingleTarget fallback without shard", routing.SingleTarget(metadata.Target{HostID: cql.UUID{15: 1}, AnyShardFallback: true}), "SingleTarget.ShardID"},
		{"FilterHosts of SingleTarget without host", routing.FilterHosts(routing.SingleTarget(metadata.Target{}), keep), "SingleTarget.HostID"},
		{"Concat of SingleTarget without host and valid ones", routing.Concat(routing.SingleTarget(metadata.Target{}), builtin), "SingleTarget.HostID"},
	} {
		var invalid *cql.ValidationError
		if err := test.policy.(routing.Validator).Validate(m); !errors.As(err, &invalid) || invalid.Field != test.field {
			t.Errorf("%s: Validate = %v, want a cql.ValidationError of %s", test.name, err, test.field)
		}
		if _, err := routing.RoutesFor(test.policy, info, m); !errors.As(err, &invalid) {
			t.Errorf("%s: RoutesFor = %v, want a cql.ValidationError", test.name, err)
		}
	}
	if err := routing.Concat(builtin, routing.Prefer(builtin, metadata.Route.Usable)).(routing.Validator).Validate(m); err != nil {
		t.Fatalf("Validate without nil arguments: %v", err)
	}
	// A wrapper that overrides Validate still has the wrapped policy's
	// configuration error, which RoutesFor reports, as the session does.
	var invalid *cql.ValidationError
	if _, err := routing.RoutesFor(ownValidate{Forward: routing.Forward{Policy: badOptions}}, info, m); !errors.As(err, &invalid) || invalid.Field != "Options.Remote.MaxHostsPerDC" {
		t.Fatalf("RoutesFor of a wrapper overriding Validate = %v, want a cql.ValidationError of Options.Remote.MaxHostsPerDC", err)
	}
	// A policy that fails against the snapshot, not by its configuration,
	// is still covered by another policy of a Concat.
	unknownHost := routing.SingleTarget(metadata.Target{HostID: cql.UUID{15: 9}})
	if err := routing.Concat(unknownHost, builtin).(routing.Validator).Validate(m); err != nil {
		t.Fatalf("Concat of a policy without eligible hosts and a valid one: %v", err)
	}
}

// isField reports whether err is a cql.ValidationError of field.
func isField(err error, field string) bool {
	v, ok := errors.AsType[*cql.ValidationError](err)
	return ok && v.Field == field
}

// TestFilterHostsRejectingEveryHost checks that FilterHosts fails Validate
// when keep rejects every host the wrapped policy uses, as a keep naming the
// local datacenter out would, and passes when keep accepts one of them.
func TestFilterHostsRejectingEveryHost(t *testing.T) {
	c := cluster()
	c.LocalDatacenter = "a"
	m := mustSnapshot(t, c)
	notLocal := func(m *metadata.Snapshot, h metadata.HostSnapshot) bool {
		dc, _ := m.Locality()
		return h.Datacenter != dc
	}
	p := routing.FilterHosts(routing.NewPolicy(routing.Options{}), notLocal)
	if routes, err := routing.RoutesFor(p, info, m); !isField(err, "FilterHosts") || len(routes) != 0 {
		t.Fatalf("RoutesFor of a FilterHosts rejecting every local host = %v, %v; want a FilterHosts ValidationError", routes, err)
	}
	// With remote hosts allowed, keep leaves the other datacenter's.
	remote := routing.FilterHosts(routing.NewPolicy(routing.Options{Remote: routing.RemoteOptions{Fallback: routing.RemoteNonLocal}}), notLocal)
	for range 2 { // the second call takes the cached result
		if err := remote.(routing.Validator).Validate(m); err != nil {
			t.Fatalf("Validate of a FilterHosts keeping remote hosts: %v", err)
		}
	}
}

// ownValidate wraps a policy with Forward and overrides Validate, which
// does not hide the wrapped policy's configuration error from the session.
type ownValidate struct{ routing.Forward }

func (ownValidate) Validate(*metadata.Snapshot) error { return nil }

// firstReplica is a Funcs.PickFunc: the first usable replica of the
// request's token.
func firstReplica(info routing.Info, m *metadata.Snapshot) (metadata.Route, bool) {
	for r := range routing.ReplicaRoutes(info, m) {
		if r.Usable() {
			return r, true
		}
	}
	return metadata.Route{}, false
}

// TestFuncs checks that Funcs calls its functions, that a nil PickFunc
// returns false and a nil FallbackFunc an empty plan and a Validate error,
// and that a PickFunc ranging over ReplicaRoutes picks without allocating.
func TestFuncs(t *testing.T) {
	m := mustSnapshot(t, cluster())
	policy := routing.Funcs{
		PickFunc: firstReplica,
		FallbackFunc: func(info routing.Info, m *metadata.Snapshot) routing.Plan {
			return routing.ConcatPlans(routing.ReplicaPlan(info, m), routing.HostPlan(m))
		},
	}
	if err := policy.Validate(m); err != nil {
		t.Fatal(err)
	}
	if r, ok := policy.Pick(info, m); !ok || r.HostID() != (cql.UUID{15: 3}) {
		t.Fatalf("Pick = %v, %v, want the first replica, host 3", r.HostID(), ok)
	}
	if got := planHosts(t, policy, m); len(got) != 4 || got[0] != 3 {
		t.Fatalf("plan %v, want host 3 first, then every other host", got)
	}
	if allocs := testing.AllocsPerRun(100, func() { policy.Pick(info, m) }); allocs != 0 {
		t.Fatalf("Pick allocates %v times", allocs)
	}
	var zero routing.Funcs
	if _, ok := zero.Pick(info, m); ok {
		t.Fatal("a nil PickFunc picked a route")
	}
	if _, ok := zero.Fallback(info, m).Next(); ok {
		t.Fatal("a nil FallbackFunc has a route")
	}
	var invalid *cql.ValidationError
	if err := zero.Validate(m); !errors.As(err, &invalid) || invalid.Field != "Funcs.FallbackFunc" {
		t.Fatalf("Validate of the zero Funcs = %v, want a cql.ValidationError of Funcs.FallbackFunc", err)
	}
}

// forwarded overrides Pick of the policy its Forward wraps.
type forwarded struct {
	routing.Forward
	host cql.UUID
}

func (f forwarded) Pick(_ routing.Info, m *metadata.Snapshot) (metadata.Route, bool) {
	return routing.RouteTo(m, metadata.Target{HostID: f.host})
}

// TestForward checks that a policy embedding routing.Forward keeps the
// wrapped policy's Validate, Learn and Uses, and routes by its own Pick,
// then the wrapped policy's Fallback.
func TestForward(t *testing.T) {
	m := mustSnapshot(t, cluster())
	builtin := routing.NewPolicy(routing.Options{Remote: routing.RemoteOptions{Fallback: routing.RemoteNonLocal}})
	learned := 0
	learner := &learnerPolicy{Builtin: builtin, learn: func() { learned++ }}
	notHostOne := func(_ *metadata.Snapshot, h metadata.HostSnapshot) bool { return h.HostID[15] != 1 }
	var policy routing.Policy = forwarded{Forward: routing.Forward{Policy: routing.FilterHosts(learner, notHostOne)}, host: cql.UUID{15: 4}}
	if err := policy.(routing.Validator).Validate(m); err != nil {
		t.Fatal(err)
	}
	policy.(routing.Learner).Learn(routing.AttemptEvent{})
	if learned != 1 {
		t.Fatalf("Learn reached the wrapped policy %d times, want 1", learned)
	}
	selector := policy.(routing.HostSelector)
	for _, h := range m.Hosts() {
		if got, want := selector.Uses(m, h), h.HostID[15] != 1; got != want {
			t.Errorf("Uses(host %d) = %v, want %v", h.HostID[15], got, want)
		}
	}
	if got := planHosts(t, policy, m); len(got) != 3 || got[0] != 4 || slices.Contains(got, 1) {
		t.Fatalf("plan %v, want host 4 first, then hosts 2 and 3", got)
	}
	bad := routing.Forward{Policy: routing.SingleTarget(metadata.Target{HostID: cql.UUID{15: 9}})}
	if err := bad.Validate(m); err == nil {
		t.Fatal("Forward did not forward Validate")
	}
	// A policy that implements none of the optional interfaces validates,
	// learns nothing and uses every host.
	plain := routing.Forward{Policy: routing.PlanFunc(func(routing.Info, *metadata.Snapshot) routing.Plan { return routing.HostPlan(m) })}
	plain.Learn(routing.AttemptEvent{})
	if err := plain.Validate(m); err != nil || !plain.Uses(m, m.Hosts()[0]) {
		t.Fatalf("Forward of a PlanFunc: Validate %v, Uses %v", err, plain.Uses(m, m.Hosts()[0]))
	}
}

// TestConcatPlans checks that ConcatPlans reads each plan in turn, skips
// nil plans and drops a route an earlier plan returned.
func TestConcatPlans(t *testing.T) {
	m := mustSnapshot(t, cluster())
	hosts := slices.Collect(routing.Routes(routing.PlanOf(hostRoutes(m)...)))
	got := slices.Collect(routing.Routes(routing.ConcatPlans(nil, routing.PlanOf(hosts[2], hosts[0]), nil, routing.PlanOf(hosts[0], hosts[1], hosts[2], hosts[3]))))
	if want := []metadata.Route{hosts[2], hosts[0], hosts[1], hosts[3]}; !slices.Equal(got, want) {
		t.Fatalf("ConcatPlans = %v, want %v", hostIDs(got), hostIDs(want))
	}
	if _, ok := routing.ConcatPlans().Next(); ok {
		t.Fatal("ConcatPlans of no plans has a route")
	}
	// The replicas, then every other host: a request keeps a route when
	// every replica is down.
	for _, h := range m.Hosts() {
		routingtest.SetUsable(m, h.HostID, false)
	}
	got = slices.Collect(routing.Routes(routing.ConcatPlans(routing.ReplicaPlan(info, m), routing.HostPlan(m))))
	if want := []cql.UUID{{15: 3}, {15: 1}, {15: 4}, {15: 2}}; !slices.Equal(hostIDs(got), want) {
		t.Fatalf("replicas then hosts = %v, want %v", hostIDs(got), want)
	}
}

// TestReplicaRoutesAllocs checks that ranging over ReplicaRoutes, as a
// policy's Pick does, allocates nothing.
func TestReplicaRoutesAllocs(t *testing.T) {
	m := mustSnapshot(t, cluster())
	var n int
	allocs := testing.AllocsPerRun(100, func() {
		for r := range routing.ReplicaRoutes(info, m) {
			if r.Usable() {
				n++
			}
		}
	})
	if allocs != 0 {
		t.Fatalf("ReplicaRoutes allocates %v times per loop", allocs)
	}
	if n == 0 {
		t.Fatal("ReplicaRoutes yielded no usable route")
	}
}

// TestRing checks that Ring builds ranges that start where the previous one
// ends and places replicas as SimpleStrategy does, which NewSnapshot
// accepts.
func TestRing(t *testing.T) {
	hosts := []metadata.HostSnapshot{host(1, "a", "r1"), host(2, "a", "r2"), host(3, "b", "r1")}
	ring := routingtest.Ring(2, map[int64]metadata.HostSnapshot{100: hosts[1], -100: hosts[0], 0: hosts[0], 200: hosts[2]})
	type want struct {
		replicas   []byte
		start, end int64
	}
	wants := []want{{[]byte{1, 2}, math.MinInt64, -100}, {[]byte{1, 2}, -100, 0}, {[]byte{2, 3}, 0, 100}, {[]byte{3, 1}, 100, 200}, {[]byte{1, 2}, 200, math.MaxInt64}}
	if len(ring) != len(wants) {
		t.Fatalf("Ring = %+v", ring)
	}
	for i, w := range wants {
		r := ring[i]
		var ids []byte
		for _, replica := range r.Replicas {
			ids = append(ids, replica.Host.HostID[15])
		}
		if r.Start != w.start || r.End != w.end || !slices.Equal(ids, w.replicas) {
			t.Errorf("range %d = (%d, %d] %v, want (%d, %d] %v", i, r.Start, r.End, ids, w.start, w.end, w.replicas)
		}
	}
	m := mustSnapshot(t, routingtest.Cluster{Hosts: hosts, Tables: []routingtest.Table{{Keyspace: "ks", Name: "t"}}, TokenRanges: map[string][]metadata.TokenRange{"ks": ring}})
	if got := hostIDs(slices.Collect(routing.ReplicaRoutes(routingtest.Request("ks", "t", 50), m))); !slices.Equal(got, []cql.UUID{{15: 2}, {15: 3}}) {
		t.Fatalf("replicas of token 50 = %v", got)
	}
	// The snapshot returns the ranges as Ring built them, and the split
	// tail's End is no host token.
	got, complete, err := m.TokenRanges("ks", "t")
	if err != nil || !complete || !slices.EqualFunc(got, ring, func(a, b metadata.TokenRange) bool { return a.Start == b.Start && a.End == b.End }) {
		t.Fatalf("TokenRanges = %v, %v, %v; want %v", got, complete, err, ring)
	}
	if tokens, _ := m.HostTokens(hosts[0].HostID); !slices.Equal(tokens, []int64{-100, 0}) {
		t.Fatalf("HostTokens of host 1 = %v", tokens)
	}
	for _, token := range []int64{math.MaxInt64, math.MinInt64 + 1, 201, -100} {
		if got := hostIDs(slices.Collect(routing.ReplicaRoutes(routingtest.Request("ks", "t", token), m))); len(got) == 0 || got[0] != hosts[0].HostID {
			t.Fatalf("replicas of token %d = %v", token, got)
		}
	}
	one := routingtest.Ring(5, map[int64]metadata.HostSnapshot{7: hosts[0]})
	if len(one) != 2 || one[0].Start != math.MinInt64 || one[0].End != 7 || one[1].Start != 7 || one[1].End != math.MaxInt64 || len(one[0].Replicas) != 1 || len(one[1].Replicas) != 1 {
		t.Fatalf("Ring of one token = %+v", one)
	}
	// A token at either end of the ring leaves the empty part out.
	for _, token := range []int64{math.MinInt64, math.MaxInt64} {
		if r := routingtest.Ring(1, map[int64]metadata.HostSnapshot{token: hosts[0]}); len(r) != 1 || r[0].Start != math.MinInt64 || r[0].End != math.MaxInt64 {
			t.Fatalf("Ring of token %d = %+v", token, r)
		}
	}
	// A wrapping ring, as Cluster.TokenRanges also takes it, comes back
	// split.
	m = mustSnapshot(t, routingtest.Cluster{Hosts: hosts, Tables: []routingtest.Table{{Keyspace: "ks", Name: "t"}}, TokenRanges: map[string][]metadata.TokenRange{"ks": {{Start: 100, End: -100}, {Start: -100, End: 100}}}})
	if got, _, _ := m.TokenRanges("ks", ""); len(got) != 3 || got[0].Start != math.MinInt64 || got[0].End != -100 || got[2].Start != 100 || got[2].End != math.MaxInt64 {
		t.Fatalf("TokenRanges of a wrapping ring = %+v", got)
	}
	if routingtest.Ring(1, nil) != nil {
		t.Fatal("Ring of no tokens is not nil")
	}
	if r := routingtest.Ring(0, map[int64]metadata.HostSnapshot{7: hosts[0]}); len(r) != 2 || len(r[0].Replicas) != 0 {
		t.Fatalf("Ring with no replication = %+v", r)
	}
}
