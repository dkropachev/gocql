// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package routingtest_test

import (
	"bytes"
	"errors"
	"slices"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/routing"
	"github.com/scylladb/gocql/v2/routing/routingtest"
)

// TestRouteUsable checks that a snapshot's routes report their host's Up
// and Connected as Usable, that SetUsable changes it without changing the
// snapshot, and that a policy filtering on Usable routes.
func TestRouteUsable(t *testing.T) {
	c := cluster()
	c.Hosts[1].Up = false
	c.Hosts[3].Connected = false
	m := mustSnapshot(t, c)
	usable := map[byte]bool{}
	for _, r := range slices.Collect(routing.Routes(routing.HostPlan(m))) {
		usable[r.HostID()[15]] = r.Usable()
	}
	if want := map[byte]bool{1: true, 2: false, 3: true, 4: false}; !equalUsable(usable, want) {
		t.Fatalf("Usable by host = %v, want %v", usable, want)
	}
	builtin := routing.NewPolicy(routing.Options{})
	policy := routing.PlanFunc(func(info routing.Info, m *metadata.Snapshot) routing.Plan {
		routes, err := routing.RoutesFor(builtin, info, m)
		if err != nil {
			t.Error(err)
		}
		return routing.FilterPlan(routing.PlanOf(routes...), metadata.Route.Usable)
	})
	if got := planHosts(t, policy, m); !sameHosts(got, []byte{1, 3}) {
		t.Fatalf("plan filtered on Usable = %v, want hosts 1 and 3", got)
	}

	id := c.Hosts[0].HostID
	before, _ := routing.RouteTo(m, metadata.Target{HostID: id})
	if !routingtest.SetUsable(m, id, false) {
		t.Fatal("SetUsable of a host of the snapshot reported false")
	}
	if before.Usable() {
		t.Error("a route taken before SetUsable still reports usable")
	}
	if h, _ := m.Host(id); !h.Up || !h.Connected {
		t.Error("SetUsable changed the snapshot's HostSnapshot")
	}
	if got := planHosts(t, policy, m); !slices.Equal(got, []byte{3}) {
		t.Fatalf("plan after SetUsable(1, false) = %v, want host 3", got)
	}
	if !routingtest.SetUsable(m, c.Hosts[1].HostID, true) {
		t.Fatal("SetUsable of a down host reported false")
	}
	if got := planHosts(t, policy, m); !sameHosts(got, []byte{2, 3}) {
		t.Fatalf("plan after SetUsable(2, true) = %v, want hosts 2 and 3", got)
	}
	if routingtest.SetUsable(m, cql.UUID{15: 9}, true) || routingtest.SetUsable(nil, id, true) {
		t.Error("SetUsable of an unknown host or a nil snapshot reported true")
	}
	// Another snapshot of the cluster has routes of its own.
	if r, _ := routing.RouteTo(mustSnapshot(t, c), metadata.Target{HostID: id}); !r.Usable() {
		t.Error("SetUsable reached another snapshot's route")
	}
}

// equalUsable reports whether a and b hold the same entries.
func equalUsable(a, b map[byte]bool) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if w, ok := b[k]; !ok || w != v {
			return false
		}
	}
	return true
}

// sameHosts reports whether got and want hold the same hosts in any order.
func sameHosts(got, want []byte) bool {
	got, want = slices.Clone(got), slices.Clone(want)
	slices.Sort(got)
	slices.Sort(want)
	return slices.Equal(got, want)
}

// pickHost picks host 2 and falls back to the built-in plan.
type pickHost struct{ *routing.Builtin }

func (pickHost) Pick(_ routing.Info, m *metadata.Snapshot) (metadata.Route, bool) {
	return routing.RouteTo(m, metadata.Target{HostID: cql.UUID{15: 2}})
}

// TestPlan checks that routing.RoutesFor follows a session's order: Validate, Pick, then
// Fallback without the picked route, and a pinned host alone.
func TestPlan(t *testing.T) {
	m := mustSnapshot(t, cluster())
	routes, err := routing.RoutesFor(pickHost{routing.NewPolicy(routing.Options{})}, info, m)
	if err != nil {
		t.Fatal(err)
	}
	var ids []byte
	for _, r := range routes {
		ids = append(ids, r.HostID()[15])
	}
	if len(ids) != 4 || ids[0] != 2 || slices.Contains(ids[1:], 2) || !sameHosts(ids, []byte{1, 2, 3, 4}) {
		t.Fatalf("RoutesFor = %v, want host 2 first and once, then the others", ids)
	}

	c := cluster()
	c.LocalDatacenter = "x"
	missing := mustSnapshot(t, c)
	if _, err := routing.RoutesFor(routing.NewPolicy(routing.Options{}), info, missing); err == nil {
		t.Fatal("RoutesFor of a policy that fails Validate succeeded")
	}
	// A pinned request skips the policy, its Validate included.
	pinned := info
	pinned.Target = cql.Some(metadata.Target{HostID: cql.UUID{15: 3}})
	routes, err = routing.RoutesFor(routing.NewPolicy(routing.Options{}), pinned, missing)
	if err != nil || len(routes) != 1 || routes[0].HostID()[15] != 3 {
		t.Fatalf("RoutesFor of a pinned request = %v, %v; want host 3 alone", routes, err)
	}
	var invalid *cql.ValidationError
	if _, err := routing.RoutesFor(nil, info, m); !errors.As(err, &invalid) || invalid.Field != "RoutesFor.p" {
		t.Fatalf("RoutesFor of a nil policy = %v, want a cql.ValidationError of RoutesFor.p", err)
	}
}

// TestPartitionKeyAndPartitioners checks that PartitionKey encodes keys as a
// session does, so a partitioner gives the snapshot's token, and that
// Cluster.Partitioners places a table whose class names one.
func TestPartitionKeyAndPartitioners(t *testing.T) {
	c := cluster()
	id := &metadata.Column{Keyspace: "ks", Table: "t", Name: "id", Type: "int", Kind: metadata.ColumnKindPartitionKey}
	a := &metadata.Column{Keyspace: "ks", Table: "c", Name: "a", Type: "int", Kind: metadata.ColumnKindPartitionKey}
	b := &metadata.Column{Keyspace: "ks", Table: "c", Name: "b", Type: "text", Kind: metadata.ColumnKindPartitionKey}
	c.Keyspaces["ks"].Tables["t"] = &metadata.Table{Keyspace: "ks", Name: "t", Columns: map[string]*metadata.Column{"id": id}, PartitionKey: []*metadata.Column{id}}
	c.Keyspaces["ks"].Tables["c"] = &metadata.Table{Keyspace: "ks", Name: "c", Columns: map[string]*metadata.Column{"a": a, "b": b}, PartitionKey: []*metadata.Column{a, b}}
	c.Keyspaces["ks"].Tables["custom"] = &metadata.Table{Keyspace: "ks", Name: "custom", Columns: map[string]*metadata.Column{"id": id}, PartitionKey: []*metadata.Column{id}, Options: metadata.TableOptions{Partitioner: "example.Fixed"}}
	fixed := routing.TokenPartitionerFunc(func(k routing.PartitionKey) (int64, error) { return int64(k.Len()), nil })
	c.Partitioners = map[string]routing.TokenPartitioner{"example.Fixed": fixed}
	m := mustSnapshot(t, c)

	one := []byte{0, 0, 0, 1}
	want, err := m.Token("ks", "t", cql.IntValue(1))
	if err != nil {
		t.Fatal(err)
	}
	if got, err := routing.Murmur3Partitioner().Token(routingtest.PartitionKey(one)); err != nil || got != want {
		t.Fatalf("Murmur3 token of PartitionKey(1) = %d, %v; snapshot token %d", got, err, want)
	}
	if k, err := routing.NewPartitionKey(one); err != nil || k.Len() != 4 {
		t.Fatalf("NewPartitionKey(1) = %d bytes, %v", k.Len(), err)
	}
	if _, err := routing.NewPartitionKey(one, make([]byte, 65536)); !errors.As(err, new(*cql.ValidationError)) {
		t.Fatalf("NewPartitionKey of an oversized composite component = %v, want a cql.ValidationError", err)
	}
	composite := routingtest.PartitionKey(one, []byte("x"))
	var buf bytes.Buffer
	if _, err := composite.WriteTo(&buf); err != nil || !bytes.Equal(buf.Bytes(), []byte{0, 4, 0, 0, 0, 1, 0, 0, 1, 'x', 0}) {
		t.Fatalf("composite key % x, %v", buf.Bytes(), err)
	}
	want, err = m.Token("ks", "c", cql.IntValue(1), cql.TextValue("x"))
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := routing.Murmur3Partitioner().Token(composite); got != want {
		t.Fatalf("Murmur3 token of the composite key = %d; snapshot token %d", got, want)
	}
	if got, err := m.Token("ks", "custom", cql.IntValue(1)); err != nil || got != 4 {
		t.Fatalf("token of a table of a registered partitioner = %d, %v; want 4", got, err)
	}
	c.Partitioners = map[string]routing.TokenPartitioner{"example.Nil": nil}
	if _, err := routingtest.NewSnapshot(c); !errors.As(err, new(*cql.ValidationError)) {
		t.Fatalf("NewSnapshot with a nil partitioner = %v, want a cql.ValidationError", err)
	}
}

// TestSnapshotLocality checks that a snapshot reports the session's
// locality its Cluster sets.
func TestSnapshotLocality(t *testing.T) {
	c := cluster()
	if dc, rack := mustSnapshot(t, c).Locality(); dc != "" || rack != "" {
		t.Fatalf("Locality without one = %q, %q", dc, rack)
	}
	c.LocalDatacenter, c.LocalRack = "a", "r2"
	if dc, rack := mustSnapshot(t, c).Locality(); dc != "a" || rack != "r2" {
		t.Fatalf("Locality = %q, %q; want a, r2", dc, rack)
	}
	var zero *metadata.Snapshot
	if dc, rack := zero.Locality(); dc != "" || rack != "" {
		t.Fatalf("Locality of a nil snapshot = %q, %q", dc, rack)
	}
}
