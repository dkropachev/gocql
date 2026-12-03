// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package routingtest_test

import (
	"fmt"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/routing"
	"github.com/scylladb/gocql/v2/routing/routingtest"
)

func ExampleNewSnapshot() {
	hosts := []metadata.HostSnapshot{
		routingtest.Host(cql.UUID{15: 1}, "dc1", ""),
		routingtest.Host(cql.UUID{15: 2}, "dc1", ""),
		routingtest.Host(cql.UUID{15: 3}, "dc2", ""),
	}
	m, err := routingtest.NewSnapshot(routingtest.Cluster{
		Hosts:  hosts,
		Tables: []routingtest.Table{{Keyspace: "ks", Name: "t"}},
		TokenRanges: map[string][]metadata.TokenRange{"ks": {{Replicas: []metadata.Replica{
			{Host: hosts[0]}, {Host: hosts[1]}, {Host: hosts[2]},
		}}}},
		LocalDatacenter: "dc1",
	})
	if err != nil {
		panic(err)
	}
	builtin := routing.NewPolicy(routing.Options{})
	// The policy under test never routes to host 1, nor opens a pool for
	// it. FilterHosts keeps the built-in policy's validation and latency
	// tracking.
	policy := routing.FilterHosts(builtin, func(_ *metadata.Snapshot, h metadata.HostSnapshot) bool { return h.HostID != hosts[0].HostID })
	// A routing.Info's StatementKind defaults to cql.UnknownStatement,
	// which routes as a conditional request would; Request sets
	// OrdinaryStatement, for the usual plan.
	info := routingtest.Request("ks", "t", 42)
	// RoutesFor validates the policy, then follows Pick and Fallback as a
	// session does.
	routes, err := routing.RoutesFor(policy, info, m)
	if err != nil {
		panic(err)
	}
	for _, r := range routes {
		fmt.Println(r.HostID()[15], r.Datacenter(), r.ShardID().Set, r.Usable())
	}
	// A host whose pool lost its connections is still in the snapshot,
	// but its route is no longer usable.
	routingtest.SetUsable(m, hosts[1].HostID, false)
	dc, _ := m.Locality()
	fmt.Println(dc, routes[0].Usable())
	// Output:
	// 2 dc1 false true
	// dc1 false
}
