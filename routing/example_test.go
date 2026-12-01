// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package routing_test

import (
	"fmt"

	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/routing"
)

func ExamplePlanFunc() {
	// A policy that tries the request's replicas, then every host. It has
	// no cheap first route, so PlanFunc's Pick returns false and each
	// request follows the plan the function builds. ReplicaPlan is empty
	// for a request without a token, and ConcatPlans skips a route an
	// earlier plan returned, so the hosts follow the replicas without
	// repeating one, and a request still has a route when every replica is
	// down. Both plans read the snapshot lazily, without copying its hosts,
	// and HostPlan starts at another host on each call, so the requests
	// spread across the hosts.
	var policy routing.Policy = routing.PlanFunc(func(info routing.Info, m *metadata.Snapshot) routing.Plan {
		return routing.ConcatPlans(routing.ReplicaPlan(info, m), routing.HostPlan(m))
	})
	_, picked := policy.Pick(routing.Info{}, nil)
	fmt.Println(picked)
	// Output:
	// false
}
