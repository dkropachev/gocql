// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package routing_test

import (
	"fmt"

	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/routing"
)

func ExamplePlanFunc() {
	// A policy that tries the request's replicas when it has a token and
	// every host otherwise. It has no cheap first route, so PlanFunc's Pick
	// returns false and each request follows the plan the function builds.
	// Both plans read the snapshot lazily, without copying its hosts.
	// HostPlan starts at another host on each call, so the requests without
	// a token spread across the hosts.
	var policy routing.Policy = routing.PlanFunc(func(info routing.Info, m *metadata.Snapshot) routing.Plan {
		if info.Token.Set {
			return routing.ReplicaPlan(info, m)
		}
		return routing.HostPlan(m)
	})
	_, picked := policy.Pick(routing.Info{}, nil)
	fmt.Println(picked)
	// Output:
	// false
}
