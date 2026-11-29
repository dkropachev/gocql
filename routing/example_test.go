// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package routing_test

import (
	"fmt"

	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/routing"
)

func ExamplePlanFunc() {
	// A policy that tries the request's replicas when they are known and
	// every host otherwise. It has no cheap first route, so PlanFunc's Pick
	// returns false and each request follows the plan the function builds.
	var policy routing.Policy = routing.PlanFunc(func(info routing.Info, m *metadata.Snapshot) routing.Plan {
		if replicas := routing.ReplicaRoutes(m, info); len(replicas) > 0 {
			return routing.PlanOf(replicas...)
		}
		return routing.PlanOf(routing.HostRoutes(m)...)
	})
	_, picked := policy.Pick(routing.Info{}, nil)
	fmt.Println(picked)
	// Output:
	// false
}
