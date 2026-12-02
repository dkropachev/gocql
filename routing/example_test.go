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

func ExampleFuncs() {
	// The replicas, then every host, as ExamplePlanFunc's policy, with a
	// cheap first route: PickFunc ranges over the request's replicas
	// without allocating and returns the first usable one, so most requests
	// never build a plan. FallbackFunc builds the plan only when that route
	// fails or there is none.
	policy := routing.Funcs{
		PickFunc: func(info routing.Info, m *metadata.Snapshot) (metadata.Route, bool) {
			for r := range routing.ReplicaRoutes(info, m) {
				if r.Usable() {
					return r, true
				}
			}
			return metadata.Route{}, false
		},
		FallbackFunc: func(info routing.Info, m *metadata.Snapshot) routing.Plan {
			return routing.ConcatPlans(routing.ReplicaPlan(info, m), routing.HostPlan(m))
		},
	}
	fmt.Println(policy.Validate(nil))
	fmt.Println(routing.Funcs{}.Validate(nil) != nil)
	// Output:
	// <nil>
	// true
}
