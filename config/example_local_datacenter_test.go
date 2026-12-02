// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package config_test

import (
	"github.com/scylladb/gocql/v2/config"
	"github.com/scylladb/gocql/v2/execopt"
	"github.com/scylladb/gocql/v2/routing"
)

// A session in dc1 routes token-aware to replicas there. Analytics reads
// route to dc2 instead: execopt.Options.RoutingPolicy replaces the session's
// policy for them, and every other setting stays the session's. The policy
// names its own datacenter, so the session's does not apply to it.
func ExampleConfigBuilder_WithLocalDatacenter() {
	cfg, err := config.New(config.ScyllaV4, "10.0.0.1").
		WithLocalDatacenter("dc1").
		Build()
	if err != nil {
		panic(err)
	}
	analytics := routing.NewPolicy(routing.Options{Datacenter: "dc2"})
	// Connect with cfg, and run analytics reads with these options, compiled
	// once with session.CompileOptions.
	opts := execopt.Options{RoutingPolicy: analytics}
	_, _ = cfg, opts
}
