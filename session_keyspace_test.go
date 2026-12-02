// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql

import (
	"testing"

	"github.com/scylladb/gocql/v2/config"
	implCluster "github.com/scylladb/gocql/v2/internal/cluster"
	implSession "github.com/scylladb/gocql/v2/internal/session"
)

// TestSessionKeyspace checks that Session.Keyspace and Config.Keyspace
// report the WithKeyspace name, and "" when none was set.
func TestSessionKeyspace(t *testing.T) {
	cfg, err := config.New(config.ScyllaV4, "127.0.0.1").WithKeyspace("app").Build()
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.Keyspace(); got != "app" {
		t.Errorf("Config.Keyspace = %q, want app", got)
	}
	cfg, err = config.New(config.ScyllaV4, "127.0.0.1").Build()
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.Keyspace(); got != "" {
		t.Errorf("Config.Keyspace without WithKeyspace = %q", got)
	}

	core := new(implCluster.Core)
	implCluster.SessionData(core).InternalCfg.Keyspace = "app"
	s := (*Session)(implSession.InternalWrapSession(core))
	if got := s.Keyspace(); got != "app" {
		t.Errorf("Session.Keyspace = %q, want app", got)
	}
	if got := (*Session)(nil).Keyspace(); got != "" {
		t.Errorf("nil Session.Keyspace = %q", got)
	}
}
