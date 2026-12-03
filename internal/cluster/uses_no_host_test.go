// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cluster

import (
	"errors"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/routing"
	"github.com/scylladb/gocql/v2/metadata"
	publicRouting "github.com/scylladb/gocql/v2/routing"
	"github.com/scylladb/gocql/v2/routing/routingtest"
)

// usesNoneSelector validates but uses no host.
type usesNoneSelector struct{ publicRouting.Forward }

func (usesNoneSelector) Uses(*metadata.Snapshot, metadata.HostSnapshot) bool { return false }

// TestUsesNoHost checks that Connect fails a default policy that validates
// but uses none of the hosts the host filter accepts, which would otherwise
// leave it on the pool-every-host fallback, routing nowhere.
func TestUsesNoHost(t *testing.T) {
	host := func(id byte, enabled bool) metadata.HostSnapshot {
		return metadata.HostSnapshot{HostID: cql.UUID{15: id}, Datacenter: "dc1", Enabled: enabled, Up: true, Connected: true}
	}
	m, err := routingtest.NewSnapshot(routingtest.Cluster{Hosts: []metadata.HostSnapshot{host(1, true), host(2, false)}})
	if err != nil {
		t.Fatal(err)
	}
	snapshot := routing.SnapshotOf(m)
	none := routing.EngineOf(usesNoneSelector{publicRouting.Forward{Policy: publicRouting.NewPolicy(publicRouting.Options{})}})
	if err := usesNoHost(none, snapshot); err == nil {
		t.Fatal("a policy that uses no host passed")
	} else if v, ok := errors.AsType[*cql.ValidationError](err); !ok || v.Field != "WithDefaults.RoutingPolicy" {
		t.Fatalf("usesNoHost = %v, want a ValidationError of WithDefaults.RoutingPolicy", err)
	}
	if err := usesNoHost(routing.EngineOf(publicRouting.NewPolicy(publicRouting.Options{})), snapshot); err != nil {
		t.Fatalf("the default policy: %v", err)
	}
	empty, err := routingtest.NewSnapshot(routingtest.Cluster{Hosts: []metadata.HostSnapshot{host(2, false)}})
	if err != nil {
		t.Fatal(err)
	}
	if err := usesNoHost(none, routing.SnapshotOf(empty)); err != nil {
		t.Fatalf("a cluster without accepted hosts: %v", err)
	}
}
