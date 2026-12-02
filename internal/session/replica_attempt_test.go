// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	implCluster "github.com/scylladb/gocql/v2/internal/cluster"
	implEndpoint "github.com/scylladb/gocql/v2/internal/endpoint"
	"github.com/scylladb/gocql/v2/internal/pool"
	implRouting "github.com/scylladb/gocql/v2/internal/routing"
	"github.com/scylladb/gocql/v2/internal/transport"
	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/observe"
	"github.com/scylladb/gocql/v2/routing"
	"github.com/scylladb/gocql/v2/routing/routingtest"
)

// TestAttemptReplica checks that an attempt reports whether its host is a
// replica of the request's token, in routing.AttemptStart.Replica and
// cqlerr.AttemptFailure.Replica, and that an attempt with a token to a host
// that is not one counts in its host's NonReplicaAttempts.
func TestAttemptReplica(t *testing.T) {
	replica, other := cql.UUID{15: 1}, cql.UUID{15: 2}
	hosts := []metadata.HostSnapshot{{HostID: replica, Enabled: true, Up: true}, {HostID: other, Enabled: true, Up: true}}
	m, err := routingtest.NewSnapshot(routingtest.Cluster{Hosts: hosts, TokenRanges: map[string][]metadata.TokenRange{"ks": {{Replicas: []metadata.Replica{{Host: hosts[0]}}}}}})
	if err != nil {
		t.Fatal(err)
	}
	core := new(implCluster.Core)
	core.Peripheral().InternalSnapshot.Store(implRouting.SnapshotOf(m))
	t.Cleanup(core.CloseV2Peripheral)
	rt := &InternalSessionRuntime{Core: core}
	conn := func(id cql.UUID, counters *pool.HostCounters) *transport.Conn {
		host := new(implEndpoint.HostInfo)
		implEndpoint.HostInfoData(host).InternalHostId = id
		return &transport.Conn{InternalHost: host, InternalErrorHandler: &pool.InternalHostConnPool{InternalCounters: counters}}
	}
	onReplica, offReplica := new(pool.HostCounters), new(pool.HostCounters)
	request := &InternalExecutionRequest{InternalLogical: &logicalExecution{rt: rt}, routing: routingtest.Request("ks", "t", 42)}
	if !request.onReplica(conn(replica, onReplica)) || request.onReplica(conn(other, offReplica)) {
		t.Fatal("onReplica does not tell the replica from the other host")
	}
	rt.countAttempt(request, conn(replica, onReplica), false)
	rt.countAttempt(request, conn(other, offReplica), false)
	if onReplica.NonReplicaAttempts.Load() != 0 || offReplica.NonReplicaAttempts.Load() != 1 {
		t.Fatalf("non-replica attempts %d and %d, want 0 and 1", onReplica.NonReplicaAttempts.Load(), offReplica.NonReplicaAttempts.Load())
	}
	var log attemptLog
	log.fail(context.Canceled, request, conn(replica, onReplica), false, 1, 0, cql.Option[cql.UUID]{}, false, 0)
	log.fail(context.Canceled, request, conn(other, offReplica), false, 2, 0, cql.Option[cql.UUID]{}, false, 0)
	if failures := log.failures; !failures[0].Replica || failures[1].Replica {
		t.Fatalf("AttemptFailure.Replica = %v, %v; want true, false", failures[0].Replica, failures[1].Replica)
	}
	var started []routing.AttemptStart
	request.InternalLogical.hooks = &observe.Hooks{Attempt: func(ctx context.Context, a routing.AttemptStart) context.Context {
		started = append(started, a)
		return ctx
	}}
	rt.beginAttempt(request, conn(replica, onReplica), false, 1, 0, false)
	if len(started) != 1 || !started[0].Replica {
		t.Fatalf("AttemptStart = %+v, want Replica", started)
	}
	// Without a token nothing is a replica, and nothing counts.
	request.routing.Token = cql.Option[int64]{}
	rt.countAttempt(request, conn(other, offReplica), false)
	if request.onReplica(conn(replica, onReplica)) || offReplica.NonReplicaAttempts.Load() != 1 {
		t.Fatal("a request without a token is on a replica, or counted")
	}
}
