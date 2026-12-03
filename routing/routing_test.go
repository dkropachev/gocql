// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package routing_test

import (
	"errors"
	"reflect"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/metrics"
	"github.com/scylladb/gocql/v2/observe"
	"github.com/scylladb/gocql/v2/routing"
)

// TestAttemptEventOutcome checks that a success is "ok" and an error is its
// kind's name, an unclassified one included.
func TestAttemptEventOutcome(t *testing.T) {
	for _, tc := range []struct {
		e    routing.AttemptEvent
		want string
	}{
		{routing.AttemptEvent{}, "ok"},
		{routing.AttemptEvent{Err: errors.New("odd")}, "unknown"},
		{routing.AttemptEvent{Err: errors.New("late"), Kind: cqlerr.KindTimeout}, "timeout"},
	} {
		if got := tc.e.Outcome(); got != tc.want {
			t.Errorf("Outcome of %+v = %q, want %q", tc.e, got, tc.want)
		}
	}
}

func TestAttemptEventCQLTrace(t *testing.T) {
	if _, ok := (routing.AttemptEvent{}).CQLTrace(); ok {
		t.Error("an attempt without a trace session has a reference")
	}
	id, host := cql.NewRandomUUID(), cql.NewRandomUUID()
	e := routing.AttemptEvent{AttemptStart: routing.AttemptStart{HostID: host, Page: 2, Attempt: 3, Speculative: true}, CQLTraceID: cql.Some(id), Err: errors.New("unavailable")}
	ref, ok := e.CQLTrace()
	if want := (cql.CQLTraceRef{ID: id, HostID: host, Page: 2, Attempt: 3, Failed: true, Speculative: true}); !ok || ref != want {
		t.Errorf("CQLTrace = %+v, %v, want %+v", ref, ok, want)
	}
}

// TestInfoConditional checks which requests Info.Conditional reports as
// possibly running a Paxos round.
func TestInfoConditional(t *testing.T) {
	for _, test := range []struct {
		info routing.Info
		want bool
	}{
		{routing.Info{}, true},
		{routing.Info{StatementKind: cql.OrdinaryStatement, Consistency: cql.ConsistencyQuorum}, false},
		{routing.Info{StatementKind: cql.OrdinaryStatement, Consistency: cql.ConsistencyQuorum, SerialConsistency: cql.ConsistencyLocalSerial}, false},
		{routing.Info{StatementKind: cql.ConditionalStatement, Consistency: cql.ConsistencyQuorum}, true},
		{routing.Info{StatementKind: cql.OrdinaryStatement, Consistency: cql.ConsistencySerial}, true},
		{routing.Info{StatementKind: cql.OrdinaryStatement, Consistency: cql.ConsistencyLocalSerial}, true},
	} {
		if got := test.info.Conditional(); got != test.want {
			t.Errorf("%+v.Conditional() = %v, want %v", test.info, got, test.want)
		}
	}
}

// TestWithoutSession runs where no session is linked: this package's test
// binary leaves out the engine that implements the built-in policies.
func TestWithoutSession(t *testing.T) {
	p := routing.NewPolicy(routing.Options{FixedReplicaOrder: true, NoLeaderAware: true})
	if err := p.Validate(nil); err == nil {
		t.Error("Validate succeeded without a session")
	}
	if _, ok := p.Pick(routing.Info{}, nil); ok {
		t.Error("Pick found a route without a session")
	}
	if _, ok := p.Fallback(routing.Info{}, nil).Next(); ok {
		t.Error("Fallback found a route without a session")
	}
	p.Learn(routing.AttemptEvent{})
	for r := range routing.ReplicaRoutes(routing.Info{Keyspace: "ks", Table: "t", Token: cql.Some(int64(1))}, nil) {
		t.Errorf("ReplicaRoutes found %v without a session", r)
	}
	if _, ok := routing.HostPlan(nil).Next(); ok {
		t.Error("HostPlan found a route without a session")
	}
	if _, err := routing.RoutesFor(p, routing.Info{}, nil); err == nil {
		t.Error("RoutesFor succeeded without a session")
	}
	if _, ok := routing.RouteTo(nil, metadata.Target{HostID: cql.UUID{1}}); ok {
		t.Error("RouteTo found a route without a session")
	}
}

func TestZeroRoute(t *testing.T) {
	var zero metadata.Route
	if zero.Usable() || zero.HostID() != zero.Target().HostID || zero.ShardOf(1).Set || zero.ShardID().Set {
		t.Error("the zero Route has a host")
	}
}

// TestRemoteFallbackString checks the names of the remote fallbacks.
func TestRemoteFallbackString(t *testing.T) {
	for f, want := range map[routing.RemoteFallback]string{
		routing.RemoteNone:     "RemoteNone",
		routing.RemoteNonLocal: "RemoteNonLocal",
		routing.RemoteAll:      "RemoteAll",
		routing.RemoteAll + 1:  "RemoteFallback(3)",
	} {
		if got := f.String(); got != want {
			t.Errorf("%d.String() = %q, want %q", uint8(f), got, want)
		}
	}
}

func TestPlanOf(t *testing.T) {
	if _, ok := routing.PlanOf().Next(); ok {
		t.Fatal("an empty plan returned a route")
	}
	a := metadata.Route{}.WithShardID(cql.Option[uint32]{})
	plan := routing.PlanOf(a, a, a)
	for i := range 3 {
		if _, ok := plan.Next(); !ok {
			t.Fatalf("route %d missing", i)
		}
	}
	if _, ok := plan.Next(); ok {
		t.Fatal("the plan returned a fourth route")
	}
}

func TestPlanFunc(t *testing.T) {
	var got routing.Info
	plan := routing.PlanOf()
	var policy routing.Policy = routing.PlanFunc(func(info routing.Info, _ *metadata.Snapshot) routing.Plan {
		got = info
		return plan
	})
	info := routing.Info{Keyspace: "ks", Table: "t", StatementKind: cql.OrdinaryStatement}
	if _, ok := policy.Pick(info, nil); ok {
		t.Error("Pick returned a route")
	}
	if got != (routing.Info{}) {
		t.Error("Pick called the function")
	}
	if p := policy.Fallback(info, nil); p != plan || got != info {
		t.Errorf("Fallback = %v with %+v, want the function's plan for %+v", p, got, info)
	}
}

// TestAttemptFailureMirrorsAttemptStart checks that cqlerr.AttemptFailure,
// which cannot embed AttemptStart because routing imports cqlerr, has each
// of its fields under the same name and type, so the two cannot drift apart.
// The host fields are one: both embed cql.Node, which
// TestStructsEmbedNode checks. Started and Routing are the exceptions:
// AttemptFailure reports the attempt's Latency instead, and its request's
// routing, the same for every attempt, is the ExecutionError's (Keyspace,
// Table, StatementKind).
func TestAttemptFailureMirrorsAttemptStart(t *testing.T) {
	start := reflect.TypeFor[routing.AttemptStart]()
	failure := reflect.TypeFor[cqlerr.AttemptFailure]()
	for field := range start.Fields() {
		if field.Name == "Started" || field.Name == "Routing" {
			continue
		}
		mirror, ok := failure.FieldByName(field.Name)
		if !ok {
			t.Errorf("cqlerr.AttemptFailure has no field %s", field.Name)
			continue
		}
		if mirror.Type != field.Type {
			t.Errorf("cqlerr.AttemptFailure.%s is a %v, routing.AttemptStart.%s a %v", field.Name, mirror.Type, field.Name, field.Type)
		}
	}
	if _, ok := failure.FieldByName("Latency"); !ok {
		t.Error("cqlerr.AttemptFailure has no Latency")
	}
}

// TestStructsEmbedNode checks that each struct that names a node does so by
// embedding cql.Node rather than with fields of its own, and that cql.Node
// has no methods, which would be promoted to those structs: a String or a
// LogValue method would change how each of them prints and logs.
func TestStructsEmbedNode(t *testing.T) {
	node := reflect.TypeFor[cql.Node]()
	if n := node.NumMethod(); n != 0 || reflect.PointerTo(node).NumMethod() != 0 {
		t.Fatalf("cql.Node has %d methods, want none", n)
	}
	for _, typ := range []reflect.Type{
		reflect.TypeFor[routing.AttemptStart](),
		reflect.TypeFor[observe.PrepareStart](),
		reflect.TypeFor[cqlerr.AttemptFailure](),
		reflect.TypeFor[metrics.Host](),
		reflect.TypeFor[cql.Result](),
	} {
		field, ok := typ.FieldByName("Node")
		if !ok || !field.Anonymous || field.Type != node {
			t.Errorf("%v does not embed cql.Node", typ)
			continue
		}
		for name := range node.Fields() {
			if got, _ := typ.FieldByName(name.Name); len(got.Index) != 2 {
				t.Errorf("%v.%s is not cql.Node's", typ, name.Name)
			}
		}
	}
}
