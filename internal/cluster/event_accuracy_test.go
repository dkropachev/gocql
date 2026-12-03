// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cluster

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/event"
	"github.com/scylladb/gocql/v2/internal/debounce"
	"github.com/scylladb/gocql/v2/internal/endpoint"
	oldevents "github.com/scylladb/gocql/v2/internal/events"
	frm "github.com/scylladb/gocql/v2/internal/frame"
	"github.com/scylladb/gocql/v2/internal/protocol"
	implRouting "github.com/scylladb/gocql/v2/internal/routing"
	"github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/metadata"
)

// TestDebouncedStatusEvents checks that of several status changes of one
// node handled together, subscribers get only the one the session applied,
// the latest.
func TestDebouncedStatusEvents(t *testing.T) {
	t.Parallel()
	// The filter keeps the UP from filling a pool; the state is still set.
	f := newNodeEventFixture(t, func(cfg *InternalClusterSettings) {
		cfg.HostFilter = HostFilterFunc(func(*endpoint.HostInfo) bool { return false })
	})
	f.addHost(t, "127.0.10.1")
	f.addHost(t, "127.0.10.2")
	defer f.session.CloseV2Peripheral()
	sub, err := f.session.Subscribe(event.Filter{Kinds: []event.Kind{event.KindStatus}})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	f.session.HandleNodeEvent([]protocol.Frame{
		statusChange("UP", "127.0.10.1"),
		statusChange("DOWN", "127.0.10.2"),
		statusChange("DOWN", "127.0.10.1"),
		statusChange("UP", "127.0.10.1"),
	})
	var got []string
	for len(got) < 2 {
		select {
		case e := <-sub.Events():
			got = append(got, e.ServerAddress.Addr().String()+" "+string(e.Change))
		case <-time.After(time.Second):
			t.Fatalf("events %v, want two", got)
		}
	}
	if got[0] != "127.0.10.2 DOWN" || got[1] != "127.0.10.1 UP" {
		t.Fatalf("events %v, want the DOWN of .2 and the last change of .1, UP", got)
	}
	select {
	case e := <-sub.Events():
		t.Fatalf("a superseded status change was delivered: %+v", e)
	case <-time.After(20 * time.Millisecond):
	}
}

// TestIncompleteSchemaEvent checks that a schema event whose refresh failed
// is delivered marked Incomplete, and that the retry that publishes the
// schema delivers a ChangeSchemaComplete of the keyspace.
func TestIncompleteSchemaEvent(t *testing.T) {
	t.Parallel()
	ctrl := &schemaDataMock{knownKeyspaces: map[string][]tableInfo{"test_ks": {{name: "tbl", columns: []columnInfo{{name: "id", kind: "partition_key"}}}}}}
	s := newSchemaEventTestSessionWithMock(ctrl)
	defer s.Close()
	populateKeyspace(s, "test_ks", "tbl")
	sub, err := s.Subscribe(event.Filter{})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	ctrl.mu.Lock()
	ctrl.queryError = errors.New("schema read failed")
	ctrl.mu.Unlock()
	s.handleSchemaEventAndPublish([]protocol.Frame{&frm.SchemaChangeTable{Change: "UPDATED", Keyspace: "test_ks", Object: "tbl"}})
	e := nextEvent(t, sub, event.KindSchema)
	if !e.Incomplete || e.Object != "tbl" {
		t.Fatalf("event %+v, want an Incomplete Schema event of tbl", e)
	}
	ctrl.mu.Lock()
	ctrl.queryError = nil
	ctrl.mu.Unlock()
	if e := nextEvent(t, sub, event.KindSchema); e.Change != event.ChangeSchemaComplete || e.Keyspace != "test_ks" || e.Incomplete || e.Object != "" {
		t.Fatalf("event %+v, want a ChangeSchemaComplete of test_ks once the retry published", e)
	}
	if left := s.Peripheral().takeIncompleteKeyspaces(); len(left) != 0 {
		t.Fatalf("the completion left keyspaces %v marked incomplete", left)
	}
}

// TestIncompleteTopologyEvent checks that a topology event whose ring
// refresh failed is delivered marked Incomplete, that the session retries
// the refresh, and that the refresh that succeeds delivers a
// ChangeTopologyComplete.
func TestIncompleteTopologyEvent(t *testing.T) {
	t.Parallel()
	f := newNodeEventFixture(t)
	s := f.session
	defer s.CloseV2Peripheral()
	var fail atomic.Bool
	fail.Store(true)
	var attempts atomic.Int32
	SessionData(s).InternalRingRefresher.Stop()
	SessionData(s).InternalRingRefresher = debounce.NewRefreshDebouncer(nodeEventRefreshInterval, func() error {
		attempts.Add(1)
		var err error
		if fail.Load() {
			err = errors.New("ring read failed")
		}
		s.afterRingRefresh(err)
		return err
	})
	t.Cleanup(SessionData(s).InternalRingRefresher.Stop)
	sub, err := s.Subscribe(event.Filter{Kinds: []event.Kind{event.KindTopology}})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	s.HandleNodeEvent([]protocol.Frame{topologyChange("NEW_NODE", "127.0.10.9")})
	if e := nextEvent(t, sub, event.KindTopology); !e.Incomplete || e.Change != event.ChangeNewNode {
		t.Fatalf("event %+v, want an Incomplete NEW_NODE", e)
	}
	// The session retries the failed refresh on its own.
	deadline := time.Now().Add(nodeEventRefreshTimeout)
	for attempts.Load() < 3 {
		if time.Now().After(deadline) {
			t.Fatalf("%d ring refreshes, want retries after the failure", attempts.Load())
		}
		time.Sleep(time.Millisecond)
	}
	fail.Store(false)
	e := nextEvent(t, sub, event.KindTopology)
	if e.Change != event.ChangeTopologyComplete || e.Incomplete || e.Address != "" || e.ServerAddress.IsValid() {
		t.Fatalf("event %+v, want a ChangeTopologyComplete once a refresh succeeded", e)
	}
	if s.Peripheral().incompleteTopology.Load() {
		t.Fatal("the completion left the topology marked incomplete")
	}
	// A later successful refresh delivers no second completion.
	s.afterRingRefresh(nil)
	select {
	case e := <-sub.Events():
		t.Fatalf("a second event %+v after the completion", e)
	case <-time.After(20 * time.Millisecond):
	}
}

// TestPoolEventPublicationFailure checks that a pool change whose metadata
// publication fails is reported as a ChangePublicationResync, not as a Pool
// event no snapshot holds.
func TestPoolEventPublicationFailure(t *testing.T) {
	t.Parallel()
	f := newNodeEventFixture(t)
	host := f.addHost(t, "127.0.10.7")
	s := f.session
	sub, err := s.Subscribe(event.Filter{Kinds: []event.Kind{event.KindPool}})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	s.publishPoolChange(event.ChangePoolDown, host)
	if e := nextEvent(t, sub, event.KindPool); e.Change != event.ChangePoolDown {
		t.Fatalf("event %+v, want POOL_DOWN", e)
	}
	// A policy that changes the publication revision while each snapshot
	// is built makes every publication stale; a closing session stops
	// retrying it.
	p := s.Peripheral()
	p.InternalMu.Lock()
	p.InternalConfig.DefaultProfile = &settings.Profile{Routing: stalePublicationPolicy{p: p}}
	p.InternalMu.Unlock()
	SessionData(s).closedOrClosing.Store(true)
	s.publishPoolChange(event.ChangePoolUp, host)
	if e := nextEvent(t, sub, event.KindOverflow); e.Change != event.ChangePublicationResync {
		t.Fatalf("event %+v, want ChangePublicationResync", e)
	}
	s.CloseV2Peripheral()
}

// TestDroppedFunctionEventSpacing checks that a DROPPED function or
// aggregate event removes the overload it names whatever the spacing of the
// server's argument types, and only that overload.
func TestDroppedFunctionEventSpacing(t *testing.T) {
	t.Parallel()
	s := newSchemaEventTestSessionWithMock(&schemaDataMock{})
	defer s.Close()
	populateKeyspace(s, "ks")
	md := MetadataData(SessionData(s).InternalMetadataDescriber.InternalMetadata)
	md.InternalKeyspaceMetadata.InternalUpdateKeyspace("ks", func(ks *metadata.Keyspace) {
		ks.Functions = map[string]*metadata.Function{
			"f(map<text,int>)": {Keyspace: "ks", Name: "f", ArgumentTypes: []string{"map<text, int>"}},
			"f(int)":           {Keyspace: "ks", Name: "f", ArgumentTypes: []string{"int"}},
		}
		ks.Aggregates = map[string]*metadata.Aggregate{
			"a(frozen<list<int>>)": {Keyspace: "ks", Name: "a", ArgumentTypes: []string{"frozen<list<int>>"}},
		}
	})
	s.PublishV2Event(&oldevents.SchemaChangeFunctionEvent{Change: "DROPPED", Keyspace: "ks", Function: "f", Arguments: []string{"map<text, int>"}})
	s.PublishV2Event(&oldevents.SchemaChangeAggregateEvent{Change: "DROPPED", Keyspace: "ks", Aggregate: "a", Arguments: []string{"frozen< list<int> >"}})
	ks := md.InternalKeyspaceMetadata.InternalGet()["ks"]
	if _, ok := ks.Functions["f(map<text,int>)"]; ok || len(ks.Functions) != 1 {
		t.Errorf("functions after the drop: %v, want only f(int)", ks.Functions)
	}
	if len(ks.Aggregates) != 0 {
		t.Errorf("aggregates after the drop: %v, want none", ks.Aggregates)
	}
}

// stalePublicationPolicy is a routing policy whose Validate, which every
// metadata publication calls, bumps the publication revision, so that the
// publication is stale and fails.
type stalePublicationPolicy struct {
	implRouting.RoutingPolicy
	p *InternalV2PeripheralState
}

func (r stalePublicationPolicy) Validate(*implRouting.MetadataSnapshot) error {
	r.p.InternalMu.Lock()
	r.p.InternalPublicationRevision++
	r.p.InternalMu.Unlock()
	return nil
}

// nextEvent returns the next event of sub of kind, skipping others.
func nextEvent(t *testing.T, sub *Subscription, kind event.Kind) event.Event {
	t.Helper()
	deadline := time.After(10 * time.Second)
	for {
		select {
		case e := <-sub.Events():
			if e.Kind == kind {
				return e
			}
		case <-deadline:
			t.Fatalf("no %v event", kind)
		}
	}
}
