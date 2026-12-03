// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cluster

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/event"
	"github.com/scylladb/gocql/v2/internal/routing"
	"github.com/scylladb/gocql/v2/metadata"
)

// TestSubscribeRejectsKeyspaceWithoutSchema checks that a filter whose
// Keyspace would narrow nothing, as its Kinds leave Schema events out, is a
// validation error, while Keyspace with KindSchema or with no Kinds
// subscribes.
func TestSubscribeRejectsKeyspaceWithoutSchema(t *testing.T) {
	s := new(Core)
	defer s.CloseV2Peripheral()
	_, err := s.Subscribe(event.Filter{Keyspace: "app", Kinds: []event.Kind{event.KindPool}})
	var v *cql.ValidationError
	if !errors.As(err, &v) || !strings.Contains(err.Error(), "KindSchema") {
		t.Fatalf("Keyspace without KindSchema: %v, want a ValidationError naming KindSchema", err)
	}
	for _, f := range []event.Filter{{Keyspace: "app"}, {Keyspace: "app", Kinds: []event.Kind{event.KindPool, event.KindSchema}}} {
		if _, err := s.Subscribe(f); err != nil {
			t.Errorf("%+v: %v", f, err)
		}
	}
}

// TestRefreshEvents checks that a refresh delivers a Schema event of each
// keyspace its publication changed, DROPPED and CREATED of the keyspace for
// one removed or added and SCHEMA_REFRESHED for one changed, of the
// refreshed keyspace alone when it names one, and none for a keyspace whose
// schema stayed equal.
func TestRefreshEvents(t *testing.T) {
	s := new(Core)
	defer s.CloseV2Peripheral()
	p := s.Peripheral()
	snapshot := func(generation uint64, keyspaces map[string]*metadata.Keyspace) *routing.MetadataSnapshot {
		return routing.NewMetadataSnapshot(routing.SnapshotState{InternalGeneration: generation, InternalKeyspaces: keyspaces})
	}
	ks := func(name string, durable bool) *metadata.Keyspace {
		return &metadata.Keyspace{Name: name, DurableWrites: durable}
	}
	prev := snapshot(1, map[string]*metadata.Keyspace{"dropped": ks("dropped", true), "changed": ks("changed", true), "same": ks("same", true)})
	p.storeSnapshot(prev)
	sub, err := s.Subscribe(event.Filter{})
	if err != nil {
		t.Fatal(err)
	}
	p.storeSnapshot(snapshot(2, map[string]*metadata.Keyspace{"changed": ks("changed", false), "same": ks("same", true), "created": ks("created", true)}))
	s.publishV2RefreshEvents(prev, "")
	got := drain(sub)
	want := []event.Event{
		{Kind: event.KindSchema, Change: event.ChangeSchemaRefreshed, Keyspace: "changed", Generation: 2},
		{Kind: event.KindSchema, Change: event.ChangeCreated, ObjectKind: metadata.ObjectKeyspace, Keyspace: "created", Generation: 2},
		{Kind: event.KindSchema, Change: event.ChangeDropped, ObjectKind: metadata.ObjectKeyspace, Keyspace: "dropped", Generation: 2},
	}
	if len(got) != len(want) {
		t.Fatalf("events %v, want %v", got, want)
	}
	for i := range want {
		if got[i].String() != want[i].String() {
			t.Errorf("event %d = %v, want %v", i, got[i], want[i])
		}
	}
	s.publishV2RefreshEvents(prev, "dropped")
	if got := drain(sub); len(got) != 1 || got[0].Keyspace != "dropped" || got[0].Change != event.ChangeDropped {
		t.Fatalf("refresh of dropped: %v, want its DROPPED alone", got)
	}
	s.publishV2RefreshEvents(s.Metadata(), "")
	if got := drain(sub); len(got) != 0 {
		t.Fatalf("refresh that published nothing: %v", got)
	}
}

// TestMetadataSignal checks that MetadataSignal's published channel closes
// at the next publication, whatever publishes it, and its done channel when
// the session closes.
func TestMetadataSignal(t *testing.T) {
	s := new(Core)
	published, done := s.MetadataSignal()
	select {
	case <-published:
		t.Fatal("published closed before any publication")
	case <-done:
		t.Fatal("done closed before the session closed")
	default:
	}
	s.Peripheral().storeSnapshot(routing.NewMetadataSnapshot(routing.SnapshotState{InternalGeneration: 1}))
	select {
	case <-published:
	case <-time.After(time.Second):
		t.Fatal("published did not close at a publication")
	}
	next, _ := s.MetadataSignal()
	select {
	case <-next:
		t.Fatal("the next signal closed before the next publication")
	default:
	}
	s.CloseV2Peripheral()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("done did not close with the session")
	}
}
