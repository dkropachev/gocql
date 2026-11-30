// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cluster

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/event"
	oldevents "github.com/scylladb/gocql/v2/internal/events"
)

// drain returns the events queued on sub.
func drain(sub *Subscription) []event.Event {
	var out []event.Event
	for {
		select {
		case e, ok := <-sub.Events():
			if !ok {
				return out
			}
			out = append(out, e)
		default:
			return out
		}
	}
}

// TestSubscriptionKeyspaceNarrowsSchema checks that Filter.Keyspace narrows
// Schema events only, so a filter that also asks for Pool events gets them.
func TestSubscriptionKeyspaceNarrowsSchema(t *testing.T) {
	s := new(Core)
	defer s.CloseV2Peripheral()
	sub, err := s.Subscribe(event.Filter{Keyspace: "app", Kinds: []event.Kind{event.KindSchema, event.KindPool}, Capacity: 8})
	if err != nil {
		t.Fatal(err)
	}
	s.PublishV2Event(&oldevents.SchemaChangeTableEvent{Change: "CREATED", Keyspace: "other", Table: "x"})
	s.PublishV2Event(&oldevents.SchemaChangeTableEvent{Change: "CREATED", Keyspace: "app", Table: "t"})
	s.PublishV2LocalEvent(event.Event{Kind: event.KindPool, Change: event.ChangePoolDown})
	s.PublishV2LocalEvent(event.Event{Kind: event.KindControl, Change: event.ChangeReconnected})
	got := drain(sub)
	if len(got) != 2 || got[0].Kind != event.KindSchema || got[0].Keyspace != "app" || got[1].Kind != event.KindPool {
		t.Fatalf("events %v, want app's Schema event and the Pool event", got)
	}
}

// TestSchemaResyncDelivery checks that the resync that follows Incomplete
// Schema events goes only to subscriptions that take Schema events, while
// an overflow resync and a publication failure go to every one.
func TestSchemaResyncDelivery(t *testing.T) {
	s := new(Core)
	defer s.CloseV2Peripheral()
	schema, err := s.Subscribe(event.Filter{Keyspace: "app", Kinds: []event.Kind{event.KindSchema}})
	if err != nil {
		t.Fatal(err)
	}
	all, err := s.Subscribe(event.Filter{})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := s.Subscribe(event.Filter{Kinds: []event.Kind{event.KindPool}, Capacity: 1})
	if err != nil {
		t.Fatal(err)
	}
	s.publishV2SchemaResync()
	for name, sub := range map[string]*Subscription{"schema": schema, "all": all} {
		if got := drain(sub); len(got) != 1 || got[0].Change != event.ChangePublicationResync {
			t.Errorf("%s: %v, want one ChangePublicationResync", name, got)
		}
	}
	if got := drain(pool); len(got) != 0 {
		t.Errorf("pool subscription received %v", got)
	}
	s.PublishV2LocalEvent(event.Event{Kind: event.KindOverflow, Change: event.ChangePublicationResync})
	if got := drain(pool); len(got) != 1 {
		t.Errorf("pool subscription missed a publication failure: %v", got)
	}
	// Overflowing the pool subscription's queue resyncs it whatever its filter.
	s.PublishV2LocalEvent(event.Event{Kind: event.KindPool, Change: event.ChangePoolUp})
	s.PublishV2LocalEvent(event.Event{Kind: event.KindPool, Change: event.ChangePoolDown})
	if got := drain(pool); len(got) != 1 || got[0].Change != event.ChangeResync {
		t.Errorf("overflowed pool subscription: %v, want one ChangeResync", got)
	}
}

// TestSubscriptionErrAndAll checks that Err tells a session shutdown from
// the subscription's own Close, and that All ends on either and on its
// context.
func TestSubscriptionErrAndAll(t *testing.T) {
	s := new(Core)
	own, err := s.Subscribe(event.Filter{})
	if err != nil {
		t.Fatal(err)
	}
	shut, err := s.Subscribe(event.Filter{})
	if err != nil {
		t.Fatal(err)
	}
	waiting, err := s.Subscribe(event.Filter{})
	if err != nil {
		t.Fatal(err)
	}
	if own.Public().Err() != nil {
		t.Fatal("open subscription has an error")
	}

	// All stops at its context, with the subscription still open.
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan int)
	go func() {
		n := 0
		for range waiting.Public().All(ctx) {
			n++
		}
		done <- n
	}()
	s.PublishV2LocalEvent(event.Event{Kind: event.KindPool, Change: event.ChangePoolUp})
	time.Sleep(10 * time.Millisecond)
	cancel()
	if n := <-done; n != 1 {
		t.Fatalf("All yielded %d events before its context ended, want 1", n)
	}

	own.Close()
	if err := own.Public().Err(); err != nil {
		t.Fatalf("Err after Close = %v, want nil", err)
	}
	s.PublishV2LocalEvent(event.Event{Kind: event.KindPool, Change: event.ChangePoolDown})
	s.CloseV2Peripheral()
	if err := shut.Public().Err(); !errors.Is(err, cqlerr.ErrClosed) {
		t.Fatalf("Err after shutdown = %v, want ErrClosed", err)
	}
	if err := own.Public().Err(); err != nil {
		t.Fatalf("shutdown changed a closed subscription's Err to %v", err)
	}
	// All delivers what was queued, then ends as the queue closes.
	var got []event.Event
	for e := range shut.Public().All(context.Background()) {
		got = append(got, e)
	}
	if len(got) != 2 {
		t.Fatalf("All yielded %v, want the two queued Pool events", got)
	}
}

// TestOverflowEventQueuesWithRoom checks that the session's own Overflow
// event, such as a control resync, queues behind the events before it while
// the queue has room, and discards them only when the queue is full.
func TestOverflowEventQueuesWithRoom(t *testing.T) {
	s := new(Core)
	defer s.CloseV2Peripheral()
	sub, err := s.Subscribe(event.Filter{Capacity: 2})
	if err != nil {
		t.Fatal(err)
	}
	s.PublishV2LocalEvent(event.Event{Kind: event.KindPool, Change: event.ChangePoolUp, Generation: 1})
	s.PublishV2LocalEvent(event.Event{Kind: event.KindOverflow, Change: event.ChangeControlResync, Generation: 2})
	got := drain(sub)
	if len(got) != 2 || got[0].Change != event.ChangePoolUp || got[1].Change != event.ChangeControlResync {
		t.Fatalf("events %v, want the Pool event and then the control resync", got)
	}

	s.PublishV2LocalEvent(event.Event{Kind: event.KindPool, Change: event.ChangePoolUp, Generation: 3})
	s.PublishV2LocalEvent(event.Event{Kind: event.KindPool, Change: event.ChangePoolDown, Generation: 4})
	s.PublishV2LocalEvent(event.Event{Kind: event.KindOverflow, Change: event.ChangeControlResync, Generation: 2})
	got = drain(sub)
	if len(got) != 1 || got[0].Change != event.ChangeControlResync || got[0].Generation != 4 {
		t.Fatalf("full queue: %v, want one control resync of generation 4", got)
	}
}

// TestSubscribeRejectsIgnoredKinds checks that a filter naming a kind
// config.Metadata.IgnoreEvents turned off is a validation error naming
// IgnoreEvents, while the kinds still received subscribe.
func TestSubscribeRejectsIgnoredKinds(t *testing.T) {
	s := new(Core)
	defer s.CloseV2Peripheral()
	s.privateStorage.InternalCfg.Events.DisableNodeStatusEvents = true
	s.privateStorage.InternalCfg.privateStorage.InternalDisableClientRouteEvents = true
	for _, kind := range []event.Kind{event.KindStatus, event.KindClientRoute} {
		_, err := s.Subscribe(event.Filter{Kinds: []event.Kind{event.KindSchema, kind}})
		var v *cql.ValidationError
		if !errors.As(err, &v) || !strings.Contains(err.Error(), "IgnoreEvents") {
			t.Errorf("%v: Subscribe error %v, want a ValidationError naming IgnoreEvents", kind, err)
		}
	}
	sub, err := s.Subscribe(event.Filter{Kinds: []event.Kind{event.KindSchema, event.KindTopology, event.KindPool}})
	if err != nil {
		t.Fatal(err)
	}
	sub.Close()
	if sub, err = s.Subscribe(event.Filter{}); err != nil {
		t.Fatalf("the zero Filter: %v", err)
	}
	sub.Close()
}
