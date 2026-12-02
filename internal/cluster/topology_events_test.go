// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cluster

import (
	"net"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/event"
	oldevents "github.com/scylladb/gocql/v2/internal/events"
)

// TestRingRefreshTopologyEvents checks that a ring refresh delivers a
// Topology event of each host it added or removed, once, with the host's ID,
// and that a server event of a change the refresh already delivered is not
// delivered again, while one the refresh has not seen is, and the refresh
// then does not repeat it.
func TestRingRefreshTopologyEvents(t *testing.T) {
	t.Parallel()
	f := newNodeEventFixture(t)
	s := f.session
	defer s.CloseV2Peripheral()
	f.addHost(t, "127.0.10.1")
	s.PublishV2Metadata()
	sub, err := s.Subscribe(event.Filter{Kinds: []event.Kind{event.KindTopology}})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	expectNone := func(what string) {
		t.Helper()
		select {
		case e := <-sub.Events():
			t.Fatalf("%s: unexpected event %+v", what, e)
		case <-time.After(20 * time.Millisecond):
		}
	}

	// The first refresh takes the snapshot before it as what subscribers
	// know: an unchanged ring delivers nothing.
	s.publishV2TopologyEvents(s.Metadata())
	expectNone("unchanged ring")

	// A host the refresh found is a NEW_NODE; the server's own NEW_NODE
	// event that follows is dropped.
	prev := s.Metadata()
	since := s.topologySequence()
	h2 := f.addHost(t, "127.0.10.2")
	s.PublishV2Metadata()
	s.publishV2TopologyEvents(prev)
	id2 := cql.MustParseUUID(h2.HostID())
	if e := nextEvent(t, sub, event.KindTopology); e.Change != event.ChangeNewNode || e.HostID != id2 || e.Incomplete {
		t.Fatalf("event %+v, want the NEW_NODE of %v", e, id2)
	}
	s.emitV2NodeEvent(&oldevents.TopologyChangeEvent{Change: "NEW_NODE", Host: net.ParseIP("127.0.10.2"), Port: 9042}, prev, false, since)
	expectNone("server NEW_NODE after the refresh delivered it")

	// A host the refresh no longer finds is a REMOVED_NODE, with its ID from
	// what subscribers heard; the server's REMOVED_NODE is dropped.
	prev = s.Metadata()
	since = s.topologySequence()
	SessionData(s).InternalHostSource.InternalRemoveHost(h2.HostID())
	s.PublishV2Metadata()
	s.publishV2TopologyEvents(prev)
	if e := nextEvent(t, sub, event.KindTopology); e.Change != event.ChangeRemovedNode || e.HostID != id2 {
		t.Fatalf("event %+v, want the REMOVED_NODE of %v", e, id2)
	}
	s.emitV2NodeEvent(&oldevents.TopologyChangeEvent{Change: "REMOVED_NODE", Host: net.ParseIP("127.0.10.2"), Port: 9042}, prev, false, since)
	expectNone("server REMOVED_NODE after the refresh delivered it")

	// A server event of a host no refresh has reported yet is delivered,
	// and the refresh that follows does not repeat it.
	prev = s.Metadata()
	h3 := f.addHost(t, "127.0.10.3")
	s.PublishV2Metadata()
	s.emitV2NodeEvent(&oldevents.TopologyChangeEvent{Change: "NEW_NODE", Host: net.ParseIP("127.0.10.3"), Port: 9042}, prev, false, s.topologySequence())
	if e := nextEvent(t, sub, event.KindTopology); e.Change != event.ChangeNewNode || e.HostID != cql.MustParseUUID(h3.HostID()) {
		t.Fatalf("event %+v, want the server's NEW_NODE of .3", e)
	}
	s.publishV2TopologyEvents(prev)
	expectNone("refresh after the server's NEW_NODE")
}
