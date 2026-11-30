// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cluster

import (
	"net"
	"net/netip"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/event"
	oldevents "github.com/scylladb/gocql/v2/internal/events"
	"github.com/scylladb/gocql/v2/internal/routing"
)

// TestNodeEventHostID checks that a node event carries the node's host ID:
// from the current snapshot, or, for a REMOVED_NODE the ring refresh has
// already dropped, from the snapshot before it.
func TestNodeEventHostID(t *testing.T) {
	t.Parallel()
	addr := netip.MustParseAddrPort("127.0.10.1:9042")
	id := cql.RandomUUID()
	prev := routing.NewMetadataSnapshot(routing.SnapshotState{InternalHosts: []routing.HostSnapshot{{Address: addr, RPCAddress: addr, HostID: id}}})

	for _, tc := range []struct {
		source oldevents.Event
		kind   event.Kind
	}{
		{&oldevents.TopologyChangeEvent{Change: "REMOVED_NODE", Host: net.ParseIP("127.0.10.1"), Port: 9042}, event.KindTopology},
		{&oldevents.StatusChangeEvent{Change: "DOWN", Host: net.ParseIP("127.0.10.1"), Port: 9042}, event.KindStatus},
	} {
		s := new(Core)
		sub, err := s.Subscribe(event.Filter{Capacity: 4})
		if err != nil {
			t.Fatal(err)
		}
		s.emitV2NodeEvent(tc.source, prev)
		got := <-sub.Events()
		if got.Kind != tc.kind || got.HostID != id {
			t.Errorf("%T: got %v %v, want %v %v", tc.source, got.Kind, got.HostID, tc.kind, id)
		}
		sub.Close()
		s.CloseV2Peripheral()
	}
	if got := eventHostID(addr, nil, prev); got != id {
		t.Errorf("eventHostID skipped a nil snapshot: %v", got)
	}
	if got := eventHostID(netip.MustParseAddrPort("127.0.10.2:9042"), prev); got != (cql.UUID{}) {
		t.Errorf("eventHostID of an unknown address: %v", got)
	}
}

// TestNodeEventHostIDTranslated checks that a node event finds its host by
// the address the server reports, behind an address translator, client
// routes or a Unix socket that give the host another connect address.
func TestNodeEventHostIDTranslated(t *testing.T) {
	t.Parallel()
	rpc := netip.MustParseAddrPort("127.0.10.1:9042")
	id, other, unix := cql.RandomUUID(), cql.RandomUUID(), cql.RandomUUID()
	m := routing.NewMetadataSnapshot(routing.SnapshotState{InternalHosts: []routing.HostSnapshot{
		// The translator maps the other host to this host's server address.
		{Address: rpc, RPCAddress: netip.MustParseAddrPort("127.0.10.9:9042"), HostID: other},
		{Address: netip.MustParseAddrPort("10.1.0.1:19042"), RPCAddress: rpc, BroadcastAddress: netip.MustParseAddr("127.0.20.1"), HostID: id},
		{RPCAddress: netip.MustParseAddrPort("127.0.10.3:9042"), HostID: unix},
	}})

	s := new(Core)
	defer s.CloseV2Peripheral()
	sub, err := s.Subscribe(event.Filter{Capacity: 4})
	if err != nil {
		t.Fatal(err)
	}
	s.emitV2NodeEvent(&oldevents.StatusChangeEvent{Change: "UP", Host: net.ParseIP("127.0.10.1"), Port: 9042}, m)
	if got := <-sub.Events(); got.HostID != id || got.Address != rpc {
		t.Errorf("translated host: got %v at %v, want %v at %v", got.HostID, got.Address, id, rpc)
	}
	for _, tc := range []struct {
		addr string
		want cql.UUID
	}{
		{"127.0.10.1:9042", id},
		// Another port, as a node with a separate CQL port may report.
		{"127.0.10.1:9142", id},
		{"127.0.20.1:9042", id},
		{"127.0.10.3:9042", unix},
		{"10.1.0.1:19042", cql.UUID{}},
	} {
		if got := eventHostID(netip.MustParseAddrPort(tc.addr), m); got != tc.want {
			t.Errorf("eventHostID(%s) = %v, want %v", tc.addr, got, tc.want)
		}
	}

	public := m.Public()
	for _, tc := range []struct {
		addr string
		want cql.UUID
	}{
		// Address wins over another host's RPCAddress.
		{"127.0.10.1", other},
		{"10.1.0.1", id},
		{"127.0.20.1", id},
		{"127.0.10.3", unix},
		{"::ffff:127.0.10.3", unix},
	} {
		h, ok := public.HostByAddr(netip.MustParseAddr(tc.addr))
		if !ok || h.HostID != tc.want {
			t.Errorf("HostByAddr(%s) = %v %v, want %v", tc.addr, h.HostID, ok, tc.want)
		}
	}
	if _, ok := public.HostByAddr(netip.MustParseAddr("127.0.99.1")); ok {
		t.Error("HostByAddr of an unknown address reported a host")
	}
}
