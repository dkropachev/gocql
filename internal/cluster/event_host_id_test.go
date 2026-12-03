// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cluster

import (
	"errors"
	"net"
	"net/netip"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/event"
	"github.com/scylladb/gocql/v2/internal/endpoint"
	oldevents "github.com/scylladb/gocql/v2/internal/events"
	"github.com/scylladb/gocql/v2/internal/routing"
)

// eventHostID returns the ID of eventHost's host, or the zero UUID.
func eventHostID(addr netip.AddrPort, snapshots ...*routing.MetadataSnapshot) cql.UUID {
	h, _ := eventHost(addr, snapshots...)
	return h.HostID
}

// TestNodeEventHostID checks that a node event carries the node's host ID,
// datacenter and rack: from the current snapshot, or, for a REMOVED_NODE the
// ring refresh has already dropped, from the snapshot before it.
func TestNodeEventHostID(t *testing.T) {
	t.Parallel()
	addr := netip.MustParseAddrPort("127.0.10.1:9042")
	id := cql.NewRandomUUID()
	prev := routing.NewMetadataSnapshot(routing.SnapshotState{InternalHosts: []routing.HostSnapshot{{AddrPort: addr, RPCAddress: addr, HostID: id, Datacenter: "dc1", Rack: "r1"}}})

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
		s.emitV2NodeEvent(tc.source, prev, false, 0)
		got := <-sub.Events()
		if got.Kind != tc.kind || got.HostID != id || got.Datacenter != "dc1" || got.Rack != "r1" {
			t.Errorf("%T: got %v %v in %s/%s, want %v %v in dc1/r1", tc.source, got.Kind, got.HostID, got.Datacenter, got.Rack, tc.kind, id)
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
	id, other, unix := cql.NewRandomUUID(), cql.NewRandomUUID(), cql.NewRandomUUID()
	m := routing.NewMetadataSnapshot(routing.SnapshotState{InternalHosts: []routing.HostSnapshot{
		// The translator maps the other host to this host's server address.
		{AddrPort: rpc, RPCAddress: netip.MustParseAddrPort("127.0.10.9:9042"), HostID: other},
		{Address: "10.1.0.1:19042", AddrPort: netip.MustParseAddrPort("10.1.0.1:19042"), RPCAddress: rpc, BroadcastAddress: netip.MustParseAddr("127.0.20.1"), HostID: id},
		{RPCAddress: netip.MustParseAddrPort("127.0.10.3:9042"), HostID: unix},
	}})

	s := new(Core)
	defer s.CloseV2Peripheral()
	sub, err := s.Subscribe(event.Filter{Capacity: 4})
	if err != nil {
		t.Fatal(err)
	}
	s.emitV2NodeEvent(&oldevents.StatusChangeEvent{Change: "UP", Host: net.ParseIP("127.0.10.1"), Port: 9042}, m, false, 0)
	// The event names the node as the snapshot holds it, at the address
	// the driver connects to, and keeps the server's address apart.
	if got := <-sub.Events(); got.HostID != id || got.ServerAddress != rpc || got.Address != "10.1.0.1:19042" || got.AddrPort != netip.MustParseAddrPort("10.1.0.1:19042") {
		t.Errorf("translated host: got %v at %q (server %v), want %v at 10.1.0.1:19042 (server %v)", got.HostID, got.Address, got.ServerAddress, id, rpc)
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
		h, ok := public.HostByAddr(netip.AddrPortFrom(netip.MustParseAddr(tc.addr), 0))
		if !ok || h.HostID != tc.want {
			t.Errorf("HostByAddr(%s) = %v %v, want %v", tc.addr, h.HostID, ok, tc.want)
		}
	}
	if _, ok := public.HostByAddr(netip.MustParseAddrPort("127.0.99.1:0")); ok {
		t.Error("HostByAddr of an unknown address reported a host")
	}
}

// TestPoolEventLocation checks that a Pool event carries its host's
// datacenter and rack.
func TestPoolEventLocation(t *testing.T) {
	t.Parallel()
	s := new(Core)
	defer s.CloseV2Peripheral()
	sub, err := s.Subscribe(event.Filter{Capacity: 4})
	if err != nil {
		t.Fatal(err)
	}
	host := endpoint.HostInfoBuilder{HostId: cql.NewRandomUUID().String(), DataCenter: "dc2", Rack: "r3", ConnectAddress: net.ParseIP("127.0.10.5"), Port: 9042}.Build()
	s.publishPoolEvent(event.ChangePoolDown, &host)
	if got := <-sub.Events(); got.Kind != event.KindPool || got.Datacenter != "dc2" || got.Rack != "r3" {
		t.Errorf("Pool event = %+v, want dc2/r3", got)
	}
}

// TestSubscribeKeyspaceName checks that Subscribe takes a keyspace's
// internal name and rejects one no keyspace can have, such as a quoted
// identifier.
func TestSubscribeKeyspaceName(t *testing.T) {
	t.Parallel()
	s := new(Core)
	defer s.CloseV2Peripheral()
	for _, name := range []string{"", "app", "MyApp", "app_2"} {
		sub, err := s.Subscribe(event.Filter{Keyspace: name})
		if err != nil {
			t.Errorf("Keyspace %q: %v", name, err)
			continue
		}
		sub.Close()
	}
	for _, name := range []string{`"MyApp"`, "app.events", "my-app", "app "} {
		if _, err := s.Subscribe(event.Filter{Keyspace: name}); !errors.As(err, new(*cql.ValidationError)) {
			t.Errorf("Keyspace %q: %v, want a ValidationError", name, err)
		}
	}
}
