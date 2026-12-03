// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package event_test

import (
	"net/netip"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/event"
	"github.com/scylladb/gocql/v2/metadata"
)

func TestEventString(t *testing.T) {
	t.Parallel()
	host := cql.MustParseUUID("9f3b8cab-d382-4c16-9c4c-07283f206bbc")
	for want, e := range map[string]event.Event{
		"unknown gen=0":                                                                                   {},
		"schema UPDATED TABLE app.events gen=42":                                                          {Kind: event.KindSchema, Change: event.ChangeUpdated, ObjectKind: metadata.ObjectTable, Keyspace: "app", Object: "events", Generation: 42},
		"schema CREATED KEYSPACE app gen=1 incomplete":                                                    {Kind: event.KindSchema, Change: event.ChangeCreated, ObjectKind: metadata.ObjectKeyspace, Keyspace: "app", Generation: 1, Incomplete: true},
		"schema DROPPED FUNCTION app.f(int,text) gen=3":                                                   {Kind: event.KindSchema, Change: event.ChangeDropped, ObjectKind: metadata.ObjectFunction, Keyspace: "app", Object: "f", ArgumentTypes: []string{"int", "text"}, Generation: 3},
		"schema CREATED FUNCTION app.now() gen=3":                                                         {Kind: event.KindSchema, Change: event.ChangeCreated, ObjectKind: metadata.ObjectFunction, Keyspace: "app", Object: "now", Generation: 3},
		"pool POOL_DOWN 10.0.0.1:9042 host=9f3b8cab-d382-4c16-9c4c-07283f206bbc gen=7":                    {Kind: event.KindPool, Change: event.ChangePoolDown, Address: "10.0.0.1:9042", AddrPort: netip.MustParseAddrPort("10.0.0.1:9042"), HostID: host, Generation: 7},
		"status DOWN 10.1.0.1:19042 server=10.0.0.5:9042 host=9f3b8cab-d382-4c16-9c4c-07283f206bbc gen=4": {Kind: event.KindStatus, Change: event.ChangeDown, Address: "10.1.0.1:19042", AddrPort: netip.MustParseAddrPort("10.1.0.1:19042"), ServerAddress: netip.MustParseAddrPort("10.0.0.5:9042"), HostID: host, Generation: 4},
		"status UP server=10.0.0.6:9042 gen=5":                                                            {Kind: event.KindStatus, Change: event.ChangeUp, ServerAddress: netip.MustParseAddrPort("10.0.0.6:9042"), Generation: 5},
		"client_route ROUTES_UPDATED hosts=9f3b8cab-d382-4c16-9c4c-07283f206bbc connections=a,b gen=2":    {Kind: event.KindClientRoute, Change: event.ChangeRoutesUpdated, RouteHostIDs: []cql.UUID{host}, RouteConnectionIDs: []string{"a", "b"}, Generation: 2},
		"overflow RESYNC gen=9":                                                                           {Kind: event.KindOverflow, Change: event.ChangeResync, Generation: 9},
	} {
		if got := e.String(); got != want {
			t.Errorf("String() = %q, want %q", got, want)
		}
	}
}

// TestZeroSubscription checks that a nil or zero Subscription is closed:
// All ends at once and Err is nil.
func TestZeroSubscription(t *testing.T) {
	for _, sub := range []*event.Subscription{nil, {}} {
		for range sub.All(t.Context()) {
			t.Fatal("a closed subscription yielded an event")
		}
		if err := sub.Err(); err != nil {
			t.Fatalf("Err = %v, want nil", err)
		}
	}
}
