// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql_test

import (
	"context"
	"fmt"
	"log"
	"time"

	gocql "github.com/scylladb/gocql/v2"
	"github.com/scylladb/gocql/v2/config"
	"github.com/scylladb/gocql/v2/event"
	"github.com/scylladb/gocql/v2/metadata"
)

// A caller waits for a schema change with WaitMetadata, which subscribes
// before its first check, so that no change falls between the check and the
// wait, and checks the current metadata again on each event. The session
// publishes the metadata of a change before it delivers the change's event,
// unless the event is Incomplete.
//
// By default a schema change statement returns only once the metadata shows
// the change, so there would be nothing to wait for; this session sets
// SchemaChangeWaitNone, as one that lets schema changes return at once
// does, and waits for the change instead. Code that waits for a change made
// by another client waits the same way. Without the automatic wait, a DDL
// that depends on an earlier one, as CREATE TABLE depends on its keyspace,
// waits for schema agreement first: the next statement may reach a node that
// has not seen the keyspace yet.
func ExampleSession_WaitMetadata() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cfg, err := config.New(config.ScyllaV4, "localhost:9042").
		WithSchemaChange(config.SchemaChange{Wait: config.SchemaChangeWaitNone}).
		Build()
	if err != nil {
		log.Fatal(err)
	}
	session, err := gocql.Connect(ctx, cfg)
	if err != nil {
		log.Fatal(err)
	}
	defer session.Close()

	for _, stmt := range []string{
		"CREATE KEYSPACE IF NOT EXISTS app WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}",
		"CREATE TABLE IF NOT EXISTS app.events (id int PRIMARY KEY, body text)",
	} {
		if _, err := session.UnpreparedCommand(ctx, stmt); err != nil {
			log.Fatal(err)
		}
		if _, err := session.AwaitSchemaAgreement(ctx); err != nil {
			log.Fatal(err)
		}
	}

	m, err := session.WaitMetadata(ctx, func(m *metadata.Snapshot) bool {
		_, ok := m.Table("app", "events")
		return ok
	})
	if err != nil {
		log.Fatal(err)
	}
	table, _ := m.Table("app", "events")
	fmt.Println(table.Keyspace+"."+table.Name, len(table.Columns), "columns")
}

// A watcher of host reachability subscribes to Pool events: the session
// raises ChangePoolDown when it marks a host down, whether a server's DOWN
// status event or the host's own connections made it do so, and ChangePoolUp
// when the host's pool connects again. The event carries the host's ID,
// address, datacenter and rack, so no metadata lookup is needed, even for a
// host the cluster has since removed, which no later snapshot holds.
func ExampleSession_Subscribe_nodeDown() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cfg, err := config.New(config.ScyllaV4, "localhost:9042").Build()
	if err != nil {
		log.Fatal(err)
	}
	session, err := gocql.Connect(ctx, cfg)
	if err != nil {
		log.Fatal(err)
	}
	defer session.Close()

	sub, err := session.Subscribe(event.Filter{Kinds: []event.Kind{event.KindPool}})
	if err != nil {
		log.Fatal(err)
	}
	defer sub.Close()
	// All ends when ctx ends or the subscription closes, as it does when the
	// session shuts down; Err tells which.
	for e := range sub.All(ctx) {
		if e.Kind != event.KindPool {
			// An Overflow event: read the hosts' state from the metadata.
			for _, h := range session.Metadata().Hosts() {
				fmt.Println(h.HostID, h.Datacenter, "up:", h.Up)
			}
			continue
		}
		fmt.Println(e.Change, e.HostID, e.Address, e.Datacenter, e.Rack)
	}
	if err := sub.Err(); err != nil {
		fmt.Println("session closed:", err)
	}
}
