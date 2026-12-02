// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package metadata_test

import (
	"fmt"
	"log"
	"maps"
	"slices"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/metadata"
)

// A migration check compares a keyspace with the schema it should have, such
// as the same keyspace on another cluster: Snapshot.Keyspace of each
// session. SameSchema ignores the table IDs and schema versions, which
// differ between clusters, and compares the structure; Table.SameSchema
// finds the tables that differ, and ToCQL prints what the expected one is.
// ToCQL leaves the options a hand-built table does not set, such as
// gc_grace_seconds, to the server's defaults.
func ExampleKeyspace_SameSchema() {
	table := func(id byte, columns ...string) *metadata.Table {
		t := &metadata.Table{Keyspace: "app", Name: "events", ID: cql.UUID{id}, Version: cql.UUID{id}, Columns: map[string]*metadata.Column{}}
		for i, name := range columns {
			c := &metadata.Column{Keyspace: "app", Table: "events", Name: name, Type: "text", Kind: metadata.ColumnKindRegular}
			if i == 0 {
				c.Type, c.Kind = "int", metadata.ColumnKindPartitionKey
				t.PartitionKey = append(t.PartitionKey, c)
			}
			t.Columns[name] = c
			t.OrderedColumns = append(t.OrderedColumns, c)
		}
		return t
	}
	keyspace := func(t *metadata.Table) *metadata.Keyspace {
		return &metadata.Keyspace{
			Name:          "app",
			DurableWrites: true,
			Replication:   metadata.Replication{Class: "org.apache.cassandra.locator.NetworkTopologyStrategy", Options: map[string]string{"dc1": "3"}},
			Tables:        map[string]*metadata.Table{t.Name: t},
		}
	}
	expected := keyspace(table(1, "id", "body"))

	// The same schema on another cluster: other IDs and versions.
	other := keyspace(table(2, "id", "body"))
	fmt.Println("same schema:", expected.SameSchema(other), "equal:", expected.Equal(other))

	// A cluster that has not run the migration adding body.
	behind := keyspace(table(3, "id"))
	fmt.Println("same schema:", expected.SameSchema(behind))
	for _, name := range slices.Sorted(maps.Keys(expected.Tables)) {
		if expected.Tables[name].SameSchema(behind.Tables[name]) {
			continue
		}
		stmt, err := expected.Tables[name].ToCQL()
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println("differs:", name)
		fmt.Println(stmt)
	}
	// Output:
	// same schema: true equal: false
	// same schema: false
	// differs: events
	// CREATE TABLE app.events (
	//     id int PRIMARY KEY,
	//     body text
	// ) WITH comment = ''
	//     AND default_time_to_live = 0
	//     AND memtable_flush_period_in_ms = 0;
}

// A subscriber that receives event.ChangeSchemaRefreshed finds what changed
// with Diff: the keyspace of the snapshot it last read against that of a
// snapshot of the event's Generation or later.
func ExampleDiff() {
	before := &metadata.Keyspace{
		Name:   "app",
		Tables: map[string]*metadata.Table{"events": {Keyspace: "app", Name: "events", Options: metadata.TableOptions{Comment: "v1"}}},
	}
	after := &metadata.Keyspace{
		Name: "app",
		Tables: map[string]*metadata.Table{
			"events": {Keyspace: "app", Name: "events", Options: metadata.TableOptions{Comment: "v2"}},
			"audit":  {Keyspace: "app", Name: "audit"},
		},
	}
	for _, d := range metadata.Diff(before, after, metadata.DiffOptions{}) {
		fmt.Println(d.Op, d.ObjectKind, d.Object, d.Fields)
	}
	// Options changed by an operator are no schema change to this check.
	fmt.Println(len(metadata.Diff(before, after, metadata.DiffOptions{IgnoreOptions: true})))
	// Output:
	// CREATED TABLE audit []
	// CHANGED TABLE events [Options]
	// 1
}
