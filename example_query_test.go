// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql_test

import (
	"context"
	"fmt"
	"log"

	gocql "github.com/scylladb/gocql/v2"
	"github.com/scylladb/gocql/v2/config"
	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/execopt"
)

func exampleQuerySession(ctx context.Context) *gocql.Session {
	cfg, err := config.New(config.ScyllaV4, "localhost:9042").Build()
	if err != nil {
		log.Fatal(err)
	}
	session, err := gocql.Connect(ctx, cfg)
	if err != nil {
		log.Fatal(err)
	}
	return session
}

// ExampleQuery_Select, assuming example.users(id int PRIMARY KEY, name text,
// email text), builds queries from raw CQL whose verb declares the statement:
// Select an ordinary read, Insert, Update and Delete an ordinary write, and
// Conditional on any of them a lightweight transaction. The driver trusts the
// declaration and scans only the first word of the text. Build prepares the
// statement once, and what it returns is immutable and safe to share.
func ExampleQuery_Select() {
	ctx := context.Background()
	session := exampleQuerySession(ctx)
	defer session.Close()
	q := session.Query()

	getUser, err := q.Select("SELECT name, email FROM example.users WHERE id = ?").Build(ctx)
	if err != nil {
		log.Fatal(err)
	}
	row, found, _, err := getUser.One(ctx, cql.IntValue(42))
	if err != nil {
		log.Fatal(err)
	}
	if found {
		name, _ := row.Get("name")
		fmt.Println(name)
	}

	// Returns reads one scalar column instead of a cql.DynamicRow.
	nameOf, err := q.Select("SELECT name FROM example.users WHERE id = ?").Returns[string]().Build(ctx)
	if err != nil {
		log.Fatal(err)
	}
	name, found, _, err := nameOf.One(ctx, cql.IntValue(42))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(found, name)

	// Status runs the read and returns only its result.
	check, err := q.Select("SELECT id FROM example.users WHERE id = ?").PageSize(1).Build(ctx)
	if err != nil {
		log.Fatal(err)
	}
	if _, err := check.Status(ctx, cql.IntValue(42)); err != nil {
		log.Fatal(err)
	}

	put, err := q.Insert("INSERT INTO example.users (id, name) VALUES (?, ?)").Build(ctx)
	if err != nil {
		log.Fatal(err)
	}
	if _, err := put.Execute(ctx, cql.IntValue(42), cql.TextValue("Ada")); err != nil {
		log.Fatal(err)
	}

	create, err := q.Insert("INSERT INTO example.users (id, name) VALUES (?, ?) IF NOT EXISTS").ReturnsApplied[cql.EmptyRow]().Build(ctx)
	if err != nil {
		log.Fatal(err)
	}
	result, _, err := create.Execute(ctx, cql.IntValue(42), cql.TextValue("Ada"))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(result.Applied) // cql.EmptyRow reads [applied] alone: use cql.DynamicRow or a struct for the existing row
}

// ExampleUpdateBuilder_AsCounterUpdate, assuming example.counters(id int
// PRIMARY KEY, hits counter), declares a counter update. The driver finds a
// counter column among a prepared statement's bind markers and checks the
// declaration against it at Build; an unprepared statement has none, so the
// declaration is what tells it. A counter update is sent with no client
// timestamp, is not idempotent by default and, as a batch member, belongs in a
// cql.CounterBatch.
func ExampleUpdateBuilder_AsCounterUpdate() {
	ctx := context.Background()
	session := exampleQuerySession(ctx)
	defer session.Close()

	bump := session.Query().Update("UPDATE example.counters SET hits = hits + ? WHERE id = ?").AsCounterUpdate()
	prepared, err := bump.Build(ctx)
	if err != nil {
		log.Fatal(err)
	}
	if _, err := prepared.Execute(ctx, cql.BigIntValue(1), cql.IntValue(42)); err != nil {
		log.Fatal(err)
	}
	unprepared, err := bump.Unprepared().Build(ctx)
	if err != nil {
		log.Fatal(err)
	}
	if _, err := unprepared.Execute(ctx, cql.BigIntValue(1), cql.IntValue(42)); err != nil {
		log.Fatal(err)
	}
}

// ExampleQuery_Do runs statements the verbs do not cover. Create, Alter, Drop
// and Truncate build DDL, sent unprepared with an unknown kind; Describe reads
// rows; Raw and Do take any text but USE and return a Response, whose rows, if
// any, are dynamic. The session waits for schema agreement after DDL when
// configured to.
func ExampleQuery_Do() {
	ctx := context.Background()
	session := exampleQuerySession(ctx)
	defer session.Close()
	q := session.Query()

	alter, err := q.Alter("ALTER TABLE example.users ADD phone text").
		Options(execopt.Options{Idempotent: cql.Some(false)}).Build(ctx)
	if err != nil {
		log.Fatal(err)
	}
	if _, err := alter.Execute(ctx); err != nil {
		log.Fatal(err)
	}

	describe, err := q.Describe("DESCRIBE KEYSPACE example").Build(ctx)
	if err != nil {
		log.Fatal(err)
	}
	for row, err := range describe.All(ctx) {
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(row.Columns().Len())
	}

	resp, err := q.Do(ctx, "SELECT name FROM example.users WHERE id = ?", cql.IntValue(42))
	if err != nil {
		log.Fatal(err)
	}
	if resp.Kind() == gocql.ResponseRows {
		for row, err := range resp.All() {
			if err != nil {
				log.Fatal(err)
			}
			name, _ := row.Get("name")
			fmt.Println(name)
		}
	} else {
		resp.Close()
	}
}

// ExampleSelectBuilder_Args1 types the arguments of a built query: Build checks
// their count and types once, and the calls take them without cql.Value.
func ExampleSelectBuilder_Args1() {
	ctx := context.Background()
	session := exampleQuerySession(ctx)
	defer session.Close()
	q := session.Query()

	put, err := q.Insert("INSERT INTO example.users (id, name) VALUES (?, ?)").Args2[int32, string]().Build(ctx)
	if err != nil {
		log.Fatal(err)
	}
	if _, err := put.Execute(ctx, 42, "Ada"); err != nil {
		log.Fatal(err)
	}
	byID, err := q.Select("SELECT name FROM example.users WHERE id = ?").Args1[int32]().Returns[string]().Build(ctx)
	if err != nil {
		log.Fatal(err)
	}
	name, found, _, err := byID.One(ctx, 42)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(found, name)

	var batch gocql.Batch
	if err := put.AddTo(&batch, 43, "Grace"); err != nil {
		log.Fatal(err)
	}
}

// ExampleQuery_Batch builds a batch of writes. A batch of ordinary writes
// returns a cql.Result; one with a conditional member is built with
// ReturnsApplied and returns its rows, which report whether it applied.
func ExampleQuery_Batch() {
	ctx := context.Background()
	cfg, err := config.New(config.ScyllaV4, "localhost:9042").Build()
	if err != nil {
		log.Fatal(err)
	}
	session, err := gocql.Connect(ctx, cfg)
	if err != nil {
		log.Fatal(err)
	}
	defer session.Close()
	q := session.Query()
	put, err := q.Insert("INSERT INTO example.users (id, name) VALUES (?, ?)").Build(ctx)
	if err != nil {
		log.Fatal(err)
	}
	// One argument list for each member, in the order they were added.
	plain, err := q.Batch().Add(put, put).Build(ctx)
	if err != nil {
		log.Fatal(err)
	}
	if _, err := plain.Execute(ctx,
		[]cql.Value{cql.IntValue(1), cql.TextValue("Ada")},
		[]cql.Value{cql.IntValue(2), cql.TextValue("Grace")}); err != nil {
		log.Fatal(err)
	}

	claim, err := q.Insert("INSERT INTO example.users (id, name) VALUES (?, ?) IF NOT EXISTS").
		ReturnsApplied[cql.EmptyRow]().Build(ctx)
	if err != nil {
		log.Fatal(err)
	}
	// R is cql.EmptyRow or cql.DynamicRow: ScyllaDB and Cassandra return
	// different rows for a conditional batch, so the existing rows' columns are
	// not known in advance.
	conditional, err := q.Batch().Add(claim, claim).ReturnsApplied[cql.EmptyRow]().Build(ctx)
	if err != nil {
		log.Fatal(err)
	}
	rows, _, err := conditional.Execute(ctx,
		[]cql.Value{cql.IntValue(3), cql.TextValue("Alan")},
		[]cql.Value{cql.IntValue(4), cql.TextValue("Edsger")})
	if err != nil {
		log.Fatal(err)
	}
	defer rows.Close()
	applied, err := rows.Applied()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(applied)
}
