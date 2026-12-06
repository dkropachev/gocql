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

// ExampleSession_Prepare, assuming example.users(id int PRIMARY KEY, name
// text), prepares a statement once and shares the handle: it
// is safe for concurrent use and needs no Close.
func ExampleSession_Prepare() {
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
	// Go infers the statement's type arguments from its codecs, and Prepare
	// validates the codecs against the server's metadata.
	byID, err := session.Prepare(ctx, cql.Select("SELECT name FROM example.users WHERE id = ?",
		cql.OneParamOf[int32](), cql.OneColumnOf[string]()))
	if err != nil {
		log.Fatal(err)
	}
	var name string
	found, _, err := byID.One(ctx, 42, &name, execopt.CompiledOptions{})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(found, name)
}

// ExamplePrepared_One reads one row into caller storage. The row stays valid
// after One returns.
func ExamplePrepared_One() {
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
	byID, err := session.Prepare(ctx, cql.Select("SELECT name FROM example.users WHERE id = ?",
		cql.OneParamOf[int32](), cql.OneColumnOf[string]()))
	if err != nil {
		log.Fatal(err)
	}
	var name string
	found, result, err := byID.One(ctx, 42, &name, execopt.CompiledOptions{})
	if err != nil {
		log.Fatal(err)
	}
	if !found {
		fmt.Println("no such user")
		return
	}
	fmt.Println(name, result.Attempts)
}

// ExamplePrepared_All ranges over every row, page by page. Each yielded row
// is valid until the next iteration, and an error is yielded once.
func ExamplePrepared_All() {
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
	all, err := session.Prepare(ctx, cql.Select("SELECT name FROM example.users",
		cql.NoParams, cql.OneColumnOf[string]()))
	if err != nil {
		log.Fatal(err)
	}
	var name string
	for row, err := range all.All(ctx, cql.NoParams, &name, execopt.CompiledOptions{}) {
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(*row)
	}
}

// ExamplePrepared_Exec runs a statement that returns no rows.
func ExamplePrepared_Exec() {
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
	type user struct {
		Name string
		ID   int32
	}
	insert, err := session.Prepare(ctx, cql.Write("INSERT INTO example.users (id, name) VALUES (?, ?)",
		cql.ParamsOf[user]()))
	if err != nil {
		log.Fatal(err)
	}
	if _, err := insert.Exec(ctx, user{ID: 42, Name: "Ada"}, execopt.CompiledOptions{}); err != nil {
		log.Fatal(err)
	}
}
