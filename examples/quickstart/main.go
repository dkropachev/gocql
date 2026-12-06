// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

// Command quickstart is the shortest complete program: it connects, creates a
// keyspace and table, prepares an insert and a select, and runs them with
// Exec, One, Each and All.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"strings"

	"github.com/scylladb/gocql/v2"
	"github.com/scylladb/gocql/v2/config"
	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/execopt"
)

// User maps a row of quickstart.users by column name: ParamsOf binds its
// fields and RowOf decodes into them.
type User struct {
	Name  string
	Email string
	ID    int32
}

func main() {
	hosts := flag.String("hosts", "127.0.0.1:9042", "comma-separated native endpoints")
	flag.Parse()
	if err := run(context.Background(), strings.Split(*hosts, ",")); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, hosts []string) error {
	cfg, err := config.New(config.ScyllaV4, hosts...).Build()
	if err != nil {
		return err
	}
	session, err := gocql.Connect(ctx, cfg)
	if err != nil {
		return err
	}
	// Close returns at once; Wait joins the connections and callbacks.
	defer func() { _ = session.Wait(ctx) }()
	defer session.Close()

	for _, ddl := range []string{
		"CREATE KEYSPACE IF NOT EXISTS quickstart WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}",
		"CREATE TABLE IF NOT EXISTS quickstart.users (id int PRIMARY KEY, name text, email text)",
	} {
		if _, err := session.UnpreparedCommand(ctx, ddl, execopt.CompiledOptions{}); err != nil {
			return err
		}
	}

	insert, err := session.Prepare(ctx, cql.Write(
		"INSERT INTO quickstart.users (id, name, email) VALUES (?, ?, ?)", cql.ParamsOf[User]()))
	if err != nil {
		return err
	}
	for _, u := range []User{{ID: 1, Name: "Ada", Email: "ada@example.com"}, {ID: 2, Name: "Grace", Email: "grace@example.com"}} {
		if _, err := insert.Exec(ctx, u, execopt.CompiledOptions{}); err != nil {
			return err
		}
	}

	byID, err := session.Prepare(ctx, cql.Select(
		"SELECT id, name, email FROM quickstart.users WHERE id = ?", cql.OneParamOf[int32](), cql.RowOf[User]()))
	if err != nil {
		return err
	}
	var user User
	found, _, err := byID.One(ctx, 1, &user, execopt.CompiledOptions{})
	if err != nil {
		return err
	}
	fmt.Println("found:", found, user)

	all, err := session.Prepare(ctx, cql.Select(
		"SELECT id, name, email FROM quickstart.users", cql.NoParams, cql.RowOf[User]()))
	if err != nil {
		return err
	}
	if _, err := all.Each(ctx, cql.NoParams, &user, func(u *User) error {
		fmt.Println("each:", *u)
		return nil
	}, execopt.CompiledOptions{}); err != nil {
		return err
	}
	for u, err := range all.All(ctx, cql.NoParams, &user, execopt.CompiledOptions{}) {
		if err != nil {
			return err
		}
		fmt.Println("all:", u.Name)
	}
	return nil
}
