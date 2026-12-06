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

// ExampleSession_UnpreparedOne runs a typed select without preparing it. Its
// one positional parameter, a string, binds as text without WithBindMarkers:
// the driver infers each marker of a positional mapping (OneParam, OneParamOf,
// Params of ParamAt fields) from its Go type.
func ExampleSession_UnpreparedOne() {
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
	byName := cql.Select("SELECT replication FROM system_schema.keyspaces WHERE keyspace_name = ?",
		cql.OneParamOf[string](), cql.OneColumnOf[map[string]string]())
	var replication map[string]string
	found, _, err := session.UnpreparedOne(ctx, byName, "system", &replication, execopt.CompiledOptions{})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(found, replication["class"])
}

func ExampleSession_UnpreparedCommand() {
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
	// An occasional command needs no preparation, parameters or worker to close.
	_, err = session.UnpreparedCommand(ctx, "CREATE KEYSPACE IF NOT EXISTS app WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}", execopt.CompiledOptions{})
	if err != nil {
		log.Fatal(err)
	}
}
