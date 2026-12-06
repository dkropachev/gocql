// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql_test

import (
	"context"
	"log"
	"time"

	gocql "github.com/scylladb/gocql/v2"
	"github.com/scylladb/gocql/v2/config"
	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/execopt"
)

// ExamplePrepared_Exec_writeTimestamp, assuming example.users(id int PRIMARY
// KEY, name text), sets the write timestamp of one statement with a
// USING TIMESTAMP marker bound like any other parameter. execopt.Options has no
// timestamp field, and Now, which sets the server's time for TTL and expiry,
// needs native protocol 5 and is not a write timestamp.
func ExamplePrepared_Exec_writeTimestamp() {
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
	// The named markers :id, :name and :ts bind the fields of the same
	// names; the cql tag names a field whose Go name differs from its marker.
	type write struct {
		Name string
		ID   int32
		TS   int64 `cql:"ts"` // microseconds since the Unix epoch
	}
	insert, err := session.Prepare(ctx, cql.Write(
		"INSERT INTO example.users (id, name) VALUES (:id, :name) USING TIMESTAMP :ts",
		cql.ParamsOf[write]()))
	if err != nil {
		log.Fatal(err)
	}
	w := write{ID: 42, Name: "Ada", TS: time.Now().UnixMicro()}
	if _, err := insert.Exec(ctx, w, execopt.CompiledOptions{}); err != nil {
		log.Fatal(err)
	}
}
