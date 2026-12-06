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

// ExampleCollect reads every row of a partition into a slice. All is given a
// nil destination, so each row is an owned copy that the slice may keep.
func ExampleCollect() {
	// Assumes example.batches(pk int, ck int, description text, PRIMARY KEY(pk, ck)).
	ctx := context.Background()
	cfg, err := config.New(config.ScyllaV4, "localhost:9042").WithKeyspace("example").Build()
	if err != nil {
		log.Fatal(err)
	}
	session, err := gocql.Connect(ctx, cfg)
	if err != nil {
		log.Fatal(err)
	}
	defer session.Close()
	type item struct {
		CK          int32  `cql:"ck"`
		Description string `cql:"description"`
	}
	partition, err := session.Prepare(ctx, cql.Select("SELECT ck, description FROM example.batches WHERE pk = ?",
		cql.OneParam(cql.Int32Codec), cql.RowOf[item]()))
	if err != nil {
		log.Fatal(err)
	}
	items, err := gocql.Collect(partition.All(ctx, 1, nil, execopt.CompiledOptions{}))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(len(items), "items")
	for _, it := range items {
		fmt.Println(it.CK, it.Description)
	}
}
