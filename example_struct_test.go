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

// Tweet maps to example.tweet by column name. Running
//
//	//go:generate go run github.com/scylladb/gocql/v2/cmd/cqlgen -type=Tweet
//
// next to it generates a mapping that ParamsOf and RowOf use instead of
// deriving each field's codec (the tags are still read once); the call
// sites stay the same.
type Tweet struct {
	ID       cql.UUID `cql:"id"`
	Timeline string   `cql:"timeline"`
	Text     string   `cql:"text"`
	Cached   bool     `cql:"-"`
}

var (
	tweetParams = cql.ParamsOf[Tweet]()
	tweetRow    = cql.RowOf[Tweet]()
)

func ExampleParamsOf() {
	// Assumes example.tweet(timeline text, id uuid, text text, PRIMARY KEY(timeline,id)).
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

	// A prepared statement is shared by every goroutine; Exec, One and Each run
	// it once with nothing to close.
	insert, err := session.Prepare(ctx, cql.Write("INSERT INTO tweet (timeline, id, text) VALUES (?, ?, ?)", tweetParams))
	if err != nil {
		log.Fatal(err)
	}
	if _, err := insert.Exec(ctx, Tweet{ID: cql.UUID(cql.NewTimeUUID()), Timeline: "me", Text: "hello world"}, execopt.CompiledOptions{}); err != nil {
		log.Fatal(err)
	}

	selectTweets, err := session.Prepare(ctx, cql.Select("SELECT id, timeline, text FROM tweet WHERE timeline = ?", cql.OneParam(cql.StringCodec), tweetRow))
	if err != nil {
		log.Fatal(err)
	}
	var row Tweet
	_, err = selectTweets.Each(ctx, "me", &row, func(row *Tweet) error {
		fmt.Println(row.ID, row.Text)
		return nil
	}, execopt.CompiledOptions{})
	if err != nil {
		log.Fatal(err)
	}
}

// ExamplePrepared_Worker shows a goroutine that runs one statement many times.
// Its Worker keeps parameter buffers and resolved options across executions;
// the goroutine owns it and closes it when done. Close returns at once;
// pending writes drain in the background, and Session.Close joins them.
func ExamplePrepared_Worker() {
	// Assumes example.tweet(timeline text, id uuid, text text, PRIMARY KEY(timeline,id)).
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

	// The same struct binds a statement that uses a subset of its columns.
	edit, err := session.Prepare(ctx, cql.Write("UPDATE tweet SET text = ? WHERE timeline = ? AND id = ?", tweetParams))
	if err != nil {
		log.Fatal(err)
	}

	edits := make(chan Tweet)
	go func() {
		defer close(edits)
		for _, text := range []string{"first", "second", "third"} {
			edits <- Tweet{ID: cql.UUID(cql.NewTimeUUID()), Timeline: "me", Text: text}
		}
	}()

	worker, err := edit.Worker()
	if err != nil {
		log.Fatal(err)
	}
	defer worker.Close()
	for tweet := range edits {
		if _, err := worker.Exec(ctx, tweet); err != nil {
			log.Print(err)
		}
	}
}
