/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
/*
 * Content before git sha 34fdeebefcbf183ed7f916f931aa0586fdaa1b40
 * Copyright (c) 2016, The Gocql authors,
 * provided under the BSD-3-Clause License.
 * See the NOTICE file distributed with this work for additional information.
 */

package gocql_test

import (
	"context"
	"fmt"

	gocql "github.com/scylladb/gocql/v2"
	"github.com/scylladb/gocql/v2/config"
	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/execopt"

	"log"
)

func Example() {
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
	type tweet struct {
		ID             cql.UUID
		Timeline, Text string
	}
	// ParamsOf and RowOf map the struct's fields by column name.
	insertPrepared, err := session.Prepare(ctx, cql.Write("INSERT INTO tweet (id,timeline,text) VALUES (?,?,?)",
		cql.ParamsOf[tweet]()))
	if err != nil {
		log.Fatal(err)
	}
	if _, err := insertPrepared.Exec(ctx, tweet{cql.UUID(cql.NewTimeUUID()), "me", "hello world"}, execopt.CompiledOptions{}); err != nil {
		log.Fatal(err)
	}
	selectTweetsPrepared, err := session.Prepare(ctx, cql.Select("SELECT id,timeline,text FROM tweet WHERE timeline = ?",
		cql.OneParamOf[string](), cql.RowOf[tweet]()))
	if err != nil {
		log.Fatal(err)
	}
	var row tweet
	_, err = selectTweetsPrepared.Each(ctx, "me", &row, func(row *tweet) error {
		fmt.Println(row.ID, row.Text)
		return nil
	}, execopt.CompiledOptions{})
	if err != nil {
		log.Fatal(err)
	}
}
