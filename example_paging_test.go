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
	"log"

	gocql "github.com/scylladb/gocql/v2"
	"github.com/scylladb/gocql/v2/config"
	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/execopt"
)

// Example_paging fetches a table two rows at a time. Each RunPage call sends
// one request; the page's State resumes the next call, here through the
// Cursor string a web API could hand to its client once it authenticates it
// (see cql.PageState). An empty cursor decodes to the start state, and a
// complete one makes RunPage return an empty, complete page without a request.
func Example_paging() {
	ctx := context.Background()
	cfg, err := config.New(config.ScyllaV4, "localhost:9042").Build()
	if err != nil {
		log.Fatal(err)
	}
	s, err := gocql.Connect(ctx, cfg)
	if err != nil {
		log.Fatal(err)
	}
	defer s.Close()
	p, err := s.Prepare(ctx, cql.Select("SELECT id FROM example.itoa", cql.NoParams, cql.OneColumn(cql.Int32Codec)))
	if err != nil {
		log.Fatal(err)
	}
	twoRows := s.MustCompileOptions(execopt.Options{PageSize: cql.Some(2)})
	cursor := "" // empty: the first page
	for {
		state, err := cql.ParsePageState(cursor)
		if err != nil {
			log.Fatal(err)
		}
		page, err := p.RunPage(ctx, cql.NoParams, state, twoRows)
		if err != nil {
			log.Fatal(err)
		}
		// All closes the page when the loop ends; its State stays readable.
		for id, err := range page.All(nil) {
			if err != nil {
				log.Fatal(err)
			}
			fmt.Println(*id)
		}
		if page.State().Complete() {
			break
		}
		cursor = page.State().Cursor()
	}
}
