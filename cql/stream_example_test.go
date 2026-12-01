// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql_test

import (
	"fmt"

	"github.com/scylladb/gocql/v2/cql"
)

type download struct {
	Payload []byte
	Name    []byte `cql:"name,stream=TextBytes"`
	Pieces  [][]byte
	ID      int32
}

// StreamRowOf maps a struct by column name, as RowOf does, with the
// streaming decoders, which reuse the struct's []byte and slice storage
// from row to row; a []byte field decodes a blob unless tagged stream=TextBytes.
// Compile checks the mapping against the result metadata, as
// Session.PrepareStream does.
func ExampleStreamRowOf() {
	downloads := cql.StreamRowOf[download]()
	_ = cql.StreamSelect("SELECT id, name, payload, pieces FROM app.downloads", cql.NoParams, downloads)

	_, err := downloads.Compile(cql.NewColumns(
		cql.ColumnSpec{Name: "id", Type: cql.IntType},
		cql.ColumnSpec{Name: "name", Type: cql.TextType},
		cql.ColumnSpec{Name: "payload", Type: cql.BlobType},
		cql.ColumnSpec{Name: "pieces", Type: cql.ListType(cql.BlobType)},
	))
	fmt.Println(err)
	// Output: <nil>
}

// StreamRowWithReset maps columns by hand, calling reset before each row
// to clear state the fields do not map; every column needs a field.
func ExampleStreamRowWithReset() {
	decoder := cql.StreamRowWithReset(func(r *download) { r.Name = r.Name[:0] },
		cql.StreamColumn("id", cql.StreamInt32, func(r *download) *int32 { return &r.ID }),
		cql.StreamColumn("payload", cql.StreamByteSlice, func(r *download) *[]byte { return &r.Payload }),
		cql.StreamColumn("pieces", cql.StreamList(cql.StreamByteSlice), func(r *download) *[][]byte { return &r.Pieces }),
	)
	_, err := decoder.Compile(cql.NewColumns(
		cql.ColumnSpec{Name: "id", Type: cql.IntType},
		cql.ColumnSpec{Name: "payload", Type: cql.BlobType},
		cql.ColumnSpec{Name: "pieces", Type: cql.ListType(cql.BlobType)},
	))
	fmt.Println(err)
	// Output: <nil>
}
