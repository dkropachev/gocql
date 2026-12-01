// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql_test

import (
	"errors"
	"fmt"
	"log"
	"strings"

	"github.com/scylladb/gocql/v2/cql"
)

// These examples run without a cluster: cql.DecodeRow decodes one row of
// values with a row decoder, through the path a query's result takes; an
// application passes the decoder to a statement, as each example's Select
// shows.

type user struct {
	ID    int64
	Name  string
	Email string
}

// RowOf maps a struct by column name: a field's column is its tag or its
// name in snake_case. A field the statement does not select, such as
// Email here, stays zero, while a selected column without a field fails
// at Prepare unless IgnoreUnknownFields is given.
func ExampleRowOf() {
	users := cql.RowOf[user]()
	_ = cql.Select("SELECT id, name FROM app.users WHERE id = ?", cql.OneParamOf[int64](), users)

	u, err := cql.DecodeRow(users,
		cql.ValueField{Name: "id", Value: cql.BigIntValue(7)},
		cql.ValueField{Name: "name", Value: cql.TextValue("Ann")})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("%d %s %q\n", u.ID, u.Name, u.Email)

	// RowOf never fails; Prepare compiles the decoder against the result.
	_, err = users.Compile(cql.NewColumns(
		cql.ColumnSpec{Name: "id", Type: cql.BigIntType},
		cql.ColumnSpec{Name: "nickname", Type: cql.TextType}))
	fmt.Println(err != nil && strings.Contains(err.Error(), "nickname"))
	// Output:
	// 7 Ann ""
	// true
}

// OneColumnOf decodes a one-column result into a value, with the codec
// its Go type derives, and reads a NULL the type cannot hold as its zero
// value, as a struct field of that type reads it; NullAsError makes the NULL
// an error instead.
func ExampleOneColumnOf() {
	names := cql.OneColumnOf[[]string]()
	_ = cql.Select("SELECT tags FROM app.posts WHERE id = ?", cql.OneParamOf[int64](), names)

	tags, err := cql.DecodeRow(names, cql.ValueField{Name: "tags",
		Value: cql.SetValue(cql.TextType, cql.TextValue("go"), cql.TextValue("cql"))})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(tags)

	nullViews := cql.ValueOf(cql.BigIntType, cql.MustCodecOf[*int64](), nil)
	if err := nullViews.Err(); err != nil {
		log.Fatal(err)
	}
	null := cql.ValueField{Name: "views", Value: nullViews}
	views, err := cql.DecodeRow(cql.OneColumnOf[int64](), null)
	fmt.Println(views, err)
	_, err = cql.DecodeRow(cql.OneColumnOf[int64](cql.NullAsError()), null)
	fmt.Println(errors.Is(err, cql.ErrNull))
	// Output:
	// [go cql]
	// 0 <nil>
	// true
}

type counts struct {
	Total, Distinct int64
}

// Row maps columns by hand, for full control: ColumnAt maps a column by
// position, which a result that repeats a column name needs, as both
// count(*) columns here are named count.
func ExampleRow() {
	rows := cql.Row(
		cql.ColumnAt(0, cql.Int64Codec, func(c *counts) *int64 { return &c.Total }),
		cql.ColumnAt(1, cql.Int64Codec, func(c *counts) *int64 { return &c.Distinct }),
	)
	_ = cql.Select("SELECT count(*), count(*) FROM app.events WHERE day = ?", cql.OneParamOf[cql.Date](), rows)

	_, err := rows.Compile(cql.NewColumns(
		cql.ColumnSpec{Name: "count", Type: cql.BigIntType},
		cql.ColumnSpec{Name: "count", Type: cql.BigIntType}))
	fmt.Println(err)
	c, err := cql.DecodeRow(rows,
		cql.ValueField{Name: "total", Value: cql.BigIntValue(10)},
		cql.ValueField{Name: "distinct", Value: cql.BigIntValue(4)})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(c.Total, c.Distinct)
	// Output:
	// <nil>
	// 10 4
}

// DynamicRows decodes rows whose columns are known only at run time, such
// as for an export: All iterates over the columns, and Map returns them as
// Go values by name, owning their storage, as v1's MapScan did.
func ExampleDynamicRows() {
	_ = cql.Select("SELECT * FROM app.users", cql.NoParams, cql.DynamicRows)

	row, err := cql.DecodeRow(cql.DynamicRows,
		cql.ValueField{Name: "id", Value: cql.BigIntValue(7)},
		cql.ValueField{Name: "name", Value: cql.TextValue("Ann")})
	if err != nil {
		log.Fatal(err)
	}
	for column, err := range row.All() {
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(column.Name, column.Value.Type(), column.Value)
	}
	m, err := row.Map()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(m)
	// Output:
	// id bigint 7
	// name text 'Ann'
	// map[id:7 name:Ann]
}

// PairRows splits a row between two decoders, the first taking its
// leading columns and the second the rest. One side must count its columns
// by position: here the first, a column the struct does not map; with the
// struct first, PairRows(RowOf[user](), OneColumnOf[int64]()), the column
// would be the last.
func ExamplePairRows() {
	rows := cql.PairRows(cql.OneColumnOf[int64](), cql.RowOf[user]())
	_ = cql.Select("SELECT writetime(email), id, name, email FROM app.users", cql.NoParams, rows)

	_, err := rows.Compile(cql.NewColumns(
		cql.ColumnSpec{Name: "writetime(email)", Type: cql.BigIntType},
		cql.ColumnSpec{Name: "id", Type: cql.BigIntType},
		cql.ColumnSpec{Name: "name", Type: cql.TextType},
		cql.ColumnSpec{Name: "email", Type: cql.TextType}))
	fmt.Println(err)
	p, err := cql.DecodeRow(rows,
		cql.ValueField{Name: "written", Value: cql.BigIntValue(1700000000000000)},
		cql.ValueField{Name: "id", Value: cql.BigIntValue(7)},
		cql.ValueField{Name: "name", Value: cql.TextValue("Ann")},
		cql.ValueField{Name: "email", Value: cql.TextValue("ann@example.com")})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(p.First, p.Second.Name, p.Second.Email)
	// Output:
	// <nil>
	// 1700000000000000 Ann ann@example.com
}

// timeRange binds the markers of a clustering range by position: the
// server names both ck markers "ck", so a mapping by name could not tell
// them apart.
type timeRange struct {
	PK   int64
	From int32
	To   int32
}

type ckBounds struct {
	Low, High int32
}

// ByPosition maps a struct's fields to bind markers or result columns in
// declaration order, for markers the server names alike and for results of
// expressions.
func ExampleByPosition() {
	params := cql.ParamsOf[timeRange](cql.ByPosition())
	rows := cql.RowOf[ckBounds](cql.ByPosition())
	_ = cql.Select("SELECT min(ck), max(ck) FROM app.events WHERE pk = ? AND ck > ? AND ck < ?", params, rows)

	_, err := params.Compile(cql.NewColumns(
		cql.ColumnSpec{Name: "pk", Type: cql.BigIntType},
		cql.ColumnSpec{Name: "ck", Type: cql.IntType},
		cql.ColumnSpec{Name: "ck", Type: cql.IntType}))
	fmt.Println(err)
	b, err := cql.DecodeRow(rows,
		cql.ValueField{Name: "system.min(ck)", Value: cql.IntValue(3)},
		cql.ValueField{Name: "system.max(ck)", Value: cql.IntValue(9)})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(b.Low, b.High)
	// Output:
	// <nil>
	// 3 9
}

type email string

// ConvertRows decodes a row with one decoder and converts the result,
// which may fail the row: here a text column checked into a named type.
func ExampleConvertRows() {
	emails := cql.ConvertRows(cql.OneColumnOf[string](), func(s string) (email, error) {
		if !strings.Contains(s, "@") {
			return "", errors.New("not an email address")
		}
		return email(s), nil
	}, nil)
	_ = cql.Select("SELECT email FROM app.users WHERE id = ?", cql.OneParamOf[int64](), emails)

	e, err := cql.DecodeRow(emails, cql.ValueField{Name: "email", Value: cql.TextValue("ann@example.com")})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(e)
	// Output: ann@example.com
}
