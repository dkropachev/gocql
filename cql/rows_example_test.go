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

// These examples run without a cluster. A UDT's fields decode as a row's
// columns do, so decodeFields decodes a UDT value with a row decoder in
// place of a query's result; an application passes the decoder to a
// statement, as each example's Select shows.

// decodeFields decodes the fields of a UDT value with rows, allowing struct
// fields the value lacks, as a statement's struct mapping does.
func decodeFields[R any](rows cql.RowDecoder[R], fields ...cql.ValueField) R {
	specs := make([]cql.ColumnSpec, len(fields))
	for i, f := range fields {
		specs[i] = cql.ColumnSpec{Name: f.Name, Type: f.Value.Type()}
	}
	typ, err := cql.UDTType("app", "row", specs...)
	if err != nil {
		log.Fatal(err)
	}
	row, err := cql.ValueAs(cql.UDTValue(typ, fields...), cql.UDTDecoder(rows, cql.AllowMissingFields()))
	if err != nil {
		log.Fatal(err)
	}
	return row
}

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

	u := decodeFields(users,
		cql.ValueField{Name: "id", Value: cql.BigIntValue(7)},
		cql.ValueField{Name: "name", Value: cql.TextValue("Ann")})
	fmt.Printf("%d %s %q\n", u.ID, u.Name, u.Email)

	// RowOf never fails; Prepare compiles the decoder against the result.
	_, err := users.Compile(cql.NewColumns(
		cql.ColumnSpec{Name: "id", Type: cql.BigIntType},
		cql.ColumnSpec{Name: "nickname", Type: cql.TextType}))
	fmt.Println(err != nil && strings.Contains(err.Error(), "nickname"))
	// Output:
	// 7 Ann ""
	// true
}

// OneColumnOf decodes a one-column result into a value, with the codec
// its Go type derives, as a struct field of that type would.
func ExampleOneColumnOf() {
	names := cql.OneColumnOf[[]string]()
	_ = cql.Select("SELECT tags FROM app.posts WHERE id = ?", cql.OneParamOf[int64](), names)

	tags := decodeFields(names, cql.ValueField{Name: "tags",
		Value: cql.SetValue(cql.TextType, cql.TextValue("go"), cql.TextValue("cql"))})
	fmt.Println(tags)
	// Output: [go cql]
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
	c := decodeFields(rows,
		cql.ValueField{Name: "total", Value: cql.BigIntValue(10)},
		cql.ValueField{Name: "distinct", Value: cql.BigIntValue(4)})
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

	row := decodeFields(cql.DynamicRows,
		cql.ValueField{Name: "id", Value: cql.BigIntValue(7)},
		cql.ValueField{Name: "name", Value: cql.TextValue("Ann")})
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
// leading columns, which it must count by position: here a column the
// struct does not map, then the struct.
func ExamplePairRows() {
	rows := cql.PairRows(cql.OneColumnOf[int64](), cql.RowOf[user]())
	_ = cql.Select("SELECT writetime(email), id, name, email FROM app.users", cql.NoParams, rows)

	_, err := rows.Compile(cql.NewColumns(
		cql.ColumnSpec{Name: "writetime(email)", Type: cql.BigIntType},
		cql.ColumnSpec{Name: "id", Type: cql.BigIntType},
		cql.ColumnSpec{Name: "name", Type: cql.TextType},
		cql.ColumnSpec{Name: "email", Type: cql.TextType}))
	fmt.Println(err)
	p := decodeFields(rows,
		cql.ValueField{Name: "written", Value: cql.BigIntValue(1700000000000000)},
		cql.ValueField{Name: "id", Value: cql.BigIntValue(7)},
		cql.ValueField{Name: "name", Value: cql.TextValue("Ann")},
		cql.ValueField{Name: "email", Value: cql.TextValue("ann@example.com")})
	fmt.Println(p.First, p.Second.Name, p.Second.Email)
	// Output:
	// <nil>
	// 1700000000000000 Ann ann@example.com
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

	e := decodeFields(emails, cql.ValueField{Name: "email", Value: cql.TextValue("ann@example.com")})
	fmt.Println(e)
	// Output: ann@example.com
}
