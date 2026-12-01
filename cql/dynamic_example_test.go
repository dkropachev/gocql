// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql_test

import (
	"fmt"
	"log"

	"github.com/scylladb/gocql/v2/cql"
)

// A list<text> value is built inline and round-trips through ValueOf, which
// encodes it and decodes it back.
func ExampleListValue() {
	list := cql.ListValue(cql.TextType, cql.TextValue("a"), cql.TextValue("b"))
	decoded := cql.ValueOf(list.Type(), cql.ValueCodec, list)
	if err := decoded.Err(); err != nil {
		log.Fatal(err)
	}
	fmt.Println(decoded, decoded.Len())
	for element, err := range decoded.Elements() {
		if err != nil {
			log.Fatal(err)
		}
		text, err := element.Text()
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(text)
	}
	// Output:
	// ['a', 'b'] 2
	// a
	// b
}

// Any returns a value as plain Go values, such as for a JSON export: a map
// is a slice of entries, in the order the value holds, a tuple a []any and
// NULL nil.
func ExampleValue_Any() {
	pair := cql.TupleType(cql.IntType, cql.TextType)
	scores := cql.MapValue(cql.TextType, pair,
		cql.ValueEntry{Key: cql.TextValue("ann"), Value: cql.TupleValue(pair, cql.IntValue(3), cql.TextValue("a"))},
		cql.ValueEntry{Key: cql.TextValue("bob"), Value: cql.TupleValue(pair, cql.IntValue(1), cql.NullValue())})
	v, err := scores.Any()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("%v\n", v)
	// Output: [{ann [3 a]} {bob [1 <nil>]}]
}
