// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql_test

import (
	"fmt"
	"log"

	"github.com/scylladb/gocql/v2/cql"
)

// A map<text, bigint> column round-trips through a Go map. Struct mappings
// pick MapCodec for a map[string]int64 field without configuration.
func ExampleMapCodec() {
	typ, err := cql.MapType(cql.TextType, cql.BigIntType)
	if err != nil {
		log.Fatal(err)
	}
	counts := cql.MapCodec(cql.StringCodec, cql.Int64Codec)
	encoded, err := cql.EncodeValue(typ, counts, map[string]int64{"views": 10, "likes": 3})
	if err != nil {
		log.Fatal(err)
	}
	decoded, err := cql.DecodeValue(encoded, counts)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(decoded["views"], decoded["likes"], len(decoded))
	// Output: 10 3 2
}

// Address maps the UDT address(street text, zip_code int) by field name, in
// snake_case unless tagged.
type Address struct {
	Street  string
	ZipCode int32
}

// UDTName makes CodecOf map a struct as that UDT only. Passed to WithCodec,
// the codec maps Address fields of an enclosing struct; an empty keyspace
// matches the UDT in any keyspace.
func ExampleCodecOf_udtName() {
	typ, err := cql.UDTType("app", "address",
		cql.ColumnSpec{Name: "street", Type: cql.TextType},
		cql.ColumnSpec{Name: "zip_code", Type: cql.IntType})
	if err != nil {
		log.Fatal(err)
	}
	address := cql.MustCodecOf[Address](cql.UDTName("", "address"))
	encoded, err := cql.EncodeValue(typ, address, Address{Street: "Main St", ZipCode: 12345})
	if err != nil {
		log.Fatal(err)
	}
	decoded, err := cql.DecodeValue(encoded, address)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(decoded.Street, decoded.ZipCode)

	type User struct {
		Name string
		Home Address
	}
	users := cql.MustRowOf[User](cql.WithCodec(address))
	_ = users
	// Output: Main St 12345
}

// A struct with no codec of its own maps a UDT by field name, or a tuple by
// position, whichever the column is, so a struct field needs no option.
func ExampleCodecOf_struct() {
	udt, err := cql.UDTType("app", "address",
		cql.ColumnSpec{Name: "street", Type: cql.TextType},
		cql.ColumnSpec{Name: "zip_code", Type: cql.IntType})
	if err != nil {
		log.Fatal(err)
	}
	tuple, err := cql.TupleType(cql.TextType, cql.IntType)
	if err != nil {
		log.Fatal(err)
	}
	codec := cql.MustCodecOf[Address]()
	for _, typ := range []cql.DataType{udt, tuple} {
		encoded, err := cql.EncodeValue(typ, codec, Address{Street: "Main St", ZipCode: 12345})
		if err != nil {
			log.Fatal(err)
		}
		decoded, err := cql.DecodeValue(encoded, codec)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(typ.Kind(), decoded.Street, decoded.ZipCode)
	}

	type User struct {
		Name string
		Home Address // a UDT or tuple column
	}
	users := cql.MustRowOf[User]()
	_ = users
	// Output:
	// udt Main St 12345
	// tuple Main St 12345
}
