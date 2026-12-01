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
	"fmt"
	"log"

	"github.com/scylladb/gocql/v2/cql"
)

// address is the Go type of the example.address UDT. Its CQLCodec method
// maps it in every struct mapping with an address field, and in CodecOf.
type address struct {
	Street string `cql:"street"`
	Number int32  `cql:"number"`
}

// addressCodec maps address by its fields: UDTName makes CodecOf map the
// struct itself rather than call the CQLCodec method that returns it.
var addressCodec = cql.MustCodecOf[address](cql.UDTName("example", "address"))

func (address) CQLCodec() cql.Codec[address] { return addressCodec }

func Example_userDefinedTypes() {
	typ := cql.UDTType("example", "address", cql.ColumnSpec{Name: "street", Type: cql.TextType}, cql.ColumnSpec{Name: "number", Type: cql.IntType})
	if err := typ.Err(); err != nil {
		log.Fatal(err)
	}
	encoded := cql.ValueOf(typ, addressCodec, address{"Main Street", 42})
	if err := encoded.Err(); err != nil {
		log.Fatal(err)
	}
	// CodecOf derives the codec of a type built from address, as a struct
	// field of that type is mapped.
	list := cql.ListType(typ)
	listCodec := cql.MustCodecOf[[]address]()
	encodedList := cql.ValueOf(list, listCodec, []address{{"High Street", 7}})
	if err := encodedList.Err(); err != nil {
		log.Fatal(err)
	}
	value, err := cql.ValueAs(encoded, addressCodec)
	if err != nil {
		log.Fatal(err)
	}
	values, err := cql.ValueAs(encodedList, listCodec)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(value.Street, value.Number)
	fmt.Println(values[0].Street, values[0].Number)
	// Output:
	// Main Street 42
	// High Street 7
}
