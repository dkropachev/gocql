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
	"math"

	"github.com/scylladb/gocql/v2/cql"
)

// temperature is in degrees Celsius; the table stores it in tenths of a
// degree, as an int.
type temperature float64

// temperatureCodec maps a temperature through Int32Codec, converting it on
// the way in and out; a conversion error, here for a temperature below
// absolute zero, fails the encode or decode.
var temperatureCodec = cql.ConvertCodec(cql.Int32Codec,
	func(t temperature) (int32, error) {
		if t < -273.15 {
			return 0, fmt.Errorf("%v°C is below absolute zero", float64(t))
		}
		return int32(math.Round(float64(t) * 10)), nil
	},
	func(v int32) (temperature, error) { return temperature(v) / 10, nil })

func Example_customCodec() {
	encoded := cql.ValueOf(cql.IntType, temperatureCodec, temperature(23.5))
	if err := encoded.Err(); err != nil {
		log.Fatal(err)
	}
	value, err := cql.ValueAs(encoded, temperatureCodec)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(value)
	// Output: 23.5
}
