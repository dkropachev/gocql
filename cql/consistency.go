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
 * Copyright (c) 2012, The Gocql authors,
 * provided under the BSD-3-Clause License.
 * See the NOTICE file distributed with this work for additional information.
 */

package cql

import (
	"fmt"
	"strings"
)

// Consistency is a consistency level. Its values are the native protocol's, so
// the zero Consistency is ConsistencyAny; a setting that may be left unset is a
// cql.Option[Consistency], never the zero level. ParseConsistency reads a
// level's name. Later releases may add values, so a switch over them needs a
// default case.
type Consistency uint16

// Consistency levels, with their native protocol values.
const (
	// ConsistencyAny accepts a write once any node, including a hint, stored it.
	ConsistencyAny Consistency = 0x00

	// ConsistencyOne needs one replica.
	ConsistencyOne Consistency = 0x01

	// ConsistencyTwo needs two replicas.
	ConsistencyTwo Consistency = 0x02

	// ConsistencyThree needs three replicas.
	ConsistencyThree Consistency = 0x03

	// ConsistencyQuorum needs a majority of all replicas.
	ConsistencyQuorum Consistency = 0x04

	// ConsistencyAll needs every replica.
	ConsistencyAll Consistency = 0x05

	// ConsistencyLocalQuorum needs a majority of the replicas in the coordinator's
	// datacenter.
	ConsistencyLocalQuorum Consistency = 0x06

	// ConsistencyEachQuorum needs a majority of the replicas in each datacenter.
	ConsistencyEachQuorum Consistency = 0x07

	// ConsistencySerial is the serial consistency of a conditional statement across all
	// datacenters. As the consistency of a SELECT, it reads with Paxos
	// across all datacenters, seeing every committed conditional write and
	// completing any Paxos round in progress on the partition. Run such a
	// read with gocql's Prepared.One, with a nil dst to only complete those
	// rounds: Prepared.Exec rejects a statement that returns rows.
	ConsistencySerial Consistency = 0x08

	// ConsistencyLocalSerial is the serial consistency of a conditional statement within
	// the coordinator's datacenter. As the consistency of a SELECT, it reads
	// with Paxos within that datacenter, as ConsistencySerial does across
	// all of them.
	ConsistencyLocalSerial Consistency = 0x09

	// ConsistencyLocalOne needs one replica in the coordinator's datacenter.
	ConsistencyLocalOne Consistency = 0x0A
)

// String returns the level's protocol name, such as "LOCAL_QUORUM", or
// Consistency(n) for a value it does not define.
func (c Consistency) String() string {
	switch c {
	case ConsistencyAny:
		return "ANY"
	case ConsistencyOne:
		return "ONE"
	case ConsistencyTwo:
		return "TWO"
	case ConsistencyThree:
		return "THREE"
	case ConsistencyQuorum:
		return "QUORUM"
	case ConsistencyAll:
		return "ALL"
	case ConsistencyLocalQuorum:
		return "LOCAL_QUORUM"
	case ConsistencyEachQuorum:
		return "EACH_QUORUM"
	case ConsistencySerial:
		return "SERIAL"
	case ConsistencyLocalSerial:
		return "LOCAL_SERIAL"
	case ConsistencyLocalOne:
		return "LOCAL_ONE"
	default:
		return fmt.Sprintf("Consistency(%d)", uint16(c))
	}
}

// IsSerial reports whether c is ConsistencySerial or ConsistencyLocalSerial.
func (c Consistency) IsSerial() bool {
	return c == ConsistencySerial || c == ConsistencyLocalSerial
}

// MarshalText implements encoding.TextMarshaler with the level's String
// form, and returns a ValidationError for a value String does not name.
func (c Consistency) MarshalText() (text []byte, err error) {
	if c > ConsistencyLocalOne {
		return nil, typeValidation("consistency", "undefined level %d", uint16(c))
	}
	return []byte(c.String()), nil
}

// UnmarshalText implements encoding.TextUnmarshaler. It accepts the protocol
// names String returns for the defined levels, in any case, and returns a
// ValidationError whose Field is "consistency" for any other text.
func (c *Consistency) UnmarshalText(text []byte) error {
	switch strings.ToUpper(string(text)) {
	case "ANY":
		*c = ConsistencyAny
	case "ONE":
		*c = ConsistencyOne
	case "TWO":
		*c = ConsistencyTwo
	case "THREE":
		*c = ConsistencyThree
	case "QUORUM":
		*c = ConsistencyQuorum
	case "ALL":
		*c = ConsistencyAll
	case "LOCAL_QUORUM":
		*c = ConsistencyLocalQuorum
	case "EACH_QUORUM":
		*c = ConsistencyEachQuorum
	case "SERIAL":
		*c = ConsistencySerial
	case "LOCAL_SERIAL":
		*c = ConsistencyLocalSerial
	case "LOCAL_ONE":
		*c = ConsistencyLocalOne
	default:
		return typeValidation("consistency", "unknown level %q", string(text))
	}
	return nil
}

// ParseConsistency parses a consistency name, such as "local_quorum",
// ignoring case. It is Consistency.UnmarshalText for a string, so it rejects
// an unknown name with a ValidationError.
func ParseConsistency(s string) (Consistency, error) {
	var consistency Consistency
	err := consistency.UnmarshalText([]byte(s))
	return consistency, err
}

// MustParseConsistency is ParseConsistency that panics on error.
func MustParseConsistency(s string) Consistency {
	consistency, err := ParseConsistency(s)
	if err != nil {
		panic(err)
	}
	return consistency
}
