// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql_test

import (
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"strings"

	"github.com/scylladb/gocql/v2/cql"
)

// Cents is an amount of money stored in a bigint column as cents.
type Cents int64

// CQLCodec makes struct mappings, CodecOf and OneColumnOf use centsCodec for
// Cents, *Cents, []Cents and the like.
func (Cents) CQLCodec() cql.Codec[Cents] { return centsCodec }

// centsCodec writes and reads the 8-byte body of a bigint. ScalarCodec checks
// the column kind, rejects NULL with cql.ErrNull and clones values as they
// are.
var centsCodec = cql.ScalarCodec([]cql.Kind{cql.KindBigInt},
	func(w *cql.ValueWriter, v Cents) error { return w.Uint64(uint64(v)) },
	func(b []byte) (Cents, error) {
		if len(b) != 8 {
			return 0, fmt.Errorf("bigint needs 8 bytes, got %d", len(b))
		}
		return Cents(binary.BigEndian.Uint64(b)), nil
	})

// A custom scalar takes two functions. NULL needs a nullable wrapper.
func ExampleScalarCodec() {
	encoded, err := cql.EncodeValue(cql.BigIntType, centsCodec, Cents(1999))
	if err != nil {
		log.Fatal(err)
	}
	v, err := cql.DecodeValue(encoded, centsCodec)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(v)

	null, err := cql.EncodeValue(cql.BigIntType, cql.PointerCodec(centsCodec), nil)
	if err != nil {
		log.Fatal(err)
	}
	_, err = cql.DecodeValue(null, centsCodec)
	fmt.Println(errors.Is(err, cql.ErrNull))
	p, err := cql.DecodeValue(null, cql.PointerCodec(centsCodec))
	fmt.Println(p == nil, err)
	// Output:
	// 1999
	// true
	// true <nil>
}

// Level is stored in a text column by name.
type Level int

func (l Level) MarshalText() ([]byte, error) {
	switch l {
	case 0:
		return []byte("info"), nil
	case 1:
		return []byte("warn"), nil
	}
	return nil, fmt.Errorf("unknown level %d", int(l))
}

func (l *Level) UnmarshalText(b []byte) error {
	switch strings.ToLower(string(b)) {
	case "info":
		*l = 0
	case "warn":
		*l = 1
	default:
		return fmt.Errorf("unknown level %q", b)
	}
	return nil
}

// A type with MarshalText and UnmarshalText maps a text or ascii column
// with no other code.
func ExampleTextMarshalerCodec() {
	levels := cql.TextMarshalerCodec[Level]()
	encoded, err := cql.EncodeValue(cql.TextType, levels, Level(1))
	if err != nil {
		log.Fatal(err)
	}
	text, err := cql.DecodeValue(encoded, cql.StringCodec)
	if err != nil {
		log.Fatal(err)
	}
	level, err := cql.DecodeValue(encoded, levels)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(text, int(level))
	// Output: warn 1
}

// ValueOf and ValueAs move between typed values and dynamic Values.
func ExampleValueAs() {
	ints, err := cql.ListType(cql.IntType)
	if err != nil {
		log.Fatal(err)
	}
	v, err := cql.ValueOf(ints, cql.MustCodecOf[[]int32](), []int32{1, 2, 3})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(v, v.IsNull())
	wide, err := cql.ValueAs(v, cql.MustCodecOf[[]int64]())
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(wide)
	// Output:
	// [1, 2, 3] false
	// [1 2 3]
}
