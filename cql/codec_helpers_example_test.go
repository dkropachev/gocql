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

// Fixed4 is a fixed-point number with four decimal places, which an
// application stores in a blob column as the 8-byte big-endian count of
// ten-thousandths, a type no built-in codec maps.
type Fixed4 struct{ units int64 }

func (f Fixed4) String() string {
	sign, u := "", f.units
	if u < 0 {
		sign, u = "-", -u
	}
	return fmt.Sprintf("%s%d.%04d", sign, u/10000, u%10000)
}

// CQLCodec makes struct mappings, CodecOf and OneColumnOf use fixed4Codec
// for Fixed4, *Fixed4, []Fixed4 and the like.
func (Fixed4) CQLCodec() cql.Codec[Fixed4] { return fixed4Codec }

// fixed4Codec writes and reads the 8-byte body. ScalarCodec checks the
// column kind, rejects NULL with cql.ErrNull and clones values as they are.
// The decode function's slice borrows the response, so it reads the bytes
// and keeps none of them.
var fixed4Codec = cql.ScalarCodec([]cql.Kind{cql.KindBlob},
	func(w *cql.ValueWriter, v Fixed4) error { return w.Uint64(uint64(v.units)) },
	func(_ cql.DataType, b []byte) (Fixed4, error) {
		if len(b) != 8 {
			return Fixed4{}, fmt.Errorf("fixed4 needs 8 bytes, got %d", len(b))
		}
		return Fixed4{units: int64(binary.BigEndian.Uint64(b))}, nil
	})

// A scalar with no built-in mapping takes two functions. NULL needs a
// nullable wrapper.
func ExampleScalarCodec() {
	v := cql.ValueOf(cql.BlobType, fixed4Codec, Fixed4{units: -123_4500})
	if err := v.Err(); err != nil {
		log.Fatal(err)
	}
	fmt.Println(v)
	f, err := cql.ValueAs(v, fixed4Codec)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(f)

	null := cql.ValueOf(cql.BlobType, cql.PointerCodec(fixed4Codec), nil)
	if err := null.Err(); err != nil {
		log.Fatal(err)
	}
	_, err = cql.ValueAs(null, fixed4Codec)
	fmt.Println(errors.Is(err, cql.ErrNull))
	p, err := cql.ValueAs(null, cql.PointerCodec(fixed4Codec))
	fmt.Println(p == nil, err)
	// Output:
	// 0xffffffffffed29bc
	// -123.4500
	// true
	// true <nil>
}

// Version is a semantic version, which an application stores in a blob
// column as three bytes.
type Version struct{ Major, Minor, Patch uint8 }

func (v Version) MarshalBinary() ([]byte, error) { return []byte{v.Major, v.Minor, v.Patch}, nil }

func (v *Version) UnmarshalBinary(b []byte) error {
	if len(b) != 3 {
		return fmt.Errorf("version needs 3 bytes, got %d", len(b))
	}
	v.Major, v.Minor, v.Patch = b[0], b[1], b[2]
	return nil
}

// A type with MarshalBinary and UnmarshalBinary maps a blob column with no
// other code.
func ExampleBinaryMarshalerCodec() {
	versions := cql.BinaryMarshalerCodec[Version]()
	v := cql.ValueOf(cql.BlobType, versions, Version{1, 2, 3})
	if err := v.Err(); err != nil {
		log.Fatal(err)
	}
	got, err := cql.ValueAs(v, versions)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(v, got)
	// Output: 0x010203 {1 2 3}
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
	encoded := cql.ValueOf(cql.TextType, levels, Level(1))
	if err := encoded.Err(); err != nil {
		log.Fatal(err)
	}
	text, err := cql.ValueAs(encoded, cql.StringCodec)
	if err != nil {
		log.Fatal(err)
	}
	level, err := cql.ValueAs(encoded, levels)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(text, int(level))
	// Output: warn 1
}

// ValueOf and ValueAs move between typed values and dynamic Values.
func ExampleValueAs() {
	ints := cql.ListType(cql.IntType)
	v := cql.ValueOf(ints, cql.MustCodecOf[[]int32](), []int32{1, 2, 3})
	if err := v.Err(); err != nil {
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
