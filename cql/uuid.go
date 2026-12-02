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
	"cmp"
	"crypto/rand"
	"encoding/binary"
	"net"
	"sync/atomic"
	"time"
)

// UUID is a 128-bit universally unique identifier, as described in RFC 4122,
// holding the bytes in network order. The zero UUID is the nil UUID.
type UUID [16]byte

var hardwareAddr []byte
var clockSeq uint32

// UUID variants, as Variant reports them.
const (
	// VariantNCSCompat is the reserved NCS backward-compatibility variant.
	VariantNCSCompat = 0

	// VariantIETF is the RFC 4122 variant.
	VariantIETF = 2

	// VariantMicrosoft is the reserved Microsoft backward-compatibility variant.
	VariantMicrosoft = 6

	// VariantFuture is reserved for future definition.
	VariantFuture = 7
)

func init() {
	if interfaces, err := net.Interfaces(); err == nil {
		for _, i := range interfaces {
			if i.Flags&net.FlagLoopback == 0 && len(i.HardwareAddr) > 0 {
				hardwareAddr = i.HardwareAddr
				break
			}
		}
	}
	if hardwareAddr == nil {
		// If we failed to obtain the MAC address of the current computer,
		// we will use a randomly generated 6 byte sequence instead and set
		// the multicast bit as recommended in RFC 4122.
		hardwareAddr = make([]byte, 6)
		// crypto/rand.Read never fails; it fills the buffer.
		_, _ = rand.Read(hardwareAddr)
		hardwareAddr[0] = hardwareAddr[0] | 0x01
	}

	// initialize the clock sequence with a random number
	var clockSeqRand [2]byte
	_, _ = rand.Read(clockSeqRand[:])
	clockSeq = uint32(clockSeqRand[1])<<8 | uint32(clockSeqRand[0])
}

// ParseUUID parses a 32 digit hexadecimal number (that might contain hyphens)
// representing a UUID. It fails with a ValidationError.
func ParseUUID(input string) (UUID, error) {
	var u UUID
	j := 0
	for _, r := range input {
		switch {
		case r == '-' && j&1 == 0:
			continue
		case r >= '0' && r <= '9' && j < 32:
			u[j/2] |= byte(r-'0') << uint(4-j&1*4)
		case r >= 'a' && r <= 'f' && j < 32:
			u[j/2] |= byte(r-'a'+10) << uint(4-j&1*4)
		case r >= 'A' && r <= 'F' && j < 32:
			u[j/2] |= byte(r-'A'+10) << uint(4-j&1*4)
		default:
			return UUID{}, typeValidation("uuid", "%q is not 32 hexadecimal digits", input)
		}
		j += 1
	}
	if j != 32 {
		return UUID{}, typeValidation("uuid", "%q is not 32 hexadecimal digits", input)
	}
	return u, nil
}

// MustParseUUID is ParseUUID that panics on error.
func MustParseUUID(input string) UUID {
	uuid, err := ParseUUID(input)
	if err != nil {
		panic(err)
	}
	return uuid
}

// UUIDFromBytes converts a raw byte slice to a UUID. It fails with a
// ValidationError unless input has 16 bytes.
func UUIDFromBytes(input []byte) (UUID, error) {
	var u UUID
	if len(input) != 16 {
		return u, typeValidation("uuid", "%d bytes, want 16", len(input))
	}

	copy(u[:], input)
	return u, nil
}

func mustRandomUUID() UUID {
	uuid, _ := randomUUID()
	return uuid
}

// NewRandomUUID generates a totally random UUID (version 4) as described in
// RFC 4122.
func randomUUID() (UUID, error) {
	var u UUID
	// crypto/rand.Read never fails; it fills the buffer.
	_, _ = rand.Read(u[:])
	u[6] &= 0x0F // clear version
	u[6] |= 0x40 // set version to 4 (random uuid)
	u[8] &= 0x3F // clear variant
	u[8] |= 0x80 // set to IETF variant
	return u, nil
}

var timeBase = time.Date(1582, time.October, 15, 0, 0, 0, 0, time.UTC).Unix()

// maxTimeUUIDTicks is the largest timestamp a version 1 UUID holds in its
// 60 bits, in 100-nanosecond intervals since timeBase: early in the year
// 5236.
const maxTimeUUIDTicks = 1<<60 - 1

// getTimestamp converts time to UUID (version 1) timestamp, the
// 100-nanosecond intervals since timeBase. A time before timeBase saturates
// to 0 and one past maxTimeUUIDTicks to it, rather than wrap around into
// the 60 bits the UUID holds.
func getTimestamp(t time.Time) int64 {
	sec := t.Unix() - timeBase
	switch {
	case sec < 0:
		return 0
	case sec > maxTimeUUIDTicks/10_000_000:
		return maxTimeUUIDTicks
	}
	return min(sec*10_000_000+int64(t.Nanosecond()/100), maxTimeUUIDTicks)
}

// NewTimeUUID generates a new time based UUID (version 1) using the current
// time as the timestamp.
func newTimeUUID() UUID {
	return UUID(NewTimeUUIDAt(time.Now()))
}

// The min and max clock values for a UUID.
//
// Cassandra's TimeUUIDType compares the lsb parts as signed byte arrays.
// Thus, the min value for each byte is -128 and the max is +127.
const (
	minClock = 0x8080
	maxClock = 0x7f7f
)

// The min and max node values for a UUID.
//
// See explanation about Cassandra's TimeUUIDType comparison logic above.
var (
	minNode = [6]byte{0x80, 0x80, 0x80, 0x80, 0x80, 0x80}
	maxNode = [6]byte{0x7f, 0x7f, 0x7f, 0x7f, 0x7f, 0x7f}
)

// MinTimeUUID generates a "fake" time based UUID (version 1) which will be
// the smallest possible UUID generated for the provided timestamp.
//
// UUIDs generated by this function are not unique and are mostly suitable only
// in queries to select a time range of a Cassandra's TimeUUID column.
func minTimeUUID(t time.Time) UUID {
	return timeUUID(getTimestamp(t), minClock, minNode[:])
}

// MaxTimeUUID generates a "fake" time based UUID (version 1) which will be
// the biggest possible UUID generated for the provided timestamp.
//
// UUIDs generated by this function are not unique and are mostly suitable only
// in queries to select a time range of a Cassandra's TimeUUID column.
func maxTimeUUID(t time.Time) UUID {
	return timeUUID(getTimestamp(t), maxClock, maxNode[:])
}

// NewTimeUUIDAt generates a new time based UUID (version 1) as described
// in RFC 4122 with timestamp t. Like NewTimeUUID, it takes the next value of
// this process's clock sequence and the node's MAC address, or a random
// multicast node when it has none. A version 1 UUID holds times from
// 15 October 1582 to early in the year 5236; t outside that range
// saturates to its nearer end, as in MinTimeUUID, MaxTimeUUID and
// TimeUUIDWith.
func NewTimeUUIDAt(t time.Time) TimeUUID {
	clock := atomic.AddUint32(&clockSeq, 1)
	return TimeUUID(timeUUID(getTimestamp(t), uint16(clock), hardwareAddr))
}

// TimeUUIDWith builds a time based UUID (version 1) as described in RFC
// 4122 from explicit parts. The UUID holds t in 100-nanosecond intervals
// since 15 October 1582 in 60 bits, so it holds times from that date to
// early in the year 5236; t outside that range saturates to its nearer end
// rather than wrap around. clock holds the clock sequence in its low 14 bits; the top two
// bits carry the variant. It does not advance the process's clock sequence,
// so uniqueness is up to the caller; NewTimeUUID and NewTimeUUIDAt
// provide it.
func TimeUUIDWith(t time.Time, clock uint16, node [6]byte) TimeUUID {
	return TimeUUID(timeUUID(getTimestamp(t), clock, node[:]))
}

func timeUUID(t int64, clock uint16, node []byte) UUID {
	var u UUID

	u[0], u[1], u[2], u[3] = byte(t>>24), byte(t>>16), byte(t>>8), byte(t)
	u[4], u[5] = byte(t>>40), byte(t>>32)
	u[6], u[7] = byte(t>>56)&0x0F, byte(t>>48)

	u[8] = byte(clock >> 8)
	u[9] = byte(clock)

	copy(u[10:], node)

	u[6] |= 0x10 // set version to 1 (time based uuid)
	u[8] &= 0x3F // clear variant
	u[8] |= 0x80 // set to IETF variant

	return u
}

// String returns the UUID in its canonical form, a 32 digit hexadecimal
// number in the form of xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx.
func (u UUID) String() string {
	var offsets = [...]int{0, 2, 4, 6, 9, 11, 14, 16, 19, 21, 24, 26, 28, 30, 32, 34}
	const hexString = "0123456789abcdef"
	r := make([]byte, 36)
	for i, b := range u {
		r[offsets[i]] = hexString[b>>4]
		r[offsets[i]+1] = hexString[b&0xF]
	}
	r[8] = '-'
	r[13] = '-'
	r[18] = '-'
	r[23] = '-'
	return string(r)

}

// Bytes returns the raw byte slice for this UUID. A UUID is always 128 bits
// (16 bytes) long.
func (u UUID) Bytes() []byte {
	return u[:]
}

// IsZero reports whether u is the zero UUID.
func (u UUID) IsZero() bool { return u == UUID{} }

// Compare returns -1, 0 or +1 as u sorts before, with or after v in a
// Cassandra or ScyllaDB uuid column, as a clustering key of that type
// orders its rows: by version first, then version 1 UUIDs by their
// timestamp and others by their first eight bytes, then by their last
// eight bytes, all unsigned. A timeuuid column compares those last eight
// bytes, the clock sequence and node, as signed bytes, so two version 1
// UUIDs of one timestamp may sort the other way there.
func (u UUID) Compare(v UUID) int {
	if a, b := u.Version(), v.Version(); a != b {
		return cmp.Compare(a, b)
	}
	hu, hv := binary.BigEndian.Uint64(u[:8]), binary.BigEndian.Uint64(v[:8])
	if u.Version() == 1 {
		hu, hv = uuidTimestamp(hu), uuidTimestamp(hv)
	}
	if c := cmp.Compare(hu, hv); c != 0 {
		return c
	}
	return cmp.Compare(binary.BigEndian.Uint64(u[8:]), binary.BigEndian.Uint64(v[8:]))
}

// uuidTimestamp returns the 60-bit timestamp of a version 1 UUID's first
// eight bytes, msb: time_hi, time_mid, then time_low.
func uuidTimestamp(msb uint64) uint64 {
	return (msb&0x0fff)<<48 | (msb>>16&0xffff)<<32 | msb>>32
}

// Variant returns the variant of this UUID. This package will only generate
// UUIDs in the IETF variant.
func (u UUID) Variant() int {
	x := u[8]
	if x&0x80 == 0 {
		return VariantNCSCompat
	}
	if x&0x40 == 0 {
		return VariantIETF
	}
	if x&0x20 == 0 {
		return VariantMicrosoft
	}
	return VariantFuture
}

// Version extracts the version of this UUID variant. The RFC 4122 describes
// five kinds of UUIDs.
func (u UUID) Version() int {
	return int(u[6] & 0xF0 >> 4)
}

// MarshalText implements encoding.TextMarshaler with the canonical string
// form, which encoding/json quotes. Its error is always nil.
func (u UUID) MarshalText() ([]byte, error) {
	return []byte(u.String()), nil
}

// UnmarshalText implements encoding.TextUnmarshaler with ParseUUID, leaving
// the receiver unchanged on error, as TimeUUID.UnmarshalText does. A JSON
// null leaves the receiver unchanged, as encoding/json does for any
// TextUnmarshaler.
func (u *UUID) UnmarshalText(data []byte) error {
	parsed, err := ParseUUID(string(data))
	if err != nil {
		return err
	}
	*u = parsed
	return nil
}
