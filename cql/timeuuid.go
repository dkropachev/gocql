// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"cmp"
	"encoding/binary"
	"time"
)

// TimeUUID is a version 1 UUID. String formats any value, the zero one
// included, in the canonical form. MarshalText and UnmarshalText, which
// encoding/json uses, write and read the zero TimeUUID, an unset field, as
// the nil UUID, and reject every other UUID that is not version 1. Checked
// parsing (ParseTimeUUID, TimeUUIDFromUUID) and binding reject the zero
// TimeUUID too.
type TimeUUID UUID

// Compare orders u and o as the server orders timeuuid values, returning
// -1, 0 or +1: by timestamp first, then by the clock sequence and node bytes
// compared as signed bytes, as Cassandra's TimeUUIDType and ScyllaDB do.
// This is not the order bytes.Compare gives the 16 bytes, which puts the
// timestamp's low bits first, so sort TimeUUIDs with Compare to match a
// clustering column's order. MinTimeUUID and MaxTimeUUID are the least and
// greatest values of a timestamp in this order.
func (u TimeUUID) Compare(o TimeUUID) int {
	if c := cmp.Compare(timeUUIDOrderKey(u), timeUUIDOrderKey(o)); c != 0 {
		return c
	}
	for i := 8; i < 16; i++ {
		if c := cmp.Compare(int8(u[i]), int8(o[i])); c != 0 {
			return c
		}
	}
	return 0
}

// timeUUIDOrderKey returns u's most significant half with the timestamp's
// fields reordered from high to low, version first, as the server compares
// it unsigned.
func timeUUIDOrderKey(u TimeUUID) uint64 {
	msb := binary.BigEndian.Uint64(u[:8])
	return msb<<48 | msb<<16&0xFFFF00000000 | msb>>32
}

// TimeUUIDFromUUID checks that u has version 1, as required for a CQL
// timeuuid, and fails with a ValidationError otherwise.
func TimeUUIDFromUUID(u UUID) (TimeUUID, error) {
	if u.Version() != 1 {
		return TimeUUID{}, typeValidation("timeuuid", "version %d, want 1", u.Version())
	}
	return TimeUUID(u), nil
}

// TimeUUIDFromBytes converts 16 bytes to a TimeUUID and checks that it has
// version 1, as UUIDFromBytes and TimeUUIDFromUUID do. It fails with a
// ValidationError.
func TimeUUIDFromBytes(b []byte) (TimeUUID, error) {
	if len(b) != 16 {
		return TimeUUID{}, typeValidation("timeuuid", "%d bytes, want 16", len(b))
	}
	return TimeUUIDFromUUID(UUID(b))
}

// ParseTimeUUID parses a UUID and checks that it has version 1. It fails
// with a ValidationError.
func ParseTimeUUID(input string) (TimeUUID, error) {
	u, err := ParseUUID(input)
	if err != nil {
		return TimeUUID{}, typeValidation("timeuuid", "%q is not 32 hexadecimal digits", input)
	}
	return TimeUUIDFromUUID(u)
}

// MustParseTimeUUID is ParseTimeUUID that panics on error.
func MustParseTimeUUID(input string) TimeUUID {
	u, err := ParseTimeUUID(input)
	if err != nil {
		panic(err)
	}
	return u
}

// String returns the UUID's canonical form; see UUID.String. It formats any
// value, the zero one included.
func (u TimeUUID) String() string { return UUID(u).String() }

// Bytes returns a copy of the UUID's 16 bytes.
func (u TimeUUID) Bytes() []byte { return UUID(u).Bytes() }

// IsZero reports whether u is the zero UUID.
func (u TimeUUID) IsZero() bool { return UUID(u).IsZero() }

// Variant returns the UUID's variant; see UUID.Variant.
func (u TimeUUID) Variant() int { return UUID(u).Variant() }

// Version returns the UUID's version, 1 for a valid TimeUUID.
func (u TimeUUID) Version() int { return UUID(u).Version() }

// Node returns the node field of the UUID, as TimeUUIDWith takes it, or
// the zero array if u is not version 1, as the zero TimeUUID is not. For a
// UUID NewTimeUUID or NewTimeUUIDAt generated it is the process's random
// node with the multicast bit set, not a MAC address.
func (u TimeUUID) Node() [6]byte {
	if u.Version() != 1 {
		return [6]byte{}
	}
	return [6]byte(u[10:])
}

// Clock returns the 14-bit clock sequence of the UUID, as TimeUUIDWith takes
// it, or zero if u is not version 1.
func (u TimeUUID) Clock() uint16 {
	if u.Version() != 1 {
		return 0
	}
	// The clock sequence is the lower 14 bits of u[8:10].
	return uint16(u[8]&0x3F)<<8 | uint16(u[9])
}

// Ticks returns the 100-nanosecond intervals since 15 October 1582 the
// UUID records, or zero if u is not version 1. Time returns them as a
// time.Time.
func (u TimeUUID) Ticks() int64 {
	if u.Version() != 1 {
		return 0
	}
	return int64(uint64(u[0])<<24|uint64(u[1])<<16|
		uint64(u[2])<<8|uint64(u[3])) +
		int64(uint64(u[4])<<40|uint64(u[5])<<32) +
		int64(uint64(u[6]&0x0F)<<56|uint64(u[7])<<48)
}

// Time returns the UUID's timestamp as a UTC time, or the zero time.Time if it
// is not version 1.
func (u TimeUUID) Time() time.Time {
	if u.Version() != 1 {
		return time.Time{}
	}
	t := u.Ticks()
	sec := t / 1e7
	nsec := (t % 1e7) * 100
	return time.Unix(sec+timeBase, nsec).UTC()
}

// MarshalText writes the canonical UUID string after checking version 1,
// which encoding/json quotes. The zero TimeUUID, an unset field, writes the
// nil UUID, which UnmarshalText reads back; any other UUID that is not
// version 1 fails, as binding it does.
func (u TimeUUID) MarshalText() ([]byte, error) {
	if u != (TimeUUID{}) {
		if _, err := TimeUUIDFromUUID(UUID(u)); err != nil {
			return nil, err
		}
	}
	return UUID(u).MarshalText()
}

// UnmarshalText accepts a version 1 UUID, or the nil UUID as the zero
// TimeUUID, leaving the receiver unchanged on error. A JSON null leaves the
// receiver unchanged, as encoding/json does for any TextUnmarshaler.
func (u *TimeUUID) UnmarshalText(data []byte) error {
	if parsed, err := ParseUUID(string(data)); err == nil && parsed == (UUID{}) {
		*u = TimeUUID{}
		return nil
	}
	value, err := ParseTimeUUID(string(data))
	if err != nil {
		return err
	}
	*u = value
	return nil
}
