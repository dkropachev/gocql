// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"encoding/binary"
	"fmt"
	"net/netip"
	"strings"

	"github.com/scylladb/gocql/v2/internal/wire"
)

// A type with MarshalText and UnmarshalText maps, besides text and ascii,
// the column kinds whose values have a canonical text form, as v1 mapped
// such types: decimal, varint, uuid, timeuuid and inet, and date, time,
// timestamp and duration. The text is parsed into the CQL value when
// encoding and the value printed when decoding, so inf.Dec, shopspring's
// decimal.Decimal, google/uuid's UUID, civil.Date and the like bind and
// scan with no codec of their own.

// textFormKinds are the column kinds a text-marshaling type maps besides
// text and ascii.
var textFormKinds = []Kind{KindDecimal, KindVarint, KindUUID, KindTimeUUID, KindInet, KindDate, KindTime, KindTimestamp, KindDuration}

// textMarshalerKinds are the kinds TextMarshalerCodec and the marshaler
// fallback map through a type's text methods.
var textMarshalerKinds = append([]Kind{KindText, KindASCII}, textFormKinds...)

// textFormKind reports whether k is one of textFormKinds.
func textFormKind(k Kind) bool {
	switch k {
	case KindDecimal, KindVarint, KindUUID, KindTimeUUID, KindInet, KindDate, KindTime, KindTimestamp, KindDuration:
		return true
	}
	return false
}

// encodeTextForm writes the value whose canonical text is text into the
// textFormKinds column w writes.
func encodeTextForm(w *ValueWriter, text []byte) error {
	s := string(text)
	switch w.Type().Kind() {
	case KindDecimal:
		d, err := ParseDecimal(s)
		if err != nil {
			return err
		}
		return DecimalCodec.Encode(w, d)
	case KindVarint:
		v, err := ParseVarint(s)
		if err != nil {
			return err
		}
		return VarintCodec.Encode(w, v)
	case KindUUID, KindTimeUUID:
		u, err := ParseUUID(s)
		if err != nil {
			return err
		}
		return UUIDCodec.Encode(w, u)
	case KindInet:
		a, err := netip.ParseAddr(s)
		if err != nil {
			return typeValidation("inet", "invalid address %q: %v", s, err)
		}
		return AddrCodec.Encode(w, a)
	case KindDate:
		d, err := ParseDate(s)
		if err != nil {
			return err
		}
		return DateCodec.Encode(w, d)
	case KindTime:
		t, err := ParseTimeOfDay(s)
		if err != nil {
			return err
		}
		return TimeOfDayCodec.Encode(w, t)
	case KindTimestamp:
		t, err := ParseTimestamp(s)
		if err != nil {
			return err
		}
		return TimestampCodec.Encode(w, t)
	case KindDuration:
		d, err := ParseDuration(s)
		if err != nil {
			return err
		}
		return DurationCodec.Encode(w, d)
	}
	return typeValidation("type", "%s has no text form", w.Type())
}

// textFormOf returns the canonical text of the body b of a value of the
// textFormKinds kind k: plain notation for a decimal, as inf.Dec and
// shopspring's decimal parse it, base 10 for a varint, the hyphenated form
// of a uuid, netip.Addr's form of an inet, and the String form of Date,
// TimeOfDay, Timestamp (RFC 3339 in UTC, as time.Time parses it) and
// Duration.
func textFormOf(k Kind, b []byte) ([]byte, error) {
	switch k {
	case KindDecimal:
		if len(b) < 5 {
			return nil, malformedValue("decimal requires a scale and nonempty varint, got %d bytes", len(b))
		}
		v, err := VarintFromBytes(b[4:])
		if err != nil {
			return nil, err
		}
		return []byte(decimalPlain(Decimal{Unscaled: v, Scale: int32(binary.BigEndian.Uint32(b))})), nil
	case KindVarint:
		if len(b) == 0 {
			return nil, malformedValue("varint requires at least one byte")
		}
		v, err := VarintFromBytes(b)
		if err != nil {
			return nil, err
		}
		return []byte(v.String()), nil
	case KindUUID, KindTimeUUID:
		if len(b) != 16 {
			return nil, malformedValue("%s requires 16 bytes, got %d", k, len(b))
		}
		return []byte(UUID(b).String()), nil
	case KindInet:
		a, ok := netip.AddrFromSlice(b)
		if !ok {
			return nil, malformedValue("inet requires 4 or 16 bytes, got %d", len(b))
		}
		return []byte(a.String()), nil
	case KindDate:
		return textOfDecoded(DateCodec, k, b)
	case KindTime:
		return textOfDecoded(TimeOfDayCodec, k, b)
	case KindTimestamp:
		return textOfDecoded(TimestampCodec, k, b)
	case KindDuration:
		return textOfDecoded(DurationCodec, k, b)
	}
	return nil, typeValidation("type", "%s has no text form", k)
}

// textOfDecoded returns the String form of the value of kind k whose body
// is b, decoded with c.
func textOfDecoded[T fmt.Stringer](c Codec[T], k Kind, b []byte) ([]byte, error) {
	v, err := c.Decode(newValueReader(scalarTypes[k], CellPresent, wire.ChainOf(b), wire.Ref{}))
	if err != nil {
		return nil, err
	}
	return []byte(v.String()), nil
}

// maxPlainZeros bounds the zeros decimalPlain pads a decimal with, so a
// scale near the int32 limits does not print gigabytes of zeros; past it
// the decimal prints in scientific notation, as String prints it.
const maxPlainZeros = 4096

// decimalPlain returns d in plain notation, without an exponent: "12300"
// for 123 at scale -2 and "0.00000012" for 12 at scale 8.
func decimalPlain(d Decimal) string {
	digits := d.Unscaled.BigInt().String()
	sign := ""
	if digits[0] == '-' {
		sign, digits = "-", digits[1:]
	}
	scale := int64(d.Scale)
	switch {
	case scale <= 0:
		if -scale > maxPlainZeros {
			return d.String()
		}
		if digits == "0" {
			return "0"
		}
		return sign + digits + strings.Repeat("0", int(-scale))
	case scale-int64(len(digits)) > maxPlainZeros:
		return d.String()
	}
	if pad := scale - int64(len(digits)) + 1; pad > 0 {
		digits = strings.Repeat("0", int(pad)) + digits
	}
	point := len(digits) - int(scale)
	return sign + digits[:point] + "." + digits[point:]
}

// textFormKindNames lists textMarshalerKinds, and then extra, for error
// messages.
func textFormKindNames(extra ...string) string {
	names := make([]string, 0, len(textMarshalerKinds)+len(extra))
	for _, k := range textMarshalerKinds {
		names = append(names, k.String())
	}
	names = append(names, extra...)
	return strings.Join(names[:len(names)-1], ", ") + " or " + names[len(names)-1]
}
