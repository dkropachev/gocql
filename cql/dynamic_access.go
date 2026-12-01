// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"encoding/hex"
	"math"
	"strconv"
	"strings"
)

// Len returns the number of elements of a present list, set or vector, of
// entries of a present map, or of fields of a present tuple or UDT. It
// returns 0 for any other value.
func (v Value) Len() int {
	if v.state != CellPresent || descriptorOf(v.typ) == nil {
		return 0
	}
	switch v.typ.Kind() {
	case KindList, KindSet, KindMap, KindTuple, KindUDT, KindVector:
		return v.count
	}
	return 0
}

// Field returns the field named name of a present UDT. It returns a
// ValidationError for a name the UDT does not have. A decoded UDT is read
// from its start up to the field, so a loop over every field should use
// Fields. A decoded field may borrow the response; see Clone.
func (v Value) Field(name string) (Value, error) {
	if err := v.require("Field", KindUDT); err != nil {
		return Value{}, err
	}
	index := -1
	for i, f := range columnSlice(descriptorOf(v.typ).Fields) {
		if f.Name == name {
			index = i
			break
		}
	}
	if index < 0 {
		return Value{}, typeValidation("field", "%s has no field %q", v.typ, name)
	}
	fields, err := v.iterFields()
	if err != nil {
		return Value{}, err
	}
	for i := 0; fields.Next(); i++ {
		if i == index {
			return fields.Value().Value, nil
		}
	}
	if err := fields.Err(); err != nil {
		return Value{}, err
	}
	return Value{}, typeValidation("field", "%s has no field %q", v.typ, name)
}

// At returns the member at index i of a present tuple, or the element at
// index i of a present list, set or vector. It returns a ValidationError
// for an index outside [0, Len). A decoded value is read from its start up
// to the member, so a loop over every member should use Elements. A decoded
// member may borrow the response; see Clone.
func (v Value) At(i int) (Value, error) {
	if err := v.require("At", KindTuple, KindList, KindSet, KindVector); err != nil {
		return Value{}, err
	}
	if i < 0 || i >= v.count {
		return Value{}, typeValidation("index", "index %d out of range for %s of %d members", i, v.typ, v.count)
	}
	elements, err := v.iterElements()
	if err != nil {
		return Value{}, err
	}
	for n := 0; elements.Next(); n++ {
		if n == i {
			return elements.Value(), nil
		}
	}
	if err := elements.Err(); err != nil {
		return Value{}, err
	}
	return Value{}, typeValidation("index", "index %d out of range for %s", i, v.typ)
}

// String returns the value as a CQL literal, such as 'text', 0x0102,
// [1, 2], {'k': 1} or (1, 'a'), for logs and debugging. A NULL is null, an
// UNSET is unset, an empty value is empty, the zero Value is <invalid>, and
// a Value a constructor could not build is <invalid: reason>.
// A member that does not decode, or a view whose page was released, prints
// as <error: ...> instead of failing.
func (v Value) String() string {
	var b strings.Builder
	v.format(&b)
	return b.String()
}

func (v Value) format(b *strings.Builder) {
	if untypedMarker(v) {
		if v.state == CellNull {
			b.WriteString("null")
		} else {
			b.WriteString("unset")
		}
		return
	}
	if validateDataType(v.typ) != nil {
		// <invalid>, or <invalid: reason> for a Value a constructor could
		// not build.
		b.WriteString(v.typ.String())
		return
	}
	switch v.state {
	case CellPresent:
	case CellNull:
		b.WriteString("null")
		return
	case CellUnset:
		b.WriteString("unset")
		return
	case CellEmpty:
		b.WriteString("empty")
		return
	default:
		b.WriteString("<invalid>")
		return
	}
	fail := func(err error) {
		b.WriteString("<error: ")
		b.WriteString(err.Error())
		b.WriteString(">")
	}
	quoted := func(s string) {
		b.WriteByte('\'')
		b.WriteString(strings.ReplaceAll(s, "'", "''"))
		b.WriteByte('\'')
	}
	if err := checkBytesAlive(v.bytes); err != nil {
		fail(err)
		return
	}
	switch v.typ.Kind() {
	case KindBoolean:
		b.WriteString(strconv.FormatBool(v.bits != 0))
	case KindTinyInt, KindSmallInt, KindInt, KindBigInt, KindCounter:
		b.WriteString(strconv.FormatInt(int64(v.bits), 10))
	case KindFloat:
		b.WriteString(strconv.FormatFloat(float64(math.Float32frombits(uint32(v.bits))), 'g', -1, 32))
	case KindDouble:
		b.WriteString(strconv.FormatFloat(math.Float64frombits(v.bits), 'g', -1, 64))
	case KindText, KindASCII:
		quoted(textView(v.bytes).string())
	case KindBlob, KindCustom:
		b.WriteString("0x")
		b.WriteString(hex.EncodeToString(v.bytes.ownedBytes()))
	case KindUUID, KindTimeUUID:
		b.WriteString(v.uuid.String())
	case KindInet:
		quoted(v.inet.String())
	case KindDate:
		quoted(Date(int32(v.bits)).String())
	case KindTime:
		quoted(TimeOfDay(int64(v.bits)).String())
	case KindTimestamp:
		quoted(Timestamp(int64(v.bits)).String())
	case KindDuration:
		b.WriteString(v.duration.String())
	case KindVarint, KindDecimal:
		n, err := varintOf(v.bytes)
		if err != nil {
			fail(err)
			return
		}
		if v.typ.Kind() == KindVarint {
			b.WriteString(n.String())
		} else {
			b.WriteString(Decimal{Scale: v.scale, Unscaled: n}.String())
		}
	case KindList, KindVector, KindSet, KindTuple:
		open, end := "[", "]"
		switch v.typ.Kind() {
		case KindSet:
			open, end = "{", "}"
		case KindTuple:
			open, end = "(", ")"
		}
		b.WriteString(open)
		sep := ""
		for e, err := range v.Elements() {
			b.WriteString(sep)
			sep = ", "
			if err != nil {
				fail(err)
				break
			}
			e.format(b)
		}
		b.WriteString(end)
	case KindMap:
		b.WriteString("{")
		sep := ""
		for e, err := range v.Entries() {
			b.WriteString(sep)
			sep = ", "
			if err != nil {
				fail(err)
				break
			}
			e.Key.format(b)
			b.WriteString(": ")
			e.Value.format(b)
		}
		b.WriteString("}")
	case KindUDT:
		b.WriteString("{")
		sep := ""
		for f, err := range v.Fields() {
			b.WriteString(sep)
			sep = ", "
			if err != nil {
				fail(err)
				break
			}
			b.WriteString(f.Name)
			b.WriteString(": ")
			f.Value.format(b)
		}
		b.WriteString("}")
	default:
		b.WriteString("<invalid>")
	}
}

// Any returns the value as the natural Go type of its kind, for code that
// handles values generically, such as a JSON export or a REPL:
//
//	boolean                    bool
//	tinyint, smallint, int     int8, int16, int32
//	bigint, counter            int64
//	float, double              float32, float64
//	text, ascii                string
//	blob, custom               []byte
//	uuid, timeuuid             UUID, TimeUUID
//	inet                       netip.Addr
//	date                       Date
//	time                       TimeOfDay
//	timestamp                  time.Time, in UTC
//	duration                   Duration
//	varint, decimal            Varint, Decimal
//	list, set, vector, tuple   []any
//	map                        []Entry[any, any], in the order the value holds
//	UDT                        map[string]any, by field name
//
// A map is a slice of entries rather than a Go map because its keys may be
// blobs, collections or tuples, which a Go map cannot key by. NULL, typed or
// not, returns nil, at the top and as a member; so do an empty and an UNSET
// value, which State tells apart. Every result owns its storage, so it
// outlives the response. It fails for the zero Value, a Value a constructor
// could not build, and a member that does not decode.
func (v Value) Any() (any, error) {
	if untypedMarker(v) {
		return nil, nil
	}
	if err := validateDataType(v.typ); err != nil {
		return nil, err
	}
	if v.state != CellPresent {
		return nil, nil
	}
	switch v.typ.Kind() {
	case KindBoolean:
		return v.Bool()
	case KindTinyInt:
		n, err := v.Int64()
		return int8(n), err
	case KindSmallInt:
		n, err := v.Int64()
		return int16(n), err
	case KindInt:
		n, err := v.Int64()
		return int32(n), err
	case KindBigInt, KindCounter:
		return v.Int64()
	case KindFloat:
		f, err := v.Float64()
		return float32(f), err
	case KindDouble:
		return v.Float64()
	case KindText, KindASCII:
		return v.Text()
	case KindBlob, KindCustom:
		return v.Bytes()
	case KindUUID:
		return v.UUID()
	case KindTimeUUID:
		return v.TimeUUID()
	case KindInet:
		return v.Addr()
	case KindDate:
		return Date(int32(v.bits)), nil
	case KindTime:
		return v.TimeOfDay()
	case KindTimestamp:
		return v.Time()
	case KindDuration:
		return v.Duration()
	case KindVarint:
		return v.Varint()
	case KindDecimal:
		return v.Decimal()
	case KindList, KindSet, KindVector, KindTuple:
		out := make([]any, 0, v.Len())
		for e, err := range v.Elements() {
			if err != nil {
				return nil, err
			}
			a, err := e.Any()
			if err != nil {
				return nil, err
			}
			out = append(out, a)
		}
		return out, nil
	case KindMap:
		out := make([]Entry[any, any], 0, v.Len())
		for e, err := range v.Entries() {
			if err != nil {
				return nil, err
			}
			k, err := e.Key.Any()
			if err != nil {
				return nil, err
			}
			value, err := e.Value.Any()
			if err != nil {
				return nil, err
			}
			out = append(out, Entry[any, any]{Key: k, Value: value})
		}
		return out, nil
	case KindUDT:
		out := make(map[string]any, v.Len())
		for f, err := range v.Fields() {
			if err != nil {
				return nil, err
			}
			a, err := f.Value.Any()
			if err != nil {
				return nil, err
			}
			out[f.Name] = a
		}
		return out, nil
	}
	return nil, typeValidation("value", "no Go type for %s", v.typ)
}
