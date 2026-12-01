// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"errors"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/internal/wire"
)

// TestTypeConstructorsErr checks that ScalarType and UDTType return an
// invalid DataType that reports why, as ListType does, instead of an error.
func TestTypeConstructorsErr(t *testing.T) {
	for name, typ := range map[string]DataType{
		"ScalarType(KindList)":         ScalarType(KindList),
		"ScalarType(Kind(0x000A))":     ScalarType(Kind(0x000A)),
		"UDTType without keyspace":     UDTType("", "u", ColumnSpec{Name: "a", Type: IntType}),
		"UDTType with a repeated name": UDTType("ks", "u", ColumnSpec{Name: "a", Type: IntType}, ColumnSpec{Name: "a", Type: IntType}),
		"UDTType with an invalid type": UDTType("ks", "u", ColumnSpec{Name: "a"}),
	} {
		err := typ.Err()
		if _, ok := errors.AsType[*ValidationError](err); !ok || typ.Kind() != KindInvalid {
			t.Errorf("%s = %v, Err %v; want an invalid type with a ValidationError", name, typ, err)
		}
		if err := ListType(typ).Err(); err == nil {
			t.Errorf("ListType(%s) is valid", name)
		}
	}
	if typ := ScalarType(KindInt); typ.Err() != nil || !typ.Equal(IntType) {
		t.Fatalf("ScalarType(KindInt) = %v, %v", typ, typ.Err())
	}
	udt := UDTType("ks", "u", ColumnSpec{Name: "a", Type: IntType})
	if udt.Err() != nil || udt.Kind() != KindUDT {
		t.Fatalf("UDTType = %v, %v", udt, udt.Err())
	}
}

// TestParserValidationErrors checks that the parsers and converters fail
// with a ValidationError whose text has one gocql: prefix.
func TestParserValidationErrors(t *testing.T) {
	second := func(_ any, err error) error { return err }
	cases := []struct {
		field string
		err   error
	}{
		{"uuid", second(ParseUUID("xyz"))},
		{"uuid", second(UUIDFromBytes([]byte{1}))},
		{"timeuuid", second(ParseTimeUUID("xyz"))},
		{"timeuuid", second(TimeUUIDFromBytes([]byte{1}))},
		{"timeuuid", second(TimeUUIDFromBytes(MustParseUUID("b4f00409-cef8-4822-802c-deb20704c365").Bytes()))},
		{"timeuuid", second(TimeUUIDFromUUID(MustParseUUID("b4f00409-cef8-4822-802c-deb20704c365")))},
		{"date", second(ParseDate("2026-13-01"))},
		{"date", second(ParseDate("2026-02-30"))},
		{"date", second(ParseDate("-9999999999-01-01"))},
		{"time", second(ParseTimeOfDay("25:00"))},
		{"timestamp", second(ParseTimestamp("noon"))},
		{"duration", second(ParseDuration("1x"))},
		{"duration", second(Duration{Days: 1}.TimeDuration())},
		{"varint", second(VarintFromBytes(nil))},
		{"timestamp", TimestampValue(time.Time{}).Err()},
	}
	for i, c := range cases {
		v, ok := errors.AsType[*ValidationError](c.err)
		if !ok || v.Field != c.field {
			t.Errorf("case %d: %v, want a ValidationError of %q", i, c.err, c.field)
			continue
		}
		if text := c.err.Error(); strings.Count(text, "gocql:") != 1 || !strings.HasPrefix(text, "gocql: invalid "+c.field+": ") {
			t.Errorf("case %d: %q", i, text)
		}
	}
	if got := TimestampValue(time.Time{}).Err().Error(); got != "gocql: invalid timestamp: zero time.Time; bind a cql.Nullable[time.Time] or a nil *time.Time for NULL" {
		t.Fatalf("TimestampValue(time.Time{}).Err() = %q", got)
	}
	if u, err := TimeUUIDFromBytes(MustParseTimeUUID("f81d4fae-7dec-11d0-a765-00a0c91e6bf6").Bytes()); err != nil || u.String() != "f81d4fae-7dec-11d0-a765-00a0c91e6bf6" {
		t.Fatalf("TimeUUIDFromBytes = %v, %v", u, err)
	}
}

// TestValueAddr checks that Value.Addr reads an inet as a netip.Addr.
func TestValueAddr(t *testing.T) {
	addr := netip.MustParseAddr("192.0.2.1")
	if got, err := InetValue(addr).Addr(); err != nil || got != addr {
		t.Fatalf("Addr = %v, %v", got, err)
	}
	if _, err := IntValue(1).Addr(); err == nil || !strings.Contains(err.Error(), "Addr: int is not inet") {
		t.Fatalf("Addr of an int: %v", err)
	}
}

// TestValueEntryIsEntry checks that ValueEntry is Entry[Value, Value].
func TestValueEntryIsEntry(t *testing.T) {
	var e Entry[Value, Value] = ValueEntry{Key: TextValue("k"), Value: IntValue(1)}
	m := MapValue(TextType, IntType, e)
	if err := m.Err(); err != nil {
		t.Fatal(err)
	}
	if err := MapValue(TextType, IntType, ValueEntry{Key: TextValue("k"), Value: NullValue()}).Err(); err == nil {
		t.Fatal("a NULL map value was accepted")
	}
	if err := ListValue(IntType, NullValue()).Err(); err == nil {
		t.Fatal("a NULL list element was accepted")
	}
	if err := TupleValue(TupleType(IntType), NullValue()).Err(); err != nil {
		t.Fatalf("a NULL tuple member: %v", err)
	}
}

// TestValueCloneReleased checks that Value.Clone copies a decoded value out
// of its page, and panics with ErrReleased once the page is released.
func TestValueCloneReleased(t *testing.T) {
	chain := wire.ChainOf([]byte("abc"))
	lease := wire.NewLease(chain, nil)
	v, err := ValueCodec.Decode(valueReaderFromLease(TextType, CellPresent, chain, lease))
	if err != nil {
		t.Fatal(err)
	}
	kept := v.Clone()
	lease.Release()
	if s, err := kept.Text(); err != nil || s != "abc" {
		t.Fatalf("clone = %q, %v", s, err)
	}
	defer func() {
		if r, _ := recover().(error); !errors.Is(r, ErrReleased) {
			t.Fatalf("Clone after release: %v", r)
		}
	}()
	v.Clone()
	t.Fatal("Clone after release did not panic")
}
