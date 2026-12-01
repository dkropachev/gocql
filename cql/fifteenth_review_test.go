// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"errors"
	"math/big"
	"strings"
	"testing"
	"time"
)

// TestValueErr checks that Value.Err and DataType.Err return the reason a
// constructor could not build a value or type, and nil otherwise.
func TestValueErr(t *testing.T) {
	for name, v := range map[string]Value{
		"int":   IntValue(1),
		"null":  NullValue(),
		"unset": UnsetValue(),
		"typed null": func() Value {
			v := ValueOf(IntType, Int32Codec, 0)
			if err := v.Err(); err != nil {
				t.Fatal(err)
			}
			return v
		}(),
		"list": ListValue(IntType, IntValue(1)),
	} {
		if err := v.Err(); err != nil {
			t.Errorf("%s: Err = %v", name, err)
		}
	}
	bad := ListValue(IntType, TextValue("a"))
	if err := bad.Err(); err == nil {
		t.Fatal("ListValue with a text element: Err = nil")
	} else if _, bindErr := bad.Int64(); bindErr == nil || bindErr.Error() != err.Error() {
		t.Fatalf("accessor error %v, Err %v", bindErr, err)
	}
	var ve *ValidationError
	if err := (Value{}).Err(); !errors.As(err, &ve) {
		t.Fatalf("zero Value: Err = %v", err)
	}
	if err := TimestampValue(time.Time{}).Err(); err == nil {
		t.Fatal("zero-time TimestampValue: Err = nil")
	}

	if err := IntType.Err(); err != nil {
		t.Fatalf("IntType.Err = %v", err)
	}
	if err := ListType(IntType).Err(); err != nil {
		t.Fatalf("list<int>: Err = %v", err)
	}
	if err := (DataType{}).Err(); err == nil || !strings.Contains(err.Error(), "invalid zero DataType") {
		t.Fatalf("zero DataType: Err = %v", err)
	}
	if err := ListType(DataType{}).Err(); err == nil || !strings.Contains(err.Error(), "invalid zero DataType") {
		t.Fatalf("list of the zero DataType: Err = %v", err)
	}
	if err := VectorType(IntType, 0).Err(); err == nil {
		t.Fatal("zero-dimension vector: Err = nil")
	}
}

// TestIntLengths checks that the cursor and stream reader lengths are ints.
func TestIntLengths(t *testing.T) {
	c := ValueCursor{}
	var n int = c.Remaining()
	if n != 0 {
		t.Fatalf("zero cursor Remaining = %d", n)
	}
	var r *StreamValueReader
	n = r.Remaining()
	if n != 0 {
		t.Fatalf("nil reader Remaining = %d", n)
	}
	var take func(int) (Bytes, error) = c.Take
	if _, err := take(1); err == nil {
		t.Fatal("zero cursor Take: no error")
	}
	var dst []int32
	var reserve func(*[]int32, int) error = func(d *[]int32, n int) error { return r.Reserve(d, n) }
	if err := reserve(&dst, 0); err != nil {
		t.Fatalf("Reserve(0) = %v", err)
	}
}

// TestNumericCompare checks Varint.Compare, Decimal.Compare and
// Decimal.Sign.
func TestNumericCompare(t *testing.T) {
	if VarintFromInt64(-3).Compare(VarintFromInt64(2)) != -1 || VarintFromInt64(300).Compare(VarintFromInt64(2)) != 1 || VarintFromInt64(5).Compare(VarintFromInt64(5)) != 0 {
		t.Fatal("Varint.Compare")
	}
	one := CodecTestMust(ParseDecimal("1.0"))
	if one.Compare(CodecTestMust(ParseDecimal("1.00"))) != 0 || one.Compare(CodecTestMust(ParseDecimal("1.5"))) != -1 {
		t.Fatal("Decimal.Compare")
	}
	for s, want := range map[string]int{"-0.5": -1, "0.00": 0, "12.30": 1, "-1E+3": -1} {
		if got := CodecTestMust(ParseDecimal(s)).Sign(); got != want {
			t.Errorf("Sign(%s) = %d, want %d", s, got, want)
		}
	}
	if (Decimal{}).Sign() != 0 {
		t.Fatal("zero Decimal Sign")
	}
}

// TestTimeOfDayTimeDuration checks the renamed TimeOfDay conversion.
func TestTimeOfDayTimeDuration(t *testing.T) {
	if got := TimeOfDay(90 * time.Minute).TimeDuration(); got != 90*time.Minute {
		t.Fatalf("TimeDuration = %v", got)
	}
}

// TestParseVarintBytes checks ParseVarint and Varint.Bytes against
// VarintFromBytes and big.Int.
func TestParseVarintBytes(t *testing.T) {
	cases := []struct {
		text  string
		bytes []byte
	}{
		{"0", []byte{0}},
		{"1", []byte{1}},
		{"-1", []byte{0xff}},
		{"127", []byte{0x7f}},
		{"128", []byte{0x00, 0x80}},
		{"-128", []byte{0x80}},
		{"-129", []byte{0xff, 0x7f}},
		{"+256", []byte{0x01, 0x00}},
		{"123456789012345678901234567890", nil},
	}
	for _, c := range cases {
		v, err := ParseVarint(c.text)
		if err != nil {
			t.Fatalf("ParseVarint(%q): %v", c.text, err)
		}
		want, _ := new(big.Int).SetString(c.text, 10)
		if v.BigInt().Cmp(want) != 0 {
			t.Fatalf("ParseVarint(%q) = %v", c.text, v)
		}
		b := v.Bytes()
		if c.bytes != nil && string(b) != string(c.bytes) {
			t.Fatalf("%s.Bytes() = %x, want %x", c.text, b, c.bytes)
		}
		back, err := VarintFromBytes(b)
		if err != nil || back != v {
			t.Fatalf("VarintFromBytes(%x) = %v, %v", b, back, err)
		}
		// Bytes is a copy.
		b[0] ^= 0xff
		if v.Bytes()[0] == b[0] {
			t.Fatalf("%s.Bytes() shares storage", c.text)
		}
	}
	for _, s := range []string{"", "1.5", "0x10", "1_000", " 1"} {
		var ve *ValidationError
		if _, err := ParseVarint(s); !errors.As(err, &ve) {
			t.Errorf("ParseVarint(%q) = %v, want a ValidationError", s, err)
		}
	}
}

// TestValueDate checks the Date accessor and the accessor errors, which
// name the accessor and the kinds it reads.
func TestValueDate(t *testing.T) {
	d := DateFromTime(time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC))
	got, err := DateValue(d).Date()
	if err != nil || got != d {
		t.Fatalf("Date = %v, %v", got, err)
	}
	var ve *ValidationError
	if _, err := TimestampValue(time.Now()).Date(); !errors.As(err, &ve) || !strings.Contains(err.Error(), "Date: timestamp is not date") {
		t.Fatalf("Date of a timestamp: %v", err)
	}
	if _, err := IntValue(1).Text(); !errors.As(err, &ve) || !strings.Contains(err.Error(), "Text: int is not text or ascii") {
		t.Fatalf("Text of an int: %v", err)
	}
	if _, err := TextValue("a").Int64(); err == nil || !strings.Contains(err.Error(), "Int64: text is not tinyint, smallint, int, bigint, counter or varint") {
		t.Fatalf("Int64 of text: %v", err)
	}
	if _, err := NullValue().Date(); !errors.Is(err, ErrNull) || !strings.Contains(err.Error(), "Date:") {
		t.Fatalf("Date of NULL: %v", err)
	}
	if _, err := IntValue(1).Field("a"); err == nil || !strings.Contains(err.Error(), "Field: int is not udt") {
		t.Fatalf("Field of an int: %v", err)
	}
}

// TestNullableGetOr checks Nullable.Get and Nullable.Or.
func TestNullableGetOr(t *testing.T) {
	if v, ok := NonNull("a").Get(); !ok || v != "a" {
		t.Fatalf("NonNull Get = %q, %v", v, ok)
	}
	if v, ok := (Nullable[string]{}).Get(); ok || v != "" {
		t.Fatalf("NULL Get = %q, %v", v, ok)
	}
	if NonNull(3).Or(7) != 3 || (Nullable[int]{}).Or(7) != 7 {
		t.Fatal("Or")
	}
}
