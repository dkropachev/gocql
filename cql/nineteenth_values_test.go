// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"encoding/json"
	"errors"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/internal/wire"
)

// TestValueConstructorsReportContent checks that a scalar constructor whose
// payload cannot be bound returns a failed Value whose Err is a
// ValidationError, instead of failing only when it is bound.
func TestValueConstructorsReportContent(t *testing.T) {
	for name, v := range map[string]Value{
		"text":     TextValue("\xff"),
		"ascii":    ASCIIValue("é"),
		"ascii2":   ASCIIValue("\xff"),
		"inet":     InetValue(netip.Addr{}),
		"inetzone": InetValue(netip.MustParseAddr("fe80::1%eth0")),
		"time":     TimeOfDayValue(-1),
		"timeday":  TimeOfDayValue(TimeOfDay(24 * time.Hour)),
		"duration": DurationValue(Duration{Months: 1, Days: -1}),
		"timeuuid": TimeUUIDValue(TimeUUID(NewRandomUUID())),
		"zerotu":   TimeUUIDValue(TimeUUID{}),
	} {
		err := v.Err()
		var ve *ValidationError
		if !errors.As(err, &ve) || ve.Field != "value" {
			t.Errorf("%s: Err = %v, want a ValidationError of field value", name, err)
			continue
		}
		if strings.Count(err.Error(), "gocql:") != 1 {
			t.Errorf("%s: %q has more than one gocql: prefix", name, err)
		}
		if _, err := encodeValueOwned(TextType, ValueCodec, v); err == nil {
			t.Errorf("%s: binding the failed value succeeded", name)
		}
	}
	for name, v := range map[string]Value{
		"text":     TextValue("é"),
		"ascii":    ASCIIValue("a"),
		"inet":     InetValue(netip.MustParseAddr("10.0.0.1")),
		"time":     TimeOfDayValue(TimeOfDay(time.Hour)),
		"duration": DurationValue(Duration{Months: -1, Days: -1}),
		"timeuuid": TimeUUIDValue(NewTimeUUID()),
	} {
		if err := v.Err(); err != nil {
			t.Errorf("%s: Err = %v", name, err)
		}
	}
	if s, err := ASCIIValue("abc").Text(); err != nil || s != "abc" || ASCIIValue("abc").Type().Kind() != KindASCII {
		t.Fatalf("ASCIIValue = %q, %v", s, err)
	}
	// A text value binds an ascii column only when it is ASCII.
	if _, err := encodeValueOwned(ASCIIType, ValueCodec, TextValue("é")); !isValueError(err) {
		t.Fatalf("text é into ascii: %v", err)
	}
}

func isValueError(err error) bool {
	var ve *ValidationError
	return errors.As(err, &ve) && ve.Field == "value"
}

func isProtocolError(err error) bool {
	var pe *ProtocolError
	return errors.As(err, &pe)
}

// codecFailure is one failure case of a built-in codec: run fails with err,
// which must be a ValidationError of field value or, when protocol is set,
// a ProtocolError.
type codecFailure struct {
	name     string
	run      func() error
	protocol bool
}

func encodeCase[T any](name string, typ DataType, c Encoder[T], v T) codecFailure {
	return codecFailure{name: "encode " + name, run: func() error {
		_, err := encodeValueOwned(typ, c, v)
		return err
	}}
}

func decodeCase[T any](name string, typ DataType, c Decoder[T], body []byte, protocol bool) codecFailure {
	return codecFailure{name: "decode " + name, protocol: protocol, run: func() error {
		_, err := decodeValue(encodedValue{typ: typ, body: BorrowBytes(body)}, c)
		return err
	}}
}

// TestCodecContentErrors runs every built-in codec through the failures of
// its content: a value the codec cannot encode fails with a ValidationError
// of field value, and a body that is not a value of its type with a
// ProtocolError, each with one gocql: prefix.
func TestCodecContentErrors(t *testing.T) {
	v4 := NewRandomUUID()
	cases := []codecFailure{
		encodeCase("text", TextType, StringCodec, "\xff"),
		encodeCase("ascii", ASCIIType, StringCodec, "é"),
		encodeCase("text view", TextType, TextViewCodec, BorrowText("\xff")),
		encodeCase("ascii view", ASCIIType, TextViewCodec, BorrowText("é")),
		encodeCase("smallint range", SmallIntType, Int64Codec, 1<<20),
		encodeCase("tinyint range", TinyIntType, Int32Codec, 300),
		encodeCase("float range", FloatType, Float64Codec, 1e300),
		encodeCase("timeuuid", TimeUUIDType, TimeUUIDCodec, TimeUUID(v4)),
		encodeCase("uuid as timeuuid", TimeUUIDType, UUIDCodec, v4),
		encodeCase("inet", InetType, AddrCodec, netip.Addr{}),
		encodeCase("time", TimeType, TimeOfDayCodec, -1),
		encodeCase("duration", DurationType, DurationCodec, Duration{Days: 1, Nanoseconds: -1}),
		encodeCase("varint view", VarintType, VarintViewCodec, Bytes{}),
		encodeCase("list element", ListType(TextType), ListCodec(StringCodec), []string{"a", "\xff"}),
		encodeCase("map key", MapType(TextType, IntType), MapCodec(StringCodec, Int32Codec), map[string]int32{"\xff": 1}),
		decodeCase("int empty", IntType, Int32Codec, []byte{}, false),
		decodeCase("bool", BooleanType, BoolCodec, []byte{2}, true),
		decodeCase("int width", IntType, Int32Codec, []byte{1, 2, 3}, true),
		decodeCase("bigint width", BigIntType, Int64Codec, []byte{1, 2, 3}, true),
		decodeCase("uuid width", UUIDType, UUIDCodec, []byte{1}, true),
		decodeCase("timeuuid", TimeUUIDType, TimeUUIDCodec, v4[:], true),
		decodeCase("inet", InetType, AddrCodec, []byte{1, 2, 3, 4, 5}, true),
		decodeCase("text", TextType, StringCodec, []byte{0xff}, true),
		decodeCase("ascii", ASCIIType, TextViewCodec, []byte("é"), true),
		decodeCase("time", TimeType, TimeOfDayCodec, []byte{0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}, true),
		decodeCase("duration signs", DurationType, DurationCodec, []byte{2, 1, 0}, true),
		decodeCase("varint", VarintType, VarintCodec, []byte{}, true),
		decodeCase("decimal", DecimalType, DecimalCodec, []byte{0, 0, 1}, true),
		decodeCase("list element", ListType(BooleanType), ListCodec(BoolCodec), []byte{0, 0, 0, 1, 0, 0, 0, 1, 7}, true),
		decodeCase("dynamic", BooleanType, ValueCodec, []byte{9}, true),
		decodeCase("duration months", DurationType, TimeDurationCodec, []byte{2, 0, 0}, false),
		decodeCase("varint range", VarintType, Int8Codec, []byte{1, 0}, false),
	}
	for _, c := range cases {
		err := c.run()
		if err == nil {
			t.Errorf("%s: no error", c.name)
			continue
		}
		if c.protocol && !isProtocolError(err) {
			t.Errorf("%s: %v (%T) is not a ProtocolError", c.name, err, err)
		}
		var ve *ValidationError
		if !c.protocol && !isValueError(err) && !(errors.As(err, &ve) && ve.Field == "varint") {
			t.Errorf("%s: %v (%T) is not a ValidationError of field value", c.name, err, err)
		}
		if strings.Count(err.Error(), "gocql:") != 1 {
			t.Errorf("%s: %q has more than one gocql: prefix", c.name, err)
		}
	}
}

// TestStringCodecNullNamesString checks that decoding NULL with StringCodec
// names string, not the view it decodes through.
func TestStringCodecNullNamesString(t *testing.T) {
	_, err := StringCodec.Decode(nullReader(TextType))
	if !errors.Is(err, ErrNull) || !strings.Contains(err.Error(), "into string") {
		t.Fatalf("Decode(NULL) = %v", err)
	}
}

// TestValueTextViewSinglePrefix checks that a text Value read with TextView
// reports invalid content with one gocql: prefix.
func TestValueTextViewSinglePrefix(t *testing.T) {
	_, err := TextValue("\xff").TextView()
	if !isValueError(err) || strings.Count(err.Error(), "gocql:") != 1 {
		t.Fatalf("TextView = %v", err)
	}
}

// TestParseTimestampTruncatesAndEpoch checks that ParseTimestamp truncates a
// fraction finer than a millisecond, as TimestampFromTime does, and reads
// the milliseconds-since-epoch form.
func TestParseTimestampTruncatesAndEpoch(t *testing.T) {
	at := time.Date(2026, 1, 2, 3, 4, 5, 123456789, time.UTC)
	for in, want := range map[string]Timestamp{
		"2026-01-02T03:04:05.123456789Z": TimestampFromTime(at),
		"2026-01-02 03:04:05.1239":       TimestampFromTime(at),
		"1767323045123":                  1767323045123,
		"-5":                             -5,
		"+5":                             5,
		"0":                              0,
	} {
		got, err := ParseTimestamp(in)
		if err != nil || got != want {
			t.Errorf("ParseTimestamp(%q) = %d, %v; want %d", in, got, err, want)
		}
	}
	for _, in := range []string{"", "+-5", "99999999999999999999", "12a", "--1"} {
		if _, err := ParseTimestamp(in); err == nil {
			t.Errorf("ParseTimestamp(%q): no error", in)
		}
	}
	var got struct{ At Timestamp }
	src, err := json.Marshal(struct{ At time.Time }{at})
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(src, &got); err != nil || got.At != TimestampFromTime(at) {
		t.Fatalf("json.Unmarshal(%s) = %d, %v", src, got.At, err)
	}
}

// TestMustParseValues checks the Must parsers: each returns its Parse
// function's value and panics with its error.
func TestMustParseValues(t *testing.T) {
	if MustParseDecimal("1.5") != must(ParseDecimal("1.5")) {
		t.Fatal("MustParseDecimal")
	}
	if MustParseVarint("-42").Compare(VarintFromInt64(-42)) != 0 {
		t.Fatal("MustParseVarint")
	}
	if MustParseDate("2026-01-02") != must(ParseDate("2026-01-02")) {
		t.Fatal("MustParseDate")
	}
	if MustParseTimestamp("1000") != 1000 {
		t.Fatal("MustParseTimestamp")
	}
	if MustParseDuration("1h") != (Duration{Nanoseconds: int64(time.Hour)}) {
		t.Fatal("MustParseDuration")
	}
	if MustParseTimeOfDay("01:00") != TimeOfDay(time.Hour) {
		t.Fatal("MustParseTimeOfDay")
	}
	for name, f := range map[string]func(){
		"decimal":   func() { MustParseDecimal("x") },
		"varint":    func() { MustParseVarint("x") },
		"date":      func() { MustParseDate("x") },
		"timestamp": func() { MustParseTimestamp("x") },
		"duration":  func() { MustParseDuration("x") },
		"time":      func() { MustParseTimeOfDay("x") },
	} {
		func() {
			defer func() {
				err, _ := recover().(error)
				var ve *ValidationError
				if !errors.As(err, &ve) {
					t.Errorf("%s: panic %v, want a ValidationError", name, err)
				}
			}()
			f()
		}()
	}
}

// TestMaybeEmptyEncoderDecoder checks the one-direction empty wrappers.
func TestMaybeEmptyEncoderDecoder(t *testing.T) {
	enc := MaybeEmptyEncoder[int32](Int32Codec)
	dec := MaybeEmptyDecoder[int32](Int32Codec)
	for _, in := range []MaybeEmpty[int32]{{Empty: true}, {Value: 7}} {
		encoded, err := encodeValueOwned(IntType, enc, in)
		if err != nil {
			t.Fatal(err)
		}
		out, err := decodeValue(encoded, dec)
		if err != nil || out != in {
			t.Fatalf("round trip %+v = %+v, %v", in, out, err)
		}
		if got := dec.Clone(out); got != in {
			t.Fatalf("Clone = %+v", got)
		}
	}
	if err := enc.CheckType(TextType); err == nil {
		t.Fatal("encoder accepted text")
	}
	if err := dec.CheckType(TextType); err == nil {
		t.Fatal("decoder accepted text")
	}
	if err := MaybeEmptyEncoder[int32](nil).CheckType(IntType); err == nil {
		t.Fatal("nil encoder accepted")
	}
	if err := MaybeEmptyDecoder[int32](nil).CheckType(IntType); err == nil {
		t.Fatal("nil decoder accepted")
	}
	if _, err := MaybeEmptyDecoder[int32](Int32Codec).(NullDecoder[MaybeEmpty[int32]]).DecodeNull(IntType); !errors.Is(err, ErrNull) {
		t.Fatalf("DecodeNull = %v", err)
	}
	// A struct field and a list element compile through them.
	list := ListCodec(MaybeEmptyCodec[int32](Int32Codec))
	encoded, err := encodeValueOwned(ListType(IntType), list, []MaybeEmpty[int32]{{Empty: true}, {Value: 3}})
	if err != nil {
		t.Fatal(err)
	}
	if out, err := decodeValue(encoded, ListDecoder(MaybeEmptyDecoder[int32](Int32Codec))); err != nil || len(out) != 2 || !out[0].Empty || out[1].Value != 3 {
		t.Fatalf("list = %+v, %v", out, err)
	}
}

// TestValueWriterWriteString checks that WriteString appends the string and
// returns its length, and that a writer holding NULL rejects it.
func TestValueWriterWriteString(t *testing.T) {
	builder := wire.NewBuilder(0)
	w := newValueWriter(builder, TextType, true)
	if n, err := w.WriteString("abc"); n != 3 || err != nil {
		t.Fatalf("WriteString = %d, %v", n, err)
	}
	if n, err := w.WriteString(""); n != 0 || err != nil {
		t.Fatalf("WriteString empty = %d, %v", n, err)
	}
	if err := finishValueWriter(w); err != nil {
		t.Fatal(err)
	}
	chain, err := builder.Freeze()
	if err != nil {
		t.Fatal(err)
	}
	b := make([]byte, chain.Len())
	if _, err := chain.CopyTo(b); err != nil || string(b[4:]) != "abc" {
		t.Fatalf("body = %q, %v", b, err)
	}
	null := newValueWriter(wire.NewBuilder(0), TextType, true)
	_ = null.Null()
	if n, err := null.WriteString("x"); n != 0 || err == nil {
		t.Fatalf("WriteString after Null = %d, %v", n, err)
	}
	abortValueWriter(null)
}

// TestRepeatedMembers checks that SetValue, MapValue and ValueOf reject a
// repeated set element or map key, compared as encoded bytes, and that a
// failed decode returns no partly decoded value.
func TestRepeatedMembers(t *testing.T) {
	for name, v := range map[string]Value{
		"map":          MapValue(TextType, IntType, ValueEntry{Key: TextValue("a"), Value: IntValue(1)}, ValueEntry{Key: TextValue("a"), Value: IntValue(2)}),
		"set":          SetValue(IntType, IntValue(2), IntValue(1), IntValue(2)),
		"set widened":  SetValue(BigIntType, IntValue(1), BigIntValue(1)),
		"entries":      ValueOf(MapType(IntType, IntType), MapEntriesCodec(Int32Codec, Int32Codec), []Entry[int32, int32]{{1, 1}, {1, 2}}),
		"set of slice": ValueOf(SetType(IntType), SetCodec(Int32Codec), []int32{4, 4}),
	} {
		var ve *ValidationError
		if err := v.Err(); !errors.As(err, &ve) || !strings.Contains(err.Error(), "repeats") {
			t.Errorf("%s: Err = %v", name, err)
		}
	}
	for name, v := range map[string]Value{
		"map": MapValue(TextType, IntType, ValueEntry{Key: TextValue("a"), Value: IntValue(1)}, ValueEntry{Key: TextValue("b"), Value: IntValue(1)}),
		"set": SetValue(IntType, IntValue(1), IntValue(2)),
		"one": SetValue(IntType, IntValue(1)),
	} {
		if err := v.Err(); err != nil {
			t.Errorf("%s: Err = %v", name, err)
		}
	}
	// A repeated element sent by a server fails to decode into a Go map,
	// which comes back nil.
	body := []byte{0, 0, 0, 2, 0, 0, 0, 4, 0, 0, 0, 1, 0, 0, 0, 4, 0, 0, 0, 1}
	encoded := encodedValue{typ: SetType(IntType), body: BorrowBytes(body)}
	if m, err := decodeValue(encoded, CodecOf[map[int32]struct{}]()); err == nil || m != nil {
		t.Fatalf("set into map = %v, %v", m, err)
	}
	dynamic, err := decodeValue(encoded, ValueCodec)
	if err != nil {
		t.Fatal(err)
	}
	if m, err := ValueAs(dynamic, CodecOf[map[int32]struct{}]()); err == nil || m != nil {
		t.Fatalf("ValueAs = %v, %v", m, err)
	}
	mapBody := []byte{0, 0, 0, 2, 0, 0, 0, 4, 0, 0, 0, 1, 0, 0, 0, 4, 0, 0, 0, 1, 0, 0, 0, 4, 0, 0, 0, 1, 0, 0, 0, 4, 0, 0, 0, 2}
	dst := map[int32]int32{9: 9}
	codec := MapCodec(Int32Codec, Int32Codec).(goMapCodec[int32, int32])
	r := newValueReader(MapType(IntType, IntType), CellPresent, bytesChain(BorrowBytes(mapBody)), wire.Ref{})
	if err := codec.DecodeInto(r, &dst); err == nil || len(dst) != 0 {
		t.Fatalf("DecodeInto = %v, %v", dst, err)
	}
}
