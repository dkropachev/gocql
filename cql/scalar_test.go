// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math"
	"math/big"
	"net/netip"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/scylladb/gocql/v2/internal/wire"
)

func scalarType(t testing.TB, kind Kind) DataType {
	t.Helper()
	typ, err := ScalarType(kind)
	if err != nil {
		t.Fatal(err)
	}
	return typ
}
func scalarHex(t testing.TB, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
func ScalarReader(t testing.TB, kind Kind, state CellState, chunks ...[]byte) ValueReader {
	t.Helper()
	spans := make([]wire.Span, len(chunks))
	for i, b := range chunks {
		spans[i] = wire.Borrow(b)
	}
	chain, err := wire.NewChain(spans...)
	if err != nil {
		t.Fatal(err)
	}
	return valueReaderFromLease(scalarType(t, kind), state, chain, nil)
}
func scalarEncode[T any](t testing.TB, codec Encoder[T], kind Kind, v T) ([]byte, error) {
	t.Helper()
	builder := wire.NewBuilder(16)
	w := newValueWriter(builder, scalarType(t, kind), true)
	if err := codec.Encode(w, v); err != nil {
		abortValueWriter(w)
		if builder.Len() != 0 {
			t.Fatal("failed encoding retained a partial cell")
		}
		return nil, err
	}
	if err := finishValueWriter(w); err != nil {
		return nil, err
	}
	chain, err := builder.Freeze()
	if err != nil {
		return nil, err
	}
	b := make([]byte, chain.Len())
	_, err = chain.CopyTo(b)
	return b, err
}
func scalarGolden[T comparable](t *testing.T, codec Codec[T], kind Kind, value T, encoded string) {
	t.Helper()
	want := scalarHex(t, encoded)
	frame, err := scalarEncode(t, codec, kind, value)
	if err != nil {
		t.Fatal(err)
	}
	if len(frame) < 4 || binary.BigEndian.Uint32(frame[:4]) != uint32(len(want)) || !bytes.Equal(frame[4:], want) {
		t.Fatalf("encoding: got %x, want body %x", frame, want)
	}
	for split := 0; split <= len(want); split++ {
		r := ScalarReader(t, kind, CellPresent, want[:split], want[split:])
		got, err := codec.Decode(r)
		if err != nil {
			t.Fatalf("split %d: %v", split, err)
		}
		if got != value {
			t.Fatalf("split %d: wrong decoded scalar", split)
		}
	}
	for _, state := range []CellState{CellNull, CellUnset, CellEmpty} {
		if _, err := codec.Decode(ScalarReader(t, kind, state)); err == nil {
			t.Fatalf("accepted state %d", state)
		}
	}
}

func scalarRejectLengths[T any](t *testing.T, codec Codec[T], kind Kind, width int) {
	t.Helper()
	for n := 0; n <= width+1; n++ {
		if n == width {
			continue
		}
		if _, err := codec.Decode(ScalarReader(t, kind, CellPresent, make([]byte, n))); err == nil {
			t.Fatalf("%s accepted length %d", kind, n)
		}
	}
}

func FuzzV2ScalarUTF8(f *testing.F) {
	for _, seed := range []string{"", "hello", "é€😀", "\xed\xa0\x80", "\xf4\x90\x80\x80", "\xe2\x82"} {
		f.Add([]byte(seed), uint32(1))
	}
	f.Fuzz(func(t *testing.T, data []byte, splitPoint uint32) {
		split := int(uint64(splitPoint) % uint64(len(data)+1))
		decoded, err := TextViewCodec.Decode(ScalarReader(t, KindText, CellPresent, data[:split], data[split:]))
		if (err == nil) != utf8.Valid(data) {
			t.Fatalf("UTF-8 validation disagreed at split %d: %x", split, data)
		}
		if err == nil && decoded.string() != string(data) {
			t.Fatal("valid text bytes changed")
		}
	})
}

func TestScalar(t *testing.T) {
	t.Run("ByteSliceCodec", func(t *testing.T) {
		frame, err := scalarEncode(t, ByteSliceCodec, KindBlob, []byte(nil))
		if err != nil || !bytes.Equal(frame, []byte{255, 255, 255, 255}) {
			t.Fatalf("nil blob should be NULL: %x %v", frame, err)
		}
		frame, err = scalarEncode(t, ByteSliceCodec, KindBlob, []byte{})
		if err != nil || !bytes.Equal(frame, []byte{0, 0, 0, 0}) {
			t.Fatalf("[]byte{} should be present empty: %x %v", frame, err)
		}
		empty, err := BytesViewCodec.Decode(ScalarReader(t, KindBlob, CellPresent))
		if err != nil || empty.Len() != 0 {
			t.Fatal("empty blob rejected")
		}
		nullable := NullableCodec(Int32Codec)
		frame, err = scalarEncode(t, nullable, KindInt, Nullable[int32]{})
		if err != nil || !bytes.Equal(frame, []byte{255, 255, 255, 255}) {
			t.Fatal("nullable did not encode null")
		}
		null, err := nullable.Decode(ScalarReader(t, KindInt, CellNull))
		if err != nil || null.Valid {
			t.Fatal("nullable null decoded incorrectly")
		}
		valid, err := nullable.Decode(ScalarReader(t, KindInt, CellPresent, []byte{0, 0, 0, 0}))
		if err != nil || !valid.Valid {
			t.Fatal("nullable lost present zero")
		}
		if _, err := nullable.Decode(ScalarReader(t, KindInt, CellUnset)); err == nil {
			t.Fatal("nullable accepted unset")
		}
		if _, err := scalarEncode(t, nullable, KindBlob, Nullable[int32]{}); err == nil {
			t.Fatal("null bypassed type checking")
		}
		if _, err := scalarEncode(t, BindEncoder(Int32Codec), KindBlob, BindUnset[int32]()); err == nil {
			t.Fatal("unset bypassed type checking")
		}
		frame, err = scalarEncode(t, BindEncoder(Int32Codec), KindInt, BindUnset[int32]())
		if err != nil || !bytes.Equal(frame, []byte{255, 255, 255, 254}) {
			t.Fatal("unset marker incorrect")
		}
		builder := wire.NewBuilder(16)
		writer := newValueWriter(builder, scalarType(t, KindInt), false)
		if err := BindEncoder(Int32Codec).Encode(writer, BindUnset[int32]()); err == nil {
			t.Fatal("nested unset accepted")
		}
		abortValueWriter(writer)
		wrapped := MaybeEmptyCodec(Int32Codec)
		frame, err = scalarEncode(t, wrapped, KindInt, MaybeEmpty[int32]{Empty: true})
		if err != nil || len(frame) != 4 {
			t.Fatal("empty encoding incorrect")
		}
		// A decoder sees an empty value as a response holds it.
		if v, err := wrapped.Decode(ScalarReader(t, KindInt, CellPresent)); err != nil || !v.Empty {
			t.Fatal("empty decoding incorrect")
		}
		for _, kind := range []Kind{KindText, KindASCII, KindBlob, KindCounter, KindDuration} {
			if emptySupported(scalarType(t, kind)) {
				t.Fatalf("unexpected empty support for %s", kind)
			}
		}
		if err := MaybeEmptyCodec(TextViewCodec).CheckType(scalarType(t, KindText)); err == nil {
			t.Fatal("MaybeEmptyCodec accepted text")
		}
		type customID int32
		named := ConvertCodec(Int32Codec, func(v customID) (int32, error) { return int32(v), nil }, func(v int32) (customID, error) { return customID(v), nil })
		scalarGolden(t, named, KindInt, customID(-7), "fffffff9")
	})
	t.Run("CalendarBoundaries", func(t *testing.T) {
		for _, d := range []Date{math.MinInt32, -1, 0, 1, math.MaxInt32} {
			if actual := DateFromTime(d.Time()); actual != d {
				t.Fatalf("date %d roundtrip: %d", d, actual)
			}
		}
		local := time.Date(1970, 1, 1, 0, 30, 0, 0, time.FixedZone("east", 3600))
		if d := DateFromTime(local); d != 0 {
			t.Fatal("DateFromTime lost calendar location")
		}
		// Out of range, DateFromTime saturates and ParseDate fails.
		if d := DateFromTime(time.Date(6_000_000, 1, 1, 0, 0, 0, 0, time.UTC)); d != math.MaxInt32 {
			t.Fatalf("out-of-range calendar date: %d", d)
		}
		if d := DateFromTime(time.Date(-6_000_000, 1, 1, 0, 0, 0, 0, time.UTC)); d != math.MinInt32 {
			t.Fatalf("out-of-range calendar date: %d", d)
		}
		if _, err := ParseDate("+6000000-01-01"); err == nil {
			t.Fatal("ParseDate accepted out-of-range calendar date")
		}
		for _, ms := range []Timestamp{math.MinInt64, -1001, -1000, -1, 0, 1, math.MaxInt64} {
			if actual := TimestampFromTime(ms.Time()); actual != ms {
				t.Fatalf("timestamp %d roundtrip: %d", ms, actual)
			}
		}
		for _, test := range []struct {
			time time.Time
			want Timestamp
		}{{time.Unix(-1, 999_999_999), -1}, {time.Unix(-1, 1), -1000}, {time.Unix(0, 999_999), 0}} {
			if actual := TimestampFromTime(test.time); actual != test.want {
				t.Fatalf("timestamp floor: %d", actual)
			}
		}
		minTime, maxTime := Timestamp(math.MinInt64).Time(), Timestamp(math.MaxInt64).Time()
		for i, calendar := range []time.Time{minTime.Add(-time.Millisecond), maxTime.Add(time.Millisecond)} {
			if got, want := TimestampFromTime(calendar), []Timestamp{math.MinInt64, math.MaxInt64}[i]; got != want {
				t.Fatalf("timestamp overflow: %d, want %d", got, want)
			}
			if _, err := TimestampValue(calendar).Time(); err == nil {
				t.Fatal("TimestampValue accepted an overflow")
			}
		}
	})
	t.Run("ContiguousFastPath", func(t *testing.T) {
		uuidType := UUIDType
		timeType := TimeUUIDType
		textType := TextType
		data := []byte{0, 1, 2, 3, 4, 5, 0x10, 7, 8, 9, 10, 11, 12, 13, 14, 15}
		for split := 0; split <= len(data); split++ {
			chain := CodecTestMust(wire.NewChain(wire.Borrow(data[:split]), wire.Borrow(data[split:])))
			lease := wire.NewLease(chain, nil)
			r := valueReaderFromLease(uuidType, CellPresent, chain, lease)
			got := CodecTestMust(UUIDCodec.Decode(r))
			if !bytes.Equal(got[:], data) {
				t.Fatal("UUID result")
			}
			if _, e := TimeUUIDCodec.Decode(valueReaderFromLease(timeType, CellPresent, chain, lease)); e != nil {
				t.Fatal(e)
			}
			lease.Release()
			if _, e := UUIDCodec.Decode(r); !errors.Is(e, ErrReleased) {
				t.Fatal("expired UUID backing accessed", e)
			}
		}
		for width := 0; width <= 17; width++ {
			if width == 16 {
				continue
			}
			raw := make([]byte, width)
			if _, e := UUIDCodec.Decode(valueReaderFromLease(uuidType, CellPresent, CodecTestMust(wire.NewChain(wire.Borrow(raw))), nil)); e == nil {
				t.Fatal("UUID width", width)
			}
		}
		for _, state := range []CellState{CellNull, CellUnset, CellEmpty} {
			if _, e := UUIDCodec.Decode(valueReaderFromLease(uuidType, state, wire.Chain{}, nil)); e == nil {
				t.Fatal("UUID state", state)
			}
		}
		if _, e := UUIDCodec.Decode(valueReaderFromLease(textType, CellPresent, CodecTestMust(wire.NewChain(wire.Borrow(data))), nil)); e == nil {
			t.Fatal("wrong UUID metadata")
		}
		invalidVersion := append([]byte(nil), data...)
		invalidVersion[6] = 0x40
		if _, e := TimeUUIDCodec.Decode(valueReaderFromLease(timeType, CellPresent, CodecTestMust(wire.NewChain(wire.Borrow(invalidVersion))), nil)); e == nil {
			t.Fatal("TimeUUID version bypass")
		}
		for _, input := range [][]byte{[]byte("valid-🙂"), {0xc0, 0x80}, {0xed, 0xa0, 0x80}, {0xf4, 0x90, 0x80, 0x80}, {0xe2, 0x82}} {
			for split := 0; split <= len(input); split++ {
				chain := CodecTestMust(wire.NewChain(wire.Borrow(input[:split]), wire.Borrow(input[split:])))
				lease := wire.NewLease(chain, nil)
				r := valueReaderFromLease(textType, CellPresent, chain, lease)
				v, e := TextViewCodec.Decode(r)
				if input[0] == 'v' {
					if e != nil {
						t.Fatal(e)
					}
					eachBytes(v.Bytes(), func(s wire.Span) error {
						p := s.Bytes()
						match := false
						chain.Each(func(original wire.Span) error {
							if len(p) > 0 && len(original.Bytes()) > 0 && &p[0] == &original.Bytes()[0] {
								match = true
							}
							return nil
						})
						if !match {
							t.Fatal("text flattened")
						}
						return nil
					})
				} else if e == nil {
					t.Fatalf("invalid UTF8 split%d", split)
				}
				lease.Release()
				if _, e := TextViewCodec.Decode(r); !errors.Is(e, ErrReleased) {
					t.Fatal("expired text", e)
				}
			}
		}
		for _, duration := range []Duration{{}, {Months: math.MaxInt32, Days: math.MaxInt32, Nanoseconds: math.MaxInt64}, {Months: math.MinInt32, Days: math.MinInt32, Nanoseconds: math.MinInt64}} {
			typ := DurationType
			encoded := CodecTestMust(EncodeValue(typ, DurationCodec, duration))
			if got := CodecTestMust(DecodeValue(encoded, DurationCodec)); got != duration {
				t.Fatal(got, duration)
			}
		}
		typ := InetType
		for _, address := range []string{"127.0.0.1", "2001:db8::1"} {
			v := netip.MustParseAddr(address)
			encoded := CodecTestMust(EncodeValue(typ, InetCodec, v))
			if got := CodecTestMust(DecodeValue(encoded, InetCodec)); got != v {
				t.Fatal(got, v)
			}
		}
	})
	t.Run("FloatBits", func(t *testing.T) {
		for _, bits := range []uint32{0, 1 << 31, 0x7f800000, 0xff800000, 0x7fc00042} {
			value := math.Float32frombits(bits)
			frame, err := scalarEncode(t, Float32Codec, KindFloat, value)
			if err != nil {
				t.Fatal(err)
			}
			actual, err := Float32Codec.Decode(ScalarReader(t, KindFloat, CellPresent, frame[4:5], frame[5:]))
			if err != nil || math.Float32bits(actual) != bits {
				t.Fatalf("float bits %x changed", bits)
			}
		}
		for _, bits := range []uint64{0, 1 << 63, 0x7ff0000000000000, 0xfff0000000000000, 0x7ff8000000000042} {
			value := math.Float64frombits(bits)
			frame, err := scalarEncode(t, Float64Codec, KindDouble, value)
			if err != nil {
				t.Fatal(err)
			}
			actual, err := Float64Codec.Decode(ScalarReader(t, KindDouble, CellPresent, frame[4:7], frame[7:]))
			if err != nil || math.Float64bits(actual) != bits {
				t.Fatalf("float bits %x changed", bits)
			}
		}
	})
	t.Run("Golden", func(t *testing.T) {
		t.Run("boolean", func(t *testing.T) { scalarGolden(t, BoolCodec, KindBoolean, true, "01") })
		t.Run("tinyint", func(t *testing.T) { scalarGolden(t, Int8Codec, KindTinyInt, int8(-128), "80") })
		t.Run("smallint", func(t *testing.T) { scalarGolden(t, Int16Codec, KindSmallInt, int16(-32768), "8000") })
		t.Run("int", func(t *testing.T) { scalarGolden(t, Int32Codec, KindInt, int32(-2147483648), "80000000") })
		t.Run("bigint", func(t *testing.T) {
			scalarGolden(t, Int64Codec, KindBigInt, int64(math.MinInt64), "8000000000000000")
		})
		t.Run("counter", func(t *testing.T) {
			scalarGolden(t, Int64Codec, KindCounter, int64(-42), "ffffffffffffffd6")
		})
		t.Run("float", func(t *testing.T) { scalarGolden(t, Float32Codec, KindFloat, float32(1.5), "3fc00000") })
		t.Run("double", func(t *testing.T) { scalarGolden(t, Float64Codec, KindDouble, -2.5, "c004000000000000") })
		t.Run("date_epoch", func(t *testing.T) { scalarGolden(t, DateCodec, KindDate, Date(0), "80000000") })
		t.Run("date_min", func(t *testing.T) { scalarGolden(t, DateCodec, KindDate, Date(math.MinInt32), "00000000") })
		t.Run("date_max", func(t *testing.T) { scalarGolden(t, DateCodec, KindDate, Date(math.MaxInt32), "ffffffff") })
		t.Run("time", func(t *testing.T) { scalarGolden(t, TimeOfDayCodec, KindTime, TimeOfDay(1), "0000000000000001") })
		t.Run("timestamp", func(t *testing.T) {
			scalarGolden(t, TimestampCodec, KindTimestamp, Timestamp(-1), "ffffffffffffffff")
		})
		t.Run("uuid", func(t *testing.T) {
			scalarGolden(t, UUIDCodec, KindUUID, UUID{0, 1, 2, 3, 4, 5, 0x46, 7, 8, 9, 10, 11, 12, 13, 14, 15}, "000102030405460708090a0b0c0d0e0f")
		})
		t.Run("timeuuid", func(t *testing.T) {
			scalarGolden(t, TimeUUIDCodec, KindTimeUUID, TimeUUID{0, 1, 2, 3, 4, 5, 0x16, 7, 8, 9, 10, 11, 12, 13, 14, 15}, "000102030405160708090a0b0c0d0e0f")
		})
		t.Run("ipv4", func(t *testing.T) {
			scalarGolden(t, InetCodec, KindInet, netip.MustParseAddr("192.0.2.1"), "c0000201")
		})
		t.Run("ipv6", func(t *testing.T) {
			scalarGolden(t, InetCodec, KindInet, netip.MustParseAddr("2001:db8::1"), "20010db8000000000000000000000001")
		})
		t.Run("ipv4_mapped", func(t *testing.T) {
			scalarGolden(t, InetCodec, KindInet, netip.MustParseAddr("::ffff:192.0.2.1"), "00000000000000000000ffffc0000201")
		})
		t.Run("duration", func(t *testing.T) {
			scalarGolden(t, DurationCodec, KindDuration, Duration{Months: 1, Days: 2, Nanoseconds: 3}, "020406")
		})
		t.Run("negative_duration", func(t *testing.T) {
			scalarGolden(t, DurationCodec, KindDuration, Duration{Months: -1, Days: -2, Nanoseconds: -3}, "010305")
		})
		t.Run("duration_min", func(t *testing.T) {
			scalarGolden(t, DurationCodec, KindDuration, Duration{Months: math.MinInt32, Days: math.MinInt32, Nanoseconds: math.MinInt64}, "f0fffffffff0ffffffffffFFFFFFFFFFFFFFFF")
		})
	})
	t.Run("Malformed", func(t *testing.T) {
		scalarRejectLengths(t, BoolCodec, KindBoolean, 1)
		scalarRejectLengths(t, Int8Codec, KindTinyInt, 1)
		scalarRejectLengths(t, Int16Codec, KindSmallInt, 2)
		scalarRejectLengths(t, Int32Codec, KindInt, 4)
		scalarRejectLengths(t, Int64Codec, KindBigInt, 8)
		scalarRejectLengths(t, Float32Codec, KindFloat, 4)
		scalarRejectLengths(t, Float64Codec, KindDouble, 8)
		scalarRejectLengths(t, Int64Codec, KindCounter, 8)
		scalarRejectLengths(t, DateCodec, KindDate, 4)
		scalarRejectLengths(t, TimeOfDayCodec, KindTime, 8)
		scalarRejectLengths(t, TimestampCodec, KindTimestamp, 8)
		scalarRejectLengths(t, UUIDCodec, KindUUID, 16)
		scalarRejectLengths(t, TimeUUIDCodec, KindTimeUUID, 16)
		if _, err := BoolCodec.Decode(ScalarReader(t, KindBoolean, CellPresent, []byte{2})); err == nil {
			t.Fatal("accepted boolean 2")
		}
		for _, v := range []TimeOfDay{-1, TimeOfDay(nanosecondsPerDay)} {
			if _, err := scalarEncode(t, TimeOfDayCodec, KindTime, v); err == nil {
				t.Fatal("accepted invalid time")
			}
			var data [8]byte
			binary.BigEndian.PutUint64(data[:], uint64(v))
			if _, err := TimeOfDayCodec.Decode(ScalarReader(t, KindTime, CellPresent, data[:])); err == nil {
				t.Fatal("decoded invalid time")
			}
		}
		if _, err := scalarEncode(t, TimeUUIDCodec, KindTimeUUID, TimeUUID{}); err == nil {
			t.Fatal("encoded invalid timeuuid")
		}
		for _, v := range []netip.Addr{{}, netip.MustParseAddr("fe80::1%eth0")} {
			if _, err := scalarEncode(t, InetCodec, KindInet, v); err == nil {
				t.Fatal("encoded invalid inet")
			}
		}
		for n := 0; n <= 17; n++ {
			if n == 4 || n == 16 {
				continue
			}
			if _, err := InetCodec.Decode(ScalarReader(t, KindInet, CellPresent, make([]byte, n))); err == nil {
				t.Fatalf("inet accepted %d bytes", n)
			}
		}
		for _, data := range [][]byte{nil, {0}, {0, 0}, {0, 0, 0, 0}, {1, 2, 0}, {0xff}, {0xf1, 0, 0, 0, 0, 0, 0}} {
			if _, err := DurationCodec.Decode(ScalarReader(t, KindDuration, CellPresent, data)); err == nil {
				t.Fatalf("accepted malformed duration %x", data)
			}
		}
		durationMax := scalarHex(t, "f0fffffffef0fffffffefffffffffffffffffe")
		for n := 0; n < len(durationMax); n++ {
			if _, err := DurationCodec.Decode(ScalarReader(t, KindDuration, CellPresent, durationMax[:n])); err == nil {
				t.Fatalf("duration accepted truncated prefix of %d bytes", n)
			}
		}
		if value, err := DurationCodec.Decode(ScalarReader(t, KindDuration, CellPresent, durationMax)); err != nil || value != (Duration{Months: math.MaxInt32, Days: math.MaxInt32, Nanoseconds: math.MaxInt64}) {
			t.Fatalf("duration maximum failed: %v", err)
		}
		for _, v := range []Duration{{Months: 1, Days: -1}, {Days: 1, Nanoseconds: -1}, {Months: -1, Nanoseconds: 1}} {
			if _, err := scalarEncode(t, DurationCodec, KindDuration, v); err == nil {
				t.Fatal("accepted mixed duration signs")
			}
		}
		for _, data := range [][]byte{nil, {0}, {0, 0, 0, 0}} {
			if _, err := DecimalCodec.Decode(ScalarReader(t, KindDecimal, CellPresent, data)); err == nil {
				t.Fatal("accepted malformed decimal")
			}
		}
		if _, err := VarintFromBytes(nil); err == nil {
			t.Fatal("accepted empty varint input")
		}
		if _, err := VarintCodec.Decode(ScalarReader(t, KindVarint, CellPresent)); err == nil {
			t.Fatal("decoded empty varint")
		}
		if _, err := BoolCodec.Decode(valueReaderFromLease(scalarType(t, KindBoolean), CellNull, bytesChain(BorrowBytes([]byte{1})), nil)); err == nil {
			t.Fatal("accepted null with bytes")
		}
	})
	t.Run("Ownership", func(t *testing.T) {
		t.Run("LeaseAndLargeBorrowing", func(t *testing.T) {
			data := []byte("borrowed")
			chain, err := wire.NewChain(wire.Borrow(data[:3]), wire.Borrow(data[3:]))
			if err != nil {
				t.Fatal(err)
			}
			lease := wire.NewLease(chain, nil)
			value, err := TextViewCodec.Decode(valueReaderFromLease(scalarType(t, KindText), CellPresent, chain, lease))
			if err != nil {
				t.Fatal(err)
			}
			clone := TextViewCodec.Clone(value)
			lease.Release()
			if _, err := value.Bytes().At(0); !errors.Is(err, ErrReleased) {
				t.Fatal("text lost page lease")
			}
			if clone.string() != "borrowed" {
				t.Fatal("clone did not detach")
			}
			if _, err := TextViewCodec.Decode(valueReaderFromLease(scalarType(t, KindText), CellPresent, chain, lease)); !errors.Is(err, ErrReleased) {
				t.Fatal("decode accepted released lease")
			}
			builder := wire.NewBuilder(16)
			large := []byte(strings.Repeat("a", 1<<20))
			w := newValueWriter(builder, scalarType(t, KindBlob), true)
			if err := ByteSliceCodec.Encode(w, large); err != nil {
				t.Fatal(err)
			}
			if err := finishValueWriter(w); err != nil {
				t.Fatal(err)
			}
			out, err := builder.Freeze()
			if err != nil {
				t.Fatal(err)
			}
			var borrowed bool
			if err := out.Each(func(s wire.Span) error {
				if s.Len() == len(large) {
					borrowed = &s.Bytes()[0] == &large[0]
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if !borrowed {
				t.Fatal("blob encoding copied payload")
			}
		})
		t.Run("PublicValue", func(t *testing.T) {
			typ := scalarType(t, KindBlob)
			source := []byte{1, 2, 3}
			borrowed, err := encodeValueBorrowed(typ, ByteSliceCodec, source)
			if err != nil {
				t.Fatal(err)
			}
			owned, err := EncodeValue(typ, ByteSliceCodec, source)
			if err != nil {
				t.Fatal(err)
			}
			source[0] = 4
			borrowedBytes, err := DecodeValue(borrowed, BytesViewCodec)
			if err != nil {
				t.Fatal(err)
			}
			ownedBytes, err := DecodeValue(owned, BytesViewCodec)
			if err != nil {
				t.Fatal(err)
			}
			if b, _ := borrowedBytes.At(0); b != 4 {
				t.Fatal("borrowed encoding copied input")
			}
			if b, _ := ownedBytes.At(0); b != 1 {
				t.Fatal("owned encoding retained input alias")
			}
			empty, err := encodeValueBorrowed(scalarType(t, KindInt), MaybeEmptyCodec(Int32Codec), MaybeEmpty[int32]{Empty: true})
			if err != nil || empty.State() != CellEmpty || empty.Bytes().Len() != 0 {
				t.Fatalf("explicit Empty state lost: %v", err)
			}
			decoded, err := DecodeValue(empty, MaybeEmptyCodec(Int32Codec))
			if err != nil || !decoded.Empty {
				t.Fatal("explicit Empty did not decode")
			}
			if _, err := DecodeValue(empty, Int32Codec); err == nil {
				t.Fatal("nonempty decoder accepted Empty")
			}
			if _, err := newEncodedValue(typ, CellEmpty, Bytes{}); err == nil {
				t.Fatal("blob admitted a distinct Empty state")
			}
			if _, err := newEncodedValue(scalarType(t, KindInt), CellNull, BorrowBytes([]byte{1})); err == nil {
				t.Fatal("null admitted payload bytes")
			}
		})
	})
	t.Run("StringCodec", func(t *testing.T) {
		t.Run("DecodesCollectionElements", func(t *testing.T) {
			text := TextType
			typ, err := ListType(text)
			if err != nil {
				t.Fatal(err)
			}
			encoded, err := EncodeValue(typ, ListEncoder(StringCodec), []string{"a", "bc"})
			if err != nil {
				t.Fatal(err)
			}
			values, err := DecodeValue(encoded, ListDecoder(StringCodec))
			if err != nil {
				t.Fatal(err)
			}
			got := values
			if len(got) != 2 || got[0] != "a" || got[1] != "bc" {
				t.Fatalf("decoded %q", got)
			}
		})
		t.Run("DecodesOwned", func(t *testing.T) {
			typ := TextType
			encoded, err := EncodeValue(typ, StringCodec, "héllo")
			if err != nil {
				t.Fatal(err)
			}
			got, err := DecodeValue(encoded, StringCodec)
			if err != nil {
				t.Fatal(err)
			}
			if got != "héllo" {
				t.Fatalf("decoded %q", got)
			}
			null, err := newEncodedValue(typ, CellNull, BorrowBytes(nil))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := DecodeValue(null, StringCodec); err == nil {
				t.Fatal("null decoded into a string")
			}
			if v, err := DecodeValue(null, NullableCodec(StringCodec)); err != nil || v.Valid {
				t.Fatalf("nullable null = %+v, %v", v, err)
			}
		})
		t.Run("RejectsWrongTypes", func(t *testing.T) {
			blob := BlobType
			if err := StringCodec.CheckType(blob); err == nil {
				t.Fatal("StringCodec accepted blob")
			}
			if err := StringCodec.CheckType(UUIDType); err == nil {
				t.Fatal("StringCodec accepted uuid")
			}
		})
	})
	t.Run("TextViewCodec", func(t *testing.T) {
		for _, s := range []string{"", "plain ASCII", "é€😀\x00", "\u007f\u0080\u07ff\u0800\ud7ff\ue000\uffff\U00010000\U0010ffff"} {
			for split := 0; split <= len(s); split++ {
				value, err := TextViewCodec.Decode(ScalarReader(t, Kind(0x000A), CellPresent, []byte(s[:split]), []byte(s[split:])))
				if err != nil || value.string() != s {
					t.Fatalf("valid UTF-8 split %d: %v", split, err)
				}
			}
			frame, err := scalarEncode(t, StringCodec, KindText, s)
			if err != nil || !bytes.Equal(frame[4:], []byte(s)) {
				t.Fatalf("text encode: %v", err)
			}
		}
		for _, data := range [][]byte{{0x80}, {0xc0, 0x80}, {0xc1, 0xbf}, {0xe0, 0x9f, 0xbf}, {0xed, 0xa0, 0x80}, {0xf0, 0x8f, 0xbf, 0xbf}, {0xf4, 0x90, 0x80, 0x80}, {0xf5, 0x80, 0x80, 0x80}, {0xe2, 0x82}, {0xc2, 0x41}} {
			for split := 0; split <= len(data); split++ {
				if _, err := TextViewCodec.Decode(ScalarReader(t, KindText, CellPresent, data[:split], data[split:])); err == nil {
					t.Fatalf("accepted invalid UTF-8 %x split %d", data, split)
				}
			}
			if _, err := scalarEncode(t, StringCodec, KindText, string(data)); err == nil {
				t.Fatal("encoded invalid UTF-8")
			}
		}
		if _, err := scalarEncode(t, StringCodec, KindASCII, "café"); err == nil {
			t.Fatal("encoded non-ASCII")
		}
		if _, err := TextViewCodec.Decode(ScalarReader(t, KindASCII, CellPresent, []byte{0x7f}, []byte{0x80})); err == nil {
			t.Fatal("decoded non-ASCII")
		}
		if _, err := scalarEncode(t, TextViewCodec, KindASCII, CodecTestMust(BorrowText("é"))); err == nil {
			t.Fatal("borrowed Text bypassed ASCII validation")
		}
		// The text codecs take ascii too, validating ASCII both ways.
		if err := StringCodec.CheckType(scalarType(t, KindASCII)); err != nil {
			t.Fatal("StringCodec rejected ASCII metadata:", err)
		}
		if got, err := StringCodec.Decode(ScalarReader(t, KindASCII, CellPresent, []byte("pl"), []byte("ain"))); err != nil || got != "plain" {
			t.Fatalf("ascii decode = %q, %v", got, err)
		}
		if _, err := StringCodec.Decode(ScalarReader(t, KindASCII, CellPresent, []byte("caf\xc3\xa9"))); err == nil {
			t.Fatal("StringCodec decoded non-ASCII from ascii")
		}
		if _, err := scalarEncode(t, StringCodec, KindText, "café"); err != nil {
			t.Fatal("StringCodec rejected UTF-8 for text:", err)
		}
		source := []byte("hello")
		value, err := TextViewCodec.Decode(ScalarReader(t, KindText, CellPresent, source[:2], source[2:]))
		if err != nil {
			t.Fatal(err)
		}
		clone := TextViewCodec.Clone(value)
		source[0] = 'j'
		if value.string() != "jello" || clone.string() != "hello" {
			t.Fatal("text borrow or clone ownership wrong")
		}
	})
	t.Run("VarintAndDecimal", func(t *testing.T) {
		cases := []struct{ decimal, wire string }{{"0", "00"}, {"1", "01"}, {"127", "7f"}, {"128", "0080"}, {"255", "00ff"}, {"256", "0100"}, {"-1", "ff"}, {"-128", "80"}, {"-129", "ff7f"}, {"-256", "ff00"}, {"18446744073709551616", "010000000000000000"}, {"-18446744073709551617", "feffffffffffffffff"}}
		for _, test := range cases {
			value, ok := new(big.Int).SetString(test.decimal, 10)
			if !ok {
				t.Fatal("bad fixture")
			}
			v := VarintFromBigInt(value)
			frame, err := scalarEncode(t, VarintCodec, KindVarint, v)
			want := scalarHex(t, test.wire)
			if err != nil || !bytes.Equal(frame[4:], want) {
				t.Fatalf("varint %s: %x %v", test.decimal, frame, err)
			}
			if v.BigInt().Cmp(value) != 0 {
				t.Fatalf("BigInt %s roundtrip failed", test.decimal)
			}
			for split := 0; split <= len(want); split++ {
				decoded, err := VarintCodec.Decode(ScalarReader(t, KindVarint, CellPresent, want[:split], want[split:]))
				if err != nil || decoded.BigInt().Cmp(value) != 0 {
					t.Fatalf("varint %s split %d: %v", test.decimal, split, err)
				}
			}
		}
		for _, test := range []struct{ in, out string }{{"0000007f", "7f"}, {"ffffff80", "80"}, {"00000080", "0080"}, {"ffffff7f", "ff7f"}} {
			data := scalarHex(t, test.in)
			v, err := VarintCodec.Decode(ScalarReader(t, KindVarint, CellPresent, data[:1], data[1:2], data[2:]))
			if err != nil {
				t.Fatal(err)
			}
			frame, err := scalarEncode(t, VarintCodec, KindVarint, v)
			if err != nil || hex.EncodeToString(frame[4:]) != test.out {
				t.Fatalf("canonicalization: %x %v", frame, err)
			}
		}
		decimal := Decimal{Scale: -2, Unscaled: VarintFromBigInt(big.NewInt(-129))}
		frame, err := scalarEncode(t, DecimalCodec, KindDecimal, decimal)
		if err != nil || hex.EncodeToString(frame[4:]) != "fffffffeff7f" {
			t.Fatal("decimal signed scale incorrect")
		}
		decoded, err := DecimalCodec.Decode(ScalarReader(t, KindDecimal, CellPresent, frame[4:6], frame[6:9], frame[9:]))
		if err != nil || decoded.Scale != -2 || decoded.Unscaled.BigInt().Int64() != -129 {
			t.Fatal("decimal decode failed")
		}
		data := []byte{0x01, 0x02}
		owned, err := VarintFromBytes(data)
		if err != nil {
			t.Fatal(err)
		}
		data[1] = 3
		if owned.BigInt().Int64() != 258 || VarintCodec.Clone(owned) != owned {
			t.Fatal("VarintFromBytes did not copy its input")
		}
		huge := new(big.Int).Lsh(big.NewInt(1), 20000)
		huge.Neg(huge)
		if VarintFromBigInt(huge).BigInt().Cmp(huge) != 0 {
			t.Fatal("large varint lost precision")
		}
	})
}

// UUIDCodec and StreamUUID read a timeuuid as a UUID; encoding into a
// timeuuid still requires version 1.
func TestUUIDCodecTimeUUID(t *testing.T) {
	v1 := UUID(NewTimeUUID())
	v4 := RandomUUID()
	frame, err := scalarEncode(t, UUIDCodec, KindTimeUUID, v1)
	if err != nil {
		t.Fatal("encode version 1 into timeuuid:", err)
	}
	if _, err := scalarEncode(t, UUIDCodec, KindTimeUUID, v4); err == nil {
		t.Fatal("encoded a version 4 UUID into timeuuid")
	}
	if _, err := scalarEncode(t, UUIDCodec, KindUUID, v4); err != nil {
		t.Fatal("encode version 4 into uuid:", err)
	}
	got, err := UUIDCodec.Decode(ScalarReader(t, KindTimeUUID, CellPresent, frame[4:]))
	if err != nil || got != v1 {
		t.Fatalf("decode timeuuid = %v, %v; want %v", got, err, v1)
	}
	var dst UUID
	if err := StreamDecodeFixture(t, TimeUUIDType, StreamUUID, streamCellBytes(v1[:]), &dst, 3); err != nil || dst != v1 {
		t.Fatalf("stream timeuuid = %v, %v", dst, err)
	}
	if err := UUIDCodec.CheckType(TextType); err == nil {
		t.Fatal("UUIDCodec accepted text")
	}
}
