// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"bytes"
	"errors"
	"math"
	"math/big"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/internal/wire"
)

// fourteenthAddress uses the documented idiom: a package variable set from
// CodecOf with UDTName, which its CQLCodec method returns.
type fourteenthAddress struct {
	Street string
	Zip    int32
}

var fourteenthAddressCodec = MustCodecOf[fourteenthAddress](UDTName("ks", "address"))

func (fourteenthAddress) CQLCodec() Codec[fourteenthAddress] { return fourteenthAddressCodec }

// fourteenthNode refers to itself through a pointer field.
type fourteenthNode struct {
	Value int32
	Next  *fourteenthNode
}

var fourteenthNodeCodec = MustCodecOf[fourteenthNode](UDTName("ks", "node"))

func (fourteenthNode) CQLCodec() Codec[fourteenthNode] { return fourteenthNodeCodec }

// fourteenthRecursive derives its codec with CodecOf and no option, which
// calls its CQLCodec method again.
type fourteenthRecursive struct{ A int32 }

// fourteenthRecursiveErr is the error of the innermost CodecOf, which
// reports the recursion; the calls it returns to report a nil codec.
var fourteenthRecursiveErr error

func (fourteenthRecursive) CQLCodec() Codec[fourteenthRecursive] {
	c, err := CodecOf[fourteenthRecursive]()
	if fourteenthRecursiveErr == nil {
		fourteenthRecursiveErr = err
	}
	return c
}

// fourteenthMustRecursive panics in its method instead.
type fourteenthMustRecursive struct{ A int32 }

func (fourteenthMustRecursive) CQLCodec() Codec[fourteenthMustRecursive] {
	return MustCodecOf[fourteenthMustRecursive]()
}

// fourteenthNilCodec returns a variable that is not set yet.
type fourteenthNilCodec struct{ A int32 }

var fourteenthNilCodecVar Codec[fourteenthNilCodec]

func (fourteenthNilCodec) CQLCodec() Codec[fourteenthNilCodec] { return fourteenthNilCodecVar }

// TestCodecOfOwnCodecMethod checks that CodecOf with a struct option maps a
// type with a CQLCodec method by its fields, that a method recursing into
// CodecOf fails instead of overflowing the stack, and the nil codec hint.
func TestCodecOfOwnCodecMethod(t *testing.T) {
	udt := CodecTestMust(UDTType("ks", "address",
		ColumnSpec{Name: "street", Type: TextType}, ColumnSpec{Name: "zip", Type: IntType}))
	v := CodecTestMust(ValueOf(udt, fourteenthAddressCodec, fourteenthAddress{"Main", 7}))
	if got := CodecTestMust(ValueAs(v, fourteenthAddressCodec)); got != (fourteenthAddress{"Main", 7}) {
		t.Fatalf("round trip: %+v", got)
	}
	if err := fourteenthAddressCodec.CheckType(TupleType(TextType, IntType)); err == nil {
		t.Fatal("UDTName accepted a tuple")
	}
	// A derived form, and a struct field, use the method.
	list := CodecTestMust(ValueOf(ListType(udt), MustCodecOf[[]fourteenthAddress](), []fourteenthAddress{{"High", 1}}))
	if got := CodecTestMust(ValueAs(list, MustCodecOf[[]fourteenthAddress]())); len(got) != 1 || got[0] != (fourteenthAddress{"High", 1}) {
		t.Fatalf("list: %+v", got)
	}
	other := CodecTestMust(UDTType("ks", "place",
		ColumnSpec{Name: "street", Type: TextType}, ColumnSpec{Name: "zip", Type: IntType}))
	if err := MustCodecOf[[]fourteenthAddress]().CheckType(ListType(other)); err == nil {
		t.Fatal("a list element ignored the method's UDTName")
	}

	// The method's own type inside its fields maps by the same fields.
	node := CodecTestMust(UDTType("ks", "node", ColumnSpec{Name: "value", Type: IntType}, ColumnSpec{Name: "next", Type: IntType}))
	if err := fourteenthNodeCodec.CheckType(node); err == nil {
		t.Fatal("a recursive field accepted an int")
	}

	// Concurrent derivations through the method do not trip the guard.
	var wg sync.WaitGroup
	errs := make(chan error, 32)
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := CodecOf[[]fourteenthAddress]()
			if err == nil {
				err = c.CheckType(ListType(udt))
			}
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}

	// A method that recurses into CodecOf fails with a ValidationError.
	var verr *ValidationError
	_, err := CodecOf[fourteenthRecursive]()
	if !errors.As(err, &verr) || verr.Field != "CQLCodec" {
		t.Fatalf("recursive method: %v", err)
	}
	if !errors.As(fourteenthRecursiveErr, &verr) || !strings.Contains(fourteenthRecursiveErr.Error(), "calls CQLCodec again") {
		t.Fatalf("recursive CodecOf: %v", fourteenthRecursiveErr)
	}
	if strings.Contains(err.Error(), "ParamsOf and RowOf") {
		t.Fatalf("recursive method got the separate-columns hint: %v", err)
	}
	func() {
		defer func() {
			r := recover()
			e, ok := r.(error)
			if !ok || !errors.As(e, &verr) {
				t.Fatalf("MustCodecOf in the method: %v", r)
			}
		}()
		MustCodecOf[fourteenthMustRecursive]()
	}()
	// With an option, the same type maps by its fields.
	if _, err := CodecOf[fourteenthMustRecursive](AllowMissingFields()); err != nil {
		t.Fatal(err)
	}

	// A nil codec names the options, not ParamsOf and RowOf.
	_, err = CodecOf[fourteenthNilCodec]()
	if !errors.As(err, &verr) || !strings.Contains(err.Error(), "UDTName") || strings.Contains(err.Error(), "ParamsOf and RowOf") {
		t.Fatalf("nil codec: %v", err)
	}
}

// TestCodecOfConcurrentCodecMethod checks that the recursion guard counts
// calls of a CQLCodec method in flight on every goroutine without
// reporting concurrent builders of the same type as recursion.
func TestCodecOfConcurrentCodecMethod(t *testing.T) {
	udt := CodecTestMust(UDTType("ks", "address",
		ColumnSpec{Name: "street", Type: TextType}, ColumnSpec{Name: "zip", Type: IntType}))
	const goroutines = 512
	var wg sync.WaitGroup
	start := make(chan struct{})
	errs := make(chan error, goroutines)
	for range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for range 20 {
				c, err := CodecOf[fourteenthAddress]()
				if err == nil {
					err = c.CheckType(udt)
				}
				if err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	depth, ok := codecMethodDepth.Load(reflect.TypeFor[fourteenthAddress]())
	if !ok || depth.(*atomic.Int32).Load() != 0 {
		t.Fatal("calls left in flight")
	}
}

// TestIntegerCodecsVarint checks that the integer codecs map varint, and
// that Value.Int64 reads a varint and no longer a date, time or timestamp.
func TestIntegerCodecsVarint(t *testing.T) {
	seven := VarintValue(VarintFromInt64(7))
	if n := CodecTestMust(ValueAs(seven, Int64Codec)); n != 7 {
		t.Fatalf("Int64Codec: %d", n)
	}
	if n := CodecTestMust(ValueAs(seven, Int8Codec)); n != 7 {
		t.Fatalf("Int8Codec: %d", n)
	}
	if n := CodecTestMust(ValueAs(seven, IntCodec)); n != 7 {
		t.Fatalf("IntCodec: %d", n)
	}
	var verr *ValidationError
	if _, err := ValueAs(VarintValue(VarintFromInt64(300)), Int8Codec); !errors.As(err, &verr) {
		t.Fatalf("an overflowing tinyint decoded: %v", err)
	}
	if _, err := ValueAs(VarintValue(VarintFromInt64(math.MinInt32-1)), Int32Codec); !errors.As(err, &verr) {
		t.Fatalf("an overflowing int decoded: %v", err)
	}
	huge := VarintFromBigInt(new(big.Int).Lsh(big.NewInt(1), 70))
	if _, err := ValueAs(VarintValue(huge), Int64Codec); !errors.As(err, &verr) {
		t.Fatalf("an overflowing bigint decoded: %v", err)
	}
	for _, n := range []int64{0, -1, 127, -128, math.MaxInt64, math.MinInt64} {
		v := CodecTestMust(ValueOf(VarintType, Int64Codec, n))
		if got := CodecTestMust(v.Varint()); got != VarintFromInt64(n) {
			t.Fatalf("encode %d: %v", n, got)
		}
		if got := CodecTestMust(v.Int64()); got != n {
			t.Fatalf("Int64 of %d: %d", n, got)
		}
	}
	if got := CodecTestMust(CodecTestMust(ValueOf(VarintType, Int16Codec, int16(-5))).Varint()); got != VarintFromInt64(-5) {
		t.Fatalf("Int16Codec: %v", got)
	}

	// Value.Int64 reads a varint that fits.
	if n := CodecTestMust(seven.Int64()); n != 7 {
		t.Fatalf("Int64: %d", n)
	}
	if _, err := VarintValue(huge).Int64(); !errors.As(err, &verr) {
		t.Fatalf("Int64 of a huge varint: %v", err)
	}
	for _, v := range []Value{DateValue(1), TimeOfDayValue(1), TimestampValue(time.UnixMilli(1))} {
		if _, err := v.Int64(); err == nil {
			t.Fatalf("Int64 read a %s", v.Type())
		}
	}

	// A dynamic integer binds a varint column and back.
	if got := CodecTestMust(CodecTestMust(ValueOf(VarintType, ValueCodec, IntValue(-9))).Varint()); got != VarintFromInt64(-9) {
		t.Fatalf("an int bound a varint: %v", got)
	}
	if got := CodecTestMust(CodecTestMust(ValueOf(IntType, ValueCodec, seven)).Int64()); got != 7 {
		t.Fatalf("a varint bound an int: %d", got)
	}
	if _, err := ValueOf(TinyIntType, ValueCodec, VarintValue(VarintFromInt64(1000))); err == nil {
		t.Fatal("an overflowing varint bound a tinyint")
	}
	if _, err := ValueOf(BigIntType, ValueCodec, VarintValue(huge)); err == nil {
		t.Fatal("a huge varint bound a bigint")
	}
}

// TestTimeOfDayFromTime checks that TimeOfDayFromTime reads the clock in
// t's own location, and TimeOfDay.Duration.
func TestTimeOfDayFromTime(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Skipf("no tzdata: %v", err)
	}
	at := time.Date(2026, 3, 8, 23, 30, 15, 42, loc)
	want := 23*time.Hour + 30*time.Minute + 15*time.Second + 42
	if got := TimeOfDayFromTime(at); got.TimeDuration() != want {
		t.Fatalf("local clock: %v", got)
	}
	// The same instant in UTC is the next day at 03:30.
	if got := TimeOfDayFromTime(at.UTC()); got.TimeDuration() != 3*time.Hour+30*time.Minute+15*time.Second+42 {
		t.Fatalf("UTC clock: %v", got)
	}
	if DateFromTime(at) == DateFromTime(at.UTC()) {
		t.Fatal("DateFromTime read the UTC date")
	}
	if got := TimeOfDayFromTime(time.Date(2026, 1, 1, 0, 0, 0, 0, loc)); got != 0 {
		t.Fatalf("midnight: %v", got)
	}
}

// TestValueAt checks Value.At on each kind it accepts, built and decoded.
func TestValueAt(t *testing.T) {
	tupleType := TupleType(IntType, TextType)
	values := map[string]Value{
		"tuple":  TupleValue(tupleType, IntValue(1), TextValue("b")),
		"list":   ListValue(IntType, IntValue(1), IntValue(2)),
		"set":    SetValue(IntType, IntValue(1), IntValue(2)),
		"vector": VectorValue(IntType, IntValue(1), IntValue(2)),
	}
	for name, built := range values {
		decoded := CodecTestMust(ValueOf(built.Type(), ValueCodec, built))
		for _, v := range []Value{built, decoded} {
			first := CodecTestMust(v.At(0))
			if n := CodecTestMust(first.Int64()); n != 1 {
				t.Fatalf("%s: At(0) %v", name, first)
			}
			second := CodecTestMust(v.At(1))
			if name == "tuple" {
				if s := CodecTestMust(second.Text()); s != "b" {
					t.Fatalf("%s: At(1) %v", name, second)
				}
			} else if n := CodecTestMust(second.Int64()); n != 2 {
				t.Fatalf("%s: At(1) %v", name, second)
			}
			var verr *ValidationError
			for _, i := range []int{-1, 2} {
				if _, err := v.At(i); !errors.As(err, &verr) {
					t.Fatalf("%s: At(%d): %v", name, i, err)
				}
			}
		}
	}
	if _, err := MapValue(IntType, IntType, ValueEntry{Key: IntValue(1), Value: IntValue(2)}).At(0); err == nil {
		t.Fatal("At read a map")
	}
	if _, err := NullValue().At(0); !errors.Is(err, ErrNull) {
		t.Fatalf("At of NULL: %v", err)
	}
}

// TestScalarCodecGetsType checks that ScalarCodec's decode function gets the
// column's type.
func TestScalarCodecGetsType(t *testing.T) {
	codec := ScalarCodec([]Kind{KindText, KindASCII},
		func(w *ValueWriter, v string) error { _, err := w.Write([]byte(v)); return err },
		func(typ DataType, b []byte) (string, error) { return typ.Kind().String() + ":" + string(b), nil })
	for _, typ := range []DataType{TextType, ASCIIType} {
		v := CodecTestMust(ValueOf(typ, codec, "x"))
		if got := CodecTestMust(ValueAs(v, codec)); got != typ.Kind().String()+":x" {
			t.Fatalf("%s: %q", typ, got)
		}
	}
}

// TestDataTypeFrozen checks Frozen's two results.
func TestDataTypeFrozen(t *testing.T) {
	list := ListType(IntType)
	if frozen, known := list.Frozen(); frozen || known {
		t.Fatal("a constructed type knew its annotation")
	}
	if frozen, known := list.WithFrozen(false).Frozen(); frozen || !known {
		t.Fatal("WithFrozen(false)")
	}
	if frozen, known := list.WithFrozen(true).Frozen(); !frozen || !known {
		t.Fatal("WithFrozen(true)")
	}
	if frozen, known := (DataType{}).Frozen(); frozen || known {
		t.Fatal("zero DataType")
	}
}

// fourteenthSplitBytes returns data as a Bytes of one span per byte.
func fourteenthSplitBytes(t testing.TB, data []byte) Bytes {
	spans := make([]wire.Span, len(data))
	for i := range data {
		spans[i] = wire.Borrow(data[i : i+1])
	}
	c, err := wire.NewChain(spans...)
	if err != nil {
		t.Fatal(err)
	}
	return Bytes{chain: c}
}

// TestViewHelpers checks Text.Len and Equal and Bytes.Equal and AppendTo,
// over one span and many.
func TestViewHelpers(t *testing.T) {
	data := []byte("héllo")
	for _, b := range []Bytes{BorrowBytes(data), fourteenthSplitBytes(t, data)} {
		text := Text{bytes: b}
		if text.Len() != len(data) || b.Len() != len(data) {
			t.Fatalf("Len: %d %d", text.Len(), b.Len())
		}
		for s, want := range map[string]bool{"héllo": true, "héllp": false, "hél": false, "": false, "héllo!": false} {
			if got := CodecTestMust(text.Equal(s)); got != want {
				t.Fatalf("Text.Equal(%q) = %v", s, got)
			}
			if got := CodecTestMust(b.Equal([]byte(s))); got != want {
				t.Fatalf("Bytes.Equal(%q) = %v", s, got)
			}
		}
		out := CodecTestMust(b.AppendTo([]byte("> ")))
		if string(out) != "> héllo" {
			t.Fatalf("AppendTo: %q", out)
		}
		if c := CodecTestMust(b.At(1)); c != data[1] {
			t.Fatalf("At: %x", c)
		}
		if s := CodecTestMust(b.Slice(1, 2)); !CodecTestMust(s.Equal(data[1:3])) {
			t.Fatal("Slice")
		}
	}
	if !CodecTestMust(Bytes{}.Equal(nil)) || !CodecTestMust((Text{}).Equal("")) {
		t.Fatal("zero views")
	}
}

// TestTimeUUIDCompare checks that Compare orders as the server does, by
// timestamp and then by signed bytes, where bytes.Compare does not.
func TestTimeUUIDCompare(t *testing.T) {
	base := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	node := [6]byte{1, 2, 3, 4, 5, 6}
	// The later time has a smaller time_low, so its bytes sort first.
	earlier := TimeUUIDWith(base, 0, node)
	later := TimeUUIDWith(base.Add(time.Duration(1<<32)*100-time.Microsecond), 0, node)
	if bytes.Compare(earlier[:], later[:]) <= 0 {
		t.Fatalf("the fixture does not show the bytes.Compare pitfall: %v %v", earlier, later)
	}
	if earlier.Compare(later) != -1 || later.Compare(earlier) != 1 || earlier.Compare(earlier) != 0 {
		t.Fatal("Compare did not order by timestamp")
	}
	// At one timestamp, the clock and node bytes compare signed.
	low := TimeUUIDWith(base, 0x0080, node)
	high := TimeUUIDWith(base, 0x007f, node)
	if low.Compare(high) != -1 {
		t.Fatal("Compare did not compare the clock as signed bytes")
	}
	ids := []TimeUUID{MaxTimeUUID(base), later, high, MinTimeUUID(base), earlier, low}
	slices.SortFunc(ids, TimeUUID.Compare)
	want := []TimeUUID{MinTimeUUID(base), low, earlier, high, MaxTimeUUID(base), later}
	if !slices.Equal(ids, want) {
		t.Fatalf("sorted: %v, want %v", ids, want)
	}
}
