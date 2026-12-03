// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/internal/wire"
)

// wrappedStream is an application's wrapper of a built-in stream decoder,
// a type the package's own decoders cannot assert to their plans.
type wrappedStream[T any] struct{ base StreamDecoder[T] }

func (w wrappedStream[T]) Compile(t DataType) (CompiledStreamValue[T], error) {
	return w.base.Compile(t)
}
func (w wrappedStream[T]) Reset(dst *T) { w.base.Reset(dst) }

// wrapStream replaces *v with a wrapper of it until the test ends.
func wrapStream[T any](t *testing.T, v *StreamDecoder[T]) {
	saved := *v
	*v = wrappedStream[T]{base: saved}
	t.Cleanup(func() { *v = saved })
}

// Reassigning an exported stream decoder, as to wrap it, changes neither
// the decoders built on it nor the ones a struct mapping picks.
func TestNineteenthStreamDecoderReassignment(t *testing.T) {
	wrapStream(t, &StreamBool)
	wrapStream(t, &StreamInt8)
	wrapStream(t, &StreamInt16)
	wrapStream(t, &StreamInt32)
	wrapStream(t, &StreamInt64)
	wrapStream(t, &StreamInt)
	wrapStream(t, &StreamTimestamp)
	wrapStream(t, &StreamFloat32)
	wrapStream(t, &StreamFloat64)
	wrapStream(t, &StreamDate)
	wrapStream(t, &StreamTimeOfDay)
	wrapStream(t, &StreamDuration)
	wrapStream(t, &StreamUUID)
	wrapStream(t, &StreamTimeUUID)
	wrapStream(t, &StreamAddr)
	wrapStream(t, &StreamTextBytes)
	wrapStream(t, &StreamByteSlice)
	wrapStream(t, &StreamVarintBytes)
	wrapStream(t, &StreamDecimalParts)
	wrapStream(t, &StreamString)
	wrapStream(t, &StreamTimestampTime)
	wrapStream(t, &StreamTimeDuration)
	wrapStream(t, &StreamDecimal)
	wrapStream(t, &StreamIP)
	wrapStream(t, &StreamEncoded)

	type row struct {
		Name    string        `cql:"name"`
		At      time.Time     `cql:"at"`
		Day     time.Time     `cql:"day"`
		Elapsed time.Duration `cql:"elapsed"`
		Clock   time.Duration `cql:"clock"`
		Price   Decimal       `cql:"price"`
		IP      net.IP        `cql:"ip"`
		Tags    []string      `cql:"tags"`
		Count   int32         `cql:"count"`
	}
	at := time.UnixMilli(1_700_000_000_000).UTC()
	columns := []ValueField{
		{Name: "name", Value: TextValue("héllo")},
		{Name: "at", Value: TimestampValue(at)},
		{Name: "day", Value: DateValue(Date(19000))},
		{Name: "elapsed", Value: DurationValue(Duration{Nanoseconds: 1500})},
		{Name: "clock", Value: TimeOfDayValue(TimeOfDay(time.Hour))},
		{Name: "price", Value: DecimalValue(Decimal{Unscaled: VarintFromInt64(1234), Scale: 2})},
		{Name: "ip", Value: InetValue(netip.MustParseAddr("10.0.0.1"))},
		{Name: "tags", Value: ListValue(TextType, TextValue("a"), TextValue("b"))},
		{Name: "count", Value: IntValue(7)},
	}
	var got row
	if err := DecodeStreamRow(StreamRowOf[row](), &got, columns...); err != nil {
		t.Fatal(err)
	}
	if got.Name != "héllo" || !got.At.Equal(at) || !got.Day.Equal(Date(19000).Time()) || got.Elapsed != 1500 || got.Clock != time.Hour ||
		got.Price.Scale != 2 || got.Price.Unscaled.String() != "1234" || got.IP.String() != "10.0.0.1" ||
		len(got.Tags) != 2 || got.Tags[1] != "b" || got.Count != 7 {
		t.Fatalf("decoded %+v", got)
	}
	// The dependent decoders, used directly, compile and decode too.
	var s string
	if err := DecodeStreamRow(StreamOneColumn(StreamString), &s, ValueField{Name: "v", Value: TextValue("x")}); err != nil || s != "x" {
		t.Fatalf("StreamString: %q, %v", s, err)
	}
	var d Decimal
	if err := DecodeStreamRow(StreamOneColumn(StreamDecimal), &d, columns[5]); err != nil || d.Scale != 2 {
		t.Fatalf("StreamDecimal: %+v, %v", d, err)
	}
	var ip net.IP
	if err := DecodeStreamRow(StreamOneColumn(StreamIP), &ip, columns[6]); err != nil || ip.String() != "10.0.0.1" {
		t.Fatalf("StreamIP: %v, %v", ip, err)
	}
	var ts time.Time
	if err := DecodeStreamRow(StreamOneColumn(StreamTimestampTime), &ts, columns[2]); err != nil || !ts.Equal(Date(19000).Time()) {
		t.Fatalf("StreamTimestampTime: %v, %v", ts, err)
	}
	var dur time.Duration
	if err := DecodeStreamRow(StreamOneColumn(StreamTimeDuration), &dur, columns[4]); err != nil || dur != time.Hour {
		t.Fatalf("StreamTimeDuration: %v, %v", dur, err)
	}
	// The wrapper itself still decodes.
	var n int32
	if err := DecodeStreamRow(StreamOneColumn(StreamInt32), &n, columns[8]); err != nil || n != 7 {
		t.Fatalf("wrapped StreamInt32: %v, %v", n, err)
	}
}

// DecodeStreamRow decodes into the destination's storage, reports compile
// and decode errors, and gives the row the default growth budget.
func TestDecodeStreamRow(t *testing.T) {
	type row struct {
		Name []byte `cql:"name,stream=TextBytes"`
		N    int64  `cql:"n"`
	}
	buf := make([]byte, 0, 16)
	got := row{Name: buf}
	if err := DecodeStreamRow(StreamRowOf[row](), &got, ValueField{Name: "name", Value: TextValue("abc")}, ValueField{Name: "n", Value: BigIntValue(5)}); err != nil {
		t.Fatal(err)
	}
	if string(got.Name) != "abc" || got.N != 5 || &got.Name[:1][0] != &buf[:1][0] {
		t.Fatalf("decoded %+v, reused storage %v", got, &got.Name[:1][0] == &buf[:1][0])
	}
	// A NULL scalar reads as zero, as a stream's row does.
	if err := DecodeStreamRow(StreamRowOf[row](), &got, ValueField{Name: "name", Value: TextValue("")}, ValueField{Name: "n", Value: NullValueOf(BigIntType)}); err != nil || got.N != 0 {
		t.Fatalf("NULL: %+v, %v", got, err)
	}
	// A value beyond the 1 MiB budget fails with a StreamCapacityError.
	big := strings.Repeat("x", 1<<20+1)
	var s []byte
	err := DecodeStreamRow(StreamOneColumn(StreamTextBytes), &s, ValueField{Name: "v", Value: TextValue(big)})
	if capErr, ok := errors.AsType[*StreamCapacityError](err); !ok || capErr.BudgetBytes != 1<<20 || capErr.Required != 1<<20+1 {
		t.Fatalf("over budget: %v", err)
	}
	if err := DecodeStreamRow(StreamOneColumn(StreamTextBytes), &s, ValueField{Name: "v", Value: TextValue(big[:1<<20])}); err != nil || len(s) != 1<<20 {
		t.Fatalf("within budget: %d, %v", len(s), err)
	}
	// Compile errors, nil arguments and untyped NULLs are ValidationErrors.
	var n int64
	for name, err := range map[string]error{
		"compile":     DecodeStreamRow(StreamOneColumn(StreamInt64), &n, ValueField{Name: "v", Value: TextValue("x")}),
		"nil decoder": DecodeStreamRow[int64](nil, &n),
		"nil dst":     DecodeStreamRow(StreamOneColumn(StreamInt64), nil, ValueField{Name: "v", Value: BigIntValue(1)}),
		"untyped":     DecodeStreamRow(StreamOneColumn(StreamInt64), &n, ValueField{Name: "v", Value: NullValue()}),
		"nil plan":    DecodeStreamRow(nilStreamRows{}, new(int32), ValueField{Name: "v", Value: IntValue(1)}),
	} {
		if _, ok := errors.AsType[*ValidationError](err); !ok {
			t.Errorf("%s: %v, want a ValidationError", name, err)
		}
	}
	// Extra columns the decoder leaves unread fail the row.
	if err := DecodeStreamRow(streamFirstColumnOnly{}, &n, ValueField{Name: "a", Value: BigIntValue(1)}, ValueField{Name: "b", Value: BigIntValue(2)}); err == nil {
		t.Fatal("decoder that read one of two columns succeeded")
	}
}

// streamFirstColumnOnly reads the first column and leaves the rest.
type streamFirstColumnOnly struct{}
type streamFirstColumnPlan struct{ v CompiledStreamValue[int64] }

func (streamFirstColumnOnly) Compile(c Columns) (CompiledStreamRow[int64], error) {
	col, _ := c.At(0)
	p, err := StreamInt64.Compile(col.Type)
	return streamFirstColumnPlan{p}, err
}
func (streamFirstColumnOnly) Reset(dst *int64) { *dst = 0 }
func (streamFirstColumnPlan) Reset(dst *int64) { *dst = 0 }
func (p streamFirstColumnPlan) DecodeInto(r *StreamRowReader, dst *int64) error {
	return r.ReadColumn(p.v, dst)
}

// StreamCapacityError counts elements and bytes, and names the budget the
// row had already spent.
func TestNineteenthStreamCapacityError(t *testing.T) {
	e := &StreamCapacityError{Required: 614400, ElementBytes: 1, BudgetBytes: 1048576, UsedBytes: 614400}
	want := "gocql: streaming capacity: need 614400 elements (614400 bytes), have 0; row growth budget 1048576 bytes, 614400 already used (execopt.StreamOptions.MaxGrowBytes)"
	if got := e.Error(); got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
	if got := (&StreamCapacityError{Required: 3}).Error(); !strings.Contains(got, "need 3 elements, have 0") {
		t.Fatalf("without ElementBytes: %q", got)
	}
	if got := (&StreamCapacityError{Required: 1 << 62, ElementBytes: 8}).Error(); !strings.Contains(got, "(9223372036854775807 bytes)") {
		t.Fatalf("overflow: %q", got)
	}
	// Two 600 KiB blobs: the second finds 600 KiB of the 1 MiB budget spent.
	type row struct {
		A []byte `cql:"a"`
		B []byte `cql:"b"`
	}
	blob := BlobValue(make([]byte, 600<<10))
	err := DecodeStreamRow(StreamRowOf[row](), &row{}, ValueField{Name: "a", Value: blob}, ValueField{Name: "b", Value: blob})
	capErr, ok := errors.AsType[*StreamCapacityError](err)
	if !ok || capErr.Required != 600<<10 || capErr.Available != 0 || capErr.ElementBytes != 1 || capErr.BudgetBytes != 1<<20 || capErr.UsedBytes != 600<<10 {
		t.Fatalf("two blobs: %+v, %v", capErr, err)
	}
	// A slice of wider elements counts their size.
	type ints struct {
		V []int64 `cql:"v"`
	}
	columns := NewColumns(ColumnSpec{Name: "v", Type: ListType(BigIntType)})
	data := chainBytes(t, encodeTestParams(t, columns, Params(Param("v", ListEncoder(Int64Codec), func(v []int64) []int64 { return v })), []int64{1, 2, 3}))
	plan, err := StreamRowOf[ints]().Compile(columns)
	if err != nil {
		t.Fatal(err)
	}
	scope, err := wire.NewStream(context.Background(), bytes.NewReader(data), int64(len(data)), wire.StreamLimits{})
	if err != nil {
		t.Fatal(err)
	}
	reader, err := newStreamRowReader(columns, scope)
	if err != nil {
		t.Fatal(err)
	}
	err = plan.DecodeInto(reader, &ints{})
	capErr, ok = errors.AsType[*StreamCapacityError](err)
	if !ok || capErr.Required != 3 || capErr.ElementBytes != 8 || capErr.BudgetBytes != 0 || !strings.Contains(capErr.Error(), "need 3 elements (24 bytes)") {
		t.Fatalf("exact capacity: %+v, %v", capErr, err)
	}
}

// StreamScalar checks the kind at Compile, fails NULL with ErrNull,
// resets to zero, and rejects bytes the function leaves unread.
func TestStreamScalarDecoder(t *testing.T) {
	type cents int64
	dec := StreamScalar([]Kind{KindBigInt, KindCounter}, func(r *StreamValueReader, dst *cents) error {
		v, err := r.Uint64()
		*dst = cents(int64(v))
		return err
	})
	var c cents
	if err := DecodeStreamRow(StreamOneColumn(dec), &c, ValueField{Name: "v", Value: BigIntValue(-42)}); err != nil || c != -42 {
		t.Fatalf("decode: %v, %v", c, err)
	}
	if _, err := dec.Compile(TextType); !hasErrorType[*ValidationError](err) {
		t.Fatalf("Compile(text) = %v, want a ValidationError", err)
	}
	if _, err := StreamScalar[cents]([]Kind{KindBigInt}, nil).Compile(BigIntType); !hasErrorType[*ValidationError](err) {
		t.Fatalf("nil decode: %v", err)
	}
	// NULL fails with ErrNull in a column of its own, and reads as zero in a
	// struct field, as a built-in decoder's does.
	c = 9
	if err := DecodeStreamRow(StreamOneColumn(dec), &c, ValueField{Name: "v", Value: NullValueOf(BigIntType)}); !errors.Is(err, ErrNull) {
		t.Fatalf("NULL: %v, want ErrNull", err)
	}
	type row struct {
		C cents `cql:"c"`
	}
	got := row{C: 9}
	null := ValueField{Name: "c", Value: NullValueOf(BigIntType)}
	if err := DecodeStreamRow(StreamRowOf[row](WithStreamDecoder(dec)), &got, null); err != nil || got.C != 0 {
		t.Fatalf("StreamRowOf NULL: %v, %v", got, err)
	}
	if err := DecodeStreamRow(StreamRowOf[row](WithStreamDecoder(dec), NullAsError()), &got, null); !errors.Is(err, ErrNull) {
		t.Fatalf("NullAsError NULL: %v, want ErrNull", err)
	}
	// Reset zeroes the destination.
	c = 5
	dec.Reset(&c)
	plan, err := dec.Compile(BigIntType)
	if err != nil || c != 0 {
		t.Fatalf("Reset: %v, %v", c, err)
	}
	c = 5
	plan.Reset(&c)
	if c != 0 {
		t.Fatalf("plan Reset: %v", c)
	}
	dec.Reset(nil)
	plan.Reset(nil)
	// A function that leaves bytes unread fails the value.
	short := StreamScalar([]Kind{KindBigInt}, func(r *StreamValueReader, dst *cents) error {
		v, err := r.Uint32()
		*dst = cents(v)
		return err
	})
	if err := DecodeStreamRow(StreamOneColumn(short), &c, ValueField{Name: "v", Value: BigIntValue(1)}); err == nil {
		t.Fatal("decode that left bytes unread succeeded")
	}
	// An error of the function fails the value.
	boom := errors.New("boom")
	failing := StreamScalar([]Kind{KindBigInt}, func(*StreamValueReader, *cents) error { return boom })
	if err := DecodeStreamRow(StreamOneColumn(failing), &c, ValueField{Name: "v", Value: BigIntValue(1)}); !errors.Is(err, boom) {
		t.Fatalf("failing decode: %v", err)
	}
	// The kinds slice is copied.
	kinds := []Kind{KindBigInt}
	copied := StreamScalar(kinds, func(r *StreamValueReader, dst *cents) error { _, err := r.Uint64(); return err })
	kinds[0] = KindText
	if _, err := copied.Compile(BigIntType); err != nil {
		t.Fatalf("kinds not copied: %v", err)
	}
}

// StreamRowDecoder's Reset is what StreamTuple and StreamUDT reset a record
// with.
func TestNineteenthStreamRowDecoderReset(t *testing.T) {
	type pair struct {
		A int32  `cql:"a"`
		B []byte `cql:"b"`
	}
	buf := make([]byte, 2, 8)
	dst := pair{A: 4, B: buf}
	StreamTuple[pair](StreamRowOf[pair]()).Reset(&dst)
	if dst.A != 0 || len(dst.B) != 0 || cap(dst.B) != 8 {
		t.Fatalf("StreamTuple Reset: %+v", dst)
	}
	dst = pair{A: 4, B: buf}
	StreamUDT[pair](StreamRowOf[pair]()).Reset(&dst)
	if dst.A != 0 || len(dst.B) != 0 || cap(dst.B) != 8 {
		t.Fatalf("StreamUDT Reset: %+v", dst)
	}
	var custom int32 = 3
	StreamTuple[int32](nilStreamRows{}).Reset(&custom)
	if custom != 3 {
		t.Fatalf("StreamTuple did not use the decoder's Reset: %v", custom)
	}
}

// BatchKind round-trips through text in any case.
func TestBatchKindText(t *testing.T) {
	for _, k := range []BatchKind{LoggedBatch, UnloggedBatch, CounterBatch} {
		text, err := k.MarshalText()
		if err != nil || string(text) != k.String() {
			t.Fatalf("MarshalText(%v) = %q, %v", k, text, err)
		}
		var back BatchKind
		if err := back.UnmarshalText([]byte(strings.ToUpper(string(text)))); err != nil || back != k {
			t.Fatalf("UnmarshalText(%q) = %v, %v", text, back, err)
		}
		parsed, err := ParseBatchKind(string(text))
		if err != nil || parsed != k {
			t.Fatalf("ParseBatchKind(%q) = %v, %v", text, parsed, err)
		}
	}
	if _, err := BatchKind(3).MarshalText(); !hasValidationField(err, "batch kind") {
		t.Fatalf("MarshalText(3) = %v", err)
	}
	if _, err := ParseBatchKind("atomic"); !hasValidationField(err, "batch kind") {
		t.Fatalf("ParseBatchKind(atomic) = %v", err)
	}
	var cfg struct{ Kind BatchKind }
	if err := json.Unmarshal([]byte(`{"Kind":"Unlogged"}`), &cfg); err != nil || cfg.Kind != UnloggedBatch {
		t.Fatalf("json: %v, %v", cfg.Kind, err)
	}
}

func hasValidationField(err error, field string) bool {
	v, ok := errors.AsType[*ValidationError](err)
	return ok && v.Field == field
}

// A logged Result is a group of its fields, with the optional ones only
// when set, its warnings and trace IDs, and never its custom payload.
func TestResultLogValue(t *testing.T) {
	logged := func(r Result) map[string]any {
		var buf bytes.Buffer
		slog.New(slog.NewJSONHandler(&buf, nil)).Info("done", "result", r)
		var out struct{ Result map[string]any }
		if err := json.Unmarshal(buf.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		return out.Result
	}
	empty := logged(Result{})
	for _, key := range []string{"host", "host_id", "attempts", "attempt_latency", "fetched_rows"} {
		if _, ok := empty[key]; !ok {
			t.Fatalf("zero Result lacks %s: %v", key, empty)
		}
	}
	for _, key := range []string{"dc", "rack", "achieved_consistency", "speculation_skipped", "warnings", "trace_ids", "retries", "speculations"} {
		if _, ok := empty[key]; ok {
			t.Fatalf("zero Result logs %s: %v", key, empty)
		}
	}
	r := Result{Node: Node{Address: "10.0.0.1:9042", Datacenter: "dc1", Rack: "r1"}, Attempts: 4, Retries: 1, Speculations: 2, FetchedRows: 7,
		AchievedConsistency: Some(ConsistencyQuorum), SpeculationSkipped: SpeculationSkippedConditional}
	trace := UUID{1}
	r.setDiagnostics([]string{"slow"}, []CQLTraceRef{{ID: trace}}, []PayloadEntry{{Key: "secret", Value: []byte("v")}})
	full := logged(r)
	if full["host"] != "10.0.0.1:9042" || full["dc"] != "dc1" || full["rack"] != "r1" || full["attempts"] != float64(4) || full["retries"] != float64(1) || full["speculations"] != float64(2) || full["fetched_rows"] != float64(7) ||
		full["achieved_consistency"] != "QUORUM" || full["speculation_skipped"] != "conditional" {
		t.Fatalf("logged %v", full)
	}
	if w, _ := full["warnings"].([]any); len(w) != 1 || w[0] != "slow" {
		t.Fatalf("warnings %v", full["warnings"])
	}
	if ids, _ := full["trace_ids"].([]any); len(ids) != 1 || ids[0] != trace.String() {
		t.Fatalf("trace_ids %v", full["trace_ids"])
	}
	var buf bytes.Buffer
	slog.New(slog.NewTextHandler(&buf, nil)).Info("done", "result", r)
	if strings.Contains(buf.String(), "secret") {
		t.Fatalf("custom payload logged: %s", buf.String())
	}
}
