/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements. See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership. The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package cql

import (
	"encoding/binary"
	"io"
	"math"
	"net/netip"
)

// Streaming scalars use bounded native conversion callbacks. They never create
// a ValueReader or call a buffered decoder; variable-size values read directly
// into final caller storage. The largest fixed scalar scratch is 16 bytes.

type streamScalarCodec[T any] struct {
	decode func(*StreamValueReader) (T, error)
	// narrow returns the decoder of a narrower kind the decoder widens
	// from, as the buffered codecs do, or false.
	narrow            func(Kind) (streamScalarCodec[T], bool)
	kind, alternative Kind
	minimum, maximum  int64
}
type streamScalarPlan[T any] struct {
	decode           func(*StreamValueReader) (T, error)
	typ              DataType
	minimum, maximum int64
}

func (c streamScalarCodec[T]) Compile(t DataType) (CompiledStreamValue[T], error) {
	if err := checkScalarType(t, c.kind, c.alternative); err != nil {
		if c.narrow == nil {
			return nil, err
		}
		n, ok := c.narrow(t.Kind())
		if !ok {
			return nil, err
		}
		c = n
	}
	return streamScalarPlan[T]{decode: c.decode, typ: t, minimum: c.minimum, maximum: c.maximum}, nil
}
func (p streamScalarPlan[T]) Reset(dst *T) {
	if dst != nil {
		var zero T
		*dst = zero
	}
}
func (p streamScalarPlan[T]) DecodeInto(r *StreamValueReader, dst *T) error {
	if dst == nil {
		return r.fail(typeValidation("destination", "nil scalar destination"))
	}
	if err := r.present(); err != nil {
		return err
	}
	if !r.matches(p.typ) {
		return r.fail(typeValidation("type", "compiled streaming scalar metadata changed"))
	}
	n := r.remaining()
	if n < p.minimum || n > p.maximum {
		return r.fail(typeValidation("length", "%s requires %d..%d bytes, got %d", r.typ, p.minimum, p.maximum, n))
	}
	value, err := p.decode(r)
	if err != nil {
		return r.fail(err)
	}
	if err := r.RequireEnd(); err != nil {
		return err
	}
	*dst = value
	return nil
}
func streamFixed[T any](kind Kind, size int64, convert func([]byte) (T, error)) StreamDecoder[T] {
	return streamScalarCodec[T]{kind: kind, minimum: size, maximum: size, decode: func(r *StreamValueReader) (T, error) {
		bytes := r.shared.scalar[:int(size)]
		if err := r.readFull(bytes); err != nil {
			var zero T
			return zero, err
		}
		return convert(bytes)
	}}
}

// streamAnyUUID is StreamUUID, which also accepts timeuuid.
func streamAnyUUID() StreamDecoder[UUID] {
	c := streamFixed(KindUUID, 16, func(b []byte) (UUID, error) { var v UUID; copy(v[:], b); return v, nil }).(streamScalarCodec[UUID])
	c.alternative = KindTimeUUID
	return c
}

// streamAnyTimeUUID is StreamTimeUUID, which also accepts uuid.
func streamAnyTimeUUID() StreamDecoder[TimeUUID] {
	c := streamScalarCodec[TimeUUID]{kind: KindTimeUUID, alternative: KindUUID, minimum: 16, maximum: 16}
	c.decode = func(r *StreamValueReader) (TimeUUID, error) {
		b := r.shared.scalar[:16]
		if err := r.readFull(b); err != nil {
			return TimeUUID{}, err
		}
		return timeUUIDOf(r.Type().Kind(), UUID(b))
	}
	return c
}

// streamCounter is StreamInt64, which also accepts counter.
func streamCounter() StreamDecoder[int64] {
	c := streamInteger[int64](KindBigInt, 8).(streamScalarCodec[int64])
	c.alternative = KindCounter
	return c
}

// streamIntFrom adapts the int64 stream decoder base to int, as intFrom
// adapts the int64 codec, failing for a value that does not fit an int.
func streamIntFrom(base streamScalarCodec[int64]) streamScalarCodec[int] {
	c := streamScalarCodec[int]{kind: base.kind, alternative: base.alternative, minimum: base.minimum, maximum: base.maximum,
		decode: func(r *StreamValueReader) (int, error) {
			v, err := base.decode(r)
			if err != nil {
				return 0, err
			}
			if int64(int(v)) != v {
				return 0, invalidValue("bigint %d overflows int", v)
			}
			return int(v), nil
		},
	}
	if base.narrow != nil {
		c.narrow = func(k Kind) (streamScalarCodec[int], bool) {
			n, ok := base.narrow(k)
			if !ok {
				return streamScalarCodec[int]{}, false
			}
			return streamIntFrom(n), true
		}
	}
	return c
}

// streamInteger decodes the kind of size bytes into T and, for an integer
// kind, widens the narrower integer kinds.
func streamInteger[T ~int8 | ~int16 | ~int32 | ~int64](kind Kind, size int64) StreamDecoder[T] {
	c := exactStreamInteger[T](kind, size).(streamScalarCodec[T])
	if integerKindWidth(kind) != 0 {
		c.narrow = func(k Kind) (streamScalarCodec[T], bool) {
			w := integerKindWidth(k)
			if w == 0 || w >= size || k == KindCounter {
				return streamScalarCodec[T]{}, false
			}
			return exactStreamInteger[T](k, w).(streamScalarCodec[T]), true
		}
	}
	return c
}

func exactStreamInteger[T ~int8 | ~int16 | ~int32 | ~int64](kind Kind, size int64) StreamDecoder[T] {
	return streamFixed(kind, size, func(b []byte) (T, error) {
		switch len(b) {
		case 1:
			return T(int8(b[0])), nil
		case 2:
			return T(int16(binary.BigEndian.Uint16(b))), nil
		case 4:
			return T(int32(binary.BigEndian.Uint32(b))), nil
		default:
			return T(int64(binary.BigEndian.Uint64(b))), nil
		}
	})
}
func streamReadSignedVInt(r *StreamValueReader) (int64, error) {
	first, err := r.Uint8()
	if err != nil {
		return 0, err
	}
	v := newScalarVInt(first)
	for v.remaining > 0 {
		next, err := r.Uint8()
		if err != nil {
			return 0, err
		}
		v.add(next)
	}
	return v.signed(), nil
}
func streamReadDuration(r *StreamValueReader) (Duration, error) {

	months, err := streamReadSignedVInt(r)
	if err != nil {
		return Duration{}, err
	}
	days, err := streamReadSignedVInt(r)
	if err != nil {
		return Duration{}, err
	}
	nanos, err := streamReadSignedVInt(r)
	if err != nil {
		return Duration{}, err
	}
	return durationFromComponents(months, days, nanos)
}

// Stream decoders of the scalar CQL types. Each accepts the CQL types it
// names, and the integer and float decoders the narrower ones they widen
// from, and decodes into caller storage without borrowing response bytes.
//
// Names follow one rule across the package: Kind values, the *Type
// variables and the *Value constructors use CQL type names (KindInt,
// IntType, IntValue), while codecs and stream decoders use the Go type they
// produce (Int32Codec, StreamInt32), with the CQL type's name before it
// when the Go type alone is ambiguous: TimestampTimeCodec and
// StreamTimestampTime map a timestamp to time.Time, VarintBigIntCodec a
// varint to *big.Int, VarintViewCodec a varint to Bytes, and
// StreamTextBytes and StreamVarintBytes a text or a varint to []byte.
// IntCodec is Go int, which maps bigint.
var (
	// StreamBool decodes boolean into bool.
	StreamBool StreamDecoder[bool] = streamBool

	// StreamInt8 decodes tinyint into int8.
	StreamInt8 StreamDecoder[int8] = streamInt8

	// StreamInt16 decodes smallint into int16. It widens tinyint, and
	// StreamInt32 and StreamInt64 widen every narrower integer, as the
	// buffered integer codecs do.
	StreamInt16 StreamDecoder[int16] = streamInt16

	// StreamInt32 decodes int into int32.
	StreamInt32 StreamDecoder[int32] = streamInt32

	// StreamInt64 decodes bigint and counter into int64.
	StreamInt64 StreamDecoder[int64] = streamInt64

	// StreamInt decodes bigint and counter into int, as StreamInt64 does
	// into int64 and IntCodec maps them. Decoding fails for a value outside
	// int's range, which only a 32-bit platform has.
	StreamInt StreamDecoder[int] = streamIntFrom(streamCounter().(streamScalarCodec[int64]))

	// StreamTimestamp decodes timestamp into Timestamp.
	StreamTimestamp StreamDecoder[Timestamp] = streamTimestamp

	// StreamFloat32 decodes float into float32.
	StreamFloat32 StreamDecoder[float32] = streamFloat32

	// StreamFloat64 decodes double into float64, and widens float.
	StreamFloat64 StreamDecoder[float64] = streamFloat64

	// StreamDate decodes date into Date.
	StreamDate StreamDecoder[Date] = streamDate

	// StreamTimeOfDay decodes time into TimeOfDay, rejecting a value outside one day.
	StreamTimeOfDay StreamDecoder[TimeOfDay] = streamTimeOfDay

	// StreamDuration decodes duration into Duration.
	StreamDuration StreamDecoder[Duration] = streamScalarCodec[Duration]{kind: KindDuration, minimum: 3, maximum: 27, decode: streamReadDuration}

	// StreamUUID decodes uuid and timeuuid into UUID, as UUIDCodec does.
	StreamUUID StreamDecoder[UUID] = streamUUID

	// StreamTimeUUID decodes timeuuid and uuid into TimeUUID, rejecting a
	// UUID that is not version 1, as TimeUUIDCodec does.
	StreamTimeUUID StreamDecoder[TimeUUID] = streamTimeUUID

	// StreamAddr decodes inet into netip.Addr.
	StreamAddr StreamDecoder[netip.Addr] = streamAddr

	// StreamTextBytes decodes text and ascii into a []byte, validating UTF-8 for
	// text and ASCII for ascii. The value is written into the destination's
	// storage, which grows within the row's budget,
	// execopt.StreamOptions.MaxGrowBytes; a value beyond it fails with a
	// StreamCapacityError.
	StreamTextBytes StreamDecoder[[]byte] = streamBytesCodec{kind: KindText}

	// StreamByteSlice decodes blob into a []byte, reusing the destination's
	// storage as StreamTextBytes does. NULL decodes to an empty slice that keeps its
	// capacity, so a later row can reuse it; unlike ByteSliceCodec, NULL and
	// an empty blob then read the same. To tell them apart, decode with
	// StreamNullable(StreamByteSlice), a Nullable[[]byte] field in StreamRowOf,
	// or StreamEncoded, whose StreamCell carries the cell state. It decodes
	// text and ascii too, as StreamTextBytes does, as ByteSliceCodec maps
	// them.
	StreamByteSlice StreamDecoder[[]byte] = streamBytesCodec{kind: KindBlob}

	// StreamVarintBytes decodes varint into a []byte holding the big-endian
	// two's-complement integer, reusing the destination's storage as
	// StreamTextBytes does.
	StreamVarintBytes StreamDecoder[[]byte] = streamBytesCodec{kind: KindVarint}
)

// The package's own decoders, such as StreamString and the ones a struct
// mapping picks, build on these decoders, which define the exported ones or
// are copies of them taken at initialization, so an application that
// reassigns an exported one, as to wrap it, changes only what its own code
// reads from that variable.
var (
	streamBool = streamFixed(KindBoolean, 1, func(b []byte) (bool, error) {
		if b[0] > 1 {
			return false, typeValidation("boolean", "must be 0 or 1")
		}
		return b[0] == 1, nil
	})
	streamInt8                             = streamInteger[int8](KindTinyInt, 1)
	streamInt16                            = streamInteger[int16](KindSmallInt, 2)
	streamInt32                            = streamInteger[int32](KindInt, 4)
	streamInt64                            = streamCounter()
	streamInt                              = StreamInt
	streamTimestamp                        = streamInteger[Timestamp](KindTimestamp, 8)
	streamFloat32                          = streamFixed(KindFloat, 4, func(b []byte) (float32, error) { return math.Float32frombits(binary.BigEndian.Uint32(b)), nil })
	streamFloat64   StreamDecoder[float64] = func() streamScalarCodec[float64] {
		c := streamFixed(KindDouble, 8, func(b []byte) (float64, error) { return math.Float64frombits(binary.BigEndian.Uint64(b)), nil }).(streamScalarCodec[float64])
		c.narrow = func(k Kind) (streamScalarCodec[float64], bool) {
			if k != KindFloat {
				return streamScalarCodec[float64]{}, false
			}
			return streamFixed(KindFloat, 4, func(b []byte) (float64, error) {
				return float64(math.Float32frombits(binary.BigEndian.Uint32(b))), nil
			}).(streamScalarCodec[float64]), true
		}
		return c
	}()
	streamDate      = streamFixed(KindDate, 4, func(b []byte) (Date, error) { return Date(int64(binary.BigEndian.Uint32(b)) - (1 << 31)), nil })
	streamTimeOfDay = streamFixed(KindTime, 8, func(b []byte) (TimeOfDay, error) {
		v := binary.BigEndian.Uint64(b)
		if v >= uint64(nanosecondsPerDay) {
			return 0, malformedValue("time %d is outside one day", v)
		}
		return TimeOfDay(v), nil
	})
	streamDuration                           = StreamDuration
	streamUUID                               = streamAnyUUID()
	streamTimeUUID                           = streamAnyTimeUUID()
	streamAddr     StreamDecoder[netip.Addr] = streamScalarCodec[netip.Addr]{kind: KindInet, minimum: 4, maximum: 16, decode: func(r *StreamValueReader) (netip.Addr, error) {
		n := r.Remaining()
		if n != 4 && n != 16 {
			return netip.Addr{}, typeValidation("inet", "requires 4 or 16 bytes")
		}
		b := r.shared.scalar[:int(n)]
		if err := r.readFull(b); err != nil {
			return netip.Addr{}, err
		}
		v, _ := netip.AddrFromSlice(b)
		return v, nil
	}}
	streamTextBytes     = StreamTextBytes
	streamByteSlice     = StreamByteSlice
	streamVarintBytes   = StreamVarintBytes
	streamDecimalParts  = StreamDecimalParts
	streamString        = StreamString
	streamTimestampTime = StreamTimestampTime
	streamTimeDuration  = StreamTimeDuration
	streamDecimal       = StreamDecimal
	streamIP            = StreamIP
)

type streamBytesCodec struct{ kind Kind }
type streamBytesPlan struct{ typ DataType }

func (c streamBytesCodec) Compile(t DataType) (CompiledStreamValue[[]byte], error) {
	if err := validateDataType(t); err != nil {
		return nil, err
	}
	switch {
	case c.kind == KindText:
		if err := checkTextType("StreamTextBytes", t); err != nil {
			return nil, err
		}
	case c.kind == KindBlob && textKind(t.Kind()):
		// StreamByteSlice decodes text and ascii as StreamTextBytes does.
	case t.Kind() != c.kind:
		return nil, typeValidation("type", "streaming %s cannot decode %s", c.kind, t)
	}
	return streamBytesPlan{typ: t}, nil
}
func (p streamBytesPlan) Reset(dst *[]byte) {
	if dst != nil {
		*dst = (*dst)[:0]
	}
}
func (p streamBytesPlan) DecodeInto(r *StreamValueReader, dst *[]byte) error {
	if dst == nil {
		return r.fail(typeValidation("destination", "nil byte destination"))
	}
	if r.state == CellNull && p.typ.Kind() == KindBlob {
		if err := r.check(); err != nil {
			return err
		}
		if !r.matches(p.typ) {
			return r.fail(typeValidation("type", "compiled byte metadata changed"))
		}
		*dst = (*dst)[:0]
		return r.RequireEnd()
	}
	if err := r.present(); err != nil {
		return err
	}
	if !r.matches(p.typ) {
		return r.fail(typeValidation("type", "compiled byte metadata changed"))
	}
	n := r.Remaining()
	if p.typ.Kind() == KindVarint && n == 0 {
		return r.fail(typeValidation("varint", "requires nonempty signed bytes"))
	}
	if err := r.Reserve(dst, n); err != nil {
		return err
	}
	*dst = (*dst)[:int(n)]
	validator := newTextValidation(p.typ.Kind() == KindASCII)
	text := p.typ.Kind() == KindText || p.typ.Kind() == KindASCII
	b := *dst
	for len(b) > 0 {
		n, err := r.Read(b)
		if text {
			if e := validator.write(b[:n]); e != nil {
				return r.fail(malformedText(e))
			}
		}
		b = b[n:]
		if err != nil {
			if len(b) == 0 && err == io.EOF { //nolint:errorlint // io.Reader returns io.EOF unwrapped; hot path
				break
			}
			return r.fail(err)
		}
	}
	if text {
		if err := validator.finish(); err != nil {
			return r.fail(malformedText(err))
		}
	}
	return r.RequireEnd()
}

// DecimalParts is a decimal decoded into caller storage: the unscaled
// two's-complement big-endian integer and the scale.
//
// The driver fills it; its zero value is empty.
type DecimalParts struct {
	// Unscaled holds the unscaled integer's bytes, written into its
	// storage, which grows within the row's budget.
	Unscaled []byte
	// Scale is the power of ten Unscaled is divided by.
	Scale int32
}
type streamDecimalCodec struct{}
type streamDecimalPlan struct{ typ DataType }

// StreamDecimalParts decodes decimal into DecimalParts. Unscaled reuses its
// storage, as StreamTextBytes does.
var StreamDecimalParts StreamDecoder[DecimalParts] = streamDecimalCodec{}

func (streamDecimalCodec) Compile(t DataType) (CompiledStreamValue[DecimalParts], error) {
	if err := DecimalCodec.CheckType(t); err != nil {
		return nil, err
	}
	return streamDecimalPlan{typ: t}, nil
}
func (streamDecimalPlan) Reset(dst *DecimalParts) {
	if dst != nil {
		dst.Scale = 0
		dst.Unscaled = dst.Unscaled[:0]
	}
}
func (p streamDecimalPlan) DecodeInto(r *StreamValueReader, dst *DecimalParts) error {
	if dst == nil {
		return r.fail(typeValidation("destination", "nil decimal destination"))
	}
	if err := r.present(); err != nil {
		return err
	}
	if !r.matches(p.typ) {
		return r.fail(typeValidation("type", "compiled decimal metadata changed"))
	}
	n := r.Remaining()
	if n < 5 {
		return r.fail(typeValidation("decimal", "requires scale and nonempty integer"))
	}
	// Capacity rejection precedes even the scale bytes of this value.
	if err := r.Reserve(&dst.Unscaled, n-4); err != nil {
		return err
	}
	scale, err := r.Uint32()
	if err != nil {
		return err
	}
	dst.Scale = int32(scale)
	dst.Unscaled = dst.Unscaled[:int(n-4)]
	return r.readFull(dst.Unscaled)
}

type streamNullableCodec[T any] struct{ base StreamDecoder[T] }
type streamNullablePlan[T any] struct {
	base CompiledStreamValue[T]
	typ  DataType
}

// StreamNullable preserves NULL while decoding valid values into caller storage with base.
func StreamNullable[T any](base StreamDecoder[T]) StreamDecoder[Nullable[T]] {
	return streamNullableCodec[T]{base}
}
func (c streamNullableCodec[T]) Compile(t DataType) (CompiledStreamValue[Nullable[T]], error) {
	if c.base == nil {
		return nil, typeValidation("stream codec", "nil nullable child")
	}
	p, e := compileStreamValue(c.base, t)
	if e != nil {
		return nil, e
	}
	return streamNullablePlan[T]{base: p, typ: t}, nil
}
func (p streamNullablePlan[T]) Reset(dst *Nullable[T]) {
	if dst != nil {
		p.base.Reset(&dst.Value)
		dst.Valid = false
	}
}
func (p streamNullablePlan[T]) DecodeInto(r *StreamValueReader, dst *Nullable[T]) error {
	if dst == nil {
		return r.fail(typeValidation("destination", "nil nullable destination"))
	}
	if err := r.check(); err != nil {
		return err
	}
	if !r.matches(p.typ) {
		return r.fail(typeValidation("type", "compiled nullable metadata changed"))
	}
	p.Reset(dst)
	if r.state == CellNull {
		return r.RequireEnd()
	}
	if err := p.base.DecodeInto(r, &dst.Value); err != nil {
		return err
	}
	dst.Valid = true
	return nil
}

type streamEmptyCodec[T any] struct{ base StreamDecoder[T] }
type streamEmptyPlan[T any] struct {
	base CompiledStreamValue[T]
	typ  DataType
}

// StreamMaybeEmpty adds empty-cell decoding to base while preserving caller buffer capacity.
func StreamMaybeEmpty[T any](base StreamDecoder[T]) StreamDecoder[MaybeEmpty[T]] {
	return streamEmptyCodec[T]{base}
}
func (c streamEmptyCodec[T]) Compile(t DataType) (CompiledStreamValue[MaybeEmpty[T]], error) {
	if c.base == nil {
		return nil, typeValidation("stream codec", "nil empty child")
	}
	p, e := compileStreamValue(c.base, t)
	if e != nil {
		return nil, e
	}
	if !emptySupported(t) {
		return nil, typeValidation("type", "%s does not support Empty", t)
	}
	return streamEmptyPlan[T]{base: p, typ: t}, nil
}
func (p streamEmptyPlan[T]) Reset(dst *MaybeEmpty[T]) {
	if dst != nil {
		p.base.Reset(&dst.Value)
		dst.Empty = false
	}
}
func (p streamEmptyPlan[T]) DecodeInto(r *StreamValueReader, dst *MaybeEmpty[T]) error {
	if dst == nil {
		return r.fail(typeValidation("destination", "nil empty destination"))
	}
	if err := r.present(); err != nil {
		return err
	}
	if !r.matches(p.typ) {
		return r.fail(typeValidation("type", "compiled empty metadata changed"))
	}
	p.Reset(dst)
	if r.Remaining() == 0 {
		dst.Empty = true
		return nil
	}
	return p.base.DecodeInto(r, &dst.Value)
}

func streamFailure(path string, err error) error {
	if err == nil {
		return nil
	}
	return nestedErr(err, "%s", path)
}

func (c streamScalarCodec[T]) Reset(dst *T) {
	if dst != nil {
		var zero T
		*dst = zero
	}
}
func (c streamBytesCodec) Reset(dst *[]byte) {
	if dst != nil {
		*dst = (*dst)[:0]
	}
}
func (c streamDecimalCodec) Reset(dst *DecimalParts) {
	if dst != nil {
		dst.Scale = 0
		dst.Unscaled = dst.Unscaled[:0]
	}
}
func (c streamNullableCodec[T]) Reset(dst *Nullable[T]) {
	if dst != nil {
		resetStream(c.base, &dst.Value)
		dst.Valid = false
	}
}
func (c streamEmptyCodec[T]) Reset(dst *MaybeEmpty[T]) {
	if dst != nil {
		resetStream(c.base, &dst.Value)
		dst.Empty = false
	}
}
