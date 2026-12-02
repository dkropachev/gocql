// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"errors"
	"math"
	"math/bits"
	"time"
)

const nanosecondsPerDay int64 = 24 * 60 * 60 * 1_000_000_000

// DateCodec maps date to Date.
var DateCodec Codec[Date] = dateScalar

// TimeOfDayCodec maps time to TimeOfDay, rejecting a value outside one day.
var TimeOfDayCodec Codec[TimeOfDay] = timeOfDayScalar

// TimestampCodec maps timestamp to Timestamp.
var TimestampCodec Codec[Timestamp] = named("TimestampCodec", integerCodec[Timestamp](KindTimestamp, 8))

// TimestampTimeCodec maps timestamp and date to time.Time, the default
// codec of time.Time struct fields. For a timestamp it decodes a UTC time
// and encodes the time's instant truncated to the millisecond, rejecting
// one outside the int64 millisecond range. For a date it decodes midnight
// UTC of the day, and encodes a time at midnight in its own location as
// that calendar date, as DateFromTime takes it, so time.Date(2026, 1, 2, 0,
// 0, 0, 0, loc) writes 2026-01-02 whatever loc is; a time at midnight UTC
// but not in its location, such as a decoded date shown in another
// location with In, writes its UTC date. It rejects any other time, so that
// no part of the time is dropped, and a date outside the CQL date range. It rejects the zero
// time.Time, which is almost always a field the application forgot to set:
// bind a Nullable[time.Time] or a nil *time.Time for NULL. It decodes an
// empty timestamp or date, which v1 wrote for the zero time.Time, as the
// zero time.Time, so such cells still read; decode into a
// MaybeEmpty[time.Time] to tell the two apart.
var TimestampTimeCodec Codec[time.Time] = timestampTimeScalar

// narrowDateTime is TimestampTimeCodec for a date column.
func narrowDateTime(k Kind) (scalarCodec[time.Time], bool) {
	if k != KindDate {
		return scalarCodec[time.Time]{}, false
	}
	return dateTimeCodec, true
}

// dateTimeCodec is built once, so narrowing a date does not allocate.
var dateTimeCodec = newDateTimeCodec()

func newDateTimeCodec() scalarCodec[time.Time] {
	base := dateScalar
	return scalarCodec[time.Time]{kind: KindDate,
		encode: func(w *ValueWriter, v time.Time) error {
			if v.IsZero() {
				return errZeroTime
			}
			day := v
			if !midnight(v) {
				// A decoded date shown in another location.
				if day = v.UTC(); !midnight(day) {
					return typeValidation("date", "%s is not midnight in its location or UTC", v.Format(time.RFC3339Nano))
				}
			}
			d, ok := dateFromTime(day)
			if !ok {
				return errDateRange
			}
			return base.encode(w, d)
		},
		decode: func(r ValueReader) (time.Time, error) {
			if r.body.Len() == 0 {
				return time.Time{}, nil
			}
			d, err := base.decode(r)
			if err != nil {
				return time.Time{}, err
			}
			return d.Time(), nil
		},
	}
}

// midnight reports whether t is midnight in its location.
func midnight(t time.Time) bool {
	return t.Hour() == 0 && t.Minute() == 0 && t.Second() == 0 && t.Nanosecond() == 0
}

// errZeroTime is TimestampTimeCodec's error for the zero time.Time.
var errZeroTime error = &ValidationError{Field: "timestamp", Err: errors.New("zero time.Time; bind a cql.Nullable[time.Time] or a nil *time.Time for NULL")}

// TimeDurationCodec maps duration and time to time.Duration, the default
// codec of time.Duration struct fields, which therefore map a CQL duration
// and not a bigint. For a duration it encodes the nanoseconds with zero
// months and days, and rejects decoding a duration with months or days,
// whose length in time depends on the calendar; decode those into
// Duration. For a time it maps the time since midnight, rejecting a
// time.Duration outside [0, 24h).
var TimeDurationCodec Codec[time.Duration] = timeDurationScalar

// narrowTimeOfDayDuration is TimeDurationCodec for a time column.
func narrowTimeOfDayDuration(k Kind) (scalarCodec[time.Duration], bool) {
	if k != KindTime {
		return scalarCodec[time.Duration]{}, false
	}
	return timeOfDayDurationCodec, true
}

// timeOfDayDurationCodec is built once, so narrowing a time does not
// allocate.
var timeOfDayDurationCodec = newTimeOfDayDurationCodec()

func newTimeOfDayDurationCodec() scalarCodec[time.Duration] {
	base := timeOfDayScalar
	return scalarCodec[time.Duration]{kind: KindTime,
		encode: func(w *ValueWriter, v time.Duration) error { return base.encode(w, TimeOfDay(v)) },
		decode: func(r ValueReader) (time.Duration, error) {
			v, err := base.decode(r)
			return time.Duration(v), err
		},
	}
}

// DurationCodec maps duration to Duration.
var DurationCodec Codec[Duration] = scalarCodec[Duration]{name: "DurationCodec", kind: KindDuration, encode: encodeDuration, decode: decodeDuration}

func durationSignsValid(v Duration) bool {
	hasNegative := v.Months < 0 || v.Days < 0 || v.Nanoseconds < 0
	hasPositive := v.Months > 0 || v.Days > 0 || v.Nanoseconds > 0
	return !(hasNegative && hasPositive)
}
func encodeDuration(w *ValueWriter, v Duration) error {
	if !durationSignsValid(v) {
		return invalidValue("duration components %d, %d and %d have mixed signs", v.Months, v.Days, v.Nanoseconds)
	}
	values := [3]uint64{(uint64(int64(v.Months)) << 1) ^ uint64(int64(v.Months)>>63), (uint64(int64(v.Days)) << 1) ^ uint64(int64(v.Days)>>63), (uint64(v.Nanoseconds) << 1) ^ uint64(v.Nanoseconds>>63)}
	size := 0
	for _, v := range values {
		if v < 128 {
			size++
		} else {
			size += 1 + min(8, (bits.Len64(v)-1)/7)
		}
	}
	data, e := w.scalarBytes(size)
	if e != nil {
		return e
	}
	at := 0
	for _, v := range values {
		if v < 128 {
			data[at] = byte(v)
			at++
			continue
		}
		extra := min(8, (bits.Len64(v)-1)/7)
		if extra == 8 {
			data[at] = 0xff
		} else {
			data[at] = byte(0xff<<uint(8-extra)) | byte(v>>uint(extra*8))
		}
		at++
		for i := extra - 1; i >= 0; i-- {
			data[at] = byte(v >> uint(i*8))
			at++
		}
	}
	return nil
}
func scalarWriteUnsignedVInt(w *ValueWriter, v uint64) error {
	if v < 128 {
		return w.Uint8(uint8(v))
	}
	extra := (bits.Len64(v) - 1) / 7
	if extra > 8 {
		extra = 8
	}
	if extra == 8 {
		if err := w.Uint8(0xff); err != nil {
			return err
		}
	} else {
		prefix := byte(0xff << uint(8-extra))
		if err := w.Uint8(prefix | byte(v>>uint(extra*8))); err != nil {
			return err
		}
	}
	for i := extra - 1; i >= 0; i-- {
		if err := w.Uint8(byte(v >> uint(i*8))); err != nil {
			return err
		}
	}
	return nil
}

// scalarVInt owns the native scalar conversion shared by buffered and streaming
// readers. I/O-specific loops feed bytes without allocating cursor adapters.
type scalarVInt struct {
	remaining int
	value     uint64
}

func newScalarVInt(first byte) scalarVInt {
	extra := bits.LeadingZeros8(^first)
	return scalarVInt{remaining: extra, value: uint64(first & byte(0xff>>uint(extra)))}
}
func (v *scalarVInt) add(b byte)   { v.value = v.value<<8 | uint64(b); v.remaining-- }
func (v scalarVInt) signed() int64 { return int64(v.value>>1) ^ -int64(v.value&1) }
func scalarReadUnsignedVInt(c *ValueCursor) (uint64, error) {
	first, err := c.Uint8()
	if err != nil {
		return 0, err
	}
	v := newScalarVInt(first)
	for v.remaining > 0 {
		next, err := c.Uint8()
		if err != nil {
			return 0, err
		}
		v.add(next)
	}
	return v.value, nil
}
func readSignedVInt(c *ValueCursor) (int64, error) {
	value, err := scalarReadUnsignedVInt(c)
	return int64(value>>1) ^ -int64(value&1), err
}
func decodeDuration(r ValueReader) (Duration, error) {
	c := r.cursorValue()
	months, e := readSignedVInt(&c)
	if e != nil {
		return Duration{}, e
	}
	days, e := readSignedVInt(&c)
	if e != nil {
		return Duration{}, e
	}
	nanos, e := readSignedVInt(&c)
	if e != nil {
		return Duration{}, e
	}
	if e := c.RequireEnd(); e != nil {
		return Duration{}, e
	}
	return durationFromComponents(months, days, nanos)
}

// durationFromComponents is shared by buffered and incremental decoding.
func durationFromComponents(months, days, nanos int64) (Duration, error) {
	if months < math.MinInt32 || months > math.MaxInt32 || days < math.MinInt32 || days > math.MaxInt32 {
		return Duration{}, malformedValue("duration months or days overflow int32")
	}
	v := Duration{Months: int32(months), Days: int32(days), Nanoseconds: nanos}
	if !durationSignsValid(v) {
		return Duration{}, malformedValue("duration components %d, %d and %d have mixed signs", v.Months, v.Days, v.Nanoseconds)
	}
	return v, nil
}

// dateScalar is DateCodec.
var dateScalar = scalarCodec[Date]{name: "DateCodec", kind: KindDate,
	encode: func(w *ValueWriter, v Date) error { return w.Uint32(uint32(v) ^ 0x80000000) },
	decode: func(r ValueReader) (Date, error) {
		if v, ok := fixedValue(r, 4); ok {
			return Date(int32(uint32(v) ^ 0x80000000)), nil
		}
		c, e := fixedCursor(r, 4)
		if e != nil {
			return 0, e
		}
		v, e := c.Uint32()
		return Date(int32(v ^ 0x80000000)), e
	},
}

// timeOfDayScalar is TimeOfDayCodec.
var timeOfDayScalar = scalarCodec[TimeOfDay]{name: "TimeOfDayCodec", kind: KindTime,
	encode: func(w *ValueWriter, v TimeOfDay) error {
		if int64(v) < 0 || int64(v) >= nanosecondsPerDay {
			return invalidValue("time %d is outside one day", int64(v))
		}
		return w.Uint64(uint64(v))
	},
	decode: func(r ValueReader) (TimeOfDay, error) {
		v, ok := fixedValue(r, 8)
		if !ok {
			c, e := fixedCursor(r, 8)
			if e != nil {
				return 0, e
			}
			if v, e = c.Uint64(); e != nil {
				return 0, e
			}
		}
		if v >= uint64(nanosecondsPerDay) {
			return 0, malformedValue("time %d is outside one day", v)
		}
		return TimeOfDay(v), nil
	},
}

// timestampTimeScalar is TimestampTimeCodec.
var timestampTimeScalar = scalarCodec[time.Time]{name: "TimestampTimeCodec", kind: KindTimestamp, narrow: narrowDateTime,
	encode: func(w *ValueWriter, v time.Time) error {
		if v.IsZero() {
			return errZeroTime
		}
		ts, ok := timestampFromTime(v)
		if !ok {
			return errTimestampRange
		}
		return w.Uint64(uint64(ts))
	},
	decode: func(r ValueReader) (time.Time, error) {
		v, ok := fixedValue(r, 8)
		if !ok {
			if r.body.Len() == 0 {
				return time.Time{}, nil
			}
			c, e := fixedCursor(r, 8)
			if e != nil {
				return time.Time{}, e
			}
			if v, e = c.Uint64(); e != nil {
				return time.Time{}, e
			}
		}
		return time.UnixMilli(int64(v)).UTC(), nil
	},
}

// timeDurationScalar is TimeDurationCodec.
var timeDurationScalar = scalarCodec[time.Duration]{name: "TimeDurationCodec", kind: KindDuration, narrow: narrowTimeOfDayDuration,
	encode: func(w *ValueWriter, v time.Duration) error {
		return encodeDuration(w, Duration{Nanoseconds: int64(v)})
	},
	decode: func(r ValueReader) (time.Duration, error) {
		d, err := decodeDuration(r)
		if err != nil {
			return 0, err
		}
		if d.Months != 0 || d.Days != 0 {
			return 0, invalidValue("duration %s has months or days, which time.Duration cannot hold; decode it into cql.Duration", d)
		}
		return time.Duration(d.Nanoseconds), nil
	},
}
