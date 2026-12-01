// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"errors"
	"fmt"
	"math"
	"time"
)

// Date counts calendar days relative to 1970-01-01.
type Date int32

// TimeOfDay counts nanoseconds since midnight, in [0, 24 hours).
type TimeOfDay int64

// Timestamp counts milliseconds relative to the Unix epoch.
type Timestamp int64

// DateFromTime converts a time to a CQL date: the calendar date of t in t's
// own location, as t.Date returns it, not of the instant in UTC. Convert t
// first, with t.UTC() or t.In(loc), for the date in another location. A
// date outside the CQL date range, about 5.8 million years either side of
// 1970, saturates at the nearest end of the range; TimestampTimeCodec,
// which writes a time to a date column, rejects it instead.
func DateFromTime(t time.Time) Date {
	d, ok := dateFromTime(t)
	if !ok {
		if t.Year() < 1970 {
			return math.MinInt32
		}
		return math.MaxInt32
	}
	return d
}

// dateFromTime is DateFromTime, false outside the CQL date range.
func dateFromTime(t time.Time) (Date, bool) {
	y, m, d := t.Date()
	// Guard Unix against overflow for dates outside the CQL calendar's range.
	if y < -6_000_000 || y > 6_000_000 {
		return 0, false
	}
	days := time.Date(y, m, d, 0, 0, 0, 0, time.UTC).Unix() / 86400
	if days < math.MinInt32 || days > math.MaxInt32 {
		return 0, false
	}
	return Date(days), true
}

// TimeOfDayFromTime converts a time to a CQL time: the clock reading of t
// in t's own location, as t.Clock returns it with its nanoseconds, not of
// the instant in UTC. Convert t first, with t.UTC() or t.In(loc), for the
// time of day in another location. DateFromTime gives the date of the same
// reading.
func TimeOfDayFromTime(t time.Time) TimeOfDay {
	h, m, s := t.Clock()
	return TimeOfDay(int64(h)*int64(time.Hour) + int64(m)*int64(time.Minute) + int64(s)*int64(time.Second) + int64(t.Nanosecond()))
}

// TimeDuration returns the time since midnight as a time.Duration. It is not
// named Duration: in this package that is the CQL duration type.
func (t TimeOfDay) TimeDuration() time.Duration { return time.Duration(t) }

// errDateRange is the error for a date outside the CQL date range.
var errDateRange error = &ValidationError{Field: "date", Err: errors.New("calendar date outside CQL date range")}

// Time returns midnight UTC of the date.
func (d Date) Time() time.Time { return time.Unix(int64(d)*86400, 0).UTC() }

// TimestampFromTime converts a time to a CQL millisecond timestamp,
// truncating it to the millisecond. A time outside the int64 millisecond
// range, about 292 million years either side of 1970, saturates at the
// nearest end of the range; TimestampTimeCodec and TimestampValue reject it
// instead.
func TimestampFromTime(t time.Time) Timestamp {
	ts, ok := timestampFromTime(t)
	if !ok {
		if t.Year() < 1970 {
			return math.MinInt64
		}
		return math.MaxInt64
	}
	return ts
}

// errTimestampRange is the error for a time outside the int64 millisecond
// range.
var errTimestampRange error = &ValidationError{Field: "timestamp", Err: errors.New("outside int64 millisecond range")}

// timestampFromTime is TimestampFromTime, false outside the int64
// millisecond range.
func timestampFromTime(t time.Time) (Timestamp, bool) {
	y := t.Year()
	if y < -300_000_000 || y > 300_000_000 {
		return 0, false
	}
	seconds := t.Unix()
	fraction := int64(t.Nanosecond() / 1_000_000)
	const minSecond = math.MinInt64/1000 - 1
	const minFraction = 1000 + math.MinInt64%1000
	if seconds < minSecond || seconds > math.MaxInt64/1000 || (seconds == minSecond && fraction < minFraction) || (seconds == math.MaxInt64/1000 && fraction > math.MaxInt64%1000) {
		return 0, false
	}
	if seconds == minSecond {
		return Timestamp(math.MinInt64 + (fraction - minFraction)), true
	}
	return Timestamp(seconds*1000 + fraction), true
}

// Time returns the timestamp as a UTC time.
func (t Timestamp) Time() time.Time { return time.UnixMilli(int64(t)).UTC() }

// String returns the date as YYYY-MM-DD, the form CQL accepts as a literal.
func (d Date) String() string { return d.Time().Format("2006-01-02") }

// String returns the timestamp in RFC 3339 form with milliseconds, in UTC,
// such as 2026-01-02T15:04:05.123Z.
func (t Timestamp) String() string { return t.Time().Format("2006-01-02T15:04:05.000Z07:00") }

// String returns the time as HH:MM:SS.nnnnnnnnn, the form CQL accepts as a
// literal, or TimeOfDay(n) for a value outside one day.
func (t TimeOfDay) String() string {
	n := int64(t)
	if n < 0 || n >= nanosecondsPerDay {
		return fmt.Sprintf("TimeOfDay(%d)", n)
	}
	const second = int64(time.Second)
	return fmt.Sprintf("%02d:%02d:%02d.%09d", n/(3600*second), n/(60*second)%60, n/second%60, n%second)
}
