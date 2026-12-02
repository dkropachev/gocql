// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package metrics_test

import (
	"reflect"
	"strings"
	"testing"
	"unicode"

	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/metrics"
)

// snake is name in snake case: InFlight is in_flight.
func snake(name string) string {
	var b strings.Builder
	for i, r := range name {
		if unicode.IsUpper(r) {
			if i > 0 {
				b.WriteByte('_')
			}
			r = unicode.ToLower(r)
		}
		b.WriteRune(r)
	}
	return b.String()
}

// fieldValues sets each numeric and boolean field of the struct v points
// to, but those named in skip, to a value of its own, and returns the
// series name each field should get with that value.
func fieldValues(t *testing.T, v any, skip ...string) map[string]float64 {
	t.Helper()
	want := map[string]float64{}
	s := reflect.ValueOf(v).Elem()
	for i := range s.NumField() {
		f := s.Type().Field(i)
		if f.Anonymous || strings.Contains(" "+strings.Join(skip, " ")+" ", " "+f.Name+" ") {
			continue
		}
		value := float64(i + 1)
		switch f.Type.Kind() {
		case reflect.Uint64:
			s.Field(i).SetUint(uint64(value))
		case reflect.Int:
			s.Field(i).SetInt(int64(value))
		case reflect.Bool:
			s.Field(i).SetBool(true)
			value = 1
		default:
			t.Fatalf("field %s of type %s has no series", f.Name, f.Type)
		}
		want[snake(f.Name)] = value
	}
	return want
}

// TestSeriesAll checks that All yields a series for every counter of a
// Snapshot and a Host, named after its field, so that an exporter built on
// All exports a field added later.
func TestSeriesAll(t *testing.T) {
	t.Run("Snapshot", func(t *testing.T) {
		var s metrics.Snapshot
		want := fieldValues(t, &s, "ErrorsByKind", "Canceled", "Timeouts", "LatencyP50", "LatencyP95", "LatencyP99")
		s.ErrorsByKind = map[cqlerr.Kind]uint64{cqlerr.KindTimeout: 7}
		kinds := 0
		for series, value := range s.All() {
			if series.Name == "" || series.Help == "" {
				t.Errorf("series %+v has no name or help", series)
			}
			if series.ByKind {
				if series.Name != "errors_by_kind" || !series.Counter {
					t.Errorf("by-kind series %+v", series)
				}
				if value != float64(s.ErrorsOf(series.Kind)) {
					t.Errorf("errors_by_kind %v = %v, want %v", series.Kind, value, s.ErrorsOf(series.Kind))
				}
				kinds++
				continue
			}
			got, ok := want[series.Name]
			if !ok || got != value {
				t.Errorf("series %s = %v, want %v (known %v)", series.Name, value, got, ok)
			}
			if series.Counter == (series.Name == "in_flight" || series.Name == "connections") {
				t.Errorf("series %s: counter %v", series.Name, series.Counter)
			}
			delete(want, series.Name)
		}
		if len(want) != 0 {
			t.Errorf("Snapshot.All left out %v", want)
		}
		all := 0
		for range cqlerr.Kinds() {
			all++
		}
		if kinds != all {
			t.Errorf("errors_by_kind yielded %d kinds, want %d", kinds, all)
		}
	})
	t.Run("Host", func(t *testing.T) {
		var h metrics.Host
		want := fieldValues(t, &h)
		for series, value := range h.All() {
			if series.Name == "" || series.Help == "" || series.ByKind {
				t.Errorf("series %+v", series)
			}
			got, ok := want[series.Name]
			if !ok || got != value {
				t.Errorf("series %s = %v, want %v (known %v)", series.Name, value, got, ok)
			}
			delete(want, series.Name)
		}
		if len(want) != 0 {
			t.Errorf("Host.All left out %v", want)
		}
	})
	t.Run("Stop", func(t *testing.T) {
		n := 0
		for range (metrics.Snapshot{}).All() {
			n++
			break
		}
		for range (metrics.Host{}).All() {
			n++
			break
		}
		if n != 2 {
			t.Fatalf("All yielded after the loop stopped: %d", n)
		}
	})
}
