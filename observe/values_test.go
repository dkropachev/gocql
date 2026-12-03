// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package observe

import (
	"errors"
	"strings"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
)

type failingWriter struct{}

var errWrite = errors.New("write failed")

func (failingWriter) Write([]byte) (int, error) { return 0, errWrite }

func TestBoundValues(t *testing.T) {
	var zero BoundValues
	var b strings.Builder
	if zero.Len() != 0 || zero.Format(&b, nil) != nil || b.Len() != 0 {
		t.Fatalf("zero BoundValues: len %d, wrote %q", zero.Len(), b.String())
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("At out of range did not panic")
			}
		}()
		zero.At(0)
	}()
	// A marker without a name is written as its position; redacted values
	// are not decoded.
	columns := cql.NewColumns(cql.ColumnSpec{Name: "k", Type: cql.IntType}, cql.ColumnSpec{Type: cql.IntType})
	v := newBoundValues(columns, 2, nil, func(any, int) cql.ValueReader { return cql.ValueReader{} })
	if err := v.Format(&b, func(cql.ColumnSpec) bool { return true }); err != nil || b.String() != "k=<redacted>, 1=<redacted>" {
		t.Fatalf("redacted: %q, %v", b.String(), err)
	}
	if err := v.Format(failingWriter{}, nil); !errors.Is(err, errWrite) {
		t.Fatalf("Format to a failing writer: %v", err)
	}
}

// TestBoundValuesAll checks that All yields every value with its column, as
// At returns them, in order, and stops when the loop does.
func TestBoundValuesAll(t *testing.T) {
	for range (BoundValues{}).All() {
		t.Fatal("the zero BoundValues yielded a value")
	}
	columns := cql.NewColumns(cql.ColumnSpec{Name: "a", Type: cql.IntType}, cql.ColumnSpec{Name: "b", Type: cql.IntType}, cql.ColumnSpec{Type: cql.IntType})
	var read []int
	v := newBoundValues(columns, 3, nil, func(_ any, i int) cql.ValueReader {
		read = append(read, i)
		return cql.ValueReader{}
	})
	var names []string
	for column := range v.All() {
		names = append(names, column.Name)
	}
	if strings.Join(names, ",") != "a,b," || len(read) != 3 || read[2] != 2 {
		t.Fatalf("All yielded columns %q, read %v", names, read)
	}
	n := 0
	for range v.All() {
		n++
		break
	}
	if n != 1 || len(read) != 4 {
		t.Fatalf("All went on after the loop stopped: %d values, read %v", n, read)
	}
}

// TestOutcome checks that RequestEvent, PrepareEvent and RetryEvent name a success "ok"
// and an error its kind, an unclassified one included.
func TestOutcome(t *testing.T) {
	odd := errors.New("odd")
	for _, tc := range []struct {
		err  error
		kind cqlerr.Kind
		want string
	}{{nil, cqlerr.KindUnknown, "ok"}, {odd, cqlerr.KindUnknown, "unknown"}, {odd, cqlerr.KindOverloaded, "overloaded"}} {
		if got := (RequestEvent{Err: tc.err, Kind: tc.kind}).Outcome(); got != tc.want {
			t.Errorf("RequestEvent{%v, %v}.Outcome() = %q, want %q", tc.err, tc.kind, got, tc.want)
		}
		if got := (PrepareEvent{Err: tc.err, Kind: tc.kind}).Outcome(); got != tc.want {
			t.Errorf("PrepareEvent{%v, %v}.Outcome() = %q, want %q", tc.err, tc.kind, got, tc.want)
		}
	}
	// RetryEvent takes the kind from its attempt's error.
	for _, tc := range []struct {
		err  error
		want string
	}{{nil, "ok"}, {odd, "unknown"}, {cqlerr.ErrRequestTimeout, "timeout"}} {
		var e RetryEvent
		e.Err = tc.err
		if got := e.Outcome(); got != tc.want {
			t.Errorf("RetryEvent{Err: %v}.Outcome() = %q, want %q", tc.err, got, tc.want)
		}
	}
}
