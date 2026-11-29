// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql

import (
	"errors"
	"strings"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
)

func TestConsistency(t *testing.T) {
	t.Parallel()

	t.Run("MarshalText", func(t *testing.T) {
		// Every level survives a text round trip, which is what config files and flags
		// rely on.
		t.Run("RoundTrip", func(t *testing.T) {
			t.Parallel()

			for _, tc := range allConsistencies {
				text, err := tc.c.MarshalText()
				if err != nil || string(text) != tc.name {
					t.Fatalf("%v.MarshalText() = %q, %v; want %q", uint16(tc.c), text, err, tc.name)
				}
				var got cql.Consistency
				if err := got.UnmarshalText(text); err != nil || got != tc.c {
					t.Fatalf("UnmarshalText(%q) = %v, %v; want %v", text, got, err, tc.c)
				}
			}
		})
		// An undefined level fails to marshal, as an undefined Compression
		// does, rather than writing text UnmarshalText rejects.
		t.Run("Undefined", func(t *testing.T) {
			t.Parallel()

			var verr *cql.ValidationError
			if text, err := cql.Consistency(0x42).MarshalText(); !errors.As(err, &verr) || verr.Field != "consistency" {
				t.Fatalf("Consistency(0x42).MarshalText() = %q, %v; want a ValidationError for consistency", text, err)
			}
		})
	})

	t.Run("ParseConsistency", func(t *testing.T) {
		// MustParseConsistency panics on invalid input; ParseConsistency returns an error.
		t.Run("Invalid", func(t *testing.T) {
			t.Parallel()

			for _, in := range []string{"", "bogus", " one", "LOCAL QUORUM"} {
				var verr *cql.ValidationError
				if _, err := cql.ParseConsistency(in); !errors.As(err, &verr) || verr.Field != "consistency" {
					t.Fatalf("ParseConsistency(%q) error = %v, want a ValidationError for consistency", in, err)
				}

				func() {
					defer func() {
						r := recover()
						err, ok := r.(error)
						if !ok || !strings.Contains(err.Error(), "invalid consistency") {
							t.Fatalf("MustParseConsistency(%q) panicked with %v, want an invalid consistency error", in, r)
						}
					}()
					cql.MustParseConsistency(in)
				}()
			}
		})

		t.Run("Valid", func(t *testing.T) {
			t.Parallel()

			for _, tc := range allConsistencies {
				for _, in := range []string{tc.name, strings.ToLower(tc.name)} {
					if got := cql.MustParseConsistency(in); got != tc.c {
						t.Fatalf("MustParseConsistency(%q) = %v, want %v", in, got, tc.c)
					}
					got, err := cql.ParseConsistency(in)
					if err != nil || got != tc.c {
						t.Fatalf("ParseConsistency(%q) = %v, %v; want %v", in, got, err, tc.c)
					}
				}
			}

			if got := cql.MustParseConsistency("Local_Quorum"); got != cql.ConsistencyLocalQuorum {
				t.Fatalf("ParseConsistency is case-insensitive: got %v for Local_Quorum", got)
			}
		})
	})

	t.Run("String", func(t *testing.T) {
		t.Run("Unknown", func(t *testing.T) {
			t.Parallel()

			if got := cql.Consistency(0x42).String(); got != "Consistency(66)" {
				t.Fatalf("String() = %q, want Consistency(66)", got)
			}
		})
	})

	t.Run("UnmarshalText", func(t *testing.T) {
		// UnmarshalText ignores case, as ParseConsistency does, so a
		// configuration file may spell a level in lower case.
		t.Run("IgnoresCase", func(t *testing.T) {
			t.Parallel()

			for in, want := range map[string]cql.Consistency{"quorum": cql.ConsistencyQuorum, "Local_One": cql.ConsistencyLocalOne, "local_serial": cql.ConsistencyLocalSerial} {
				var got cql.Consistency
				if err := got.UnmarshalText([]byte(in)); err != nil || got != want {
					t.Fatalf("UnmarshalText(%q) = %v, %v; want %v", in, got, err, want)
				}
			}
		})
		// UnmarshalText does not trim, and it leaves the receiver untouched
		// on error.
		t.Run("Rejects", func(t *testing.T) {
			t.Parallel()

			for _, in := range []string{"", " QUORUM", "Consistency(66)", "LOCALQUORUM"} {
				got := cql.ConsistencyLocalOne
				err := got.UnmarshalText([]byte(in))
				if err == nil || !strings.Contains(err.Error(), "invalid consistency") {
					t.Fatalf("UnmarshalText(%q) error = %v, want invalid consistency", in, err)
				}
				if got != cql.ConsistencyLocalOne {
					t.Fatalf("UnmarshalText(%q) changed the receiver to %v on error", in, got)
				}
			}
		})
	})
}

var allConsistencies = []struct {
	c    cql.Consistency
	name string
}{
	{cql.ConsistencyAny, "ANY"},
	{cql.ConsistencyOne, "ONE"},
	{cql.ConsistencyTwo, "TWO"},
	{cql.ConsistencyThree, "THREE"},
	{cql.ConsistencyQuorum, "QUORUM"},
	{cql.ConsistencyAll, "ALL"},
	{cql.ConsistencyLocalQuorum, "LOCAL_QUORUM"},
	{cql.ConsistencyEachQuorum, "EACH_QUORUM"},
	{cql.ConsistencySerial, "SERIAL"},
	{cql.ConsistencyLocalSerial, "LOCAL_SERIAL"},
	{cql.ConsistencyLocalOne, "LOCAL_ONE"},
}
