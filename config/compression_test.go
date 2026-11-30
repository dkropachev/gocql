// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package config

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
)

// TestCompressionText parses every compression's name in any case,
// round-trips it through JSON, and rejects other names.
func TestCompressionText(t *testing.T) {
	for _, tc := range []struct {
		text string
		want Compression
	}{
		{"none", NoCompression}, {"lz4", LZ4Compression}, {"LZ4", LZ4Compression}, {"Snappy", SnappyCompression},
	} {
		if got, err := ParseCompression(tc.text); err != nil || got != tc.want {
			t.Fatalf("ParseCompression(%q) = %v, %v; want %v", tc.text, got, err, tc.want)
		}
		encoded, err := json.Marshal(tc.want)
		if err != nil {
			t.Fatalf("json.Marshal(%v): %v", tc.want, err)
		}
		var decoded Compression
		if err := json.Unmarshal(encoded, &decoded); err != nil || decoded != tc.want {
			t.Fatalf("JSON round trip of %v through %s = %v, %v", tc.want, encoded, decoded, err)
		}
	}
	for _, s := range []string{"", "zstd", "Compression(3)"} {
		var verr *cql.ValidationError
		if c, err := ParseCompression(s); !errors.As(err, &verr) || verr.Field != "compression" {
			t.Fatalf("ParseCompression(%q) = %v, %v; want a ValidationError for compression", s, c, err)
		}
	}
	if got := MustParseCompression("LZ4"); got != LZ4Compression {
		t.Fatalf("MustParseCompression(LZ4) = %v", got)
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("MustParseCompression of an unknown name did not panic")
			}
		}()
		MustParseCompression("zstd")
	}()
	var verr *cql.ValidationError
	if _, err := Compression(3).MarshalText(); !errors.As(err, &verr) || verr.Field != "compression" {
		t.Fatalf("an undefined Compression marshaled with error %v, want a ValidationError", err)
	}
}
