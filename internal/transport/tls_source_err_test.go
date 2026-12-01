// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package transport

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/endpoint"
	"github.com/scylladb/gocql/v2/internal/connectivity"
	"github.com/scylladb/gocql/v2/internal/logging"
	"github.com/scylladb/gocql/v2/metadata"
)

// erringTLSSource is a TLS source that reports the error of its last reload,
// as config.TLSFileSource does.
type erringTLSSource struct{ err error }

var _ endpoint.ReportingTLSSource = (*erringTLSSource)(nil)

func (s *erringTLSSource) TLSConfig() *tls.Config { return &tls.Config{} }
func (s *erringTLSSource) Err() error             { return s.err }

// uncomparableErr is an error type whose values cannot be compared with ==.
type uncomparableErr struct{ parts []string }

func (e uncomparableErr) Error() string { return strings.Join(e.parts, " ") }

// TestTLSSourceErrWarns checks that a dial logs a warning when the TLS source
// reports a new reload error, once per error rather than once per dial, that
// the session's rate limiter bounds those warnings, and that a source without
// Err or a dialer without a logger logs nothing.
func TestTLSSourceErrWarns(t *testing.T) {
	warnings := func(buf *bytes.Buffer) int {
		return strings.Count(buf.String(), "TLS source failed to reload")
	}
	dial := func(t *testing.T, d *InternalV2TLSHostDialer) {
		t.Helper()
		if _, err := d.selectedTLS(context.Background(), metadata.HostSnapshot{}); err != nil {
			t.Fatal(err)
		}
	}
	t.Run("NewErrorsOnly", func(t *testing.T) {
		var buf bytes.Buffer
		source := &erringTLSSource{}
		d := &InternalV2TLSHostDialer{
			InternalConfig: connectivity.Config{TLSSource: source},
			InternalLogger: slog.New(slog.NewTextHandler(&buf, nil)),
		}
		dial(t, d)
		if n := warnings(&buf); n != 0 {
			t.Fatalf("a source without an error logged %d warnings", n)
		}
		first := errors.New("open ca.crt: no such file")
		source.err = first
		dial(t, d)
		dial(t, d)
		if n := warnings(&buf); n != 1 {
			t.Fatalf("one reload error logged %d warnings, want 1: %s", n, buf.String())
		}
		if !strings.Contains(buf.String(), "no such file") || !strings.Contains(buf.String(), "level=WARN") {
			t.Fatalf("the warning does not carry the error at Warn: %s", buf.String())
		}
		source.err = errors.New("open ca.crt: permission denied")
		dial(t, d)
		if n := warnings(&buf); n != 2 {
			t.Fatalf("a new reload error logged %d warnings in all, want 2", n)
		}
		source.err = nil
		dial(t, d)
		source.err = first
		dial(t, d)
		if n := warnings(&buf); n != 3 {
			t.Fatalf("an error after a successful reload logged %d warnings in all, want 3", n)
		}
		source.err = uncomparableErr{parts: []string{"a"}}
		dial(t, d)
		dial(t, d)
		if n := warnings(&buf); n != 5 {
			t.Fatalf("an uncomparable error logged %d warnings in all, want 5 (once per dial)", n)
		}
	})
	t.Run("RateLimited", func(t *testing.T) {
		var buf bytes.Buffer
		source := &erringTLSSource{}
		d := &InternalV2TLSHostDialer{
			InternalConfig: connectivity.Config{TLSSource: source},
			InternalLogger: logging.Wrap(slog.New(slog.NewTextHandler(&buf, nil)), time.Hour),
		}
		for i := range 5 {
			source.err = errors.New("reload failed " + string(rune('a'+i)))
			dial(t, d)
		}
		if n := warnings(&buf); n != 1 {
			t.Fatalf("five reload errors within the window logged %d warnings, want 1", n)
		}
	})
	t.Run("NoLogger", func(t *testing.T) {
		d := &InternalV2TLSHostDialer{InternalConfig: connectivity.Config{TLSSource: &erringTLSSource{err: errors.New("x")}}}
		dial(t, d)
	})
}
