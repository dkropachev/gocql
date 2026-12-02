// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql

import (
	"context"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/config"
	"github.com/scylladb/gocql/v2/endpoint"
)

// TestConnectRetryUsesBuildProbe checks that Connect's first retry waits
// the delay config.ConfigBuilder.Build asked the connect-retry policy for,
// without asking for attempt 1 again, and asks for later attempts as usual.
func TestConnectRetryUsesBuildProbe(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close() // nothing listens: every dial is refused at once

	var mu sync.Mutex
	var attempts []int
	policy := endpoint.ReconnectFunc(func(r endpoint.Reconnect) (time.Duration, bool) {
		attempt := r.Attempt
		mu.Lock()
		defer mu.Unlock()
		attempts = append(attempts, attempt)
		return time.Millisecond, attempt < 2
	})
	cfg, err := config.New(config.ScyllaV4, addr).WithConnectRetry(policy).WithConnectTimeout(time.Second).Build()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if s, err := Connect(ctx, cfg); err == nil {
		s.Close()
		t.Fatal("Connect succeeded with nothing listening")
	}
	mu.Lock()
	defer mu.Unlock()
	// Build asked for attempt 1; Connect retried once on that answer and
	// asked for attempt 2, which declined.
	if want := []int{1, 2}; !slices.Equal(attempts, want) {
		t.Fatalf("Delay attempts %v, want %v", attempts, want)
	}
}
