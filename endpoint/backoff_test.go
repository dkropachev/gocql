// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package endpoint

import (
	"testing"
	"time"
)

// TestBackoff checks the doubling, the cap, the defaults of zero bounds, the
// attempt limit and the jitter window.
func TestBackoff(t *testing.T) {
	var _ ReconnectPolicy = Backoff{}
	for _, tc := range []struct {
		name    string
		b       Backoff
		attempt int
		want    time.Duration
		again   bool
	}{
		{"FirstIsMin", Backoff{Min: 100 * time.Millisecond, Max: time.Second}, 1, 100 * time.Millisecond, true},
		{"Doubles", Backoff{Min: 100 * time.Millisecond, Max: time.Second}, 3, 400 * time.Millisecond, true},
		{"Capped", Backoff{Min: 100 * time.Millisecond, Max: time.Second}, 10, time.Second, true},
		{"ZeroIsDefault", Backoff{}, 1, time.Second, true},
		{"ZeroCapIs32s", Backoff{}, 100, 32 * time.Second, true},
		{"MaxBelowMin", Backoff{Min: 2 * time.Second, Max: time.Second}, 5, 2 * time.Second, true},
		{"WithinAttempts", Backoff{Min: time.Second, MaxAttempts: 2}, 2, 2 * time.Second, true},
		{"PastAttempts", Backoff{Min: time.Second, MaxAttempts: 2}, 3, 0, false},
		{"HugeMax", Backoff{Min: time.Second, Max: 1<<63 - 1}, 200, 1<<63 - 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, again := tc.b.Delay(tc.attempt)
			if got != tc.want || again != tc.again {
				t.Fatalf("Delay(%d) = %v, %v; want %v, %v", tc.attempt, got, again, tc.want, tc.again)
			}
		})
	}
	// The default policy: jittered from half the delay up to it.
	b := Backoff{Min: time.Second, Max: 32 * time.Second, Jitter: true}
	for attempt := 1; attempt <= 10; attempt++ {
		full := min(time.Second<<(attempt-1), 32*time.Second)
		for range 20 {
			got, again := b.Delay(attempt)
			if !again || got < full/2 || got >= full {
				t.Fatalf("Delay(%d) = %v, %v; want [%v, %v)", attempt, got, again, full/2, full)
			}
		}
	}
	if got, _ := (Backoff{Min: -time.Second}).Delay(1); got >= 0 {
		t.Fatalf("a negative Min gave %v, want a negative delay", got)
	}
}
