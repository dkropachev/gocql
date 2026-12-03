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
		{"FirstIsMin", Backoff{Min: 100 * time.Millisecond, Max: time.Second, NoJitter: true}, 1, 100 * time.Millisecond, true},
		{"Doubles", Backoff{Min: 100 * time.Millisecond, Max: time.Second, NoJitter: true}, 3, 400 * time.Millisecond, true},
		{"Capped", Backoff{Min: 100 * time.Millisecond, Max: time.Second, NoJitter: true}, 10, time.Second, true},
		{"ZeroBoundsAreDefault", Backoff{NoJitter: true}, 1, time.Second, true},
		{"ZeroCapIs32s", Backoff{NoJitter: true}, 100, 32 * time.Second, true},
		{"MaxBelowMin", Backoff{Min: 2 * time.Second, Max: time.Second, NoJitter: true}, 5, 2 * time.Second, true},
		{"ZeroMaxMinAboveDefault", Backoff{Min: time.Minute, NoJitter: true}, 5, time.Minute, true},
		{"WithinAttempts", Backoff{Min: time.Second, MaxAttempts: 2, NoJitter: true}, 2, 2 * time.Second, true},
		{"PastAttempts", Backoff{Min: time.Second, MaxAttempts: 2, NoJitter: true}, 3, 0, false},
		{"HugeMax", Backoff{Min: time.Second, Max: 1<<63 - 1, NoJitter: true}, 200, 1<<63 - 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, again := tc.b.Delay(Reconnect{Attempt: tc.attempt})
			if got != tc.want || again != tc.again {
				t.Fatalf("Delay(%d) = %v, %v; want %v, %v", tc.attempt, got, again, tc.want, tc.again)
			}
		})
	}
	// The zero Backoff is the default policy, jittered from half the delay
	// up to it, and setting only MaxAttempts keeps the jitter.
	for _, b := range []Backoff{{}, {MaxAttempts: 10}} {
		for attempt := 1; attempt <= 10; attempt++ {
			full := min(time.Second<<(attempt-1), 32*time.Second)
			for range 20 {
				got, again := b.Delay(Reconnect{Attempt: attempt})
				if !again || got < full/2 || got >= full {
					t.Fatalf("%+v.Delay(%d) = %v, %v; want [%v, %v)", b, attempt, got, again, full/2, full)
				}
			}
		}
	}
	if got, _ := (Backoff{Min: -time.Second}).Delay(Reconnect{Attempt: 1}); got >= 0 {
		t.Fatalf("a negative Min gave %v, want a negative delay", got)
	}
}

// TestBackoffValidate checks that a negative Min or Max is rejected and that
// the zero Backoff and a positive one are valid.
func TestBackoffValidate(t *testing.T) {
	for name, b := range map[string]Backoff{"Min": {Min: -time.Millisecond}, "Max": {Max: -time.Millisecond}} {
		if err := b.Validate(); err == nil {
			t.Errorf("%s: Validate() = nil, want an error", name)
		}
	}
	for name, b := range map[string]Backoff{"zero": {}, "positive": {Min: time.Millisecond, Max: time.Second}, "max<min": {Min: time.Second, Max: time.Millisecond}} {
		if err := b.Validate(); err != nil {
			t.Errorf("%s: Validate() = %v, want nil", name, err)
		}
	}
}
