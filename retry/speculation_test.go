// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package retry_test

import (
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/retry"
)

// TestFixedSpeculation checks that FixedSpeculation waits After before each
// additional attempt until MaxAttempts have started, that a MaxAttempts of
// zero starts one speculative attempt, and that an After of zero or less
// starts none, rather than every attempt at once.
func TestFixedSpeculation(t *testing.T) {
	t.Parallel()
	policy := retry.FixedSpeculation{After: 5 * time.Millisecond, MaxAttempts: 3}
	for started, want := range []bool{true, true, true, false, false} {
		delay, ok := policy.Delay(retry.Speculation{AttemptsStarted: started})
		if ok != want || ok && delay != policy.After {
			t.Errorf("Delay(started %d) = %v, %t; want %v, %t", started, delay, ok, policy.After, want)
		}
	}
	two := retry.FixedSpeculation{After: time.Millisecond}
	if _, ok := two.Delay(retry.Speculation{AttemptsStarted: 1}); !ok {
		t.Error("a FixedSpeculation without MaxAttempts does not speculate")
	}
	if _, ok := two.Delay(retry.Speculation{AttemptsStarted: 2}); ok {
		t.Error("a FixedSpeculation without MaxAttempts starts a third attempt")
	}
	for _, after := range []time.Duration{0, -time.Millisecond} {
		wrapped := retry.SpeculationPolicyFunc(retry.FixedSpeculation{After: after, MaxAttempts: 3}.Delay)
		if delay, ok := wrapped.Delay(retry.Speculation{AttemptsStarted: 1}); ok {
			t.Errorf("FixedSpeculation{After: %v}.Delay = %v, true; want no attempt", after, delay)
		}
	}
}

func TestFixedSpeculationValidate(t *testing.T) {
	for after, wantErr := range map[time.Duration]bool{-time.Second: true, 0: true, time.Nanosecond: false} {
		if err := (retry.FixedSpeculation{After: after}).Validate(); (err != nil) != wantErr {
			t.Errorf("FixedSpeculation{After: %v}.Validate() = %v, want error %t", after, err, wantErr)
		}
	}
}

type embedsFixed struct{ retry.FixedSpeculation }

func (embedsFixed) Delay(retry.Speculation) (time.Duration, bool) { return time.Second, true }

type embedsFixedOwnValidate struct{ embedsFixed }

func (embedsFixedOwnValidate) Validate() error { return nil }

// TestFixedSpeculationValidatePromoted pins the documented promotion: a type
// embedding FixedSpeculation inherits Validate and fails with a zero After
// even when it overrides Delay, unless it defines its own Validate.
func TestFixedSpeculationValidatePromoted(t *testing.T) {
	t.Parallel()
	if err := (embedsFixed{}).Validate(); err == nil {
		t.Error("embedding type with zero After: Validate = nil, want the promoted error")
	}
	if err := (embedsFixed{retry.FixedSpeculation{After: time.Nanosecond}}).Validate(); err != nil {
		t.Errorf("embedding type with positive After: Validate = %v", err)
	}
	if err := (embedsFixedOwnValidate{}).Validate(); err != nil {
		t.Errorf("own Validate = %v, want it to take precedence", err)
	}
}
