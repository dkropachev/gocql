// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package retry_test

import (
	"errors"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/internal/runtimeerrors"
	"github.com/scylladb/gocql/v2/retry"
	"github.com/scylladb/gocql/v2/routing"
)

func TestBackoff(t *testing.T) {
	t.Parallel()
	unavailable := func(n int) retry.Attempt {
		return retry.Attempt{Err: &cqlerr.UnavailableError{}, Attempt: n, Routing: routing.Info{StatementKind: cql.OrdinaryStatement}}
	}
	t.Run("Exponential", func(t *testing.T) {
		b := retry.Backoff{Policy: retry.Safe{MaxAttempts: 100}, Min: 10 * time.Millisecond, Max: 50 * time.Millisecond, NoJitter: true}
		for n, want := range []time.Duration{10, 20, 40, 50, 50} {
			d := b.Decide(unavailable(n + 1))
			if d.Action != retry.Next || d.Delay != want*time.Millisecond {
				t.Errorf("attempt %d: %+v, want next after %v", n+1, d, want*time.Millisecond)
			}
		}
		// A far attempt does not overflow.
		if d := b.Decide(unavailable(99)); d.Delay != 50*time.Millisecond {
			t.Errorf("attempt 99: %v", d.Delay)
		}
	})
	t.Run("Defaults", func(t *testing.T) {
		b := retry.Backoff{NoJitter: true}
		if d := b.Decide(unavailable(1)); d.Action != retry.Next || d.Delay != 100*time.Millisecond {
			t.Errorf("first retry: %+v", d)
		}
		// The zero Backoff wraps Safe{}, which stops at three attempts.
		if d := b.Decide(unavailable(3)); d.Action != retry.Stop || d.Delay != 0 {
			t.Errorf("third attempt: %+v", d)
		}
		big := retry.Backoff{Policy: retry.Safe{MaxAttempts: 100}, NoJitter: true}
		if d := big.Decide(unavailable(50)); d.Delay != 2*time.Second {
			t.Errorf("capped delay: %v", d.Delay)
		}
		if d := (retry.Backoff{Min: time.Second, Max: time.Millisecond, NoJitter: true}).Decide(unavailable(2)); d.Delay != time.Second {
			t.Errorf("Max below Min: %v", d.Delay)
		}
	})
	t.Run("Jitter", func(t *testing.T) {
		b := retry.Backoff{Policy: retry.Safe{MaxAttempts: 100}, Min: 10 * time.Millisecond}
		for range 100 {
			d := b.Decide(unavailable(3))
			if d.Delay < 20*time.Millisecond || d.Delay >= 40*time.Millisecond {
				t.Fatalf("jittered delay %v, want in [20ms, 40ms)", d.Delay)
			}
		}
	})
	// Only a retry after an error cqlerr.ShouldDelayRetry reports waits;
	// every other retry goes at once.
	t.Run("LoadOnly", func(t *testing.T) {
		b := retry.Backoff{Policy: retry.Safe{MaxAttempts: 100, RetryRateLimited: true}, Min: 10 * time.Millisecond, NoJitter: true}
		for _, tc := range []struct {
			name   string
			err    error
			action retry.Action
			delay  time.Duration
		}{
			{"Unavailable", &cqlerr.UnavailableError{}, retry.Next, 10 * time.Millisecond},
			{"Overloaded", cqlerr.NewOtherServerError(cqlerr.CodeOverloaded, ""), retry.Next, 10 * time.Millisecond},
			{"RateLimited", &cqlerr.RateLimitReachedError{RejectedByCoordinator: true}, retry.Next, 10 * time.Millisecond},
			{"Bootstrapping", cqlerr.NewOtherServerError(cqlerr.CodeBootstrapping, ""), retry.Next, 0},
			{"ConnectionClosedBeforeSend", runtimeerrors.NewQueryError(runtimeerrors.QueryErrorState{InternalErr: cqlerr.ErrConnectionClosed}), retry.Next, 0},
			{"ReadTimeout", &cqlerr.ReadTimeoutError{Received: 2, BlockFor: 2}, retry.Same, 0},
		} {
			d := b.Decide(retry.Attempt{Err: tc.err, Attempt: 1, Routing: routing.Info{StatementKind: cql.OrdinaryStatement}})
			if d.Action != tc.action || d.Delay != tc.delay {
				t.Errorf("%s: %+v, want %v after %v", tc.name, d, tc.action, tc.delay)
			}
		}
	})
	t.Run("KeepsPolicyDecision", func(t *testing.T) {
		own := retry.Backoff{Policy: retry.PolicyFunc(func(retry.Attempt) retry.Decision {
			return retry.Decision{Action: retry.Same, Delay: time.Minute, Replay: true, Consistency: cql.Some(cql.ConsistencyOne)}
		}), NoJitter: true}
		if d := own.Decide(unavailable(1)); d.Delay != time.Minute || d.Action != retry.Same || !d.Replay || d.Consistency != cql.Some(cql.ConsistencyOne) {
			t.Errorf("policy's own delay replaced: %+v", d)
		}
		stop := retry.Backoff{Policy: retry.NeverRetry{}}
		if d := stop.Decide(unavailable(1)); d != (retry.Decision{}) {
			t.Errorf("stop delayed: %+v", d)
		}
	})
}

// TestBackoffZeroMaxAboveDefault checks that a Min above the default Max
// with Max left zero waits Min every time.
func TestBackoffZeroMaxAboveDefault(t *testing.T) {
	b := retry.Backoff{Policy: retry.Safe{MaxAttempts: 100}, Min: 5 * time.Second, NoJitter: true}
	for attempt := 1; attempt <= 4; attempt++ {
		a := retry.Attempt{Err: &cqlerr.UnavailableError{}, Attempt: attempt, Routing: routing.Info{StatementKind: cql.OrdinaryStatement}}
		if d := b.Decide(a); d.Delay != 5*time.Second {
			t.Errorf("attempt %d: delay %v, want 5s", attempt, d.Delay)
		}
	}
}

// TestBackoffValidate checks that a negative delay is rejected, not replaced
// by the default, and that the zero Backoff and a positive one are valid.
func TestBackoffValidate(t *testing.T) {
	for name, b := range map[string]retry.Backoff{
		"Min":   {Min: -time.Millisecond},
		"Max":   {Max: -time.Millisecond},
		"Inner": {Policy: invalidPolicy{}},
	} {
		if err := b.Validate(); err == nil {
			t.Errorf("%s: Validate() = nil, want an error", name)
		}
	}
	for name, b := range map[string]retry.Backoff{
		"zero":     {},
		"positive": {Min: time.Millisecond, Max: time.Second},
		"max<min":  {Min: time.Second, Max: time.Millisecond},
	} {
		if err := b.Validate(); err != nil {
			t.Errorf("%s: Validate() = %v, want nil", name, err)
		}
	}
}

// invalidPolicy is a retry.Policy that rejects itself.
type invalidPolicy struct{ retry.Safe }

func (invalidPolicy) Validate() error { return errInvalidPolicy }

var errInvalidPolicy = errors.New("invalid policy")
