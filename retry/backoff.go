// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package retry

import (
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/scylladb/gocql/v2/cqlerr"
)

// Backoff's default delays.
const (
	defaultBackoffMin = 100 * time.Millisecond
	defaultBackoffMax = 2 * time.Second
)

// Backoff wraps a Policy and delays exponentially the retries that a wait
// helps: when Policy retries (Same or Next) after an attempt that
// cqlerr.ShouldDelayRetry reports, and sets no Delay of its own, Decide
// waits Min*2^(Attempt-1), capped at Max, before the next attempt. Those are
// a cqlerr.KindOverloaded, KindUnavailable or KindRateLimited error, the
// cluster refusing the request for its load or for too few replicas, except
// a bootstrapping node's (cqlerr.CodeBootstrapping), which reports the
// node's state and is worth sending elsewhere at once. Every other retry,
// such as one after a lost connection or a read timeout, goes at once:
// waiting would only lengthen the request. Attempt numbers the page's attempts,
// speculative ones included, so a failure after a speculative attempt waits
// as if each speculative attempt had been a retry. A Stop, or a decision
// that sets its own Delay, is returned as Policy made it. Since Policy still
// decides whether to retry, wrapping Safe keeps its replay rules:
//
//	retry.Backoff{Policy: retry.Safe{MaxAttempts: 5, RetryRateLimited: true}, Min: 50 * time.Millisecond}
//
// The delay runs within the execution's deadline, which bounds it as it
// bounds the attempts.
//
// The zero Backoff wraps Safe{} with delays from 100ms up to 2s, with
// jitter. Build, Session.CompileOptions and Prepared.With reject a negative
// Min or Max, through Validate, with a cql.ValidationError.
//
// It differs from endpoint.Backoff, the reconnect policy, in its zero
// values: that one defaults to 1s up to 32s, and its zero MaxAttempts means
// no limit. This one has no MaxAttempts, since Policy limits the attempts,
// as Safe.MaxAttempts does, where zero is Safe's default of 3.
type Backoff struct {
	// Policy decides whether and where to retry; nil is Safe{}.
	Policy Policy
	// Min is the delay before the first retry; zero is 100ms. Negative is
	// rejected.
	Min time.Duration
	// Max caps the delay; zero is 2s, or Min when that is larger, so a
	// Min above 2s waits Min every time. A Max below Min also waits Min
	// every time. Negative is rejected.
	Max time.Duration
	// NoJitter waits the computed delay exactly. By default the delay is
	// drawn at random from half the computed one up to it, so that requests
	// that failed together do not retry together.
	NoJitter bool
}

// Validate implements cql.Validator: it rejects a negative Min or Max, and
// reports the error of a Policy that implements cql.Validator.
func (b Backoff) Validate() error {
	if b.Min < 0 {
		return fmt.Errorf("retry: Backoff.Min must not be negative, got %v", b.Min)
	}
	if b.Max < 0 {
		return fmt.Errorf("retry: Backoff.Max must not be negative, got %v", b.Max)
	}
	if nested, ok := b.Policy.(*Backoff); ok && nested == nil {
		return nil
	}
	if v, ok := b.Policy.(interface{ Validate() error }); ok {
		return v.Validate()
	}
	return nil
}

// Decide implements Policy: it returns Policy's decision for a, with the
// backoff delay when Policy retries, without a delay of its own, after an
// error cqlerr.ShouldDelayRetry reports.
func (b Backoff) Decide(a Attempt) Decision {
	policy := b.Policy
	if policy == nil {
		policy = Safe{}
	}
	d := policy.Decide(a)
	if (d.Action == Same || d.Action == Next) && d.Delay == 0 && cqlerr.ShouldDelayRetry(a.Err) {
		d.Delay = b.delay(a.Attempt)
	}
	return d
}

// delay returns the wait after the attempt-th failed attempt, 1-based.
func (b Backoff) delay(attempt int) time.Duration {
	lo, hi := b.Min, b.Max
	if lo <= 0 { // negative only outside Build, which rejects it
		lo = defaultBackoffMin
	}
	if hi <= 0 {
		hi = defaultBackoffMax
	}
	hi = max(hi, lo)
	delay := lo
	for n := 1; n < attempt && delay < hi; n++ {
		if delay > hi/2 {
			delay = hi
			break
		}
		delay *= 2
	}
	delay = min(delay, hi)
	if !b.NoJitter && delay > 1 {
		delay = delay/2 + rand.N(delay-delay/2)
	}
	return delay
}
