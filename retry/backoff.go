// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package retry

import (
	"errors"
	"math/rand/v2"
	"time"

	"github.com/scylladb/gocql/v2/cqlerr"
)

// Backoff's default delays.
const (
	defaultBackoffMin = 100 * time.Millisecond
	defaultBackoffMax = 2 * time.Second
)

// Backoff wraps a Policy and delays the retries that would add load
// exponentially: when Policy retries (Same or Next) after an attempt the
// cluster refused for load, and sets no Delay of its own, Decide waits
// Min*2^(Attempt-1), capped at Max, before the next attempt. A refusal for
// load is a cqlerr.KindOverloaded, KindUnavailable or KindRateLimited error,
// except a bootstrapping node's (cqlerr.CodeBootstrapping), which reports
// the node's state rather than the cluster's load. Every other retry, such
// as one after a lost connection or a read timeout, goes at once: waiting
// would only lengthen the request. Attempt numbers the page's attempts,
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
// jitter.
type Backoff struct {
	// Policy decides whether and where to retry; nil is Safe{}.
	Policy Policy
	// Min is the delay before the first retry; zero or less is 100ms.
	Min time.Duration
	// Max caps the delay; zero or less is 2s. A Max below Min waits Min
	// every time.
	Max time.Duration
	// NoJitter waits the computed delay exactly. By default the delay is
	// drawn at random from half the computed one up to it, so that requests
	// that failed together do not retry together.
	NoJitter bool
}

// Decide implements Policy: it returns Policy's decision for a, with the
// backoff delay when Policy retries a refusal for load without a delay of
// its own.
func (b Backoff) Decide(a Attempt) Decision {
	policy := b.Policy
	if policy == nil {
		policy = Safe{}
	}
	d := policy.Decide(a)
	if (d.Action == Same || d.Action == Next) && d.Delay == 0 && loadRefusal(a.Err) {
		d.Delay = b.delay(a.Attempt)
	}
	return d
}

// loadRefusal reports whether err is a refusal for load, which Backoff
// delays a retry after.
func loadRefusal(err error) bool {
	switch cqlerr.KindOf(err) {
	case cqlerr.KindOverloaded, cqlerr.KindUnavailable, cqlerr.KindRateLimited:
		return !errors.Is(err, cqlerr.CodeBootstrapping)
	}
	return false
}

// delay returns the wait after the attempt-th failed attempt, 1-based.
func (b Backoff) delay(attempt int) time.Duration {
	lo, hi := b.Min, b.Max
	if lo <= 0 {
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
