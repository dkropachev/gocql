// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package retry

import (
	"context"
	"fmt"
	"time"

	"github.com/scylladb/gocql/v2/routing"
)

// SpeculationPolicy schedules additional attempts of eligible executions.
//
// An execution is eligible when it is idempotent (cql.Statement.Idempotent,
// or execopt.Options.Idempotent when set) and its statement is
// cql.OrdinaryStatement: for a batch, every member's. Conditional and
// unknown statements, SERIAL and LOCAL_SERIAL consistency, and streams never
// speculate, whatever the options say.
type SpeculationPolicy interface {
	// Delay returns how long to wait before starting another attempt of the
	// execution s describes, and false to start no more. A negative delay
	// with true fails the execution with a cql.ValidationError, as a
	// negative retry Decision.Delay does. The driver calls it on the
	// request goroutine, or the timer's, so it must not block.
	Delay(s Speculation) (time.Duration, bool)
}

// SpeculationPolicyFunc adapts a function to SpeculationPolicy.
type SpeculationPolicyFunc func(Speculation) (time.Duration, bool)

// Delay calls f.
func (f SpeculationPolicyFunc) Delay(s Speculation) (time.Duration, bool) { return f(s) }

// NoSpeculation starts no additional attempts. Set execopt.Options.SpeculationPolicy
// to NoSpeculation{} to disable speculation for an execution while nil
// inherits the session's policy.
//
// It has no fields; its zero value is ready to use.
type NoSpeculation struct{}

// Delay always returns false.
func (NoSpeculation) Delay(Speculation) (time.Duration, bool) { return 0, false }

// FixedSpeculation starts another attempt After the previous one, until
// MaxAttempts of the page have started, the first included, as v1's
// SimpleSpeculativeExecution did with NumAttempts = MaxAttempts-1 and
// TimeoutDelay = After. A MaxAttempts of zero or less means two.
//
// After must be positive. FixedSpeculation implements cql.Validator, and an
// execopt.Options.SpeculationPolicy that holds one, or a pointer to one,
// whose After is zero or negative fails validation with a
// cql.ValidationError of Field "SpeculationPolicy", or
// "WithDefaults.SpeculationPolicy" in the session's defaults
// (config.Builder.WithDefaults). Any SpeculationPolicy that implements
// cql.Validator is validated the same way. A zero After would start every
// attempt at once; to hedge at once, say so with time.Nanosecond. The zero
// FixedSpeculation is therefore not a usable policy: its Delay starts no
// attempt.
//
// Validate is promoted to a type that embeds FixedSpeculation, so a policy
// that embeds it and overrides Delay with its own delay is still validated
// against the embedded After: with a zero After it fails validation, though
// its own Delay never reads it. Such a type defines its own Validate, which
// takes precedence over the promoted one.
type FixedSpeculation struct {
	// After is the wait before each additional attempt. It must be
	// positive.
	After time.Duration
	// MaxAttempts bounds the attempts started for each page, the first
	// and the speculative ones; zero or less means two. Every page of a
	// request starts its count again.
	MaxAttempts int
}

// Validate implements cql.Validator: it rejects an After that is not
// positive. A type that embeds FixedSpeculation inherits it, and so is
// rejected for a zero After even when it overrides Delay; it defines its own
// Validate to say otherwise.
func (f FixedSpeculation) Validate() error {
	if f.After <= 0 {
		return fmt.Errorf("retry: FixedSpeculation.After must be positive, got %v; use time.Nanosecond to hedge at once", f.After)
	}
	return nil
}

// Delay returns f.After while fewer than f.MaxAttempts attempts of the page
// have started. It returns false when After is zero or negative, which the
// driver's validation rejects for a FixedSpeculation set directly, so that
// one reached through another policy, such as a SpeculationPolicyFunc that
// calls it, starts no attempt rather than all of them at once.
func (f FixedSpeculation) Delay(s Speculation) (time.Duration, bool) {
	if f.After <= 0 {
		return 0, false
	}
	limit := f.MaxAttempts
	if limit <= 0 {
		limit = 2
	}
	if s.AttemptsStarted >= limit {
		return 0, false
	}
	return f.After, true
}

// Speculation describes an execution that may start another attempt. The
// driver fills it; policies only read it. Later releases may add fields.
//
// Its zero value describes no execution.
type Speculation struct {
	// Context is the execution's context: the caller's, bounded by the
	// driver's timeouts. Values the application attached with
	// context.WithValue reach the policy through it, such as a request's
	// priority, and Context.Deadline reports when the page's context ends:
	// another attempt started after it cannot help. The driver always sets
	// it, but a Speculation a test builds may leave it nil, so a policy
	// checks it before reading from it.
	Context context.Context
	// Routing describes the execution's request for routing, as
	// routing.AttemptStart.Routing does: its keyspace, table, token,
	// statement kind and consistency.
	Routing routing.Info
	// AttemptsStarted is the number of attempts of the page started so
	// far, speculative ones included: every page of a request starts its
	// count again, as Attempt.AttemptsStarted does.
	AttemptsStarted int
	// Elapsed is the time since the page's first attempt started.
	Elapsed time.Duration
	// LatencyP50, LatencyP95 and LatencyP99 are the session's latency
	// percentiles, as metrics.Snapshot reports them, and zero until the
	// session has measured enough requests.
	LatencyP50, LatencyP95, LatencyP99 time.Duration
}
