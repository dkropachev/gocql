// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package retry_test

import (
	"errors"
	"fmt"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/retry"
	"github.com/scylladb/gocql/v2/routing"
)

// A custom policy wraps Safe, so that its replay rules still apply, and
// backs off before a retry that a wait helps (cqlerr.ShouldDelayRetry), such
// as one the cluster refused for load, but not before one a bootstrapping
// node refused.
func ExamplePolicyFunc() {
	policy := retry.PolicyFunc(func(a retry.Attempt) retry.Decision {
		d := retry.Safe{MaxAttempts: 5}.Decide(a)
		if d.Action != retry.Stop && cqlerr.ShouldDelayRetry(a.Err) {
			d.Delay = 100 * time.Millisecond
		}
		return d
	})
	overloaded := retry.Attempt{
		Err:     cqlerr.NewOtherServerError(cqlerr.CodeOverloaded, "overloaded"),
		Attempt: 1,
		Routing: routing.Info{StatementKind: cql.OrdinaryStatement},
	}
	d := policy.Decide(overloaded)
	fmt.Println(d.Action, d.Delay)
	bootstrapping := overloaded
	bootstrapping.Err = cqlerr.NewOtherServerError(cqlerr.CodeBootstrapping, "bootstrapping")
	d = policy.Decide(bootstrapping)
	fmt.Println(d.Action, d.Delay)
	overloaded.Attempt = 5
	fmt.Println(policy.Decide(overloaded).Action)
	// Output:
	// next 100ms
	// next 0s
	// stop
}

// A policy for options that run only reads replays a read the server
// reported as timed out on the next host even when the statement is not
// marked idempotent. Without
// Replay the driver would refuse the retry: the attempt may have executed
// and the request is not idempotent, so it returns the error instead.
func ExampleDecision_replay() {
	reads := retry.PolicyFunc(func(a retry.Attempt) retry.Decision {
		if a.StartedCount() < 3 && a.Routing.StatementKind == cql.OrdinaryStatement && errors.Is(a.Err, cqlerr.CodeReadTimeout) {
			// Reads change nothing, so sending one again is safe. A write
			// timeout reports a write, and an attempt that got no response
			// proves nothing about its statement: both are left to Safe.
			return retry.Decision{Action: retry.Next, Replay: true}
		}
		return retry.Safe{}.Decide(a)
	})
	timedOut := retry.Attempt{
		Err:     &cqlerr.ReadTimeoutError{Received: 1, BlockFor: 2},
		Attempt: 1,
		Routing: routing.Info{StatementKind: cql.OrdinaryStatement},
	}
	d := reads.Decide(timedOut)
	fmt.Println(d.Action, d.Replay)
	// Output:
	// next true
}

// Backoff delays the retries of the policy it wraps exponentially, here
// without jitter so that the delays are exact. The policy still decides
// whether to retry: Safe stops at its MaxAttempts.
func ExampleBackoff() {
	policy := retry.Backoff{Policy: retry.Safe{MaxAttempts: 4}, Min: 50 * time.Millisecond, Max: 150 * time.Millisecond, NoJitter: true}
	unavailable := retry.Attempt{
		Err:     &cqlerr.UnavailableError{Required: 2, Alive: 1},
		Routing: routing.Info{StatementKind: cql.OrdinaryStatement},
	}
	for attempt := 1; attempt <= 4; attempt++ {
		unavailable.Attempt = attempt
		d := policy.Decide(unavailable)
		fmt.Println(d.Action, d.Delay)
	}
	// Output:
	// next 50ms
	// next 100ms
	// next 150ms
	// stop 0s
}
