// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package retry_test

import (
	"fmt"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/retry"
)

// A custom policy wraps Safe, so that its replay rules still apply, and
// backs off before retrying an overloaded coordinator.
func ExamplePolicyFunc() {
	policy := retry.PolicyFunc(func(a retry.Attempt) retry.Decision {
		d := retry.Safe{MaxAttempts: 5}.Decide(a)
		if d.Action != retry.Stop && cqlerr.KindOf(a.Err) == cqlerr.KindOverloaded {
			d.Delay = 100 * time.Millisecond
		}
		return d
	})
	overloaded := retry.Attempt{
		Err:             cqlerr.NewOtherServerError(cqlerr.CodeOverloaded, "overloaded"),
		Attempt:         1,
		StatementKind:   cql.OrdinaryStatement,
		ExecutionStatus: cqlerr.NotExecuted,
	}
	d := policy.Decide(overloaded)
	fmt.Println(d.Action, d.Delay)
	overloaded.Attempt = 5
	fmt.Println(policy.Decide(overloaded).Action)
	// Output:
	// next 100ms
	// stop
}

// A policy for a profile that runs only reads replays a timed out read on
// the next host even when the statement is not marked idempotent. Without
// Replay the driver would refuse the retry: the attempt may have executed
// and the request is not idempotent, so it returns the error instead.
func ExampleDecision_replay() {
	reads := retry.PolicyFunc(func(a retry.Attempt) retry.Decision {
		if a.Attempt < 3 && a.StatementKind == cql.OrdinaryStatement && cqlerr.KindOf(a.Err) == cqlerr.KindTimeout {
			// Reads change nothing, so sending one again is safe.
			return retry.Decision{Action: retry.Next, Replay: true}
		}
		return retry.Safe{}.Decide(a)
	})
	timedOut := retry.Attempt{
		Err:             &cqlerr.ReadTimeoutError{Received: 1, BlockFor: 2},
		Attempt:         1,
		StatementKind:   cql.OrdinaryStatement,
		ExecutionStatus: cqlerr.MaybeExecuted,
	}
	d := reads.Decide(timedOut)
	fmt.Println(d.Action, d.Replay)
	// Output:
	// next true
}
