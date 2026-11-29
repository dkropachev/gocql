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
