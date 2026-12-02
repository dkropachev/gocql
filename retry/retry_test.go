// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package retry_test

import (
	"context"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/retry"
	"github.com/scylladb/gocql/v2/routing"
)

// TestAttemptStartedCount checks that StartedCount reads AttemptsStarted,
// and Attempt+InFlight when a hand-built Attempt leaves it zero.
func TestAttemptStartedCount(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		attempt retry.Attempt
		want    int
	}{
		{retry.Attempt{}, 0},
		{retry.Attempt{AttemptsStarted: 4, InFlight: 1, AttemptStart: routing.AttemptStart{Attempt: 2}}, 4},
		{retry.Attempt{InFlight: 1, AttemptStart: routing.AttemptStart{Attempt: 2}}, 3},
	} {
		if got := tc.attempt.StartedCount(); got != tc.want {
			t.Errorf("%+v: StartedCount() = %d, want %d", tc.attempt, got, tc.want)
		}
	}
}

// TestAttemptRetryable checks that Attempt.Retryable reads the attempt's
// own idempotence and statement kind, which cqlerr.Retryable cannot see in
// Attempt.Err: an idempotent request whose attempt timed out is retryable,
// one that may have applied an LWT is not.
func TestAttemptRetryable(t *testing.T) {
	t.Parallel()
	timeout := &cqlerr.WriteTimeoutError{WriteType: cqlerr.WriteTypeSimple}
	partial := &cqlerr.WriteTimeoutError{WriteType: cqlerr.WriteTypeSimple, Received: 1}
	for _, tc := range []struct {
		name    string
		attempt retry.Attempt
		want    bool
	}{
		{"zero", retry.Attempt{}, false},
		{"unavailable", retry.Attempt{Err: &cqlerr.UnavailableError{}}, true},
		{"timeout idempotent", retry.Attempt{Err: timeout, Idempotent: true, Routing: routing.Info{StatementKind: cql.OrdinaryStatement}}, true},
		{"timeout not idempotent", retry.Attempt{Err: timeout, Routing: routing.Info{StatementKind: cql.OrdinaryStatement}}, false},
		{"partial idempotent", retry.Attempt{Err: partial, Idempotent: true, Routing: routing.Info{StatementKind: cql.OrdinaryStatement}}, true},
		{"conditional idempotent", retry.Attempt{Err: timeout, Idempotent: true, Routing: routing.Info{StatementKind: cql.ConditionalStatement}}, false},
		{"unknown kind idempotent", retry.Attempt{Err: timeout, Idempotent: true}, false},
		{"conditional not executed", retry.Attempt{Err: &cqlerr.UnavailableError{}, Routing: routing.Info{StatementKind: cql.ConditionalStatement}}, true},
		{"driver timeout idempotent", retry.Attempt{Err: cqlerr.ErrRequestTimeout, Idempotent: true, Routing: routing.Info{StatementKind: cql.OrdinaryStatement}}, true},
		{"caller deadline", retry.Attempt{Err: context.DeadlineExceeded, Idempotent: true}, false},
		{"invalid", retry.Attempt{Err: cqlerr.NewOtherServerError(cqlerr.CodeSyntax, "")}, false},
		{"schema change applied", retry.Attempt{Err: &cqlerr.SchemaAgreementError{Applied: true, Err: cqlerr.ErrRequestTimeout}, Idempotent: true, Routing: routing.Info{StatementKind: cql.OrdinaryStatement}}, false},
		{"schema agreement timed out", retry.Attempt{Err: &cqlerr.SchemaAgreementError{Err: cqlerr.ErrRequestTimeout}}, true},
	} {
		if got := tc.attempt.Retryable(); got != tc.want {
			t.Errorf("%s: Retryable() = %t, want %t", tc.name, got, tc.want)
		}
		// cqlerr.Retryable agrees on the error alone only when the attempt
		// did not execute: Err holds no ExecutionError.
		if tc.attempt.Err != nil && tc.attempt.ExecutionStatus() == cqlerr.NotExecuted {
			if got := cqlerr.Retryable(tc.attempt.Err); got != tc.want {
				t.Errorf("%s: cqlerr.Retryable(Err) = %t, want %t", tc.name, got, tc.want)
			}
		}
	}
}

// TestRetryableAgreesWithAttempt checks that cqlerr.Retryable, on the error a
// call returns, and Attempt.Retryable, on the attempt a policy sees, give
// the same answer for every statement kind, execution status and
// idempotence: only an idempotent OrdinaryStatement is replayed once it may
// have executed, and the zero UnknownStatement is treated as possibly
// conditional.
func TestRetryableAgreesWithAttempt(t *testing.T) {
	t.Parallel()
	kinds := []cql.StatementKind{cql.UnknownStatement, cql.OrdinaryStatement, cql.ConditionalStatement}
	statuses := []cqlerr.ExecutionStatus{cqlerr.NotExecuted, cqlerr.MaybeExecuted, cqlerr.PartiallyExecuted}
	for _, kind := range kinds {
		for _, status := range statuses {
			for _, idempotent := range []bool{false, true} {
				want := status == cqlerr.NotExecuted ||
					idempotent && kind == cql.OrdinaryStatement
				err := statusError(status)
				a := retry.Attempt{Err: err, Idempotent: idempotent, Routing: routing.Info{StatementKind: kind}}
				e := cqlerr.NewExecutionError(err, status)
				e.Idempotent = idempotent
				e.StatementKind = kind
				if got := a.Retryable(); got != want {
					t.Errorf("%v %v idempotent=%t: Attempt.Retryable() = %t, want %t", kind, status, idempotent, got, want)
				}
				if got := cqlerr.Retryable(e); got != want {
					t.Errorf("%v %v idempotent=%t: cqlerr.Retryable = %t, want %t", kind, status, idempotent, got, want)
				}
			}
		}
	}
}

// statusError returns a transient attempt error whose
// cqlerr.ExecutionStatusOf is status: an Unavailable for NotExecuted, else
// a write timeout that no replica, or one replica, acknowledged.
func statusError(status cqlerr.ExecutionStatus) error {
	switch status {
	case cqlerr.NotExecuted:
		return &cqlerr.UnavailableError{}
	case cqlerr.PartiallyExecuted:
		return &cqlerr.WriteTimeoutError{WriteType: cqlerr.WriteTypeSimple, Received: 1}
	default:
		return &cqlerr.WriteTimeoutError{WriteType: cqlerr.WriteTypeSimple}
	}
}

// TestAttemptExecutionStatus checks that Attempt.ExecutionStatus and Kind
// classify Err as cqlerr.ExecutionStatusOf and cqlerr.KindOf do, so that an
// Attempt a test builds cannot contradict its error, and that the zero
// Attempt, whose Err is nil, reports Executed and KindUnknown.
func TestAttemptExecutionStatus(t *testing.T) {
	t.Parallel()
	if got := (retry.Attempt{}).ExecutionStatus(); got != cqlerr.Executed {
		t.Errorf("zero Attempt: ExecutionStatus() = %v, want Executed", got)
	}
	if got := (retry.Attempt{}).Kind(); got != cqlerr.KindUnknown {
		t.Errorf("zero Attempt: Kind() = %v, want KindUnknown", got)
	}
	for _, err := range []error{cqlerr.ErrNoConnections, cqlerr.ErrRequestTimeout, &cqlerr.UnavailableError{}, statusError(cqlerr.MaybeExecuted), statusError(cqlerr.PartiallyExecuted)} {
		a := retry.Attempt{Err: err}
		if got, want := a.ExecutionStatus(), cqlerr.ExecutionStatusOf(err); got != want {
			t.Errorf("%v: ExecutionStatus() = %v, want %v", err, got, want)
		}
		if got, want := a.Kind(), cqlerr.KindOf(err); got != want {
			t.Errorf("%v: Kind() = %v, want %v", err, got, want)
		}
	}
	// No connection: the attempt was never sent, so it is retryable, as
	// the driver's Attempt for it is.
	a := retry.Attempt{Err: cqlerr.ErrNoConnections, AttemptStart: routing.AttemptStart{Attempt: 1, Routing: routing.Info{StatementKind: cql.OrdinaryStatement}}}
	if a.ExecutionStatus() != cqlerr.NotExecuted || !a.Retryable() {
		t.Errorf("ErrNoConnections: ExecutionStatus() = %v, Retryable() = %t", a.ExecutionStatus(), a.Retryable())
	}
}

// TestAttemptReplaySafe checks the driver's replay rule as
// Attempt.ReplaySafe reports it: an attempt that did not execute, or an
// idempotent request that is not a possible lightweight transaction. It
// ignores Err's Kind, which Retryable reads.
func TestAttemptReplaySafe(t *testing.T) {
	t.Parallel()
	kinds := []cql.StatementKind{cql.UnknownStatement, cql.OrdinaryStatement, cql.ConditionalStatement}
	statuses := []cqlerr.ExecutionStatus{cqlerr.NotExecuted, cqlerr.MaybeExecuted, cqlerr.PartiallyExecuted}
	for _, kind := range kinds {
		for _, status := range statuses {
			for _, idempotent := range []bool{false, true} {
				want := status == cqlerr.NotExecuted || idempotent && kind == cql.OrdinaryStatement
				a := retry.Attempt{Err: statusError(status), Idempotent: idempotent, Routing: routing.Info{StatementKind: kind}}
				if got := a.ReplaySafe(); got != want {
					t.Errorf("%v %v idempotent=%t: ReplaySafe() = %t, want %t", kind, status, idempotent, got, want)
				}
			}
		}
	}
	// A deterministic error that did not execute is replay-safe, though it
	// is not retryable.
	a := retry.Attempt{Err: cqlerr.NewOtherServerError(cqlerr.CodeSyntax, "")}
	if !a.ReplaySafe() || a.Retryable() {
		t.Errorf("syntax error: ReplaySafe() = %t, Retryable() = %t", a.ReplaySafe(), a.Retryable())
	}
}
