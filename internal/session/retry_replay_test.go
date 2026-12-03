// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	implCluster "github.com/scylladb/gocql/v2/internal/cluster"
	"github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/observe"
	"github.com/scylladb/gocql/v2/retry"
)

// TestRetryReplayEnforced checks that the driver refuses a policy's Same or
// Next after an attempt that may have executed, for a request that is not
// idempotent or may be a lightweight transaction, unless the decision sets
// Replay.
func TestRetryReplayEnforced(t *testing.T) {
	t.Parallel()
	request := func(idempotent bool, kind cql.StatementKind, decision retry.Decision) *InternalExecutionRequest {
		profile := settings.InternalDefaultProfile()
		profile.Retry = retry.PolicyFunc(func(retry.Attempt) retry.Decision { return decision })
		r := &InternalExecutionRequest{idempotent: idempotent, options: &InternalResolvedOptions{InternalProfile: profile}}
		r.routing.StatementKind = kind
		return r
	}
	for _, tc := range []struct {
		name       string
		idempotent bool
		kind       cql.StatementKind
		status     cqlerr.ExecutionStatus
		decision   retry.Decision
		want       retry.Action
	}{
		{"NotExecuted", false, cql.OrdinaryStatement, cqlerr.NotExecuted, retry.Decision{Action: retry.Next}, retry.Next},
		{"IdempotentOrdinary", true, cql.OrdinaryStatement, cqlerr.MaybeExecuted, retry.Decision{Action: retry.Same}, retry.Same},
		{"NotIdempotent", false, cql.OrdinaryStatement, cqlerr.MaybeExecuted, retry.Decision{Action: retry.Next}, retry.Stop},
		{"NotIdempotentPartial", false, cql.OrdinaryStatement, cqlerr.PartiallyExecuted, retry.Decision{Action: retry.Same}, retry.Stop},
		{"IdempotentConditional", true, cql.ConditionalStatement, cqlerr.MaybeExecuted, retry.Decision{Action: retry.Next}, retry.Stop},
		{"IdempotentUnknownKind", true, cql.UnknownStatement, cqlerr.MaybeExecuted, retry.Decision{Action: retry.Next}, retry.Stop},
		{"Replay", false, cql.OrdinaryStatement, cqlerr.MaybeExecuted, retry.Decision{Action: retry.Same, Replay: true}, retry.Same},
		{"ReplayConditional", false, cql.ConditionalStatement, cqlerr.MaybeExecuted, retry.Decision{Action: retry.Next, Replay: true}, retry.Next},
		{"Stop", false, cql.OrdinaryStatement, cqlerr.MaybeExecuted, retry.Decision{}, retry.Stop},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := statusError(tc.status)
			if got := cqlerr.ExecutionStatusOf(err); got != tc.status {
				t.Fatalf("statusError(%v) reports %v", tc.status, got)
			}
			got := decideRetry(context.Background(), request(tc.idempotent, tc.kind, tc.decision), nil, false, err, 1, cql.ConsistencyOne, time.Time{}, time.Time{}, false, 0, 1, false).applied
			if got.Action != tc.want {
				t.Fatalf("decideRetry = %v, want %v", got.Action, tc.want)
			}
		})
	}
}

// TestSafeReplaysReadTimeout checks the decisions retry.Safe needs Replay
// for: a non-idempotent read that timed out with enough replicas but no data
// is retried, and a possible lightweight transaction is not.
func TestSafeReplaysReadTimeout(t *testing.T) {
	t.Parallel()
	readTimeout := &cqlerr.ReadTimeoutError{Received: 2, BlockFor: 2}
	for _, tc := range []struct {
		kind cql.StatementKind
		want retry.Action
	}{
		{cql.OrdinaryStatement, retry.Same},
		{cql.ConditionalStatement, retry.Stop},
	} {
		profile := settings.InternalDefaultProfile()
		profile.Retry = retry.Safe{}
		r := &InternalExecutionRequest{options: &InternalResolvedOptions{InternalProfile: profile}}
		r.routing.StatementKind = tc.kind
		if cqlerr.ExecutionStatusOf(readTimeout) == cqlerr.NotExecuted {
			t.Fatal("a read timeout reports NotExecuted; the test needs an attempt that may have executed")
		}
		if got := decideRetry(context.Background(), r, nil, false, readTimeout, 1, cql.ConsistencyOne, time.Time{}, time.Time{}, false, 0, 1, false).applied; got.Action != tc.want {
			t.Errorf("%v: decideRetry = %v, want %v", tc.kind, got.Action, tc.want)
		}
	}
}

// TestRetryHookSeesEffectiveDecision checks that observe.Hooks.Retry sees
// each failed attempt with the decision the policy requested and the one
// the driver carries out: they differ where it refused a replay, and both
// are Stop without a retry policy.
func TestRetryHookSeesEffectiveDecision(t *testing.T) {
	t.Parallel()
	type call struct {
		attempt            int
		requested, applied retry.Action
		replaySafe         bool
		span               any
	}
	var calls []call
	hooks := observe.Hooks{Retry: func(ctx context.Context, e observe.RetryEvent) {
		calls = append(calls, call{e.Attempt.Attempt, e.Requested.Action, e.Applied.Action, e.ReplaySafe(), ctx.Value(spanKey{})})
	}}
	ctx := context.WithValue(context.Background(), spanKey{}, "request span")
	request := func(policy retry.Policy) *InternalExecutionRequest {
		profile := settings.InternalDefaultProfile()
		profile.Retry = policy
		r := &InternalExecutionRequest{options: &InternalResolvedOptions{InternalProfile: profile}}
		r.routing.StatementKind = cql.OrdinaryStatement
		r.InternalLogical = &logicalExecution{hooks: &hooks, rt: &InternalSessionRuntime{Core: new(implCluster.Core)}, observerCtx: ctx}
		return r
	}
	notExecuted, timeout := statusError(cqlerr.NotExecuted), statusError(cqlerr.MaybeExecuted)
	same := retry.PolicyFunc(func(retry.Attempt) retry.Decision { return retry.Decision{Action: retry.Same} })
	if got := reported(decideRetry(context.Background(), request(same), nil, false, notExecuted, 1, cql.ConsistencyOne, time.Time{}, time.Time{}, false, 0, 1, false)); got.Action != retry.Same {
		t.Fatalf("decideRetry = %v, want Same", got.Action)
	}
	if got := reported(decideRetry(context.Background(), request(same), nil, false, timeout, 2, cql.ConsistencyOne, time.Time{}, time.Time{}, false, 0, 2, false)); got.Action != retry.Stop {
		t.Fatalf("decideRetry of a refused replay = %v, want Stop", got.Action)
	}
	if got := reported(decideRetry(context.Background(), request(nil), nil, false, notExecuted, 3, cql.ConsistencyOne, time.Time{}, time.Time{}, false, 0, 3, false)); got.Action != retry.Stop {
		t.Fatalf("decideRetry without a policy = %v, want Stop", got.Action)
	}
	want := []call{
		{1, retry.Same, retry.Same, true, "request span"},
		{2, retry.Same, retry.Stop, false, "request span"},
		{3, retry.Stop, retry.Stop, true, "request span"},
	}
	if !slices.Equal(calls, want) {
		t.Fatalf("Retry hook calls %v, want %v", calls, want)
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

type spanKey struct{}

// reported reports c to its Retry hook, as the request loops do, and
// returns the decision the driver carries out.
func reported(c retryChoice) retry.Decision {
	c.report()
	return c.applied
}
