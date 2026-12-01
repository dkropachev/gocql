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
	timeout := &cqlerr.WriteTimeoutError{WriteType: cqlerr.WriteTypeSimple}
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
			got := decideRetry(context.Background(), request(tc.idempotent, tc.kind, tc.decision), nil, timeout, 1, cql.ConsistencyOne, tc.status, time.Time{}, time.Time{}, false, 0, 1)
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
		status := cqlerr.ExecutionStatusOf(readTimeout)
		if status == cqlerr.NotExecuted {
			t.Fatal("a read timeout reports NotExecuted; the test needs an attempt that may have executed")
		}
		if got := decideRetry(context.Background(), r, nil, readTimeout, 1, cql.ConsistencyOne, status, time.Time{}, time.Time{}, false, 0, 1); got.Action != tc.want {
			t.Errorf("%v: decideRetry = %v, want %v", tc.kind, got.Action, tc.want)
		}
	}
}

// TestRetryHookSeesEffectiveDecision checks that observe.Hooks.Retry sees
// each failed attempt with the decision the driver carries out: Stop where
// it refused a replay, and Stop without a retry policy.
func TestRetryHookSeesEffectiveDecision(t *testing.T) {
	t.Parallel()
	type call struct {
		attempt  int
		decision retry.Action
		span     any
	}
	var calls []call
	hooks := observe.Hooks{Retry: func(ctx context.Context, a retry.Attempt, d retry.Decision) {
		calls = append(calls, call{a.Attempt, d.Action, ctx.Value(spanKey{})})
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
	timeout := &cqlerr.WriteTimeoutError{WriteType: cqlerr.WriteTypeSimple}
	same := retry.PolicyFunc(func(retry.Attempt) retry.Decision { return retry.Decision{Action: retry.Same} })
	if got := decideRetry(context.Background(), request(same), nil, timeout, 1, cql.ConsistencyOne, cqlerr.NotExecuted, time.Time{}, time.Time{}, false, 0, 1); got.Action != retry.Same {
		t.Fatalf("decideRetry = %v, want Same", got.Action)
	}
	if got := decideRetry(context.Background(), request(same), nil, timeout, 2, cql.ConsistencyOne, cqlerr.MaybeExecuted, time.Time{}, time.Time{}, false, 0, 2); got.Action != retry.Stop {
		t.Fatalf("decideRetry of a refused replay = %v, want Stop", got.Action)
	}
	if got := decideRetry(context.Background(), request(nil), nil, timeout, 3, cql.ConsistencyOne, cqlerr.NotExecuted, time.Time{}, time.Time{}, false, 0, 3); got.Action != retry.Stop {
		t.Fatalf("decideRetry without a policy = %v, want Stop", got.Action)
	}
	want := []call{{1, retry.Same, "request span"}, {2, retry.Stop, "request span"}, {3, retry.Stop, "request span"}}
	if !slices.Equal(calls, want) {
		t.Fatalf("Retry hook calls %v, want %v", calls, want)
	}
}

type spanKey struct{}
