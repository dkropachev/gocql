// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	implCluster "github.com/scylladb/gocql/v2/internal/cluster"
	"github.com/scylladb/gocql/v2/internal/cqltype"
	"github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/internal/transport"
	"github.com/scylladb/gocql/v2/retry"
	"github.com/scylladb/gocql/v2/routing"
)

// decideRetry asks request's retry policy what to do after the attempt
// number that failed with err on conn; started is when that attempt was
// sent, first is when the page's first attempt started, speculative reports
// that the failed attempt was a speculative one, inFlight counts the page's
// other attempts whose outcome is still pending, and attemptsStarted counts
// the page's attempts started or scheduled with a delay. Without a policy it
// stops. It stays out of line so the request loops keep their happy-path
// frame small.
//
//go:noinline
func decideRetry(ctx context.Context, request *InternalExecutionRequest, conn *transport.Conn, err error, number int, consistency cql.Consistency, status cqlerr.ExecutionStatus, started, first time.Time, speculative bool, inFlight, attemptsStarted int) retry.Decision {
	policy := request.options.InternalProfile.Retry
	l := request.InternalLogical
	observed := l != nil && l.hooks != nil && l.hooks.Retry != nil
	if policy == nil && !observed {
		return retry.Decision{}
	}
	attempt := retry.Attempt{
		Context: ctx,
		Err:     err,
		AttemptStart: routing.AttemptStart{
			Started:     started,
			Page:        int(request.page),
			Attempt:     number,
			Consistency: consistency,
			Speculative: speculative,
		},
		Idempotent:      request.isIdempotent(),
		StatementKind:   request.statementKind(),
		Batch:           request.batchKind(),
		ExecutionStatus: status,
		InFlight:        inFlight,
		AttemptsStarted: attemptsStarted,
		Keyspace:        request.routing.Keyspace,
		Table:           request.routing.Table,
	}
	if l != nil {
		attempt.RequestID, attempt.SessionID = l.id, l.sessionID()
	}
	if conn != nil {
		attempt.HostID, attempt.ShardID = conn.InternalHostID(), connShard(conn)
		attempt.Address, attempt.AddrPort = conn.Address(), conn.AddrPort()
		location := conn.InternalLocation()
		attempt.Datacenter, attempt.Rack = location.Datacenter, location.Rack
	}
	if !first.IsZero() {
		attempt.Elapsed = time.Since(first)
	}
	var decision retry.Decision
	if policy != nil {
		decision = policy.Decide(attempt)
	}
	if (decision.Action == retry.Same || decision.Action == retry.Next) && !decision.Replay && !replaySafe(attempt) && checkDecision(decision, err) == nil {
		// The attempt may have been applied and the request is not safe to
		// send again: give up with the attempt's error, as Stop does. An
		// invalid decision still fails as checkDecision reports.
		decision = retry.Decision{}
	}
	if observed {
		observeRetry(l, attempt, decision)
	}
	return decision
}

// observeRetry tells the request's Retry hook the decision the driver
// carries out after attempt. It stays out of line, off the retry path of an
// execution without the hook.
//
//go:noinline
func observeRetry(l *logicalExecution, attempt retry.Attempt, decision retry.Decision) {
	ctx := l.logContext()
	l.rt.ObserveSafely(ctx, implCluster.HookRetry, l.id, func() { l.hooks.Retry(ctx, attempt, decision) })
}

// replaySafe reports whether a request may be sent again after attempt
// without the policy's Replay: the attempt did not execute, or the request
// is idempotent and not a possible lightweight transaction.
func replaySafe(attempt retry.Attempt) bool {
	return attempt.ExecutionStatus == cqlerr.NotExecuted || attempt.Idempotent && attempt.StatementKind == cql.OrdinaryStatement
}

// checkDecision reports whether d, a decision other than Stop, is one the
// driver can carry out. An invalid decision fails the request with a
// cql.ValidationError that wraps the attempt's error, attemptErr, so that
// errors.Is and errors.As still find why the attempt failed.
func checkDecision(d retry.Decision, attemptErr error) error {
	if d.Action != retry.Same && d.Action != retry.Next {
		return cqltype.TypeValidation("retry", "unknown retry action %v after: %w", d.Action, attemptErr)
	}
	if d.Consistency.Set && !settings.InternalValidConsistency(d.Consistency.Value) {
		return cqltype.TypeValidation("retry consistency", "invalid consistency %v after: %w", d.Consistency.Value, attemptErr)
	}
	if d.Delay < 0 {
		return cqltype.TypeValidation("retry delay", "negative delay %v after: %w", d.Delay, attemptErr)
	}
	return nil
}
