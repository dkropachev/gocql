// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"errors"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	implCluster "github.com/scylladb/gocql/v2/internal/cluster"
	"github.com/scylladb/gocql/v2/internal/cqltype"
	"github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/internal/transport"
	"github.com/scylladb/gocql/v2/observe"
	"github.com/scylladb/gocql/v2/retry"
	"github.com/scylladb/gocql/v2/routing"
)

// retryChoice is what a retry policy decided after a failed attempt, before
// the driver reports it to the request's Retry hook. The caller looks for
// the connection a Next decision asks for, calls exhausted when the query
// plan has none left, and then calls report.
type retryChoice struct {
	// l is the execution whose Retry hook report calls; nil when it has
	// none.
	l         *logicalExecution
	attempt   retry.Attempt
	requested retry.Decision
	applied   retry.Decision
}

// exhausted turns the applied decision into Stop: a Next decision found no
// further route, so the execution ends with the attempt's own error.
func (c *retryChoice) exhausted() { c.applied = retry.Decision{} }

// report tells the request's Retry hook, if it has one, the decision the
// policy requested and the one the driver carries out.
func (c *retryChoice) report() {
	if c.l != nil {
		observeRetry(c.l, c.attempt, c.requested, c.applied)
	}
}

// planExhausted reports whether err, the error of looking for the
// connection a Next decision asks for, means that the query plan has no
// route left, rather than that the context ended or the session closed.
func planExhausted(ctx context.Context, err error) bool {
	return errors.Is(err, cqlerr.ErrNoConnections) && !errors.Is(err, cqlerr.ErrClosed) && ctx.Err() == nil
}

// decideRetry asks request's retry policy what to do after the attempt
// number that failed with err on conn, miss reporting that conn is to
// another shard than the request was routed to; started is when that attempt was
// sent, first is when the page's first attempt started, speculative reports
// that the failed attempt was a speculative one, inFlight counts the page's
// other attempts whose outcome is still pending, and attemptsStarted counts
// the page's attempts started or scheduled with a delay. Without a policy it
// stops. The caller reports the choice (retryChoice.report) once it knows
// whether a Next decision has a connection to go to. It stays out of line so
// the request loops keep their happy-path frame small.
//
//go:noinline
func decideRetry(ctx context.Context, request *InternalExecutionRequest, conn *transport.Conn, miss bool, err error, number int, consistency cql.Consistency, started, first time.Time, speculative bool, inFlight, attemptsStarted int) retryChoice {
	policy := request.options.InternalProfile.Retry
	l := request.InternalLogical
	observed := l != nil && l.hooks != nil && l.hooks.Retry != nil
	if policy == nil && !observed {
		return retryChoice{}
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
			Routing:     request.routing,
		},
		Idempotent:      request.isIdempotent(),
		Batch:           request.batchKind(),
		InFlight:        inFlight,
		AttemptsStarted: attemptsStarted,
	}
	if l != nil {
		attempt.RequestID, attempt.SessionID = l.id, l.sessionID()
	}
	if conn != nil {
		attempt.Node, attempt.ShardID, attempt.ShardMiss = connNode(conn), connShard(conn), miss
	}
	if !first.IsZero() {
		attempt.Elapsed = time.Since(first)
	}
	var requested retry.Decision
	if policy != nil {
		requested = policy.Decide(attempt)
	}
	applied := requested
	if (requested.Action == retry.Same || requested.Action == retry.Next) && !requested.Replay && !attempt.ReplaySafe() && checkDecision(requested, err) == nil {
		// The attempt may have been applied and the request is not safe to
		// send again: give up with the attempt's error, as Stop does. An
		// invalid decision still fails as checkDecision reports.
		applied = retry.Decision{}
	}
	choice := retryChoice{attempt: attempt, requested: requested, applied: applied}
	if observed {
		choice.l = l
	}
	return choice
}

// observeRetry tells the request's Retry hook the decision the policy
// requested after attempt and the one the driver carries out. It stays out
// of line, off the retry path of an execution without the hook.
//
//go:noinline
func observeRetry(l *logicalExecution, attempt retry.Attempt, requested, applied retry.Decision) {
	ctx := l.logContext()
	l.rt.ObserveSafely(ctx, implCluster.HookRetry, l.id, func() {
		l.hooks.Retry(ctx, observe.RetryEvent{Attempt: attempt, Requested: requested, Applied: applied})
	})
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
