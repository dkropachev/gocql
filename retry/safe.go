// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package retry

import (
	"context"
	"errors"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
)

// Safe retries bounded transient failures only when replay is safe.
//
// It moves to the next host after Unavailable, Overloaded and Bootstrapping,
// which reject a request before it runs, with one exception: a
// non-idempotent unlogged or counter batch is not retried after Unavailable
// or Overloaded. Cassandra checks such a batch one partition at a time and
// can reject it after it sent the earlier partitions' writes, so a replay
// could apply them twice; the driver then reports the attempt MaybeExecuted.
// The rule holds on every server, ScyllaDB included: the driver does not rely
// on the order in which a server checks a batch's partitions. It also holds
// for a conditional batch, and for a batch whose
// Attempt.Routing.StatementKind is UnknownStatement, which may be
// conditional and span partitions. A logged batch is checked whole before
// its batch log is written, so it is retried.
//
// It retries in place a read timeout that had enough replicas but no data,
// setting Decision.Replay for an ordinary statement, since a read changed
// nothing, and an idempotent logged batch whose batch log write timed out.
// It moves an idempotent request that is not a possible lightweight
// transaction (Attempt.Routing.StatementKind is cql.OrdinaryStatement) on
// after a coordinator server error. Every other server error stops. Any other
// failure moves on only when Attempt.Retryable holds: the error is
// transient, and the attempt did not execute or the request is idempotent
// and not a possible lightweight transaction. So a codec error or a closed
// session stops even for an idempotent request, and a conditional request
// that may have run stops after a lost connection or ErrTimeoutNoResponse
// even when marked idempotent. The caller's cancellation or deadline never
// retries.
//
// When Attempt.LastRoute is set, Next would stop: the plan has no other host.
// Safe then answers Same instead of Next for the failures that time, not
// another host, can clear: Unavailable, Overloaded and, with
// RetryRateLimited, a rate-limited attempt, the errors
// cqlerr.ShouldDelayRetry reports, and an attempt that
// got no response in its AttemptTimeout (cqlerr.ErrTimeoutNoResponse), all
// within MaxAttempts. Wrap it in Backoff, which delays the first three, so
// that the same host is not asked again at once. For the rest it still
// answers Next, which the driver carries out as Stop: a bootstrapping node
// stays one for longer than a request waits, a coordinator server error
// would likely repeat, and a lost connection would be retried on the
// connection that failed.
//
// It recognizes Unavailable, Overloaded, Bootstrapping and a coordinator
// server error by their code, as errors.Is matches a cqlerr.ErrorCode,
// whatever type carries it, a bare ErrorCode included, which it classifies
// as the server error of that code.
//
// Safe and cqlerr.Retryable, which an application's own retry loop calls on
// the error a call returns, each accept failures the other rejects. Safe
// retries a read timeout that had enough replicas but no data, even for a
// statement not marked idempotent, and an idempotent ordinary statement's
// coordinator server error (cqlerr.CodeServer), which Retryable rejects as
// MaybeExecuted or not transient. Safe stops after an idempotent write
// timeout other than a batch log's, which Retryable accepts, and after a
// rate-limited attempt unless RetryRateLimited is set.
//
// The zero Safe is ready to use.
type Safe struct {
	// MaxAttempts bounds the page's attempts, the first included; zero or
	// less means three. Speculative attempts count, as Attempt.AttemptsStarted
	// does: Safe stops once the attempts started or scheduled reach the
	// bound, even while some of them are still running. It reads
	// Attempt.StartedCount, which counts Attempt+InFlight when
	// AttemptsStarted is zero.
	MaxAttempts int
	// RetryRateLimited moves a rate-limited attempt (cqlerr.KindRateLimited)
	// to the next host when Attempt.Retryable holds, within MaxAttempts.
	// The rate limit is per partition, so another replica may still refuse
	// it; wrap Safe in Backoff, which delays a rate-limited retry, so that
	// the partition is not sent more work at once. By default Safe stops.
	RetryRateLimited bool
}

// Decide implements Policy.
func (p Safe) Decide(a Attempt) Decision {
	limit := p.MaxAttempts
	if limit <= 0 {
		limit = 3
	}
	if a.StartedCount() >= limit || errors.Is(a.Err, context.Canceled) || errors.Is(a.Err, context.DeadlineExceeded) {
		return Decision{}
	}
	// Server errors are classified by their code, as errors.Is matches it,
	// not by their Go type.
	rejected := errors.Is(a.Err, cqlerr.CodeUnavailable) || errors.Is(a.Err, cqlerr.CodeOverloaded)
	if rejected || errors.Is(a.Err, cqlerr.CodeBootstrapping) {
		// Rejected before execution: another host may serve even a
		// non-idempotent request, unless it is a batch the server may have
		// applied in part.
		if rejected && partialBatch(a) {
			return Decision{}
		}
		return onward(a)
	}
	if p.RetryRateLimited && a.Kind() == cqlerr.KindRateLimited && a.Retryable() {
		return onward(a)
	}
	if read, ok := errors.AsType[*cqlerr.ReadTimeoutError](a.Err); ok && read.Received >= read.BlockFor && !read.DataPresent {
		// Enough replicas answered, but not the one asked for the data: the
		// same coordinator will likely get it on a second try. A read
		// timeout reports a read, which changed nothing, so replaying an
		// ordinary statement is safe even when it is not marked
		// idempotent. A possible lightweight transaction is left to the
		// driver's rule: its read may be the Paxos round of a write.
		return Decision{Action: Same, Replay: a.Routing.StatementKind == cql.OrdinaryStatement}
	}
	if write, ok := errors.AsType[*cqlerr.WriteTimeoutError](a.Err); ok && a.Idempotent && write.WriteType == cqlerr.WriteTypeBatchLog {
		return Decision{Action: Same}
	}
	if a.Idempotent && a.Routing.StatementKind == cql.OrdinaryStatement && errors.Is(a.Err, cqlerr.CodeServer) {
		return Decision{Action: Next}
	}
	if _, ok := cqlerr.CodeOf(a.Err); ok {
		return Decision{}
	}
	if _, ok := errors.AsType[*cqlerr.SchemaChangedError](a.Err); ok {
		return Decision{}
	}
	if _, ok := errors.AsType[*cql.ValidationError](a.Err); ok {
		return Decision{}
	}
	if _, ok := errors.AsType[*cql.ProtocolError](a.Err); ok {
		return Decision{}
	}
	if a.Retryable() {
		return onward(a)
	}
	return Decision{}
}

// onward returns Next, or Same when a is the plan's last route and its
// failure is one time can clear on the same host: an error
// cqlerr.ShouldDelayRetry reports, or no response within the attempt's
// timeout.
func onward(a Attempt) Decision {
	if a.LastRoute && (cqlerr.ShouldDelayRetry(a.Err) || errors.Is(a.Err, cqlerr.ErrTimeoutNoResponse)) {
		return Decision{Action: Same}
	}
	return Decision{Action: Next}
}

// partialBatch reports whether a is an attempt of a non-idempotent batch a
// server may have applied in part before it rejected it as Unavailable or
// Overloaded: an unlogged or counter batch.
func partialBatch(a Attempt) bool {
	return !a.Idempotent && a.Batch.Set && a.Batch.Value != cql.LoggedBatch
}
