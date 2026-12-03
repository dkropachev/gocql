// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package retry_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/internal/runtimeerrors"
	"github.com/scylladb/gocql/v2/retry"
	"github.com/scylladb/gocql/v2/routing"
)

// attempt builds the Attempt the driver passes for err: the error as an
// attempt of an ordinary statement on one connection reports it, with the
// status the driver derives.
func attempt(err error, sent bool, idempotent bool) retry.Attempt {
	err = runtimeerrors.NewQueryError(runtimeerrors.QueryErrorState{InternalErr: err, InternalPotentiallyExecuted: sent})
	return retry.Attempt{Err: err, Attempt: 1, Idempotent: idempotent, Routing: routing.Info{StatementKind: cql.OrdinaryStatement}}
}

// TestSafe pins retry.Safe's decision for every class of failure, for
// idempotent and non-idempotent requests. The rule it enforces: a request
// that is not idempotent is replayed only when the failure proves nothing was
// applied.
func TestSafe(t *testing.T) {
	type want struct{ idempotent, nonIdempotent retry.Action }
	for _, tc := range []struct {
		name string
		err  error
		sent bool
		want want
	}{
		// Rejected before execution: another host may serve it.
		{"Unavailable", &cqlerr.UnavailableError{Required: 2, Alive: 1}, true, want{retry.Next, retry.Next}},
		{"Overloaded", cqlerr.NewOtherServerError(cqlerr.CodeOverloaded, ""), true, want{retry.Next, retry.Next}},
		{"Bootstrapping", cqlerr.NewOtherServerError(cqlerr.CodeBootstrapping, ""), true, want{retry.Next, retry.Next}},
		// A read that had its replicas but no data is retried in place.
		{"ReadTimeoutEnoughReplicas", &cqlerr.ReadTimeoutError{Received: 2, BlockFor: 2}, true, want{retry.Same, retry.Same}},
		{"ReadTimeoutTooFewReplicas", &cqlerr.ReadTimeoutError{Received: 1, BlockFor: 2}, true, want{retry.Stop, retry.Stop}},
		{"ReadTimeoutDataPresent", &cqlerr.ReadTimeoutError{Received: 2, BlockFor: 2, DataPresent: true}, true, want{retry.Stop, retry.Stop}},
		// A coordinator failure: only an idempotent request moves on.
		{"ServerError", cqlerr.NewOtherServerError(cqlerr.CodeServer, ""), true, want{retry.Next, retry.Stop}},
		// Failures after which the request may have been applied, or that a
		// replay cannot fix.
		{"WriteTimeout", &cqlerr.WriteTimeoutError{WriteType: cqlerr.WriteTypeSimple}, true, want{retry.Stop, retry.Stop}},
		{"WriteTimeoutCAS", &cqlerr.WriteTimeoutError{WriteType: cqlerr.WriteTypeCAS}, true, want{retry.Stop, retry.Stop}},
		// A logged batch whose batch log write timed out: only an idempotent
		// one is replayed, in place.
		{"WriteTimeoutBatchLog", &cqlerr.WriteTimeoutError{WriteType: cqlerr.WriteTypeBatchLog}, true, want{retry.Same, retry.Stop}},
		{"CASWriteUnknown", &cqlerr.CASWriteUnknownError{}, true, want{retry.Stop, retry.Stop}},
		{"WriteFailure", &cqlerr.WriteFailureError{WriteType: cqlerr.WriteTypeSimple}, true, want{retry.Stop, retry.Stop}},
		{"ReadFailure", &cqlerr.ReadFailureError{}, true, want{retry.Stop, retry.Stop}},
		{"Truncate", cqlerr.NewOtherServerError(cqlerr.CodeTruncate, ""), true, want{retry.Stop, retry.Stop}},
		{"RateLimitedByCoordinator", &cqlerr.RateLimitReachedError{RejectedByCoordinator: true}, true, want{retry.Stop, retry.Stop}},
		{"RateLimitedByReplica", &cqlerr.RateLimitReachedError{}, true, want{retry.Stop, retry.Stop}},
		{"Syntax", cqlerr.NewOtherServerError(cqlerr.CodeSyntax, ""), true, want{retry.Stop, retry.Stop}},
		{"Invalid", cqlerr.NewOtherServerError(cqlerr.CodeInvalid, ""), true, want{retry.Stop, retry.Stop}},
		{"Unauthorized", cqlerr.NewOtherServerError(cqlerr.CodeUnauthorized, ""), true, want{retry.Stop, retry.Stop}},
		{"ServerProtocol", cqlerr.NewOtherServerError(cqlerr.CodeProtocol, ""), true, want{retry.Stop, retry.Stop}},
		{"FunctionFailure", &cqlerr.FunctionFailureError{}, true, want{retry.Stop, retry.Stop}},
		{"AlreadyExists", &cqlerr.AlreadyExistsError{}, true, want{retry.Stop, retry.Stop}},
		{"SchemaChanged", &cqlerr.SchemaChangedError{}, false, want{retry.Stop, retry.Stop}},
		{"Validation", &cql.ValidationError{Field: "value", Err: errors.New("bad")}, false, want{retry.Stop, retry.Stop}},
		{"DriverProtocol", &cql.ProtocolError{Stage: "rows", Err: errors.New("bad")}, true, want{retry.Stop, retry.Stop}},
		// The caller gave up: never replay.
		{"Canceled", context.Canceled, true, want{retry.Stop, retry.Stop}},
		{"CanceledBeforeSend", context.Canceled, false, want{retry.Stop, retry.Stop}},
		{"DeadlineExceeded", context.DeadlineExceeded, true, want{retry.Stop, retry.Stop}},
		// A connection failure: the attempt's status decides.
		{"ConnectionClosedAfterSend", cqlerr.ErrConnectionClosed, true, want{retry.Next, retry.Stop}},
		{"ConnectionClosedBeforeSend", cqlerr.ErrConnectionClosed, false, want{retry.Next, retry.Next}},
		{"NoResponseAfterSend", cqlerr.ErrTimeoutNoResponse, true, want{retry.Next, retry.Stop}},
		{"WriteFailedBeforeSend", io.ErrUnexpectedEOF, false, want{retry.Next, retry.Next}},
		{"NoStreams", cqlerr.ErrNoStreams, false, want{retry.Next, retry.Next}},
		// Failures a replay cannot fix stop even for an idempotent request,
		// as Attempt.Retryable rules: the error is not transient.
		{"Unknown", errors.New("unknown"), true, want{retry.Stop, retry.Stop}},
		{"UnknownBeforeSend", errors.New("unknown"), false, want{retry.Stop, retry.Stop}},
		{"Codec", &cql.CodecError{Column: "v", Err: errors.New("bad")}, true, want{retry.Stop, retry.Stop}},
		{"Closed", cqlerr.ErrClosed, false, want{retry.Stop, retry.Stop}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, idempotent := range []bool{true, false} {
				want := tc.want.nonIdempotent
				if idempotent {
					want = tc.want.idempotent
				}
				a := attempt(tc.err, tc.sent, idempotent)
				got := (retry.Safe{}).Decide(a)
				if got.Action != want || got.Delay != 0 || got.Consistency.Set {
					t.Errorf("idempotent=%t status=%v: %+v, want %v", idempotent, a.ExecutionStatus(), got, want)
				}
				// Safe asks for a replay only for a read timeout, which
				// changed nothing.
				if _, read := errors.AsType[*cqlerr.ReadTimeoutError](a.Err); got.Replay != (read && want != retry.Stop) {
					t.Errorf("idempotent=%t: Replay = %t", idempotent, got.Replay)
				}
				// Wrapping the error further must not change the decision.
				a.Err = fmt.Errorf("wrapped: %w", a.Err)
				if got := (retry.Safe{}).Decide(a); got.Action != want {
					t.Errorf("idempotent=%t wrapped: %v, want %v", idempotent, got.Action, want)
				}
				if got := (retry.NeverRetry{}).Decide(a); got != (retry.Decision{}) {
					t.Errorf("NeverRetry decided %+v", got)
				}
			}
		})
	}

	// A non-idempotent attempt is replayed after a failure only when its
	// status proves nothing was applied: the status the error reports, not
	// the error's type, decides.
	t.Run("StatusDecides", func(t *testing.T) {
		for _, sent := range []bool{true, false} {
			err := runtimeerrors.NewQueryError(runtimeerrors.QueryErrorState{InternalErr: cqlerr.ErrConnectionClosed, InternalPotentiallyExecuted: sent})
			got := (retry.Safe{}).Decide(retry.Attempt{Err: err, Attempt: 1})
			want := retry.Next
			if sent {
				want = retry.Stop
			}
			if got.Action != want {
				t.Errorf("sent %t (%v): %v, want %v", sent, cqlerr.ExecutionStatusOf(err), got.Action, want)
			}
		}
		// A bare connection error proves nothing: maybe executed.
		if got := (retry.Safe{}).Decide(retry.Attempt{Err: cqlerr.ErrConnectionClosed, Attempt: 1}); got.Action != retry.Stop {
			t.Errorf("unproven status replayed: %v", got.Action)
		}
	})

	// Server errors are classified by the code errors.Is matches, not by
	// their Go type, and NewOtherServerError refuses a code that has a type
	// of its own, so a test cannot build an Unavailable Safe would not see.
	t.Run("ClassifiedByCode", func(t *testing.T) {
		for _, tc := range []struct {
			code cqlerr.ErrorCode
			want retry.Action
		}{
			{cqlerr.CodeUnavailable, retry.Next},
			{cqlerr.CodeOverloaded, retry.Next},
			{cqlerr.CodeBootstrapping, retry.Next},
		} {
			a := retry.Attempt{Err: fmt.Errorf("wrapped: %w", codeError{tc.code}), Attempt: 1, Routing: routing.Info{StatementKind: cql.OrdinaryStatement}}
			if got := (retry.Safe{}).Decide(a); got.Action != tc.want {
				t.Errorf("%v: %v, want %v", tc.code, got.Action, tc.want)
			}
		}
		a := retry.Attempt{Err: codeError{cqlerr.CodeServer}, Attempt: 1, Idempotent: true, Routing: routing.Info{StatementKind: cql.OrdinaryStatement}}
		if got := (retry.Safe{}).Decide(a); got.Action != retry.Next {
			t.Errorf("idempotent server error: %v, want next", got.Action)
		}
		func() {
			defer func() {
				if recover() == nil {
					t.Error("NewOtherServerError(CodeUnavailable) did not panic")
				}
			}()
			_ = cqlerr.NewOtherServerError(cqlerr.CodeUnavailable, "")
		}()
	})

	// A request that may be a lightweight transaction is not replayed after
	// it may have executed, even when it is marked idempotent: a replay could
	// apply its condition twice. One that did not execute moves on.
	t.Run("Conditional", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			err  error
			sent bool
			want retry.Action
		}{
			{"ConnectionLost", cqlerr.ErrConnectionClosed, true, retry.Stop},
			{"NoResponse", cqlerr.ErrTimeoutNoResponse, true, retry.Stop},
			{"ServerError", cqlerr.NewOtherServerError(cqlerr.CodeServer, ""), true, retry.Stop},
			{"ConnectionLostBeforeSend", cqlerr.ErrConnectionClosed, false, retry.Next},
			{"Overloaded", cqlerr.NewOtherServerError(cqlerr.CodeOverloaded, ""), true, retry.Next},
		} {
			for _, kind := range []cql.StatementKind{cql.ConditionalStatement, cql.UnknownStatement} {
				a := attempt(tc.err, tc.sent, true)
				a.Routing.StatementKind = kind
				if tc.sent && a.ExecutionStatus() != cqlerr.MaybeExecuted && tc.want == retry.Stop {
					t.Fatalf("%s: status %v, want maybe executed", tc.name, a.ExecutionStatus())
				}
				if got := (retry.Safe{}).Decide(a); got.Action != tc.want {
					t.Errorf("%s %v: %v, want %v", tc.name, kind, got.Action, tc.want)
				}
			}
		}
	})

	// Cassandra can reject an unlogged or counter batch as Unavailable or
	// Overloaded after it sent some partitions' writes: a non-idempotent one
	// is not replayed. A logged batch and Bootstrapping reject the batch
	// whole.
	t.Run("PartialBatch", func(t *testing.T) {
		unavailable := &cqlerr.UnavailableError{Required: 2, Alive: 1}
		overloaded := cqlerr.NewOtherServerError(cqlerr.CodeOverloaded, "")
		bootstrapping := cqlerr.NewOtherServerError(cqlerr.CodeBootstrapping, "")
		for _, tc := range []struct {
			name       string
			err        error
			batch      cql.Option[cql.BatchKind]
			idempotent bool
			kind       cql.StatementKind
			want       retry.Action
		}{
			{"NotBatch/Unavailable", unavailable, cql.Option[cql.BatchKind]{}, false, cql.OrdinaryStatement, retry.Next},
			{"Logged/Unavailable", unavailable, cql.Some(cql.LoggedBatch), false, cql.OrdinaryStatement, retry.Next},
			{"Logged/Overloaded", overloaded, cql.Some(cql.LoggedBatch), false, cql.OrdinaryStatement, retry.Next},
			{"Unlogged/Unavailable", unavailable, cql.Some(cql.UnloggedBatch), false, cql.OrdinaryStatement, retry.Stop},
			{"Unlogged/Overloaded", overloaded, cql.Some(cql.UnloggedBatch), false, cql.OrdinaryStatement, retry.Stop},
			{"Counter/Unavailable", unavailable, cql.Some(cql.CounterBatch), false, cql.OrdinaryStatement, retry.Stop},
			{"Counter/Overloaded", overloaded, cql.Some(cql.CounterBatch), false, cql.OrdinaryStatement, retry.Stop},
			{"UnknownKind/Unavailable", unavailable, cql.Some(cql.BatchKind(9)), false, cql.OrdinaryStatement, retry.Stop},
			{"Unlogged/Bootstrapping", bootstrapping, cql.Some(cql.UnloggedBatch), false, cql.OrdinaryStatement, retry.Next},
			{"Unlogged/Idempotent", unavailable, cql.Some(cql.UnloggedBatch), true, cql.OrdinaryStatement, retry.Next},
			{"Counter/IdempotentOverloaded", overloaded, cql.Some(cql.CounterBatch), true, cql.OrdinaryStatement, retry.Next},
			// A batch with a member of unknown kind may be conditional and
			// span partitions.
			{"Unlogged/UnknownMember", unavailable, cql.Some(cql.UnloggedBatch), false, cql.UnknownStatement, retry.Stop},
			{"Unlogged/Conditional", unavailable, cql.Some(cql.UnloggedBatch), false, cql.ConditionalStatement, retry.Stop},
		} {
			a := attempt(tc.err, true, tc.idempotent)
			a.Batch, a.Routing.StatementKind = tc.batch, tc.kind
			if got := (retry.Safe{}).Decide(a); got.Action != tc.want {
				t.Errorf("%s: %v, want %v", tc.name, got.Action, tc.want)
			}
		}
	})

	// RetryRateLimited moves a rate-limited attempt on when Retryable
	// holds, within MaxAttempts; without it Safe stops.
	t.Run("RetryRateLimited", func(t *testing.T) {
		p := retry.Safe{RetryRateLimited: true}
		for _, tc := range []struct {
			name       string
			err        error
			idempotent bool
			want       retry.Action
		}{
			{"ByCoordinator", &cqlerr.RateLimitReachedError{RejectedByCoordinator: true}, false, retry.Next},
			{"ByReplicaIdempotent", &cqlerr.RateLimitReachedError{}, true, retry.Next},
			{"ByReplicaNotIdempotent", &cqlerr.RateLimitReachedError{}, false, retry.Stop},
		} {
			a := attempt(tc.err, true, tc.idempotent)
			if got := p.Decide(a); got.Action != tc.want || got.Replay || got.Delay != 0 {
				t.Errorf("%s (%v): %+v, want %v", tc.name, a.ExecutionStatus(), got, tc.want)
			}
			if got := (retry.Safe{}).Decide(a); got.Action != retry.Stop {
				t.Errorf("%s without RetryRateLimited: %v", tc.name, got.Action)
			}
			a.Attempt = 3
			if got := p.Decide(a); got.Action != retry.Stop {
				t.Errorf("%s at MaxAttempts: %v", tc.name, got.Action)
			}
		}
	})
	// On the plan's last route, where Next would stop, Safe retries in place
	// the failures time can clear on the same host, within MaxAttempts, and
	// keeps Next, which the driver stops, for the rest.
	t.Run("LastRoute", func(t *testing.T) {
		p := retry.Safe{RetryRateLimited: true}
		for _, tc := range []struct {
			name       string
			err        error
			sent       bool
			idempotent bool
			want       retry.Action
		}{
			{"Unavailable", &cqlerr.UnavailableError{}, true, false, retry.Same},
			{"Overloaded", cqlerr.NewOtherServerError(cqlerr.CodeOverloaded, ""), true, false, retry.Same},
			{"BareOverloaded", cqlerr.CodeOverloaded, true, false, retry.Same},
			{"RateLimited", &cqlerr.RateLimitReachedError{RejectedByCoordinator: true}, true, false, retry.Same},
			{"PlacementUnknown", cqlerr.ErrPlacementUnknown, false, false, retry.Same},
			{"NoResponseIdempotent", cqlerr.ErrTimeoutNoResponse, true, true, retry.Same},
			{"NoResponseNotIdempotent", cqlerr.ErrTimeoutNoResponse, true, false, retry.Stop},
			{"Bootstrapping", cqlerr.NewOtherServerError(cqlerr.CodeBootstrapping, ""), true, false, retry.Next},
			{"CoordinatorServerError", cqlerr.NewOtherServerError(cqlerr.CodeServer, ""), true, true, retry.Next},
			{"ConnectionLost", cqlerr.ErrConnectionClosed, false, false, retry.Next},
			{"ReadTimeoutNoData", &cqlerr.ReadTimeoutError{Received: 2, BlockFor: 2}, true, false, retry.Same},
			{"Syntax", cqlerr.NewOtherServerError(cqlerr.CodeSyntax, ""), true, true, retry.Stop},
		} {
			a := attempt(tc.err, tc.sent, tc.idempotent)
			a.LastRoute = true
			if got := p.Decide(a); got.Action != tc.want || got.Delay != 0 {
				t.Errorf("%s: %+v, want %v", tc.name, got, tc.want)
			}
			a.Attempt = 3
			if got := p.Decide(a); got.Action != retry.Stop {
				t.Errorf("%s at MaxAttempts: %v", tc.name, got.Action)
			}
		}
		// Unlogged batches that may have applied in part still stop.
		a := attempt(&cqlerr.UnavailableError{}, true, false)
		a.LastRoute, a.Batch = true, cql.Some(cql.UnloggedBatch)
		if got := p.Decide(a); got.Action != retry.Stop {
			t.Errorf("partial batch on the last route: %v", got.Action)
		}
		// Backoff delays an in-place retry after Overloaded as it delays
		// Next.
		a = attempt(cqlerr.NewOtherServerError(cqlerr.CodeOverloaded, ""), true, false)
		a.LastRoute = true
		if got := (retry.Backoff{Min: time.Millisecond, NoJitter: true}).Decide(a); got.Action != retry.Same || got.Delay != time.Millisecond {
			t.Errorf("Backoff on the last route: %+v, want same after 1ms", got)
		}
	})

	// A bare ErrorCode, as a test builds an attempt, is classified as the
	// server error of that code, not as an unknown transient error.
	t.Run("BareCode", func(t *testing.T) {
		for _, tc := range []struct {
			code       cqlerr.ErrorCode
			idempotent bool
			want       retry.Action
		}{
			{cqlerr.CodeOverloaded, false, retry.Next},
			{cqlerr.CodeUnavailable, false, retry.Next},
			{cqlerr.CodeBootstrapping, false, retry.Next},
			{cqlerr.CodeServer, true, retry.Next},
			{cqlerr.CodeServer, false, retry.Stop},
			{cqlerr.CodeWriteTimeout, true, retry.Stop},
			{cqlerr.CodeReadTimeout, true, retry.Stop},
			{cqlerr.CodeSyntax, true, retry.Stop},
		} {
			a := retry.Attempt{Err: tc.code, Attempt: 1, Idempotent: tc.idempotent, Routing: routing.Info{StatementKind: cql.OrdinaryStatement}}
			if got := (retry.Safe{}).Decide(a); got.Action != tc.want {
				t.Errorf("%v (idempotent %v): %v, want %v", tc.code, tc.idempotent, got.Action, tc.want)
			}
		}
	})
	t.Run("MaxAttempts", func(t *testing.T) {
		for _, tc := range []struct{ max, number int }{{0, 3}, {-1, 3}, {1, 1}, {5, 5}} {
			a := retry.Attempt{Err: &cqlerr.UnavailableError{}, Attempt: tc.number - 1}
			if a.Attempt > 0 {
				if got := (retry.Safe{MaxAttempts: tc.max}).Decide(a); got.Action != retry.Next {
					t.Errorf("max %d: attempt %d stopped", tc.max, a.Attempt)
				}
			}
			a.Attempt = tc.number
			if got := (retry.Safe{MaxAttempts: tc.max}).Decide(a); got.Action != retry.Stop {
				t.Errorf("max %d: attempt %d retried", tc.max, a.Attempt)
			}
		}
	})

	// Attempts still in flight count: a speculative attempt running when the
	// first fails already makes two.
	t.Run("MaxAttemptsInFlight", func(t *testing.T) {
		for _, tc := range []struct {
			name                      string
			number, inFlight, started int
			want                      retry.Action
		}{
			{"FirstFailsSecondRunning", 1, 1, 2, retry.Stop},
			{"FirstFailsSecondRunningNoStarted", 1, 1, 0, retry.Stop},
			{"FirstFailsAlone", 1, 0, 1, retry.Next},
			// Attempts 1 to 3 started; 3 failed first and 2 last, after 1:
			// three attempts ran though the failed one is the second.
			{"OutOfOrder", 2, 0, 3, retry.Stop},
			// A retry scheduled with a delay counts.
			{"ScheduledRetry", 1, 0, 2, retry.Stop},
		} {
			a := retry.Attempt{Err: &cqlerr.UnavailableError{}, Attempt: tc.number, InFlight: tc.inFlight, AttemptsStarted: tc.started}
			if got := (retry.Safe{MaxAttempts: 2}).Decide(a); got.Action != tc.want {
				t.Errorf("%s: %v, want %v", tc.name, got.Action, tc.want)
			}
		}
	})
}

func TestSpeculationPolicyFunc(t *testing.T) {
	var policy retry.SpeculationPolicy = retry.SpeculationPolicyFunc(func(s retry.Speculation) (time.Duration, bool) {
		return time.Duration(s.AttemptsStarted) * time.Millisecond, s.AttemptsStarted < 2
	})
	if d, ok := policy.Delay(retry.Speculation{AttemptsStarted: 1}); d != time.Millisecond || !ok {
		t.Fatalf("Delay(1) = %v, %v", d, ok)
	}
	if _, ok := policy.Delay(retry.Speculation{AttemptsStarted: 2}); ok {
		t.Fatal("Delay(2) started another attempt")
	}
}

// codeError is an error of another package that matches a server error code
// through errors.Is, as the driver's server errors do.
type codeError struct{ code cqlerr.ErrorCode }

func (e codeError) Error() string        { return e.code.Error() }
func (e codeError) Is(target error) bool { return target == e.code }
