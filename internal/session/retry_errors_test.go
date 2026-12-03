// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/retry"
)

// runUnavailable runs one read whose first attempt the node answers with
// Unavailable, under profile, and returns its error.
func runUnavailable(t *testing.T, profile settings.Profile, timeout time.Duration) error {
	t.Helper()
	return runServerError(t, profile, timeout, cqlerr.CodeUnavailable, unavailableBody())
}

// runServerError runs one read whose first attempt the node answers with a
// server error of code and body, under profile, and returns its error.
func runServerError(t *testing.T, profile settings.Profile, timeout time.Duration, code cqlerr.ErrorCode, body []byte) error {
	t.Helper()
	s, conns, peers := runtimeTestSession(t, 1)
	profile.ExecutionTimeout = timeout
	go func() {
		stream := typedTestReadRequest(t, conns[0], peers[0])
		_, _ = peers[0].Write(serverError(t, stream, code, body))
	}()
	bound := runtimeQuery(t)
	defer bound.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	page, err := RunPage(ctx, s, bound, cql.PageState{}, 0, testOptions(withProfile(Options{}, new(profile))))
	if page != nil {
		page.Close()
	}
	return err
}

// TestInvalidRetryDecisionIsInvalid checks that a decision the driver
// cannot carry out fails the request with a cql.ValidationError that does
// not wrap the attempt's error: KindOf reports KindInvalid and Retryable
// false whatever the attempt failed with, while cqlerr.AttemptIs still finds
// the attempt's error in ExecutionError.Attempts.
func TestInvalidRetryDecisionIsInvalid(t *testing.T) {
	for _, general := range []bool{false, true} {
		for name, decision := range map[string]retry.Decision{
			"Action":      {Action: retry.Action(3)},
			"Consistency": {Action: retry.Same, Consistency: cql.Some(cql.Consistency(0xff))},
			"Delay":       {Action: retry.Same, Delay: -time.Second},
		} {
			for _, failure := range []struct {
				body []byte
				code cqlerr.ErrorCode
			}{{unavailableBody(), cqlerr.CodeUnavailable}, {nil, cqlerr.CodeOverloaded}} {
				t.Run(map[bool]string{false: "Direct/", true: "General/"}[general]+name+"/"+failure.code.Error(), func(t *testing.T) {
					profile := settings.InternalDefaultProfile()
					profile.Retry = retry.PolicyFunc(func(retry.Attempt) retry.Decision { return decision })
					if general {
						profile.Speculation = neverSpeculate{}
					}
					err := runServerError(t, profile, 0, failure.code, failure.body)
					if _, ok := errors.AsType[*cql.ValidationError](err); !ok {
						t.Fatalf("err = %v; want a validation error", err)
					}
					if errors.Is(err, failure.code) {
						t.Fatalf("err = %v wraps the attempt's error", err)
					}
					if !cqlerr.AttemptIs(err, failure.code) {
						t.Fatalf("err = %v; AttemptIs lost the attempt's error", err)
					}
					if kind := cqlerr.KindOf(err); kind != cqlerr.KindInvalid || cqlerr.Retryable(err) {
						t.Fatalf("KindOf = %v, Retryable = %v; want invalid, not retryable", kind, cqlerr.Retryable(err))
					}
				})
			}
		}
	}
}

// TestCheckDecisionIgnoresAttemptKind checks that the error of an invalid
// decision classifies as KindInvalid, not retryable, whatever the attempt
// failed with, and names the attempt's error in its message.
func TestCheckDecisionIgnoresAttemptKind(t *testing.T) {
	for _, attemptErr := range []error{
		cqlerr.NewOtherServerError(cqlerr.CodeOverloaded, "busy"),
		&cqlerr.UnavailableError{},
		&cqlerr.WriteTimeoutError{WriteType: cqlerr.WriteTypeSimple},
		cqlerr.ErrTimeoutNoResponse,
		cqlerr.ErrConnectionClosed,
		cqlerr.ErrPlacementUnknown,
	} {
		for _, decision := range []retry.Decision{
			{Action: retry.Action(3)},
			{Action: retry.Next, Consistency: cql.Some(cql.Consistency(0xff))},
			{Action: retry.Next, Delay: -time.Second},
		} {
			err := checkDecision(decision, attemptErr)
			if _, ok := errors.AsType[*cql.ValidationError](err); !ok {
				t.Fatalf("%+v after %v: err = %v; want a validation error", decision, attemptErr, err)
			}
			if kind := cqlerr.KindOf(err); kind != cqlerr.KindInvalid || cqlerr.Retryable(err) {
				t.Errorf("%+v after %v: KindOf = %v, Retryable = %v", decision, attemptErr, kind, cqlerr.Retryable(err))
			}
			if errors.Is(err, attemptErr) {
				t.Errorf("%+v after %v: err wraps the attempt's error", decision, attemptErr)
			}
			if !strings.Contains(err.Error(), attemptErr.Error()) {
				t.Errorf("%+v after %v: message %q does not name the attempt's error", decision, attemptErr, err)
			}
		}
	}
}

// TestAttemptAsAfterTimeout checks that a request whose ExecutionTimeout runs out
// while a retry waits after Unavailable reports ErrRequestTimeout, and that
// cqlerr.AttemptAs still finds the Unavailable, which errors.As does not.
func TestAttemptAsAfterTimeout(t *testing.T) {
	for _, general := range []bool{false, true} {
		t.Run(map[bool]string{false: "Direct", true: "General"}[general], func(t *testing.T) {
			profile := settings.InternalDefaultProfile()
			profile.Retry = retry.PolicyFunc(func(retry.Attempt) retry.Decision {
				return retry.Decision{Action: retry.Same, Delay: time.Hour, Replay: true}
			})
			if general {
				profile.Speculation = neverSpeculate{}
			}
			err := runUnavailable(t, profile, 50*time.Millisecond)
			if !errors.Is(err, cqlerr.ErrRequestTimeout) || cqlerr.KindOf(err) != cqlerr.KindTimeout {
				t.Fatalf("err = %v (%v); want the request timeout", err, cqlerr.KindOf(err))
			}
			if _, ok := errors.AsType[*cqlerr.UnavailableError](err); ok {
				t.Fatal("errors.As found an earlier attempt's error")
			}
			unavailable, ok := cqlerr.AttemptAs[*cqlerr.UnavailableError](err)
			if !ok || unavailable == nil {
				t.Fatalf("AttemptAs missed the Unavailable of %v", err)
			}
		})
	}
}

// TestRetryAttemptDescribesFailure checks the fields a retry policy reads
// besides the error: where the attempt went, the table and the time since
// the page's first attempt.
func TestRetryAttemptDescribesFailure(t *testing.T) {
	for _, general := range []bool{false, true} {
		t.Run(map[bool]string{false: "Direct", true: "General"}[general], func(t *testing.T) {
			var mu sync.Mutex
			var seen []retry.Attempt
			profile := settings.InternalDefaultProfile()
			profile.Retry = retry.PolicyFunc(func(a retry.Attempt) retry.Decision {
				mu.Lock()
				seen = append(seen, a)
				mu.Unlock()
				return retry.Decision{}
			})
			if general {
				profile.Speculation = neverSpeculate{}
			}
			err := runUnavailable(t, profile, 0)
			if _, ok := errors.AsType[*cqlerr.UnavailableError](err); !ok {
				t.Fatalf("err = %v", err)
			}
			mu.Lock()
			defer mu.Unlock()
			if len(seen) != 1 {
				t.Fatalf("Decide called %d times", len(seen))
			}
			a := seen[0]
			if a.HostID.IsZero() || a.Attempt != 1 || a.Elapsed <= 0 || a.Context == nil || a.Speculative || a.InFlight != 0 {
				t.Fatalf("Attempt = %+v", a)
			}
			failure, ok := errors.AsType[*cqlerr.ExecutionError](err)
			if !ok || failure.StatementKind != cql.OrdinaryStatement {
				t.Fatalf("err = %#v; want the statement kind recorded", err)
			}
			if general && failure.Result.SpeculationSkipped != cql.SpeculationSkippedNotIdempotent {
				t.Fatalf("SpeculationSkipped = %v, want not idempotent", failure.Result.SpeculationSkipped)
			}
			if !general && failure.Result.SpeculationSkipped != cql.SpeculationNotSkipped {
				t.Fatalf("SpeculationSkipped = %v without a policy", failure.Result.SpeculationSkipped)
			}
		})
	}
}

// TestSerialReadReportsOrdinaryKind checks that a SERIAL or LOCAL_SERIAL
// read, routed as a conditional statement, reports its own kind to the
// retry policy and in its ExecutionError, so ConditionalUnknown does not
// call a failed read an LWT that may have applied.
func TestSerialReadReportsOrdinaryKind(t *testing.T) {
	for _, consistency := range []cql.Consistency{cql.ConsistencySerial, cql.ConsistencyLocalSerial} {
		t.Run(consistency.String(), func(t *testing.T) {
			var mu sync.Mutex
			var seen []retry.Attempt
			profile := settings.InternalDefaultProfile()
			profile.Consistency = consistency
			profile.Retry = retry.PolicyFunc(func(a retry.Attempt) retry.Decision {
				mu.Lock()
				seen = append(seen, a)
				mu.Unlock()
				return retry.Decision{}
			})
			err := runUnavailable(t, profile, 0)
			if _, ok := errors.AsType[*cqlerr.UnavailableError](err); !ok {
				t.Fatalf("err = %v", err)
			}
			mu.Lock()
			defer mu.Unlock()
			if len(seen) != 1 || seen[0].Routing.StatementKind != cql.OrdinaryStatement {
				t.Fatalf("attempts = %+v; want one of an ordinary statement", seen)
			}
			failure, ok := errors.AsType[*cqlerr.ExecutionError](err)
			if !ok || failure.StatementKind != cql.OrdinaryStatement {
				t.Fatalf("err = %#v; want an ordinary statement", err)
			}
			if cqlerr.ConditionalUnknown(err) {
				t.Fatal("ConditionalUnknown reports a SERIAL read")
			}
		})
	}
}
