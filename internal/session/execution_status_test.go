// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"encoding/binary"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/internal/binding"
	"github.com/scylladb/gocql/v2/internal/cqltype"
	frm "github.com/scylladb/gocql/v2/internal/frame"
	"github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/retry"
)

// serverError is a server ERROR response with a code-specific body.
func serverError(t *testing.T, stream int, code cqlerr.ErrorCode, body []byte) []byte {
	t.Helper()
	b := binary.BigEndian.AppendUint32(nil, uint32(code))
	b = binary.BigEndian.AppendUint16(b, 4)
	b = append(b, "test"...)
	response := typedTestResponse(t, 4, stream, append(b, body...))
	response[4] = 0 // OpError
	return response
}

// tracedServerError is serverError carrying the CQL trace session id.
func tracedServerError(t *testing.T, stream int, code cqlerr.ErrorCode, body []byte, id cql.UUID) []byte {
	t.Helper()
	b := append([]byte{}, id[:]...)
	b = binary.BigEndian.AppendUint32(b, uint32(code))
	b = binary.BigEndian.AppendUint16(b, 4)
	b = append(b, "test"...)
	response := typedTestResponse(t, 4, stream, append(b, body...))
	response[1] = frm.FlagTracing
	response[4] = 0 // OpError
	return response
}

func unavailableBody() []byte {
	b := binary.BigEndian.AppendUint16(nil, 4) // QUORUM
	b = binary.BigEndian.AppendUint32(b, 2)
	return binary.BigEndian.AppendUint32(b, 1)
}

func writeTimeoutBody(received int, writeType string) []byte {
	b := binary.BigEndian.AppendUint16(nil, 4)
	b = binary.BigEndian.AppendUint32(b, uint32(received))
	b = binary.BigEndian.AppendUint32(b, 2)
	b = binary.BigEndian.AppendUint16(b, uint16(len(writeType)))
	return append(b, writeType...)
}

// recordingRetry retries on the same host until attempt limit and records
// the status the driver reported for each failed attempt.
type recordingRetry struct {
	mu     sync.Mutex
	limit  int
	status []cqlerr.ExecutionStatus
}

func (p *recordingRetry) Decide(a retry.Attempt) retry.Decision {
	p.mu.Lock()
	p.status = append(p.status, a.ExecutionStatus)
	p.mu.Unlock()
	if a.Attempt >= p.limit {
		return retry.Decision{}
	}
	return retry.Decision{Action: retry.Same}
}

// neverSpeculate routes a request through the general execution path without
// launching speculative attempts.
type neverSpeculate struct{}

func (neverSpeculate) Delay(retry.Speculation) (time.Duration, bool) { return 0, false }

func TestExecutionStatusAggregation(t *testing.T) {
	t.Run("Direct", func(t *testing.T) { testExecutionStatusAggregation(t, false) })
	t.Run("General", func(t *testing.T) { testExecutionStatusAggregation(t, true) })
}

func testExecutionStatusAggregation(t *testing.T, general bool) {
	run := func(t *testing.T, ctx context.Context, policy retry.Policy, responses func(attempt, stream int) []byte, attempts int) error {
		t.Helper()
		s, conns, peers := runtimeTestSession(t, 1)
		profile := settings.InternalDefaultProfile()
		profile.Retry = policy
		if general {
			profile.Speculation = neverSpeculate{}
		}
		go func() {
			for attempt := 0; attempt < attempts; attempt++ {
				stream := typedTestReadRequest(t, conns[0], peers[0])
				response := responses(attempt, stream)
				if response == nil {
					continue // leave the attempt in flight
				}
				if _, err := peers[0].Write(response); err != nil {
					return
				}
			}
		}()
		bound := runtimeQuery(t)
		defer bound.Close()
		page, err := RunPage(ctx, s, bound, cql.StartPage(), 0, testOptions(Options{Profile: new(profile)}))
		if page != nil {
			page.Close()
		}
		if err == nil {
			t.Fatal("request succeeded")
		}
		return err
	}
	requestError := func(t *testing.T, err error) *cqlerr.ExecutionError {
		t.Helper()
		failure, ok := errors.AsType[*cqlerr.ExecutionError](err)
		if !ok {
			t.Fatalf("not an ExecutionError: %v", err)
		}
		if got := cqlerr.ExecutionStatusOf(err); got != failure.ExecutionStatus() {
			t.Fatalf("ExecutionStatusOf %v, ExecutionError %v", got, failure.ExecutionStatus())
		}
		return failure
	}

	t.Run("RejectedEveryAttempt", func(t *testing.T) {
		policy := &recordingRetry{limit: 3}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err := run(t, ctx, policy, func(_, stream int) []byte {
			return serverError(t, stream, cqlerr.CodeUnavailable, unavailableBody())
		}, 3)
		if got := requestError(t, err).ExecutionStatus(); got != cqlerr.NotExecuted {
			t.Fatalf("status %v: %v", got, err)
		}
		for i, status := range policy.status {
			if status != cqlerr.NotExecuted {
				t.Fatalf("attempt %d reported %v", i+1, status)
			}
		}
	})

	t.Run("WorstAttemptWins", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err := run(t, ctx, &recordingRetry{limit: 2}, func(attempt, stream int) []byte {
			if attempt == 0 {
				return serverError(t, stream, cqlerr.CodeWriteTimeout, writeTimeoutBody(0, "SIMPLE"))
			}
			return serverError(t, stream, cqlerr.CodeUnavailable, unavailableBody())
		}, 2)
		if got := requestError(t, err).ExecutionStatus(); got != cqlerr.MaybeExecuted {
			t.Fatalf("status %v: %v", got, err)
		}
		if _, ok := errors.AsType[*cqlerr.UnavailableError](err); !ok {
			t.Fatalf("last server error lost: %v", err)
		}
		failure := requestError(t, err)
		if len(failure.Attempts) != 2 || failure.Attempts[0].ExecutionStatus != cqlerr.MaybeExecuted || failure.Attempts[1].ExecutionStatus != cqlerr.NotExecuted || failure.Attempts[0].Target.HostID == (cqlerr.AttemptFailure{}).Target.HostID {
			t.Fatalf("attempt history %+v", failure.Attempts)
		}
	})

	t.Run("TracedAttemptsKeepTraceIDs", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		ids := []cql.UUID{{15: 1}, {15: 2}}
		err := run(t, ctx, &recordingRetry{limit: 2}, func(attempt, stream int) []byte {
			return tracedServerError(t, stream, cqlerr.CodeUnavailable, unavailableBody(), ids[attempt])
		}, 2)
		failure := requestError(t, err)
		if len(failure.Attempts) != 2 {
			t.Fatalf("attempt history %+v", failure.Attempts)
		}
		for i, attempt := range failure.Attempts {
			if !attempt.CQLTraceID.Set || attempt.CQLTraceID.Value != ids[i] {
				t.Fatalf("attempt %d trace = %+v, want %v", i+1, attempt.CQLTraceID, ids[i])
			}
		}
		traces := failure.Result.CQLTraces()
		if len(traces) != len(ids) {
			t.Fatalf("result traces = %+v, want IDs %v", traces, ids)
		}
		for i, trace := range traces {
			if trace.ID != ids[i] || trace.Attempt != i+1 || !trace.Failed || trace.HostID != failure.Attempts[i].Target.HostID {
				t.Fatalf("result trace %d = %+v, want ID %v of failed attempt %d", i, trace, ids[i], i+1)
			}
		}
	})

	t.Run("PartialWrite", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err := run(t, ctx, &recordingRetry{limit: 1}, func(_, stream int) []byte {
			return serverError(t, stream, cqlerr.CodeWriteTimeout, writeTimeoutBody(1, "SIMPLE"))
		}, 1)
		if got := requestError(t, err).ExecutionStatus(); got != cqlerr.PartiallyExecuted {
			t.Fatalf("status %v: %v", got, err)
		}
	})

	t.Run("CancelledInFlightKeepsCause", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		sent := make(chan struct{})
		err := run(t, ctx, &recordingRetry{limit: 3}, func(attempt, stream int) []byte {
			if attempt == 0 {
				return serverError(t, stream, cqlerr.CodeOverloaded, nil)
			}
			close(sent)
			go cancel()
			return nil
		}, 2)
		<-sent
		if got := requestError(t, err).ExecutionStatus(); got != cqlerr.MaybeExecuted {
			t.Fatalf("status %v: %v", got, err)
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancellation lost: %v", err)
		}
		// The earlier server error is in Attempts, not in the error's
		// tree: KindOf and errors.As agree on the cause.
		failure := requestError(t, err)
		if len(failure.Attempts) == 0 || !errors.Is(failure.Attempts[0].Err, cqlerr.CodeOverloaded) {
			t.Fatalf("earlier server error lost: %v", err)
		}
		if _, ok := errors.AsType[cqlerr.ServerError](err); ok {
			t.Fatalf("errors.As found an earlier attempt's server error: %v", err)
		}
	})
}

func TestExecutionStatusBeforeAttempt(t *testing.T) {
	for _, general := range []bool{false, true} {
		s, _, _ := runtimeTestSession(t, 1)
		profile := settings.InternalDefaultProfile()
		if general {
			profile.Speculation = neverSpeculate{}
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		bound := runtimeQuery(t)
		page, err := RunPage(ctx, s, bound, cql.StartPage(), 0, testOptions(Options{Profile: new(profile)}))
		if page != nil {
			page.Close()
		}
		bound.Close()
		if err == nil {
			t.Fatal("cancelled request succeeded")
		}
		if got := cqlerr.ExecutionStatusOf(err); got != cqlerr.NotExecuted {
			t.Errorf("general=%t: status %v: %v (%T)", general, got, err, err)
		}
	}
}

// TestExecutionStatusRefused checks that a request refused before it was
// sent, for an invalid argument or a closed session, reports NotExecuted and
// keeps the reason reachable.
func TestExecutionStatusRefused(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		run  func(t *testing.T) error
		want error
	}{
		{"NegativePageSize", func(t *testing.T) error {
			s, _, _ := runtimeTestSession(t, 1)
			bound := runtimeQuery(t)
			defer bound.Close()
			_, err := RunPage(ctx, s, bound, cql.StartPage(), -1, CompiledOptions{})
			return err
		}, nil},
		{"CompletedPage", func(t *testing.T) error {
			s, _, _ := runtimeTestSession(t, 1)
			bound := runtimeQuery(t)
			defer bound.Close()
			_, err := RunPage(ctx, s, bound, cqltype.CompletePageState(), 0, CompiledOptions{})
			return err
		}, cqlerr.ErrPagingComplete},
		{"EmptyBatch", func(t *testing.T) error {
			s, _, _ := runtimeTestSession(t, 1)
			_, err := InternalWrapSession(s).ExecBatch(ctx, &Batch{}, CompiledOptions{})
			return err
		}, nil},
		{"OrdinaryConditionalBatch", func(t *testing.T) error {
			s, _, _ := runtimeTestSession(t, 1)
			var batch Batch
			if err := InternalAddBound(&batch, s, runtimeQuery(t)); err != nil {
				t.Fatal(err)
			}
			_, err := InternalWrapSession(s).RunConditionalBatch(ctx, &batch, cql.CASRows[cql.EmptyRow](cql.Row[cql.EmptyRow]()), CompiledOptions{})
			return err
		}, nil},
		{"ClosedPreparedQuery", func(t *testing.T) error {
			s, _, peers := runtimeTestSession(t, 1)
			p := oneShotPrepare(t, s, peers[0], make(chan oneShotRequest, 1))
			s.Close()
			_, err := p.Exec(ctx, 1, CompiledOptions{})
			return err
		}, cqlerr.ErrClosed},
		{"NilEachCallback", func(t *testing.T) error {
			s, _, peers := runtimeTestSession(t, 1)
			p := oneShotPrepare(t, s, peers[0], make(chan oneShotRequest, 1))
			var dst []byte
			_, err := p.Each(ctx, 1, &dst, nil, CompiledOptions{})
			return err
		}, nil},
		{"UnpreparedTwoOptions", func(t *testing.T) error {
			s, _, _ := runtimeTestSession(t, 1)
			_, err := InternalWrapSession(s).UnpreparedExec(ctx, binding.Statement[cql.EmptyRow, cql.EmptyRow]{Kind: cql.OrdinaryStatement, CQL: "DELETE FROM ks.tbl", Params: cql.NoParams}, cql.EmptyRow{}, CompiledOptions{}, CompiledOptions{})
			return err
		}, nil},
		{"ClosedSession", func(t *testing.T) error {
			s, _, _ := runtimeTestSession(t, 1)
			s.Close()
			bound := runtimeQuery(t)
			defer bound.Close()
			_, err := Exec(ctx, s, bound, CompiledOptions{})
			return err
		}, cqlerr.ErrClosed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.run(t)
			if err == nil {
				t.Fatal("refused request succeeded")
			}
			if got := cqlerr.ExecutionStatusOf(err); got != cqlerr.NotExecuted {
				t.Errorf("status %v: %v (%T)", got, err, err)
			}
			if tc.want != nil && !errors.Is(err, tc.want) {
				t.Errorf("reason lost: %v", err)
			}
			if tc.want == nil {
				if _, ok := errors.AsType[*cql.ValidationError](err); !ok {
					t.Errorf("validation error lost: %v", err)
				}
			}
		})
	}
}
