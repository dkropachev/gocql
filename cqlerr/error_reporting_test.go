// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cqlerr

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
)

// foreignError is an error of another package that reports its Kind.
type foreignError struct{ kind Kind }

func (e foreignError) Error() string { return "foreign " + e.kind.String() }
func (e foreignError) Kind() Kind    { return e.kind }

// TestForeignKind checks that KindOf reports the Kind of an error of another
// package for every kind, alone, wrapped, and beside a driver error of lower
// rank.
func TestForeignKind(t *testing.T) {
	t.Parallel()
	for k := KindTimeout; k <= KindServer; k++ {
		foreign := foreignError{k}
		if got := KindOf(foreign); got != k {
			t.Errorf("KindOf(%v) = %v", foreign, got)
		}
		if got := KindOf(fmt.Errorf("wrapped: %w", foreign)); got != k {
			t.Errorf("KindOf(wrapped %v) = %v", foreign, got)
		}
		// The connection the driver closed because of it ranks lower.
		if got := KindOf(errors.Join(ErrConnectionClosed, foreign)); k != KindConnection && got != k {
			t.Errorf("KindOf(closed connection, %v) = %v", foreign, got)
		}
	}
	if got := KindOf(foreignError{KindUnknown}); got != KindUnknown {
		t.Errorf("KindOf(unknown) = %v", got)
	}
	if got := KindOf(errors.Join(foreignError{KindUnknown}, ErrNoConnections)); got != KindConnection {
		t.Errorf("KindOf(unknown, ErrNoConnections) = %v, want connection", got)
	}
	// A cancellation still wins over a foreign server-like kind.
	if got := KindOf(errors.Join(foreignError{KindOverloaded}, context.Canceled)); got != KindCanceled {
		t.Errorf("KindOf(overloaded, canceled) = %v", got)
	}
}

// TestWrapperKind checks that a wrapper's Kind agrees with KindOf.
func TestWrapperKind(t *testing.T) {
	t.Parallel()
	causes := []error{
		nil,
		errors.New("unclassified"),
		ErrTimeoutNoResponse,
		ErrRequestTimeout,
		context.DeadlineExceeded,
		context.Canceled,
		NewOtherServerError(CodeBadCredentials, "bad"),
		NewOtherServerError(CodeOverloaded, ""),
		&UnavailableError{},
		&cql.ValidationError{Field: "f", Err: errors.New("bad")},
		foreignError{KindRateLimited},
		io.EOF,
		&timeoutNetError{},
	}
	var wrappers []interface {
		error
		Kind() Kind
	}
	for _, a := range causes {
		for _, b := range causes {
			var hosts []HostFailure
			var errs []error
			for _, c := range []error{a, b} {
				if c != nil {
					hosts = append(hosts, HostFailure{Address: "h", Err: c})
					errs = append(errs, c)
				}
			}
			wrappers = append(wrappers,
				&ConnectError{Stage: StageControlConnection, Hosts: hosts},
				&PartialRefreshError{Topology: a, ClientRoutes: b},
			)
		}
	}
	for _, w := range wrappers {
		if w.Kind() != KindOf(w) {
			t.Errorf("%T %v: Kind() = %v, KindOf = %v", w, w, w.Kind(), KindOf(w))
		}
		if w.Kind() == KindUnknown {
			t.Errorf("%T %v: Kind() is unknown", w, w)
		}
	}
	for _, c := range causes {
		for _, applied := range []bool{false, true} {
			agreement := &SchemaAgreementError{Err: c, Applied: applied}
			if agreement.Kind() != KindOf(agreement) {
				t.Errorf("SchemaAgreementError{Err: %v}: Kind() = %v, KindOf = %v", c, agreement.Kind(), KindOf(agreement))
			}
			if wrapped := fmt.Errorf("wrapped: %w", agreement); agreement.Kind() != KindOf(wrapped) {
				t.Errorf("wrapped SchemaAgreementError{Err: %v}: Kind() = %v, KindOf = %v", c, agreement.Kind(), KindOf(wrapped))
			}
		}
	}
	if got := (&ConnectError{Hosts: []HostFailure{{Err: NewOtherServerError(CodeBadCredentials, "")}}}).Kind(); got != KindUnauthorized {
		t.Errorf("ConnectError with rejected credentials: Kind() = %v", got)
	}
}

type timeoutNetError struct{}

func (*timeoutNetError) Error() string   { return "i/o timeout" }
func (*timeoutNetError) Timeout() bool   { return true }
func (*timeoutNetError) Temporary() bool { return true }

func TestFinalAttempt(t *testing.T) {
	t.Parallel()
	overloaded := NewOtherServerError(CodeOverloaded, "busy")
	unavailable := &UnavailableError{Consistency: cql.ConsistencyQuorum, Required: 3, Alive: 1}
	attempts := []AttemptFailure{
		{Err: unavailable, Address: "a:9042", Attempt: 1, ExecutionStatus: NotExecuted, Latency: time.Millisecond},
		{Err: overloaded, Address: "b:9042", Attempt: 2, ExecutionStatus: NotExecuted, Speculative: true},
	}
	e := NewExecutionError(overloaded, NotExecuted, attempts...)
	if final, ok := e.FinalAttempt(); !ok || final.Address != "b:9042" || !final.Speculative {
		t.Fatalf("FinalAttempt() = %+v, %v", final, ok)
	}
	if final, ok := FinalAttemptOf(fmt.Errorf("op: %w", e)); !ok || final.Address != "b:9042" {
		t.Fatalf("FinalAttemptOf(wrapped) = %+v, %v", final, ok)
	}
	if _, ok := FinalAttemptOf(overloaded); ok {
		t.Fatal("FinalAttemptOf of an error without an ExecutionError reports an attempt")
	}
	if got := e.Error(); !strings.HasPrefix(got, "gocql: request: #2 b:9042: overloaded: busy; earlier attempts: #1 a:9042: unavailable (QUORUM: 1 of 3 alive)") {
		t.Fatalf("Error() = %q", got)
	}

	// The caller's cancellation, with the attempt it stopped waiting for.
	abandoned := append(attempts[:1:1], AttemptFailure{Err: context.Canceled, Address: "b:9042", Attempt: 2})
	canceled := NewExecutionError(context.Canceled, MaybeExecuted, abandoned...)
	if _, ok := canceled.FinalAttempt(); ok {
		t.Fatal("FinalAttempt() of a canceled request reports an attempt")
	}
	if got := canceled.Error(); strings.Contains(got, "#2 b:9042: context canceled (maybe") || !strings.HasPrefix(got, "gocql: request: context canceled") {
		t.Fatalf("Error() blames the in-flight attempt: %q", got)
	}
	timedOut := NewExecutionError(ErrRequestTimeout, MaybeExecuted, AttemptFailure{Err: ErrRequestTimeout, Address: "b:9042", Attempt: 1})
	if _, ok := timedOut.FinalAttempt(); ok {
		t.Fatal("FinalAttempt() of a timed out request reports an attempt")
	}
	if _, ok := NewExecutionError(ErrNoConnections, NotExecuted).FinalAttempt(); ok {
		t.Fatal("FinalAttempt() of a request that sent nothing reports an attempt")
	}

	found, attempt, ok := AttemptFailureAs[*UnavailableError](fmt.Errorf("wrapped: %w", e))
	if !ok || found != unavailable || attempt.Address != "a:9042" || attempt.Latency != time.Millisecond {
		t.Fatalf("AttemptFailureAs = %v, %+v, %v", found, attempt, ok)
	}
	if _, _, ok := AttemptFailureAs[*ReadTimeoutError](e); ok {
		t.Fatal("AttemptFailureAs found a missing type")
	}
	if _, _, ok := AttemptFailureAs[*UnavailableError](unavailable); ok {
		t.Fatal("AttemptFailureAs found an attempt without an ExecutionError")
	}
}

func TestAttemptFailureCQLTraceSpeculative(t *testing.T) {
	t.Parallel()
	id := cql.UUID{1}
	ref, ok := AttemptFailure{Attempt: 2, Speculative: true, CQLTraceID: cql.Option[cql.UUID]{Value: id, Set: true}}.CQLTrace()
	if !ok || !ref.Speculative || !ref.Failed || ref.ID != id || ref.Attempt != 2 {
		t.Fatalf("CQLTrace() = %+v, %v", ref, ok)
	}
}

func TestExecutionErrorStatusFromAttempts(t *testing.T) {
	t.Parallel()
	if got := (&ExecutionError{}).ExecutionStatus(); got != MaybeExecuted {
		t.Fatalf("zero ExecutionError: %v", got)
	}
	literal := &ExecutionError{Err: ErrNoConnections, Attempts: []AttemptFailure{{ExecutionStatus: NotExecuted}, {ExecutionStatus: NotExecuted}}}
	if got := literal.ExecutionStatus(); got != NotExecuted {
		t.Fatalf("literal with unsent attempts: %v", got)
	}
	literal.Attempts = append(literal.Attempts, AttemptFailure{ExecutionStatus: PartiallyExecuted}, AttemptFailure{ExecutionStatus: MaybeExecuted})
	if got := literal.ExecutionStatus(); got != PartiallyExecuted {
		t.Fatalf("literal with a partial attempt: %v", got)
	}
	if got := NewExecutionError(ErrNoConnections, NotExecuted, AttemptFailure{ExecutionStatus: MaybeExecuted}).ExecutionStatus(); got != NotExecuted {
		t.Fatalf("explicit status overridden: %v", got)
	}
}

func TestServerErrorFieldText(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		err  error
		want string
	}{
		{&UnavailableError{Consistency: cql.ConsistencyQuorum, Required: 3, Alive: 1}, "unavailable (QUORUM: 1 of 3 alive)"},
		{&ReadTimeoutError{Consistency: cql.ConsistencyQuorum, Received: 1, BlockFor: 2}, "read timeout (QUORUM: 1 of 2 responses, data not present)"},
		{&WriteTimeoutError{Consistency: cql.ConsistencyOne, BlockFor: 1, WriteType: WriteTypeSimple}, "write timeout (ONE: 0 of 1 acknowledged, SIMPLE)"},
		{&ReadFailureError{Consistency: cql.ConsistencyAll, Received: 1, BlockFor: 3, NumFailures: 2, DataPresent: true}, "read failure (ALL: 1 of 3 responses, 2 failed, data present)"},
		{&WriteFailureError{Consistency: cql.ConsistencyQuorum, Received: 1, BlockFor: 2, NumFailures: 1, WriteType: WriteTypeBatch}, "write failure (QUORUM: 1 of 2 acknowledged, 1 failed, BATCH)"},
		{&CASWriteUnknownError{Consistency: cql.ConsistencySerial, Received: 1, BlockFor: 2}, "CAS write unknown (SERIAL: 1 of 2 acknowledged)"},
		{&AlreadyExistsError{Keyspace: "ks", Table: "t"}, "already exists (ks.t)"},
		{&FunctionFailureError{Keyspace: "ks", Function: "f", ArgumentTypes: []string{"int", "text"}}, "function failure (ks.f(int, text))"},
		{&RateLimitReachedError{OpType: OpTypeWrite, RejectedByCoordinator: true}, "rate limit reached (write, rejected by coordinator)"},
		{WithServerMessage(&UnavailableError{Consistency: cql.ConsistencyQuorum}, "Cannot achieve consistency"), "unavailable: Cannot achieve consistency"},
	} {
		if got := tc.err.Error(); got != tc.want {
			t.Errorf("%T: Error() = %q, want %q", tc.err, got, tc.want)
		}
	}
}

func TestNestedPrefix(t *testing.T) {
	t.Parallel()
	connect := &ConnectError{Stage: StageConnectionPools, Hosts: []HostFailure{{Address: "h:9042", Err: ErrTimeoutNoResponse}}}
	if got := connect.Error(); strings.Count(got, "gocql: ") != 1 || !strings.HasSuffix(got, "during connection pools: h:9042: no response from server within timeout") {
		t.Fatalf("ConnectError: %q", got)
	}
	partial := &PartialRefreshError{Topology: ErrNoControl}
	if got := partial.Error(); strings.Count(got, "gocql: ") != 1 {
		t.Fatalf("PartialRefreshError: %q", got)
	}
	attempt := AttemptFailure{Err: ErrNoStreams, Address: "h", Attempt: 1}
	if got := attempt.String(); got != "#1 h: no streams available on connection" {
		t.Fatalf("AttemptFailure: %q", got)
	}
}

func TestMissingSchemaServerErrors(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		code    ErrorCode
		message string
		want    error
	}{
		{CodeInvalid, "unconfigured table t", ErrNoTable},
		{CodeInvalid, "unconfigured columnfamily t", ErrNoTable},
		{CodeInvalid, "Keyspace ks does not exist", ErrNoKeyspace},
		{CodeInvalid, "Keyspace 'ks' does not exist", ErrNoKeyspace},
		{CodeInvalid, "Can't find a column family t in keyspace ks", ErrNoTable},
		{CodeInvalid, "Can't find a keyspace ks", ErrNoKeyspace},
		{CodeConfig, "Cannot drop non existing table 't' in keyspace 'ks'.", ErrNoTable},
		{CodeConfig, "Cannot drop non existing keyspace 'ks'.", ErrNoKeyspace},
		{CodeInvalid, "Table 'ks.t' doesn't exist", ErrNoTable},
		{CodeInvalid, "Keyspace 'ks' doesn't exist", ErrNoKeyspace},
		{CodeInvalid, "Undefined column name x", nil},
		{CodeSyntax, "unconfigured table t", nil},
		{CodeServer, "Keyspace ks does not exist", nil},
	} {
		err := NewOtherServerError(tc.code, tc.message)
		for _, sentinel := range []error{ErrNoKeyspace, ErrNoTable} {
			if got := errors.Is(err, sentinel); got != (sentinel == tc.want) {
				t.Errorf("%v %q: errors.Is(%v) = %v", tc.code, tc.message, sentinel, got)
			}
		}
		if !errors.Is(err, tc.code) {
			t.Errorf("%v %q does not match its code", tc.code, tc.message)
		}
	}
}

func TestBareErrNullIsInvalid(t *testing.T) {
	t.Parallel()
	if got := KindOf(cql.ErrNull); got != KindInvalid {
		t.Fatalf("KindOf(cql.ErrNull) = %v", got)
	}
	if got := KindOf(ErrReadHeaderTimeout); got != KindTimeout {
		t.Fatalf("KindOf(ErrReadHeaderTimeout) = %v", got)
	}
}
