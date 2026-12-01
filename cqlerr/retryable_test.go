// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cqlerr

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
)

func TestRetryable(t *testing.T) {
	t.Parallel()
	writeTimeout := &WriteTimeoutError{WriteType: WriteTypeSimple}
	failed := func(err error, status ExecutionStatus, idempotent bool) error {
		e := NewExecutionError(err, status)
		e.Idempotent = idempotent
		e.StatementKind = cql.OrdinaryStatement
		return e
	}
	unknownKind := func(status ExecutionStatus) error {
		e := NewExecutionError(writeTimeout, status)
		e.Idempotent = true
		return e
	}
	conditional := func(status ExecutionStatus) error {
		e := NewExecutionError(writeTimeout, status)
		e.Idempotent = true
		e.StatementKind = cql.ConditionalStatement
		return e
	}
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"unavailable", &UnavailableError{}, true},
		{"overloaded", NewOtherServerError(CodeOverloaded, ""), true},
		{"syntax", failed(NewOtherServerError(CodeSyntax, ""), NotExecuted, true), false},
		// Without an ExecutionError, the attempt must not have executed.
		{"write timeout outside a request", writeTimeout, false},
		{"partial write timeout outside a request", &WriteTimeoutError{WriteType: WriteTypeSimple, Received: 1, BlockFor: 2}, false},
		{"partial write timeout attempt", newQueryError(queryErrorState{InternalErr: &WriteTimeoutError{WriteType: WriteTypeSimple, Received: 1, BlockFor: 2}, InternalPotentiallyExecuted: true}), false},
		{"unavailable attempt", fmt.Errorf("op: %w", newQueryError(queryErrorState{InternalErr: &UnavailableError{}, InternalPotentiallyExecuted: true})), true},
		{"lost connection attempt", newQueryError(queryErrorState{InternalErr: ErrConnectionClosed, InternalPotentiallyExecuted: true}), false},
		{"unsent connection attempt", newQueryError(queryErrorState{InternalErr: ErrConnectionClosed}), true},
		{"write timeout", failed(writeTimeout, MaybeExecuted, false), false},
		{"write timeout idempotent", failed(writeTimeout, MaybeExecuted, true), true},
		{"wrapped idempotent", fmt.Errorf("op: %w", failed(writeTimeout, MaybeExecuted, true)), true},
		{"partially executed", failed(writeTimeout, PartiallyExecuted, false), false},
		{"partially executed idempotent", failed(writeTimeout, PartiallyExecuted, true), true},
		{"no connections", ErrNoConnections, true},
		{"driver timeout", failed(fmt.Errorf("attempt: %w", ErrRequestTimeout), MaybeExecuted, true), true},
		{"driver timeout not idempotent", failed(ErrRequestTimeout, MaybeExecuted, false), false},
		{"caller deadline", failed(context.DeadlineExceeded, MaybeExecuted, true), false},
		{"caller deadline unsent", context.DeadlineExceeded, false},
		{"caller cancel", failed(context.Canceled, NotExecuted, true), false},
		{"canceled with timeout", errors.Join(context.Canceled, ErrRequestTimeout), false},
		{"closed", ErrClosed, false},
		{"conditional idempotent maybe applied", conditional(MaybeExecuted), false},
		{"conditional idempotent not executed", conditional(NotExecuted), true},
		{"unknown kind idempotent maybe executed", unknownKind(MaybeExecuted), false},
		{"unknown kind idempotent partially executed", unknownKind(PartiallyExecuted), false},
		{"unknown kind idempotent not executed", unknownKind(NotExecuted), true},
		// A schema change the server applied: await agreement instead.
		{"schema change applied", failed(&SchemaAgreementError{Applied: true, Err: ErrRequestTimeout}, PartiallyExecuted, true), false},
		{"schema change applied, wrapped", fmt.Errorf("op: %w", failed(&SchemaAgreementError{Applied: true, Err: ErrRequestTimeout}, PartiallyExecuted, true)), false},
		{"schema agreement timed out", &SchemaAgreementError{Err: ErrRequestTimeout}, true},
		{"schema agreement unauthorized", &SchemaAgreementError{Err: NewOtherServerError(CodeUnauthorized, "")}, false},
		{"schema change applied outside a request", &SchemaAgreementError{Applied: true, Err: ErrRequestTimeout}, false},
		{"connect unreachable", &ConnectError{Stage: StageControlConnection, Hosts: []HostFailure{{Address: "a:9042", Err: ErrConnectionClosed}}}, true},
		{"connect no hosts", &ConnectError{Stage: StageConnectionPools}, true},
		{"connect unauthorized", &ConnectError{Stage: StageControlConnection, Hosts: []HostFailure{{Address: "a:9042", Err: NewOtherServerError(CodeBadCredentials, "")}}}, false},
		{"partial refresh timed out", &PartialRefreshError{Topology: ErrRequestTimeout}, true},
		{"partial refresh closed", &PartialRefreshError{Topology: ErrClosed}, false},
	}
	for _, c := range cases {
		if got := Retryable(c.err); got != c.want {
			t.Errorf("%s: Retryable(%v) = %v, want %v", c.name, c.err, got, c.want)
		}
	}
}
