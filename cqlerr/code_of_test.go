// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cqlerr

import (
	"errors"
	"fmt"
	"testing"
)

// TestCodeOf checks that CodeOf finds the code of a server error whatever
// type carries it, wrapped, joined or inside an ExecutionError, and a bare
// ErrorCode, which errors.As into an ErrorCode finds only when bare.
func TestCodeOf(t *testing.T) {
	t.Parallel()
	timeout := &WriteTimeoutError{WriteType: WriteTypeSimple}
	for _, tc := range []struct {
		err  error
		name string
		want ErrorCode
		ok   bool
	}{
		{nil, "nil", 0, false},
		{ErrConnectionClosed, "not a server error", 0, false},
		{timeout, "typed", CodeWriteTimeout, true},
		{NewOtherServerError(CodeSyntax, "bad"), "other", CodeSyntax, true},
		{fmt.Errorf("attempt: %w", &UnavailableError{}), "wrapped", CodeUnavailable, true},
		{errors.Join(ErrConnectionClosed, timeout), "joined", CodeWriteTimeout, true},
		{errors.Join(ErrConnectionClosed, ErrNoConnections), "joined without", 0, false},
		{NewExecutionError(&RateLimitReachedError{}, NotExecuted), "execution", CodeRateLimitReached, true},
		{CodeServer, "bare zero code", CodeServer, true},
		{fmt.Errorf("x: %w", CodeOverloaded), "wrapped bare", CodeOverloaded, true},
	} {
		got, ok := CodeOf(tc.err)
		if got != tc.want || ok != tc.ok {
			t.Errorf("%s: CodeOf = %v, %v; want %v, %v", tc.name, got, ok, tc.want, tc.ok)
		}
	}
	if _, ok := errors.AsType[ErrorCode](error(timeout)); ok {
		t.Error("errors.AsType[ErrorCode] matched a server error; the ErrorCode doc says it does not")
	}
}

// TestBareCodeClassifiedAsServerError checks that KindOf, ExecutionStatusOf
// and Retryable classify a bare ErrorCode as they classify the server error
// of that code that carries nothing else.
func TestBareCodeClassifiedAsServerError(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		code   ErrorCode
		server ServerError
	}{
		{CodeOverloaded, NewOtherServerError(CodeOverloaded, "")},
		{CodeBootstrapping, NewOtherServerError(CodeBootstrapping, "")},
		{CodeUnavailable, &UnavailableError{}},
		{CodeWriteTimeout, &WriteTimeoutError{}},
		{CodeReadTimeout, &ReadTimeoutError{}},
		{CodeRateLimitReached, &RateLimitReachedError{}},
		{CodeSyntax, NewOtherServerError(CodeSyntax, "")},
		{CodeServer, NewOtherServerError(CodeServer, "")},
	} {
		for name, bare := range map[string]error{"bare": tc.code, "wrapped": fmt.Errorf("x: %w", tc.code)} {
			if got, want := ExecutionStatusOf(bare), ExecutionStatusOf(tc.server); got != want {
				t.Errorf("%v %s: ExecutionStatusOf = %v, want %v", tc.code, name, got, want)
			}
			if got, want := KindOf(bare), KindOf(tc.server); got != want {
				t.Errorf("%v %s: KindOf = %v, want %v", tc.code, name, got, want)
			}
			if got, want := Retryable(bare), Retryable(tc.server); got != want {
				t.Errorf("%v %s: Retryable = %v, want %v", tc.code, name, got, want)
			}
		}
	}
	// A bare code ranks as a server error: over the connection the driver
	// closed because of it.
	if got := KindOf(errors.Join(ErrConnectionClosed, CodeWriteTimeout)); got != KindTimeout {
		t.Errorf("KindOf(closed, write timeout code) = %v, want timeout", got)
	}
	if got := KindOf(errors.Join(ErrTimeoutNoResponse, CodeOverloaded)); got != KindOverloaded {
		t.Errorf("KindOf(no response, overloaded code) = %v, want overloaded", got)
	}
}
