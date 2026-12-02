// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cqlerr

import (
	"fmt"
	"testing"
)

// TestShouldDelayRetry checks which errors ShouldDelayRetry reports: the
// cluster's refusals for load or for too few replicas, and a placement the
// driver is still learning, wrapped or inside an ExecutionError, but not a
// bootstrapping node's refusal, which is KindOverloaded too, nor other kinds.
func TestShouldDelayRetry(t *testing.T) {
	t.Parallel()
	overloaded := NewOtherServerError(CodeOverloaded, "overloaded")
	bootstrapping := NewOtherServerError(CodeBootstrapping, "bootstrapping")
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"overloaded", overloaded, true},
		{"wrapped overloaded", fmt.Errorf("attempt: %w", overloaded), true},
		{"execution overloaded", NewExecutionError(overloaded, NotExecuted), true},
		{"unavailable", &UnavailableError{}, true},
		{"placement unknown", ErrPlacementUnknown, true},
		{"rate limited", &RateLimitReachedError{}, true},
		{"bootstrapping", bootstrapping, false},
		{"execution bootstrapping", NewExecutionError(bootstrapping, NotExecuted), false},
		{"no response", ErrTimeoutNoResponse, false},
		{"connection closed", ErrConnectionClosed, false},
		{"write timeout", &WriteTimeoutError{}, false},
		{"bare overloaded code", CodeOverloaded, true},
		{"bare bootstrapping code", CodeBootstrapping, false},
	} {
		if got := ShouldDelayRetry(tc.err); got != tc.want {
			t.Errorf("%s: ShouldDelayRetry = %v, want %v", tc.name, got, tc.want)
		}
	}
}
