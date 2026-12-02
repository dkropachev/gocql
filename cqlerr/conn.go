/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
/*
 * Content before git sha 34fdeebefcbf183ed7f916f931aa0586fdaa1b40
 * Copyright (c) 2012, The Gocql authors,
 * provided under the BSD-3-Clause License.
 * See the NOTICE file distributed with this work for additional information.
 */

package cqlerr

import (
	"errors"
	"fmt"
	"time"
)

// Connection errors.
var (
	// ErrTimeoutNoResponse reports that a request got no response within
	// its timeout: an attempt's execopt.Options.AttemptTimeout, or the
	// timeout of a query the driver sends by itself, such as a control
	// connection's metadata query. An attempt whose request was written
	// reports MaybeExecuted, and the retry policy decides what follows.
	ErrTimeoutNoResponse = errors.New("gocql: no response from server within timeout")
	// ErrConnectionClosed reports that the connection closed before the
	// request was sent or its response arrived. When another failure closed
	// the connection, such as a broken frame or a failed heartbeat, the
	// error a request reports matches both ErrConnectionClosed and that
	// failure.
	ErrConnectionClosed = errors.New("gocql: connection closed")
	// ErrNoStreams reports that the connection had no free stream ID for
	// the request, so it was not sent.
	ErrNoStreams = errors.New("gocql: no streams available on connection")
)

// queryError is the failure of a single attempt on one connection. The
// engine builds it through internal/runtimeerrors; callers see the error it
// wraps, through errors.Is and errors.As, and its ExecutionStatus through
// ExecutionStatusOf.
type queryError struct {
	state queryErrorState
}

// ExecutionStatus reports what this attempt may have done on the cluster.
// An attempt of a batch a server may apply in part reports an Unavailable
// or Overloaded rejection as MaybeExecuted.
func (e *queryError) ExecutionStatus() ExecutionStatus {
	d := &e.state
	if !d.InternalPotentiallyExecuted {
		return NotExecuted
	}
	server, ok := errors.AsType[ServerError](d.InternalErr)
	if !ok {
		return MaybeExecuted
	}
	status := serverErrorExecutionStatus(server)
	if status == NotExecuted && d.InternalPartialBatch {
		if code := server.Code(); code == CodeUnavailable || code == CodeOverloaded {
			return MaybeExecuted
		}
	}
	return status
}

func (*queryError) reportsExecutionStatus() {}

// partialBatchAttempt returns err, the error of an attempt of an unlogged
// or counter batch, reporting an Unavailable or Overloaded rejection as
// MaybeExecuted: Cassandra checks such a batch one partition at a time and
// can reject it after it sent the earlier partitions' writes.
func partialBatchAttempt(err error) error {
	if q, ok := err.(*queryError); ok { //nolint:errorlint // the attempt error itself, not one it wraps
		c := *q
		c.state.InternalPotentiallyExecuted, c.state.InternalPartialBatch = true, true
		return &c
	}
	return &queryError{state: queryErrorState{InternalErr: err, InternalPotentiallyExecuted: true, InternalPartialBatch: true}}
}

// Error returns the attempt's error, with its timeout and in-flight count
// when it timed out and its execution status when it may have executed.
func (e *queryError) Error() string {
	d := &e.state
	msg := "unknown failure" // a zero queryError
	if d.InternalErr != nil {
		msg = d.InternalErr.Error()
	}
	if d.InternalTimeout > 0 {
		msg = fmt.Sprintf("%s (timeout: %v, in-flight: %d)", msg, d.InternalTimeout, d.InternalInFlight)
	}
	return msg + executionSuffix(e.ExecutionStatus())
}

// executionSuffix renders a non-default execution state for error messages.
func executionSuffix(x ExecutionStatus) string {
	if x == NotExecuted {
		return ""
	}
	return " (" + x.String() + ")"
}

// Unwrap returns the attempt's error, or nil for a zero queryError.
func (e *queryError) Unwrap() error {
	return e.state.InternalErr
}

// queryErrorState is what the engine records about a failed attempt. The
// engine builds it through internal/runtimeerrors.
type queryErrorState struct {
	InternalErr                 error
	InternalTimeout             time.Duration
	InternalInFlight            int
	InternalPotentiallyExecuted bool
	// InternalPartialBatch reports an attempt of a batch a server may
	// apply in part; see partialBatchAttempt.
	InternalPartialBatch bool
}
