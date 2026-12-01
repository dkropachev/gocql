// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package transport

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/internal/cqltype"
	"github.com/scylladb/gocql/v2/internal/runtimeerrors"
	"github.com/scylladb/gocql/v2/retry"
	"github.com/scylladb/gocql/v2/routing"
)

// The error that closes a connection reaches every call in flight on it. A
// cause the driver does not otherwise classify reports KindConnection, so
// retry.Safe moves an idempotent call on; a cause that classifies better
// keeps its kind, and the call's own context error passes unchanged.
func TestCloseErrorForCallsKind(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cause error
		want  cqlerr.Kind
		next  bool // retry.Safe moves a sent idempotent read on
	}{
		{"OrphanBudget", errOrphanBudget, cqlerr.KindConnection, true},
		{"HeartbeatFailed", fmt.Errorf("gocql: heartbeat failed"), cqlerr.KindConnection, true},
		{"IncompleteStream", fmt.Errorf("gocql: incomplete streaming response"), cqlerr.KindConnection, true},
		{"FrameBounds", fmt.Errorf("gocql: frame header stream is beyond call expected bounds: %d", 70000), cqlerr.KindConnection, true},
		{"EOF", io.EOF, cqlerr.KindConnection, true},
		{"ReadHeaderTimeout", cqlerr.ErrReadHeaderTimeout, cqlerr.KindTimeout, true},
		{"HeartbeatTimedOut", closedByContext("heartbeat timed out", context.DeadlineExceeded), cqlerr.KindConnection, true},
		{"WriteInterrupted", closedByContext("write interrupted", context.DeadlineExceeded), cqlerr.KindConnection, true},
		{"FrameTooBig", cqlerr.ErrFrameTooBig, cqlerr.KindProtocol, false},
		{"FrameProtocol", cqltype.NewFrameError("unexpected protocol version"), cqlerr.KindProtocol, false},
		{"Server", cqlerr.NewOtherServerError(cqlerr.CodeProtocol, ""), cqlerr.KindProtocol, false},
		{"SessionClosed", cqlerr.ErrClosed, cqlerr.KindClosed, false},
		{"OwnDeadline", context.DeadlineExceeded, cqlerr.KindCanceled, false},
		{"OwnCancel", context.Canceled, cqlerr.KindCanceled, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := closeErrorForCalls(tc.cause)
			if got := cqlerr.KindOf(err); got != tc.want {
				t.Errorf("KindOf(%v) = %v, want %v", err, got, tc.want)
			}
			if !errors.Is(err, tc.cause) {
				t.Errorf("%v does not match its cause", err)
			}
			if err.Error() != tc.cause.Error() {
				t.Errorf("message %q, want %q", err, tc.cause)
			}
			attemptErr := runtimeerrors.NewQueryError(runtimeerrors.QueryErrorState{InternalErr: err, InternalPotentiallyExecuted: true})
			a := retry.Attempt{Err: attemptErr, Attempt: 1, Idempotent: true, Routing: routing.Info{StatementKind: cql.OrdinaryStatement}, ExecutionStatus: cqlerr.ExecutionStatusOf(attemptErr)}
			want := retry.Stop
			if tc.next {
				want = retry.Next
			}
			if got := (retry.Safe{}).Decide(a); got.Action != want {
				t.Errorf("Safe decided %v, want %v", got.Action, want)
			}
		})
	}
	// Another context's end does not read as the calls' own deadline.
	if err := closedByContext("heartbeat timed out", context.DeadlineExceeded); errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("%v matches context.DeadlineExceeded", err)
	}
}

// A call in flight when the connection closes receives the close error as a
// connection error that wraps the cause.
func TestCloseDeliversConnectionError(t *testing.T) {
	c, _ := invPair(t, 4)
	call := getCallReq(0)
	call.typed = true
	if err := c.allocCall(call); err != nil {
		t.Fatal(err)
	}
	closed := make(chan struct{})
	go func() { c.InternalCloseWithError(errOrphanBudget); close(closed) }()
	select {
	case resp := <-call.InternalResp:
		if !errors.Is(resp.InternalErr, errOrphanBudget) || !errors.Is(resp.InternalErr, cqlerr.ErrConnectionClosed) {
			t.Errorf("delivered %v", resp.InternalErr)
		}
		if got := cqlerr.KindOf(resp.InternalErr); got != cqlerr.KindConnection {
			t.Errorf("KindOf = %v, want KindConnection", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("call not answered after close")
	}
	call.finishExec()
	<-closed
}
