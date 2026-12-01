// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

// Package retry decides whether a failed request attempt is retried.
package retry

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/metadata"
)

// Action is what the driver does after a failed attempt. The zero Action is
// Stop. Later releases may add values, so a switch over them needs a default
// case.
type Action uint8

const (
	// Stop returns the error to the caller.
	Stop Action = iota
	// Same retries on the same host.
	Same
	// Next retries on the next host of the query plan.
	Next
)

// String returns the retry action name, or Action(n) for a value it does not
// define.
func (a Action) String() string {
	switch a {
	case Stop:
		return "stop"
	case Same:
		return "same"
	case Next:
		return "next"
	default:
		return fmt.Sprintf("Action(%d)", uint8(a))
	}
}

// Attempt describes a failed attempt. The driver fills it; policies only
// read it.
//
// Its zero value describes no failure.
type Attempt struct {
	// Context is the execution's context: the caller's, bounded by the
	// driver's timeouts. Values the application attached with
	// context.WithValue reach the policy through it. It is nil only in the
	// zero Attempt.
	Context context.Context
	// Err is the attempt's error.
	Err error
	// Keyspace and Table name the statement's table, when known.
	Keyspace, Table string
	// Datacenter and Rack are the location of the host the failed attempt
	// was sent to, as in routing.AttemptStart, so that a policy can, say,
	// retry in the local datacenter only. They are empty when Target is
	// zero or the host has not reported a location.
	Datacenter, Rack string
	// Address is the host:port of the connection the failed attempt was
	// sent on, or the socket path of a Unix socket connection, as in
	// routing.AttemptStart.Address and cqlerr.AttemptFailure.Address. It
	// is empty when the attempt failed before a connection was chosen.
	Address string
	// AddrPort is Address as an IP address and port, and the zero AddrPort
	// for a Unix socket connection or when Address is empty.
	AddrPort netip.AddrPort
	// RequestID is the ID of the attempt's request, as
	// routing.AttemptStart.RequestID reports it to the observer, so that a
	// policy's log line can be matched with the request's events. Zero
	// means unknown.
	RequestID uint64
	// SessionID identifies the session that runs the request, as
	// routing.AttemptStart.SessionID does; RequestIDs are unique only within
	// a session. The zero UUID means unknown.
	SessionID cql.UUID
	// Page is the 1-based number of the page the failed attempt fetches
	// within its request, as in routing.AttemptStart.Page. Zero means
	// unknown.
	Page int
	// Attempt is the 1-based number of the failed attempt among the page's
	// attempts, speculative attempts included.
	Attempt int
	// InFlight counts the page's other attempts whose outcome the driver
	// has not handled yet: still running, or finished but not yet reported.
	// A policy may stop while InFlight is above zero and let one of them
	// answer; the driver waits for them before it fails the page.
	InFlight int
	// AttemptsStarted counts the page's attempts started so far, speculative ones
	// and the failed one included, plus the retries a policy scheduled with
	// a Delay that have not started yet. Attempts can fail out of order, so
	// Attempt+InFlight does not bound it. Zero means unknown.
	AttemptsStarted int
	// Idempotent reports that the request was marked idempotent.
	Idempotent bool
	// Consistency is the consistency level the attempt used.
	Consistency cql.Consistency
	// StatementKind classifies the request's statement, or a batch's statements
	// together: ConditionalStatement when one of them is conditional, else
	// OrdinaryStatement. A SERIAL or LOCAL_SERIAL read is OrdinaryStatement,
	// though the driver routes it as it routes a conditional statement. The
	// driver resolves an UnknownStatement before sending it (see
	// cql.UnknownStatement); a policy should still treat anything but
	// OrdinaryStatement as a possible lightweight transaction.
	StatementKind cql.StatementKind
	// Batch is the kind of batch the request sends; it is unset for any
	// other request.
	Batch cql.Option[cql.BatchKind]
	// ExecutionStatus reports what this attempt may have done on the cluster.
	ExecutionStatus cqlerr.ExecutionStatus
	// Speculative reports that the failed attempt was a speculative one,
	// started by the SpeculationPolicy while an earlier attempt of the same
	// page was still running.
	Speculative bool
	// Target is the host, and shard, the failed attempt was sent to, as in
	// routing.AttemptEvent.Target. It is zero when the attempt failed
	// before a connection was chosen.
	Target metadata.Target
	// Elapsed is the time since the page's first attempt started, the
	// failed attempt included, as in Speculation.Elapsed. A policy that
	// bounds a page's retries by time reads it.
	Elapsed time.Duration
}

// Retryable reports whether sending the request again after this attempt can
// succeed and is safe, as cqlerr.Retryable does for the error a call
// returns: Err's Kind is Transient, and the attempt did not execute
// (ExecutionStatus is cqlerr.NotExecuted) or the request is Idempotent and
// not a possible lightweight transaction (StatementKind is
// cql.OrdinaryStatement). Err holds no cqlerr.ExecutionError, so
// cqlerr.Retryable(a.Err) cannot see the request's idempotence; a policy
// reads this instead. Like cqlerr.Retryable, it is false for a schema change
// the server applied whose schema agreement failed (Err holds a
// cqlerr.SchemaAgreementError whose Applied is set): sending it again does
// not make the nodes agree.
//
// It is false for the zero Attempt.
func (a Attempt) Retryable() bool {
	if a.Err == nil || !cqlerr.KindOf(a.Err).Transient() {
		return false
	}
	if agreement, ok := errors.AsType[*cqlerr.SchemaAgreementError](a.Err); ok && agreement.Applied {
		return false
	}
	switch a.ExecutionStatus {
	case cqlerr.NotExecuted:
		return true
	case cqlerr.MaybeExecuted, cqlerr.PartiallyExecuted:
		return a.Idempotent && a.StatementKind == cql.OrdinaryStatement
	default:
		return false
	}
}

// Decision is a policy's answer. The zero value stops retrying.
//
// The driver replays a request only when that is safe: when the failed
// attempt did not execute (Attempt.ExecutionStatus is cqlerr.NotExecuted),
// or the request is idempotent and not a possible lightweight transaction
// (Attempt.Idempotent, and Attempt.StatementKind is cql.OrdinaryStatement).
// Otherwise it treats Same and Next as Stop and returns the attempt's error,
// unless Replay is set.
type Decision struct {
	// Delay postpones the next attempt.
	Delay time.Duration
	// Action is what the driver does next.
	Action Action
	// Consistency, when set, replaces the consistency of the next attempt.
	Consistency cql.Option[cql.Consistency]
	// Replay asks the driver to carry out Same or Next even when the
	// attempt may have executed and the request is not idempotent, or may
	// be a lightweight transaction: the policy knows the replay is safe,
	// such as a read that timed out, which changed nothing. Set it only for
	// such a case; a replayed write may be applied twice.
	Replay bool
}

// Policy decides retries. The driver calls it on the request goroutine, so
// it must not block.
type Policy interface {
	// Decide returns what to do after the failed attempt.
	Decide(Attempt) Decision
}

// NeverRetry stops after the first failed attempt. Set
// execopt.Options.Retry to NeverRetry{} to disable retries for an execution
// while nil inherits the profile's policy.
//
// It has no fields; its zero value is ready to use.
type NeverRetry struct{}

// Decide always returns Stop.
func (NeverRetry) Decide(Attempt) Decision { return Decision{Action: Stop} }

// PolicyFunc adapts a function to Policy.
type PolicyFunc func(Attempt) Decision

// Decide calls f.
func (f PolicyFunc) Decide(a Attempt) Decision { return f(a) }
