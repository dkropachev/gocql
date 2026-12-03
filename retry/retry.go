// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

// Package retry decides whether a failed request attempt is retried.
package retry

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/routing"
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
	// Next retries on the next host of the query plan. When the plan has no
	// host left to try, the driver stops instead and returns the attempt's
	// own error, as Stop does; observe.Hooks.Retry then reports the Next the
	// policy requested and the Stop the driver applied.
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
// It embeds the routing.AttemptStart the failed attempt began with, as an
// observer's routing.AttemptEvent does: its Started, Routing, Address and
// AddrPort, Datacenter and Rack, HostID and ShardID, RequestID and
// SessionID, Page, Attempt, Consistency and Speculative, which a policy
// reads as a.Attempt, a.HostID and so on. Routing describes the request:
// its keyspace and table, when known, its token and its StatementKind, which
// classifies the request's statement, or a batch's statements together:
// ConditionalStatement when one of them is conditional, else
// OrdinaryStatement. A SERIAL or LOCAL_SERIAL read is OrdinaryStatement,
// though the driver routes it as it routes a conditional statement. The
// driver resolves an UnknownStatement before sending it (see
// cql.UnknownStatement); a policy should still treat anything but
// OrdinaryStatement as a possible lightweight transaction. HostID, ShardID, Address, AddrPort, Datacenter and
// Rack are zero when the attempt failed before a connection was chosen,
// ShardID also on a host that is not shard-aware, and Datacenter and Rack
// when the host has not reported a location; RequestID, SessionID and Page
// are zero when unknown. A policy can, say, match its log line with the
// request's events by SessionID and RequestID. It sees where the failed
// attempt ran, not where Next would go: the query plan chooses the next
// host, so keeping retries in the local datacenter is the routing policy's
// job (routing.Options.Remote).
//
// What the attempt may have done on the cluster and how it failed are read
// from Err, by the ExecutionStatus and Kind methods, so an Attempt a test
// builds is classified as the driver's is.
//
// Its zero value describes no failure.
type Attempt struct {
	// Context is the execution's context: the caller's, bounded by the
	// driver's timeouts. Values the application attached with
	// context.WithValue reach the policy through it. The driver always
	// sets it, but an Attempt a test builds may leave it nil, so a policy
	// checks it before reading from it.
	Context context.Context
	// Err is the attempt's error.
	Err error
	routing.AttemptStart
	// InFlight counts the page's other attempts whose outcome the driver
	// has not handled yet: still running, or finished but not yet reported.
	// A policy may stop while InFlight is above zero and let one of them
	// answer; the driver waits for them before it fails the page.
	InFlight int
	// AttemptsStarted counts the page's attempts started so far, speculative ones
	// and the failed one included, plus the retries a policy scheduled with
	// a Delay that have not started yet. Attempts can fail out of order, so
	// Attempt+InFlight does not bound it. The driver always sets it; it is
	// zero only in an Attempt a test builds, for which StartedCount falls
	// back to Attempt+InFlight.
	AttemptsStarted int
	// LastRoute reports that the query plan has no route left after the
	// failed attempt's, so that the driver would carry out Next as Stop
	// (see Next). It holds, after the first attempt, for a request pinned
	// to one host (execopt.Options.Target, routing.SingleTarget), and for
	// one whose plan has no other host, as on a one-node cluster or in a
	// one-node local datacenter without remote fallback. A policy that
	// still wants to retry such a request chooses Same; Safe does so for
	// the failures that time can clear. It is false while the plan has a
	// route left, even one whose host turns out to have no connection, in
	// which case Next still stops; for a request the application sent on a
	// connection of its own, which Next retries on that connection; when
	// the request has no retry policy; and in an Attempt a test builds
	// without it.
	LastRoute bool
	// Idempotent reports that the request is idempotent as the driver
	// resolved it, as cqlerr.ExecutionError.Idempotent does:
	// execopt.Options.Idempotent when set, else the statement's (for a
	// batch, every member's) or the session defaults'.
	Idempotent bool
	// Batch is the kind of batch the request sends; it is unset for any
	// other request.
	Batch cql.Option[cql.BatchKind]
	// Elapsed is the time since the page's first attempt started, the
	// failed attempt included, as in Speculation.Elapsed. A policy that
	// bounds a page's retries by time reads it.
	Elapsed time.Duration
}

// StartedCount returns the page's attempts started so far, as
// AttemptsStarted counts them, or Attempt+InFlight when AttemptsStarted is
// zero, as in an Attempt a test builds without it. Safe bounds the
// attempts by it.
func (a Attempt) StartedCount() int {
	if a.AttemptsStarted > 0 {
		return a.AttemptsStarted
	}
	return a.Attempt + a.InFlight
}

// ExecutionStatus reports what this attempt may have done on the cluster:
// cqlerr.ExecutionStatusOf(a.Err). It is cqlerr.Executed for the zero
// Attempt, whose Err is nil, as for any nil error.
func (a Attempt) ExecutionStatus() cqlerr.ExecutionStatus {
	return cqlerr.ExecutionStatusOf(a.Err)
}

// Kind classifies how this attempt failed: cqlerr.KindOf(a.Err). It is
// cqlerr.KindUnknown for the zero Attempt.
func (a Attempt) Kind() cqlerr.Kind {
	return cqlerr.KindOf(a.Err)
}

// ReplaySafe reports whether the driver carries out Same or Next after this
// attempt without Decision.Replay: the attempt did not execute
// (ExecutionStatus is cqlerr.NotExecuted), or the request is Idempotent and
// not a possible lightweight transaction (Routing.StatementKind is
// cql.OrdinaryStatement). When it is false the driver treats Same and Next
// as Stop unless the decision sets Replay; observe.Hooks.Retry then reports
// the decision the policy requested and the Stop the driver applied. Unlike
// Retryable, it does not look at Err's Kind: it is the driver's replay
// rule, not a judgement of whether a retry can succeed.
func (a Attempt) ReplaySafe() bool {
	return a.ExecutionStatus() == cqlerr.NotExecuted || a.Idempotent && a.Routing.StatementKind == cql.OrdinaryStatement
}

// Retryable reports whether sending the request again after this attempt can
// succeed and is safe, as cqlerr.Retryable does for the error a call
// returns: Err's Kind is Transient, and the attempt did not execute
// (ExecutionStatus is cqlerr.NotExecuted) or the request is Idempotent and
// not a possible lightweight transaction (Routing.StatementKind is
// cql.OrdinaryStatement). Err holds no cqlerr.ExecutionError, so
// cqlerr.Retryable(a.Err) cannot see the request's idempotence; a policy
// reads this instead. Like cqlerr.Retryable, it is false for a schema change
// the server applied whose schema agreement failed (Err holds a
// cqlerr.SchemaAgreementError whose Applied is set): sending it again does
// not make the nodes agree.
//
// It is false for the zero Attempt.
func (a Attempt) Retryable() bool {
	if a.Err == nil || !a.Kind().Transient() {
		return false
	}
	if agreement, ok := errors.AsType[*cqlerr.SchemaAgreementError](a.Err); ok && agreement.Applied {
		return false
	}
	switch a.ExecutionStatus() {
	case cqlerr.NotExecuted:
		return true
	case cqlerr.MaybeExecuted, cqlerr.PartiallyExecuted:
		return a.Idempotent && a.Routing.StatementKind == cql.OrdinaryStatement
	default:
		return false
	}
}

// Decision is a policy's answer. The zero value stops retrying.
//
// The driver replays a request only when that is safe, as
// Attempt.ReplaySafe reports: when the failed attempt did not execute
// (Attempt.ExecutionStatus is cqlerr.NotExecuted), or the request is
// idempotent and not a possible lightweight transaction (Attempt.Idempotent,
// and Attempt.Routing.StatementKind is cql.OrdinaryStatement).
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
// execopt.Options.RetryPolicy to NeverRetry{} to disable retries for an execution
// while nil inherits the session's policy.
//
// It has no fields; its zero value is ready to use.
type NeverRetry struct{}

// Decide always returns Stop.
func (NeverRetry) Decide(Attempt) Decision { return Decision{Action: Stop} }

// PolicyFunc adapts a function to Policy.
type PolicyFunc func(Attempt) Decision

// Decide calls f.
func (f PolicyFunc) Decide(a Attempt) Decision { return f(a) }
