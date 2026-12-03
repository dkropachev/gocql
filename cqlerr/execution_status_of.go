// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cqlerr

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/scylladb/gocql/v2/cql"
)

// executionStatusReporter is an error that reports its own execution
// status, which ExecutionStatusOf returns: an attempt's error or an
// ExecutionError. The unexported method seals it, so that an application's
// error with an ExecutionStatus method does not override the driver's
// classification.
type executionStatusReporter interface {
	error
	ExecutionStatus() ExecutionStatus
	reportsExecutionStatus()
}

// statusWalk is the state of one ExecutionStatusOf walk over an error tree.
type statusWalk struct {
	reporter executionStatusReporter
	server   ServerError
	// code is the first bare ErrorCode of the tree, when coded is set and
	// no ServerError came before it.
	code        ErrorCode
	coded       bool
	notExecuted bool
}

// visit inspects one error of the tree, not what it wraps, and reports
// whether the walk must go on.
func (w *statusWalk) visit(err error) bool {
	if reporter, ok := err.(executionStatusReporter); ok { //nolint:errorlint // one node of a tree walkErrors walks
		w.reporter = reporter // the first one decides
		return false
	}
	if w.server == nil && !w.coded {
		// The first server error decides, whether a ServerError or a bare
		// ErrorCode, which is classified as a server error of that code.
		switch e := err.(type) { //nolint:errorlint // one node of a tree walkErrors walks
		case ServerError:
			w.server = e
		case ErrorCode:
			w.code, w.coded = e, true
		}
	}
	if !w.notExecuted {
		w.notExecuted = unsent(err)
	}
	return true
}

// unsent reports whether err proves that a request was never sent. Only
// conditions raised before anything is sent do: validation and codec errors
// also arise from decoding a response, after the server executed the
// request.
func unsent(err error) bool {
	if _, ok := err.(*SchemaChangedError); ok { //nolint:errorlint // one node of a tree walkErrors walks
		return true
	}
	switch err {
	case ErrNoConnections, ErrBusy, //nolint:errorlint // one node of a tree walkErrors walks
		ErrNoStreams, ErrUseStmt,
		context.Canceled, context.DeadlineExceeded, ErrRequestTimeout:
		return true
	}
	return false
}

// ExecutionStatusOf reports what the request that failed with err may have
// done on the cluster, across all of its attempts. It returns Executed for a
// nil error, the outcome of a request that succeeded, and MaybeExecuted for
// an error the driver cannot attribute.
// A call that refuses a request before sending it, for example for an
// invalid argument, returns an ExecutionError reporting NotExecuted.
// Only the driver's errors report their own status: an error of another
// package with an ExecutionStatus method is classified as any other. A bare
// ErrorCode is classified by its code, as a server error of that code that
// reports no acknowledgements.
func ExecutionStatusOf(err error) ExecutionStatus {
	if err == nil {
		return Executed
	}
	var w statusWalk
	walkErrors(err, nil, &w)
	switch {
	case w.reporter != nil:
		return w.reporter.ExecutionStatus()
	case w.server != nil:
		return serverErrorExecutionStatus(w.server)
	case w.coded:
		return codeExecutionStatus(w.code)
	case w.notExecuted:
		return NotExecuted
	default:
		return MaybeExecuted
	}
}

// AttemptFailure records one failed attempt of a request; see
// ExecutionError.Attempts.
//
// It has the fields of the routing.AttemptStart the attempt began with,
// under the same names, but Started, for which it reports Latency, and
// Routing, which describes the request rather than the attempt:
// ExecutionError.Keyspace, Table and StatementKind carry the request's
// routing facts. It does not embed AttemptStart, because package routing
// imports this one.
//
// The driver fills it; its zero value is empty.
type AttemptFailure struct {
	// Err is the attempt's error.
	Err error
	// Node is the host the attempt was sent to, as in
	// routing.AttemptStart.Node, and the zero Node for an attempt without a
	// connection.
	cql.Node
	// ShardID is the shard of the connection the attempt was sent on, set
	// only when the host is shard-aware, as in routing.AttemptStart.ShardID.
	ShardID cql.Option[uint32]
	// RequestID is the ID of the attempt's request, as
	// routing.AttemptStart.RequestID reports it to the observer, so that the
	// failure can be matched with the request's events. Zero means unknown.
	RequestID uint64
	// SessionID identifies the session that ran the attempt, as
	// routing.AttemptStart.SessionID does; RequestIDs are unique only within
	// a session. The zero UUID means unknown.
	SessionID cql.UUID
	// Page is the 1-based number of the page the attempt fetched within its
	// request, as in routing.AttemptStart.Page. Zero means unknown.
	Page int
	// Attempt is the 1-based number of the attempt among its page's
	// attempts, as in routing.AttemptStart.Attempt.
	Attempt int
	// Consistency is the consistency level the attempt used.
	Consistency cql.Consistency
	// CQLTraceID is the CQL trace session the server recorded for the
	// attempt, when it ran with CQL tracing and the server answered with an
	// error. Read it with package cqltrace, through CQLTrace.
	CQLTraceID cql.Option[cql.UUID]
	// ExecutionStatus reports what the attempt may have done on the cluster.
	ExecutionStatus ExecutionStatus
	// Speculative reports that the attempt was a speculative one, started
	// by the speculation policy while an earlier attempt of the same page
	// was still running, as retry.Attempt.Speculative does.
	Speculative bool
	// ShardMiss reports that the attempt went to another shard of its host
	// than the one it was routed to, as routing.AttemptStart.ShardMiss does.
	ShardMiss bool
	// Replica reports that the attempt's host is a replica of the request's
	// token, as routing.AttemptStart.Replica does.
	Replica bool
	// Latency is how long the attempt ran: from when it was sent until its
	// failure arrived or, for an attempt the request stopped waiting for,
	// until the request gave up on it.
	Latency time.Duration
}

// CQLTrace returns the reference to the attempt's CQL trace session for
// cqltrace.Fetch: the session ID, the target host as its coordinator, the
// page and attempt numbers, Speculative and Failed set, as the reference
// cql.Result.CQLTraces lists for the same session. It returns false when
// CQLTraceID is unset.
func (a AttemptFailure) CQLTrace() (cql.CQLTraceRef, bool) {
	if !a.CQLTraceID.Set {
		return cql.CQLTraceRef{}, false
	}
	return cql.CQLTraceRef{ID: a.CQLTraceID.Value, HostID: a.HostID, Page: a.Page, Attempt: a.Attempt, Speculative: a.Speculative, Failed: true}, true
}

// String returns the attempt's number, its host, its shard on a shard-aware
// host, and its error.
func (a AttemptFailure) String() string {
	var b strings.Builder
	a.writeTarget(&b)
	b.WriteString(": ")
	a.writeErr(&b)
	return b.String()
}

// writeErr writes the attempt's error, without the "gocql: " prefix of the
// message that encloses it.
func (a AttemptFailure) writeErr(b *strings.Builder) {
	if a.Err == nil {
		b.WriteString("<nil>")
		return
	}
	writeNested(b, a.Err)
}

// writeTarget writes the attempt's number and where it ran: "#2 host:port",
// with "/shardN" on a shard-aware host.
func (a AttemptFailure) writeTarget(b *strings.Builder) {
	target := a.Address
	if target == "" {
		target = a.HostID.String()
	}
	fmt.Fprintf(b, "#%d %s", a.Attempt, target)
	if a.ShardID.Set {
		fmt.Fprintf(b, "/shard%d", a.ShardID.Value)
	}
}

// maxRenderedAttempts bounds how many attempts an error message lists.
const maxRenderedAttempts = 3

// ExecutionError is returned when a request fails after all its attempts.
// It wraps Err only: errors.Is and errors.As see why the request stopped,
// not what an earlier attempt failed with. Read Attempts for those, or
// FinalAttempt for the attempt Err came from; AttemptFailureAs finds the attempt
// that failed with an error of a given type.
//
// The driver returns it filled in; NewExecutionError builds one for tests.
// Its zero value is an error without detail. Its execution status is set by
// the driver and by NewExecutionError; one built as a literal has none set,
// and ExecutionStatus then reports the most severe status of its Attempts,
// or MaybeExecuted, the zero ExecutionStatus and the safe assumption, when
// it has none.
type ExecutionError struct {
	// Err is the reason the request stopped: the last attempt's error, the
	// caller's cancellation, or a failure before any attempt.
	Err error
	// Attempts lists the failed attempts, speculative attempts included, in
	// the order the request received their failures. When the caller's
	// context ended the request, the attempts it stopped waiting for come
	// last, in the order they started, with the context's error and
	// MaybeExecuted. Error names FinalAttempt's host with Err.
	Attempts []AttemptFailure
	// Statement is the CQL text of the request's statement, or of a batch's
	// first statement, when the session was configured with
	// config.Builder.WithErrorStatementText; it is empty otherwise.
	// Text over that setting's limit is cut to it and "..." is appended.
	// It never holds bound values, but it does hold literals written into
	// the CQL text.
	Statement string
	// Keyspace and Table name the table of the request's statement, as
	// retry.Attempt.Routing.Keyspace and Table do, when the driver knows it: from a
	// prepared statement's metadata; an unprepared statement may report
	// only the keyspace it was sent with. A batch reports those of the
	// member it routes by. Unlike Statement they are set whatever
	// WithErrorStatementText says, since schema names hold no values;
	// Error names them only when Statement is empty.
	Keyspace, Table string
	// Result holds what the responses carried before the request failed:
	// warnings, CQL trace IDs and custom payload.
	Result cql.Result
	// BatchSize is the number of statements of a batch, and zero for a
	// single statement. Unlike Statement it is set whatever
	// WithErrorStatementText says, since a count holds no CQL text; Error
	// names it only with Statement, as the batch's first statement.
	BatchSize int
	// Idempotent reports that the request was idempotent as the driver
	// resolved it: execopt.Options.Idempotent when set, else the statement's
	// or the session default. Retryable reads it.
	Idempotent bool
	// StatementKind classifies the request's statement, or a batch's
	// statements together, as retry.Attempt.Routing.StatementKind does:
	// cql.ConditionalStatement when it is a lightweight transaction. A
	// SERIAL or LOCAL_SERIAL read reports its own kind, OrdinaryStatement,
	// though the driver routes it as a conditional statement.
	// ConditionalUnknown reads it.
	StatementKind cql.StatementKind
	// Batch is the kind of batch the request sent, as retry.Attempt.Batch
	// reports it; it is unset for any other request. An unlogged or counter
	// batch rejected as Unavailable or Overloaded may have been applied in
	// part, and reports MaybeExecuted.
	Batch     cql.Option[cql.BatchKind]
	status    ExecutionStatus
	statusSet bool
}

// FinalAttemptOf returns the attempt whose failure ended the request that
// failed with err, as ExecutionError.FinalAttempt reports it, without the
// caller finding the ExecutionError first. It reports false when err holds
// no ExecutionError or no attempt's failure ended the request.
func FinalAttemptOf(err error) (AttemptFailure, bool) {
	if request, ok := errors.AsType[*ExecutionError](err); ok {
		return request.FinalAttempt()
	}
	return AttemptFailure{}, false
}

// NewExecutionError returns the failure of a request that stopped with err
// after attempts, whose ExecutionStatus reports status: the error a call
// returns. Tests of code that handles a call's error, such as a caller's
// retry loop over Retryable or a check of ConditionalUnknown, can use it;
// set Statement, Result, Keyspace, Table, BatchSize, Idempotent, Batch and
// StatementKind directly. A retry.Policy never sees one: it reads
// retry.Attempt, whose Err is the attempt's own error.
func NewExecutionError(err error, status ExecutionStatus, attempts ...AttemptFailure) *ExecutionError {
	return &ExecutionError{Err: err, status: status, statusSet: true, Attempts: attempts}
}

// FinalAttempt returns the attempt whose failure ended the request: the
// newest attempt whose Err is Err. It reports false when no attempt's
// failure ended it: the caller's context or the driver's timeout ended the
// request, so the attempts it stopped waiting for did not fail on their
// own, or the request failed before any attempt was sent, such as when no
// host had a connection.
func (e *ExecutionError) FinalAttempt() (AttemptFailure, bool) {
	if i := e.finalAttempt(); i >= 0 {
		return e.Attempts[i], true
	}
	return AttemptFailure{}, false
}

// finalAttempt returns the index of FinalAttempt's attempt, or -1.
func (e *ExecutionError) finalAttempt() int {
	if e.Err == nil || errors.Is(e.Err, context.Canceled) || errors.Is(e.Err, context.DeadlineExceeded) {
		return -1
	}
	for i := len(e.Attempts) - 1; i >= 0; i-- {
		if a := e.Attempts[i].Err; a != nil && errors.Is(e.Err, a) {
			return i
		}
	}
	return -1
}

// AttemptFailureAs finds the newest attempt of the request that failed with err
// whose error holds one of type T, as errors.AsType finds it, and returns
// that error and the attempt. It reports false when err holds no
// ExecutionError or no attempt failed with a T. Unlike AttemptAs, which also
// searches err's own tree, it reports which attempt failed, so a caller can
// tell the host that answered Unavailable from the one that timed out:
//
//	if unavailable, attempt, ok := cqlerr.AttemptFailureAs[*cqlerr.UnavailableError](err); ok {
//		log.Printf("%s: %d of %d replicas alive", attempt.Address, unavailable.Alive, unavailable.Required)
//	}
func AttemptFailureAs[T error](err error) (T, AttemptFailure, bool) {
	if request, ok := errors.AsType[*ExecutionError](err); ok {
		for i := len(request.Attempts) - 1; i >= 0; i-- {
			if found, ok := errors.AsType[T](request.Attempts[i].Err); ok {
				return found, request.Attempts[i], true
			}
		}
	}
	var zero T
	return zero, AttemptFailure{}, false
}

// Error returns Err, prefixed with FinalAttempt's target when there is one,
// followed by the execution status when Err does not already report it, the
// statement when Statement is set, else the keyspace and table when set,
// and at most three other attempts. A request the caller's context or the
// driver's timeout ended names no attempt with Err: the attempts it stopped
// waiting for are listed with the others.
func (e *ExecutionError) Error() string {
	var b strings.Builder
	b.WriteString("gocql: request: ")
	attempts := e.Attempts
	final := e.finalAttempt()
	if final >= 0 {
		// Err is that attempt's failure: name where it ran.
		attempts[final].writeTarget(&b)
		b.WriteString(": ")
	}
	if e.Err != nil {
		writeNested(&b, e.Err)
	} else {
		b.WriteString("unknown failure") // a zero ExecutionError
	}
	// A single attempt's error already names its own status.
	status := e.ExecutionStatus()
	if ExecutionStatusOf(e.Err) != status {
		b.WriteString(executionSuffix(status))
	}
	e.writeStatement(&b)
	others := len(attempts)
	if final >= 0 {
		others--
	}
	if others == 0 {
		return b.String()
	}
	if final >= 0 {
		b.WriteString("; earlier attempts:")
	} else {
		b.WriteString("; attempts:")
	}
	skipped := others - maxRenderedAttempts
	if skipped > 0 {
		fmt.Fprintf(&b, " (%d not shown)", skipped)
	}
	written := 0
	for i, a := range attempts {
		if i == final {
			continue
		}
		if skipped > 0 {
			skipped--
			continue
		}
		if written > 0 {
			b.WriteByte(';')
		}
		written++
		b.WriteByte(' ')
		a.writeTarget(&b)
		b.WriteString(": ")
		a.writeErr(&b)
	}
	return b.String()
}

// writeStatement writes the statement the request ran, quoted, when the
// session reports it: `; statement "..."`, or for a batch
// `; batch of N statements, first "..."`.
func (e *ExecutionError) writeStatement(b *strings.Builder) {
	if e.Statement == "" {
		e.writeTable(b)
		return
	}
	if e.BatchSize > 0 {
		fmt.Fprintf(b, "; batch of %d statements, first %q", e.BatchSize, e.Statement)
		return
	}
	fmt.Fprintf(b, "; statement %q", e.Statement)
}

// writeTable writes the request's table, `; table ks.t`, or its keyspace,
// `; keyspace ks`, when known.
func (e *ExecutionError) writeTable(b *strings.Builder) {
	switch {
	case e.Keyspace != "" && e.Table != "":
		fmt.Fprintf(b, "; table %s.%s", e.Keyspace, e.Table)
	case e.Table != "":
		fmt.Fprintf(b, "; table %s", e.Table)
	case e.Keyspace != "":
		fmt.Fprintf(b, "; keyspace %s", e.Keyspace)
	}
}

// Unwrap returns Err. An earlier attempt's error is in Attempts only, so
// errors.Is and errors.As agree with KindOf, which classifies Err.
func (e *ExecutionError) Unwrap() error { return e.Err }

// ExecutionStatus reports what the request may have done on the cluster:
// the most severe status among all attempts, or what the driver learned
// after them, such as a schema change that applied. For an ExecutionError
// built as a literal, which has no status set, it is the most severe status
// of Attempts, NotExecuted, then MaybeExecuted, then PartiallyExecuted, and
// MaybeExecuted when Attempts is empty.
func (e *ExecutionError) ExecutionStatus() ExecutionStatus {
	if e.statusSet {
		return e.status
	}
	if len(e.Attempts) == 0 {
		return MaybeExecuted
	}
	worst := e.Attempts[0].ExecutionStatus
	for _, a := range e.Attempts[1:] {
		if severity(a.ExecutionStatus) > severity(worst) {
			worst = a.ExecutionStatus
		}
	}
	return worst
}

func (*ExecutionError) reportsExecutionStatus() {}

// severity orders statuses NotExecuted < MaybeExecuted < PartiallyExecuted
// < Executed; an undefined status counts as MaybeExecuted.
func severity(s ExecutionStatus) int {
	switch s {
	case NotExecuted:
		return 0
	case PartiallyExecuted:
		return 2
	case Executed:
		return 3
	default:
		return 1
	}
}

// ConditionalUnknown reports whether err is the failure of a possible
// conditional request (ExecutionError.StatementKind is not
// cql.OrdinaryStatement: cql.ConditionalStatement, or the zero
// cql.UnknownStatement, which Retryable and retry.Attempt.Retryable also
// treat as a possible lightweight transaction) that may have applied: its
// ExecutionStatus is not NotExecuted. The outcome of such
// an LWT is unknown whatever the cause, a server's CAS timeout
// (CASWriteUnknownError on Cassandra's protocol 5, a WriteTimeoutError of
// WriteTypeCAS otherwise), the driver's timeout, a lost connection or the
// caller's cancellation; read the row back, with a SERIAL read, before
// sending it again. A SERIAL or LOCAL_SERIAL read is OrdinaryStatement and
// reports false. An error that holds no ExecutionError reports false. To
// tell which of those causes ended the request, use AttemptAs: the server's
// CAS timeout may be an earlier attempt's.
func ConditionalUnknown(err error) bool {
	request, ok := errors.AsType[*ExecutionError](err)
	return ok && request.StatementKind != cql.OrdinaryStatement && request.ExecutionStatus() != NotExecuted
}
