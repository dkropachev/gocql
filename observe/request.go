// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package observe

import (
	"context"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/routing"
)

// Hooks instruments requests and their attempts from the client side; it is
// the hook for client-side tracing such as OpenTelemetry, and for metrics
// finer than package metrics keeps. Each field is one hook, and a nil field
// is a hook the driver skips, with the work of filling its event. Join
// combines several Hooks. A later release adds hooks as new fields, so
// existing Hooks keep compiling and observe what they did.
//
// Request, Attempt and Prepare see a request, an attempt or a PREPARE start
// and return the context their end hook, RequestEnd, AttemptEnd or
// PrepareEnd, receives with the outcome, so a span a start hook puts in the
// context is the one its end hook ends. The events carry their start, so
// hooks are functions built once and need no closure per request. The
// driver calls an end hook once for each request, attempt or PREPARE: with
// the context the start hook returned, or, when the start hook is nil or
// panics, the context the start hook would have been given.
//
// A start hook that returns nil skips its request, attempt or PREPARE: the
// driver does not call the matching end hook for it. A tracing hook that
// samples returns nil for what it leaves out, as Example_openTelemetry
// does, so its end hook only ever receives a context its start hook
// returned and never ends a span of the caller's, such as its HTTP
// request's, that trace.SpanFromContext would find in the caller's
// context. Skipping a request skips only its RequestEnd: the request's
// Attempt, Prepare and Retry hooks are called as without a Request hook,
// and decide for themselves.
//
// The functions are shared between executions and must be safe for
// concurrent use. The driver calls Request on the caller's goroutine, and
// RequestEnd on the goroutine that ends the request, which may be another
// one, such as the one that closes its Rows. Attempt, AttemptEnd and Retry
// run on the goroutine that sends the attempt or handles its failure: a
// retry or a later page may run on another goroutine than the attempt
// before it, and the speculative attempts of a page run on goroutines of
// their own, concurrently with the page's first attempt and with each
// other, so their hooks run at the same time. A speculative attempt that
// loses can start or end after its request has ended, and after RequestEnd
// returned. PrepareEnd may run on another goroutine than Prepare, because
// concurrent callers share one PREPARE.
//
// A panic in a hook neither reaches the caller nor stops the request: the
// driver recovers it and logs it at error level with the request's context,
// the one Request returned or the caller's without a Request hook (the
// caller's for a CQL trace sampler, which runs before Request), and a
// message of the hook's own, such as "Attempt hook panicked", so that the
// log rate limit keeps one hook's panics from hiding another's. The
// record's attributes are hook, the hook that panicked ("Request",
// "RequestEnd", "Attempt", "AttemptEnd", "Prepare", "PrepareEnd" or
// "Retry"; an execution's CQL trace sampler and a routing policy's Learn
// are logged the same way as "CQLTraceSampler" and "Learn"), request_id,
// the RequestStart.RequestID of the request, absent for the PREPARE of
// Session.Prepare, panic, the value, and stack, the panicking goroutine's
// stack. A panic that Join recovers in a start hook is raised again from
// the joined end hook, so it is logged as its request, attempt or PREPARE
// ends, under the end hook's name.
//
// The zero Hooks observes nothing.
type Hooks struct {
	// Request is called once per request as it is admitted, with the
	// caller's context. The context it returns is passed to RequestEnd, and
	// to Attempt, Prepare and Retry for the request's attempts, PREPAREs and
	// retries, so a span started for the request can parent theirs; the
	// driver uses it for nothing else and never derives cancellation from
	// it. A nil context skips the request's RequestEnd; the request's
	// other hooks then get the caller's context.
	Request func(ctx context.Context, start RequestStart) context.Context
	// RequestEnd is called once with the completed request, with the
	// context Request returned, or the caller's without a Request hook. It
	// is not called for a request whose Request hook returned nil.
	RequestEnd func(ctx context.Context, event RequestEvent)
	// Attempt is called as each attempt, retry or speculative attempt is
	// sent, with the context Request returned, or the caller's context
	// without a Request hook. The context it returns is passed to
	// AttemptEnd; a nil one skips AttemptEnd for the attempt.
	Attempt func(ctx context.Context, start routing.AttemptStart) context.Context
	// AttemptEnd is called once with the completed attempt, with the
	// context Attempt returned for it. routing.AttemptEvent.CQLTrace links
	// the attempt to the server-side CQL trace session when the request runs
	// with CQL tracing.
	AttemptEnd func(ctx context.Context, event routing.AttemptEvent)
	// Prepare is called as the session sends a PREPARE to a host: for
	// Session.Prepare, and again when a request finds the statement not yet
	// prepared on the host it picked, or the host answers that it no longer
	// knows it (PrepareStart.Reprepare). For a request's PREPARE, ctx is the
	// context Request returned for that request, or its caller's context
	// without a Request hook, as for Attempt and Retry; for Session.Prepare
	// it is the caller's context. A request's PREPARE reaches the hooks
	// that observe its execution, as its Attempt and Retry hooks do, and
	// Session.Prepare's the session's (config.Builder.WithHooks). The
	// context it returns is passed to PrepareEnd; a nil one skips
	// PrepareEnd for the PREPARE.
	Prepare func(ctx context.Context, start PrepareStart) context.Context
	// PrepareEnd is called once with the outcome of the PREPARE, with the
	// context Prepare returned for it, possibly on another goroutine than
	// Prepare.
	PrepareEnd func(ctx context.Context, event PrepareEvent)
	// Retry is called after each failed attempt once the driver decided
	// what to do next, with the attempt as the retry policy saw it, the
	// decision the policy requested, and the decision the driver carries
	// out: see RetryEvent. Where the policy requested Next and the query
	// plan has no host left, Applied is Stop and the request fails with the
	// attempt's error. The driver calls it before it waits
	// RetryEvent.Applied's Delay.
	//
	// It gets two contexts. ctx is the context Request returned, or the
	// caller's context without a Request hook: read the request's span from
	// it, as Attempt does. RetryEvent.Context is the execution's context,
	// the caller's bounded by the execution's timeout, as the retry policy
	// sees it: read the request's deadline and cancellation from it.
	Retry func(ctx context.Context, event RetryEvent)
}

// IsZero reports whether h has no hook.
func (h Hooks) IsZero() bool {
	return h.Request == nil && h.RequestEnd == nil && h.Attempt == nil && h.AttemptEnd == nil &&
		h.Prepare == nil && h.PrepareEnd == nil && h.Retry == nil
}

// RequestStart describes a request as it is admitted, before its first attempt.
//
// The driver fills it; its zero value is empty.
type RequestStart struct {
	// Started is when the request was admitted.
	Started time.Time
	// Statement is the CQL text of the request's statement, and empty for a
	// batch.
	Statement string
	// BatchStatements lists the statements of a batch, in order, and is nil
	// otherwise.
	BatchStatements []BatchStatement
	// Values are the values bound to the statement, and empty for a batch,
	// whose BatchStatements carry them; Values.At returns each one's bind
	// marker with it. They are a borrowed view: see BoundValues.
	Values BoundValues
	// Routing describes the request for routing. A field the driver does
	// not know is empty or unset, such as Token when it cannot compute the
	// request's partition key.
	Routing routing.Info
	// SessionID identifies the session that runs the request: the session
	// attribute of the driver's log records, and the SESSION_ID its
	// connections report to the cluster.
	SessionID cql.UUID
	// RequestID identifies the request within the session, as the
	// RequestID of its attempts, PREPAREs and retries does.
	RequestID uint64
	// PageSize is the rows per page the request asks for, as its options
	// resolved it; cql.Unpaged asks for the whole result in one page.
	PageSize int
	// CQLTrace reports that the request's attempts ask the cluster to record
	// CQL trace sessions, by execopt.Options.CQLTrace or by a
	// CQLTraceSampler, the call's or the session's default.
	CQLTrace bool
	// Prepared reports that the request runs a prepared statement, by its
	// prepared ID; it is false for CQL text sent unprepared and for a
	// batch.
	Prepared bool
	// Idempotent reports that the request may be sent again safely, as the
	// statement or execopt.Options.Idempotent, the call's or a default's,
	// decided it. The
	// retry policy sees it as retry.Attempt.Idempotent, and only such a
	// request is sent speculatively.
	Idempotent bool
	// Batch is the kind of batch the request sends; it is unset for any
	// other request.
	Batch cql.Option[cql.BatchKind]
}

// BatchStatement is one statement of a batch request.
//
// The driver fills it; its zero value is empty.
type BatchStatement struct {
	// Statement is the statement's CQL text.
	Statement string
	// Values are the values bound to the statement, a borrowed view: see
	// BoundValues.
	Values BoundValues
}

// RequestEvent describes how a request ended: the RequestStart its Request
// hook received, and its outcome. Since the event carries its start, a
// RequestEnd hook needs no state of its own per request.
//
// The driver fills it; its zero value is empty.
type RequestEvent struct {
	// Err is the request's error, or nil when it succeeded.
	Err error
	// Finished is when the request ended: when its last page arrived or
	// its rows were closed, or when it failed. Finished minus
	// RequestStart.Started includes the time the application spent reading
	// rows between pages; Waited leaves it out.
	Finished time.Time
	// Result describes the execution, also when it failed.
	Result cql.Result
	// RequestStart is what the request ran, as its Request hook received
	// it. Its Values and BatchStatements stay borrowed: they are valid
	// until RequestEnd returns.
	RequestStart
	// Waited is how long the request waited for the cluster: the sum, over
	// its pages, of the time from sending the page's first attempt to the
	// response that served it, retries and speculative attempts included,
	// as metrics.Snapshot's latency percentiles measure each page. A page
	// that failed counts until it failed, also when it was prefetched while
	// the application read the previous page. It leaves out the time the
	// application spent reading rows, so it is the latency to chart for a
	// paged request.
	Waited time.Duration
	// Pages is how many pages the request fetched, the failed one included:
	// one for a statement whose result fits a page or that returns no rows.
	// It is an int, as per-request counts are; the session-wide
	// metrics.Snapshot.Pages is a cumulative uint64 counter.
	Pages int
	// Kind is cqlerr.KindOf(Err), the kind the session's metrics count the
	// error under, and cqlerr.KindUnknown when Err is nil. Outcome tells a
	// success from an error the driver does not classify.
	Kind cqlerr.Kind
}

// Outcome names how the request ended, for a metrics label: "ok" when Err
// is nil, otherwise Kind.String(), so that a success and an unclassified
// error, both KindUnknown, get different labels.
func (e RequestEvent) Outcome() string { return outcome(e.Err, e.Kind) }

// outcome is "ok" for a nil err, otherwise kind's name.
func outcome(err error, kind cqlerr.Kind) string {
	if err == nil {
		return "ok"
	}
	return kind.String()
}
