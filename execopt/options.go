// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

// Package execopt holds the per-execution settings of gocql statements: Options
// and its compiled form, and the options of streaming queries.
//
// # Which setting wins
//
// A request starts from the session's execution defaults
// (config.Builder.WithDefaults, laid over the driver's defaults by
// this rule), and each Options field that is set overrides the matching
// default: a cql.Option whose Set
// is true, a non-nil RetryPolicy, SpeculationPolicy, RoutingPolicy or CQLTraceSampler, a
// non-empty CustomPayload, and a non-zero PageSize. A field left
// unset keeps the session's value, so options never reset a setting they do
// not name. Idempotent, when set, overrides the statement's
// cql.Statement.Idempotent and the session's default idempotence
// (config.Builder.WithDefaultIdempotence).
//
// The options of a call to a view made by gocql.Prepared.With are laid over
// the view's defaults by the same rule, field by field, before they are laid
// over the session's defaults, so the order, lowest first, is: the session's
// defaults, the view's fields, and the call's. Hooks join, the view's
// first, and a Target replaces the view's as a unit, its shard and fallback
// with it. The cql.Option flags, CQLTrace and SessionHooks among them,
// let a call clear what a view sets: cql.Some(false) replaces the view's
// cql.Some(true).
//
// Options.ExecutionTimeout, when set, replaces the default ExecutionTimeout, so it can
// lengthen the limit as well as shorten it, and a set zero,
// cql.Some[time.Duration](0), removes it. The resulting limit and the call's context both bound the whole
// execution, retries, every page Rows fetches and the time the caller spends
// between pages included, and whichever expires first ends it.
// Options.PageTimeout replaces the default PageTimeout the same way; it
// bounds each page fetch on its own, within the execution's deadline, and
// Options.AttemptTimeout each attempt of a page, within the page's. The
// driver's defaults set a 30s PageTimeout and no ExecutionTimeout or
// AttemptTimeout.
//
// Preparation takes no Options. Session.Prepare and Session.PrepareStream are
// bounded, as a one-page execution is, by their context and the session's
// default PageTimeout and ExecutionTimeout, whichever expires first. A
// statement the driver prepares again during an execution, after an
// UNPREPARED error or on a host that has not seen it, is bounded by the
// deadlines of that execution and its page.
package execopt

import (
	"context"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	implRouting "github.com/scylladb/gocql/v2/internal/routing"
	implSession "github.com/scylladb/gocql/v2/internal/session"
	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/observe"
	"github.com/scylladb/gocql/v2/retry"
	"github.com/scylladb/gocql/v2/routing"
)

// Options overrides execution settings. Its zero value uses session defaults.
// Session.CompileOptions validates and freezes Options into CompiledOptions
// once; compile recurring overrides once and pass them to concurrent calls,
// or give them to a statement with Prepared.With, which compiles them on the
// statement's session. Use context deadlines for
// request time limits without rebuilding options.
//
// A value Session.CompileOptions rejects fails with a cql.ValidationError
// whose Field is the Go name of the field: "Consistency",
// "SerialConsistency", "ExecutionTimeout", "PageTimeout", "AttemptTimeout",
// "PageSize",
// "Target", "Partition.Table" or "CustomPayload". RoutingPolicy and SpeculationPolicy fail with their
// policy's own cql.ValidationError, such as that of a routing.NewPolicy
// option. A RetryPolicy or SpeculationPolicy that implements cql.Validator,
// such as a retry.Backoff with a negative Min or a retry.FixedSpeculation
// whose After is not positive, fails with Field "RetryPolicy" or
// "SpeculationPolicy" (in the session's defaults, "WithDefaults.RetryPolicy"
// or "WithDefaults.SpeculationPolicy").
type Options struct { //nolint:govet // field order is the reading order of the API spec, not memory layout
	// Consistency replaces the default consistency level when set.
	Consistency cql.Option[cql.Consistency]
	// SerialConsistency, when set, replaces the default serial consistency
	// of conditional statements; unset keeps it. It must be cql.ConsistencySerial or cql.ConsistencyLocalSerial:
	// another level is rejected with a cql.ValidationError.
	SerialConsistency cql.Option[cql.Consistency]
	// ExecutionTimeout, when set, replaces the default ExecutionTimeout: it bounds the whole
	// execution, retries, pages and the time between pages included. A set
	// zero means no limit.
	ExecutionTimeout cql.Option[time.Duration]
	// PageTimeout, when set, replaces the default PageTimeout: it bounds
	// each page fetch, retries included. A set zero means no limit.
	PageTimeout cql.Option[time.Duration]
	// AttemptTimeout, when set, replaces the default AttemptTimeout, which
	// the driver's defaults leave off: it bounds how long each attempt
	// waits for its response once sent. When it runs out the attempt fails
	// with cqlerr.ErrTimeoutNoResponse (cqlerr.KindTimeout, MaybeExecuted)
	// and the retry policy decides what follows, as for any failed attempt:
	// retry.Safe moves an idempotent ordinary statement, or one that was
	// not sent, to the next host. A node that stops answering then costs
	// one AttemptTimeout instead of the whole PageTimeout. The timed-out
	// request keeps its stream until the server answers it or the
	// connection closes. Set it below PageTimeout, so that a retry fits in
	// the page's time; PageTimeout and ExecutionTimeout still bound every
	// attempt. A set zero means no limit. An incremental stream
	// (StreamOptions.Incremental enabled) ignores it.
	AttemptTimeout cql.Option[time.Duration]
	// PageSize is the rows per page when set; unset keeps the default, and
	// cql.Some(cql.Unpaged) requests the whole result in one response. A set
	// value below 1, or one above cql.Unpaged, the largest the protocol
	// carries, is rejected with a cql.ValidationError. One, which reads one
	// row, sends this page size when the call's or the view's options set it,
	// and otherwise the default capped at 2, an unpaged default included, so
	// the server reads no rows One discards. Exec, Apply and the batch
	// calls read no further page. RunPage and Worker.RunPage read one page of
	// this size, and ReadPage fills this many rows; a page size that changes
	// per request is compiled into options for each size, or for a few
	// sizes once. An unpaged result has no next page, so a Prefetch laid
	// under or over cql.Unpaged, the session's, a view's or the call's, is
	// ignored.
	PageSize cql.Option[int]
	// Prefetch, when set, chooses whether Rows, Each, All and Pages request
	// the next page as soon as a page arrives (true), so they hold at most two
	// response pages, one of them in flight, or only when the current one
	// is consumed (false). Unset keeps the default, true. Each, All and
	// Pages that stop early, by the callback's error or by leaving the
	// loop, cancel the page in flight and discard it. Elsewhere, in Exec,
	// Apply, One, RunPage, ReadPage, the batch calls and streams, it is
	// ignored, and so it is when the resolved PageSize is cql.Unpaged,
	// which leaves no next page.
	Prefetch cql.Option[bool]
	// Idempotent, when set, replaces the statement's cql.Statement.Idempotent
	// and the session's default idempotence
	// (config.Builder.WithDefaultIdempotence) for the execution:
	// cql.Some(true) marks it safe to run more than once, a conditional
	// statement included, and cql.Some(false) marks it unsafe. Unset, an
	// execution is idempotent when its statement is, or when the session's
	// default is and it is an ordinary statement, and a batch when every
	// member is or the default is. It is not a session default: Build
	// rejects it in config.Builder.WithDefaults.
	Idempotent cql.Option[bool]
	// Now, when non-nil, is called for every attempt, speculative attempts
	// and retries included, and each page of a result is fetched by its own
	// attempts, to get the server's current time for that attempt, which
	// decides TTL and expiry; nil inherits a view's, if any. A session cannot default it:
	// WithDefaults rejects it. The time is sent in
	// whole seconds since the Unix epoch, and finer precision is dropped.
	//
	// The routing.NowInfo says which attempt it is called for, so that a
	// func can keep one value for all the pages and attempts of an
	// execution, or read the clock anew for a retry:
	//
	//	Now: func(i routing.NowInfo) time.Time {
	//		if i.Attempt > 1 {
	//			return time.Now() // a retry
	//		}
	//		return started // the page's first attempt
	//	}
	//
	// Speculative attempts run concurrently, so Now must be safe for
	// concurrent use. A fixed time is func(routing.NowInfo) time.Time
	// { return t }. A time whose seconds do not fit in an int32, before 1901
	// or after 2038, fails the attempt with a cql.ValidationError of Field
	// "Now", before anything is sent. Only native protocol 5
	// carries it: on a session of another dialect, Session.CompileOptions
	// and every execution fail with a cql.ValidationError wrapping a
	// cqlerr.UnsupportedSettingError, and nothing is sent. There is no
	// option for a write timestamp: name it in the statement, with USING
	// TIMESTAMP ? bound to a parameter.
	Now func(routing.NowInfo) time.Time
	// CQLTrace, set true, asks the cluster to record a CQL trace session of
	// every attempt in system_traces. cql.Result.CQLTraces names the
	// sessions, failed attempts' included; package cqltrace reads them. Set
	// false, it traces nothing, whatever the view's defaults or the
	// default CQLTraceSampler would choose.
	// Unset, those choose. This is server-side tracing, unrelated to
	// client-side instrumentation such as OpenTelemetry, which uses
	// observe.Hooks.
	CQLTrace cql.Option[bool]
	// CQLTraceSampler is a function the driver asks, once per request as it
	// is admitted, whether to record a server-side CQL trace session of the
	// request's attempts, so that a sample of traffic can be traced. It
	// receives the caller's context, before any observe.Hooks.Request hook
	// ran, so it can trace the requests whose incoming client-side span is
	// sampled, and the request's routing.Info. It must be safe for
	// concurrent use and fast, and replaces the default sampler for the
	// execution; nil keeps it, and the driver's default has none. A set
	// CQLTrace still wins over it. Tracing writes to system_traces, so
	// sample sparingly.
	CQLTraceSampler func(context.Context, routing.Info) bool
	// CustomPayload is the custom payload sent with every request of the
	// execution. Compiling copies the entries and their values, so the
	// caller may change or reuse the slice afterwards.
	CustomPayload []cql.PayloadEntry
	// Target, when set, sends the request to its host, without consulting
	// the default routing policy, and to its shard when its ShardID is
	// set: the request stays on that shard, failing when it has no
	// connection, unless its AnyShardFallback lets it use another shard of
	// the host, as for a routing.SingleTarget policy, whose own target then
	// does not apply. A conditional request, or one with SERIAL or
	// LOCAL_SERIAL consistency, stays on the shard regardless. A Target
	// with a zero HostID, or with AnyShardFallback and no ShardID, is
	// rejected with a cql.ValidationError. Only ScyllaDB has shards: a
	// ShardID on a session of another dialect fails
	// Session.CompileOptions and every execution with a cql.ValidationError
	// wrapping a cqlerr.UnsupportedSettingError, and nothing is sent. Laid
	// over a
	// view, a set Target replaces the view's whole.
	Target cql.Option[metadata.Target]
	// Partition, when set, routes the request to the replicas of its
	// partition, as routing.Info.Keyspace, Table and Token describe it to
	// the routing policy: it routes an unprepared statement or a batch of
	// unprepared members, which the driver gives no token, and overrides the
	// token the driver computes for a prepared statement or a batch. Its
	// Keyspace, when empty, is the statement's, or else the session's. A
	// Partition with an empty Table is rejected with a cql.ValidationError
	// whose Field is "Partition.Table". It replaces v1's Query.RoutingKey:
	// compute the token with metadata.Snapshot.Token, or with a
	// routing.TokenPartitioner over routing.NewPartitionKey. Laid over a
	// view, a set Partition replaces the view's whole. Target, when set,
	// still pins the request.
	Partition cql.Option[routing.Partition]
	// RetryPolicy replaces the default retry policy, retry.Safe{MaxAttempts: 3}
	// unless the session's defaults choose another; nil keeps it. Use
	// retry.NeverRetry{} to disable retries.
	RetryPolicy retry.Policy
	// RoutingPolicy replaces the default routing policy for the execution; nil
	// keeps it. The driver's default is routing.NewPolicy(routing.Options{}),
	// token-aware and preferring config.Builder.WithLocalDatacenter.
	// A routing.NewPolicy built with invalid options fails
	// Session.CompileOptions with its error. Target, when set, still pins
	// the request without consulting it. The session opens pools only for
	// the hosts its default policy uses; a policy here that routes a
	// request elsewhere, such as to another datacenter, opens the pool of
	// each host it reaches and waits for it, and those pools then stay open
	// for the session's life. A policy with latency-aware routing learns
	// from the requests it routes, so compile it once and share it.
	RoutingPolicy routing.Policy
	// SpeculationPolicy replaces the default speculation policy, none unless the
	// session's defaults choose one; nil keeps it.
	// Use retry.NoSpeculation{} to disable speculation. Set it on a
	// statement with Prepared.With to speculate only that statement's
	// executions, or per call through Session.CompileOptions. A request
	// that cannot speculate reports why in cql.Result.SpeculationSkipped;
	// a Prepared.With view whose statement cannot fails its calls.
	SpeculationPolicy retry.SpeculationPolicy
	// Hooks observe the execution as well as the session's hooks
	// (config.Builder.WithHooks), joined after them as observe.Join
	// joins them: each start hook calls the session's first, then this
	// one's, each end hook this one's first, and the context this Request
	// hook receives is the one the session's returned. The zero Hooks adds
	// nothing. To observe an execution with these Hooks alone, set
	// SessionHooks to cql.Some(false) too.
	Hooks observe.Hooks
	// SessionHooks, set false, leaves the session's hooks
	// (config.Builder.WithHooks) out of the execution, so Hooks
	// alone observe it, or nothing does when Hooks is the zero Hooks.
	// Set true, it keeps them in, for a call on a view whose defaults leave
	// them out. Unset keeps them, or what the view chose.
	SessionHooks cql.Option[bool]
}

// CompiledOptions is an immutable snapshot of execution overrides, made by
// gocql.Session.CompileOptions; the session chooses its compiled form, which
// may depend on its dialect and protocol. One-shot calls take it per call;
// Prepared.With and PreparedStream.With take Options and compile them on
// the statement's session. Reuse it for recurring execution settings; the
// zero value uses session defaults. Compiling validates overrides, copies
// payloads and precomputes request settings. A non-zero CompiledOptions
// belongs to the session that compiled it: a call of another session given
// it fails with a cql.ValidationError whose Field is "options", before
// anything is sent; compile the Options again for each session, from Values
// if need be. The zero value belongs to every session.
type CompiledOptions implSession.CompiledOptions

// Defaults is the CompiledOptions that overrides nothing: a call given it runs
// with the session's defaults, or with those of the view it is made on. It is
// the zero CompiledOptions under a name that reads at the call site, as in
// p.Exec(ctx, v, execopt.Defaults), and like the zero value it belongs to
// every session. It is a variable only because Go has no constant structs: do
// not assign to it.
//
// Pass Defaults for an ordinary call. For a call that changes a setting, pass
// the result of Session.CompileOptions, compiled once and reused; for a
// setting every call of a statement shares, put it in the defaults of a view,
// Prepared.With, instead of passing it each time.
var Defaults CompiledOptions

// Values returns an independent copy of the original overrides for deriving
// another set. It does not include inherited session defaults. Policy and
// observer objects remain shared and must support concurrent use.
func (o CompiledOptions) Values() Options {
	return publicOptions(implSession.CompiledOptions(o).Values())
}

// StreamOptions chooses caller-storage decoding and its receive mode. The zero
// value buffers one response page on a multiplexed connection. An enabled
// Incremental reserves a connection for bounded receive scratch, so
// execopt.IncrementalLimits{Enabled: true} is an incremental stream with the
// default limits. Both modes decode into the caller's storage, growing it
// within MaxGrowBytes, and disable prefetch and speculation. Cancelling a
// stream while it waits for a response never reuses its stream ID early: a
// buffered stream leaves the ID in use until the response arrives, while an
// incremental stream, which reads its reserved connection itself, closes
// that connection. Closing an incremental stream between rows instead reads the rest of a current
// response of up to 1 MiB and keeps the connection.
//
// Back-pressure comes from paging: a stream requests the next page only when
// NextInto reaches the end of the current one. An incremental stream also
// reads the current response from its socket only as the decoder needs it,
// never in the background, so a slow consumer keeps its reserved connection
// and lets the transport's flow control hold back the server.
//
// The ExecutionTimeout bounds the whole stream, and PageTimeout each page:
// by default only the page, by 30s. A buffered stream's page ends when its
// response has arrived. An incremental stream reads its page as NextInto
// decodes it, so the page lasts until the stream moves to the next one, and
// the time the consumer spends on that page's rows counts toward
// PageTimeout; a consumer slower than that sets a longer PageTimeout.
//
// A buffered stream holds one response page at a time, bounded by the
// session's frame and decompression limits; an incremental stream holds no
// response page, and its memory is the IncrementalLimits budgets, whatever
// the size of the result. Streams never prefetch. A negative DiscardBytes
// or MaxGrowBytes is rejected with a cql.ValidationError.
//
// Execution overrides come from the Options of gocql.PreparedStream.With,
// as for a prepared statement.
type StreamOptions struct {
	// Incremental, when its Enabled is true, decodes the response as it
	// arrives on a reserved connection, within its limits, instead of
	// buffering one page. The zero IncrementalLimits buffers one page.
	Incremental IncrementalLimits
	// DiscardBytes is the scratch used to skip unread data, by a buffered
	// stream as well as an incremental one. Zero takes the default, 32 KiB.
	DiscardBytes int
	// MaxGrowBytes lets a row outgrow its destinations' storage, buffered or
	// incremental: a []byte or slice destination, at any depth (a blob, a
	// list or set, a map's entries, a StreamCell, a Decimal's digits),
	// whose value needs more than its capacity grows to fit while the row's
	// growth stays within this many bytes, counted as elements times their
	// size; a value that would exceed it fails the row with a
	// cql.StreamCapacityError. A grown destination keeps its capacity for
	// later rows, so growth is paid once per destination. Unset, the
	// default, allows 1 MiB per row; cql.Some(0) allows none, for a stream
	// whose destinations' capacities are exact, so that an oversized value fails
	// instead of allocating.
	MaxGrowBytes cql.Option[int]
}

// IncrementalLimits bounds the receive scratch of an incremental stream,
// StreamOptions.Incremental. Its zero value is off; with Enabled set, a zero
// field takes its default, so IncrementalLimits{Enabled: true} is ready to
// use. A negative field, or a
// MaxTransformBytes below 16, is rejected with a cql.ValidationError.
type IncrementalLimits struct {
	// Enabled turns incremental decoding on. The other fields are ignored
	// while it is false.
	Enabled bool
	// MaxMetadataBytes caps a page's result metadata. Default 1 MiB.
	MaxMetadataBytes int
	// ReadAheadBytes is how much the stream reads ahead of the decoder.
	// Default 32 KiB.
	ReadAheadBytes int
	// MaxTransformBytes caps the scratch a decompressing stream holds.
	// Default two maximum protocol v5 segment payloads, about 256 KiB.
	MaxTransformBytes int
}

func publicOptions(o implSession.Options) Options {
	v := Options{
		RetryPolicy: o.Retry, SpeculationPolicy: o.Speculation, RoutingPolicy: implRouting.PublicPolicy(o.Routing),
		CQLTraceSampler: o.CQLTraceSampler, Hooks: o.Hooks, Now: o.Now,
		CustomPayload: o.CustomPayload, ExecutionTimeout: o.ExecutionTimeout, PageTimeout: o.PageTimeout, AttemptTimeout: o.AttemptTimeout,
		Prefetch: prefetchFlag(o.Prefetch), PageSize: o.PageSize, Target: o.Target, Partition: o.Partition,
		SerialConsistency: o.SerialConsistency, Consistency: o.Consistency,
		Idempotent: o.Idempotent, CQLTrace: o.CQLTrace, SessionHooks: o.SessionHooks,
	}
	return v
}

// prefetchFlag is the public form of an internal prefetch override.
func prefetchFlag(pages cql.Option[int]) cql.Option[bool] {
	return cql.Option[bool]{Value: pages.Value != 0, Set: pages.Set}
}
