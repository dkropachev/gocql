// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

// Package execopt holds the per-execution settings of gocql statements: Options
// and its compiled form, the options of preparation and of streaming queries.
//
// # Which setting wins
//
// A request starts from the session's default profile
// (config.ConfigBuilder.WithDefaultProfile), and each Options field that is
// set overrides the matching field of that profile: a cql.Option whose Set
// is true, a non-nil Retry, Speculation, Routing or CQLTraceSampler, a
// non-empty Keyspace or CustomPayload, and a non-zero PageSize. A field left
// unset keeps the session's value, so options never reset a setting they do
// not name. Idempotent, when set, overrides the statement's
// cql.Statement.Idempotent and the profile's Idempotent.
//
// The options of a call to a view made by gocql.Prepared.With are laid over
// the view's defaults by the same rule, field by field, before they are laid
// over the profile, so the order, lowest first, is: the session's default
// profile, the view's fields, and the call's. Observers join, the view's first, and a HostID
// brings its ShardID and AnyShardFallback with it. The cql.Option flags,
// CQLTrace, NoSessionObserver and AnyShardFallback among them, let a call
// clear what a view sets: cql.Some(false) replaces the view's cql.Some(true).
// gocql.Prepared.With on a view lays its options over the view's defaults by
// the same rule.
//
// Options.ExecutionTimeout, when set, replaces the profile's ExecutionTimeout, so it can
// lengthen the limit as well as shorten it, and cql.Some(time.Duration(0))
// removes it. The resulting limit and the call's context both bound the whole
// execution, retries, every page Rows fetches and the time the caller spends
// between pages included, and whichever expires first ends it.
// Options.PageTimeout replaces the profile's PageTimeout the same way; it
// bounds each page fetch on its own, within the execution's deadline. The
// default profile sets a 30s PageTimeout and no ExecutionTimeout.
//
// Preparation takes no Options. Session.Prepare and Session.PrepareStream are
// bounded, as a one-page execution is, by their context and the session's
// default profile PageTimeout and ExecutionTimeout, whichever expires first. A
// statement the driver prepares again during an execution, after an
// UNPREPARED error or on a host that has not seen it, is bounded by the
// deadlines of that execution and its page.
package execopt

import (
	"time"

	"github.com/scylladb/gocql/v2/cql"
	implRouting "github.com/scylladb/gocql/v2/internal/routing"
	implSession "github.com/scylladb/gocql/v2/internal/session"
	"github.com/scylladb/gocql/v2/observe"
	"github.com/scylladb/gocql/v2/retry"
	"github.com/scylladb/gocql/v2/routing"
)

// Options overrides execution settings. Its zero value uses session defaults.
// Session.CompileOptions validates and freezes Options into CompiledOptions
// once; compile recurring overrides once and pass them to concurrent calls,
// or give them to a statement with Prepared.With. Use context deadlines for
// request time limits without rebuilding options.
type Options struct { //nolint:govet // field order is the reading order of the API spec, not memory layout
	// Consistency replaces the profile's consistency level when set.
	Consistency cql.Option[cql.Consistency]
	// SerialConsistency, when set, replaces the profile's
	// config.Profile.SerialConsistency, the serial consistency of conditional
	// statements; unset keeps it. It must be cql.ConsistencySerial or cql.ConsistencyLocalSerial:
	// another level is rejected with a cql.ValidationError.
	SerialConsistency cql.Option[cql.Consistency]
	// ExecutionTimeout, when set, replaces the profile's ExecutionTimeout: it bounds the whole
	// execution, retries, pages and the time between pages included. A set
	// zero means no limit.
	ExecutionTimeout cql.Option[time.Duration]
	// PageTimeout, when set, replaces the profile's PageTimeout: it bounds
	// each page fetch, retries included. A set zero means no limit.
	PageTimeout cql.Option[time.Duration]
	// PageSize is the rows per page; zero keeps the profile's, and
	// cql.Unpaged requests the whole result in one response. A negative
	// value, or one above cql.Unpaged, the largest the protocol carries, is
	// rejected with a cql.ValidationError.
	PageSize int
	// Prefetch replaces the profile's prefetch, config.ProfileBuilder.WithPrefetch,
	// when set.
	Prefetch cql.Option[bool]
	// Idempotent, when set, replaces the statement's cql.Statement.Idempotent
	// and the profile's Idempotent for the execution: cql.Some(true) marks it
	// safe to run more than once, cql.Some(false) marks it unsafe. Unset, an
	// execution is idempotent when its statement or its profile is, and a
	// batch when every member is or its profile is.
	Idempotent cql.Option[bool]
	// Now, when set, is the server's current time for the execution, which
	// decides TTL and expiry; it is sent in whole seconds since the Unix
	// epoch, and finer precision is dropped. A time whose seconds do not fit
	// in an int32, before 1901 or after 2038, is rejected with a
	// cql.ValidationError. Only native protocol 5 carries it: on a session
	// of another dialect, Session.CompileOptions and every execution fail
	// with a cqlerr.UnsupportedSettingError, and nothing is sent. There is
	// no option for a write timestamp: name it in the statement, with USING
	// TIMESTAMP ? bound to a parameter.
	Now cql.Option[time.Time]
	// Keyspace replaces the session's keyspace for the execution; empty keeps
	// it. Only native protocol 5 (CassandraV5) carries a request's keyspace:
	// on a ScyllaV4 or CassandraV4 session, a keyspace other than the
	// session's fails Session.CompileOptions and every execution with a
	// cqlerr.UnsupportedSettingError. Qualify the table names instead.
	Keyspace string
	// CQLTrace, set true, asks the cluster to record a CQL trace session of
	// every attempt in system_traces. cql.Result.CQLTraces names the
	// sessions, failed attempts' included; package cqltrace reads them. Set
	// false, it traces nothing, whatever the view's defaults or the
	// profile's config.ProfileBuilder.WithCQLTraceSampler would choose.
	// Unset, those choose. This is server-side tracing, unrelated to
	// client-side instrumentation such as OpenTelemetry, which uses
	// observe.Hooks.
	CQLTrace cql.Option[bool]
	// CQLTraceSampler replaces the profile's sampler,
	// config.ProfileBuilder.WithCQLTraceSampler, for the execution; nil
	// keeps it. A set CQLTrace still wins over it.
	CQLTraceSampler func(routing.Info) bool
	// CustomPayload is the custom payload sent with every request of the
	// execution. Compiling copies the entries and their values, so the
	// caller may change or reuse the slice afterwards.
	CustomPayload []cql.PayloadEntry
	// HostID sends the request to the host with this host ID when set,
	// without consulting the profile's routing policy: a pin here takes
	// precedence over a routing.SingleTarget policy, whose target and
	// AnyShardFallback then do not apply.
	HostID cql.Option[cql.UUID]
	// ShardID sends the request on a connection of this shard of the node
	// HostID names; it requires HostID. The request stays on the shard,
	// failing when it has no connection, unless AnyShardFallback is set.
	// Only ScyllaDB has shards: on a session of another dialect,
	// Session.CompileOptions and every execution fail with a
	// cqlerr.UnsupportedSettingError, and nothing is sent.
	ShardID cql.Option[uint32]
	// AnyShardFallback, set true, lets a request pinned to ShardID use
	// another shard of HostID when ShardID has no connection or the host has
	// no such shard, as metadata.Target.AnyShardFallback does for a
	// routing.SingleTarget policy; set true, it requires ShardID. Set false,
	// or unset, the request stays on ShardID; a call sets false to keep the
	// shard of a view whose defaults fall back. A HostID brings its own
	// AnyShardFallback when laid over a view. A conditional request, or one
	// with SERIAL or LOCAL_SERIAL consistency, stays on ShardID regardless.
	AnyShardFallback cql.Option[bool]
	// Retry replaces the profile's retry policy; nil keeps it. Use
	// retry.NeverRetry{} to disable retries.
	Retry retry.Policy
	// Routing replaces the profile's routing policy,
	// config.ProfileBuilder.WithRouting, for the execution; nil keeps it.
	// A routing.NewPolicy built with invalid options fails
	// Session.CompileOptions with its error. HostID, when set, still pins
	// the request without consulting it.
	Routing routing.Policy
	// Speculation replaces the profile's speculation policy; nil keeps it.
	// Use retry.NoSpeculation{} to disable speculation. Set it on a
	// statement with Prepared.With to speculate only that statement's
	// executions, or per call through Session.CompileOptions. A request
	// that cannot speculate reports why in cql.Result.SpeculationSkipped;
	// a Prepared.With view whose statement cannot fails its calls.
	Speculation retry.SpeculationPolicy
	// Observer observes the execution as well as the session's hooks
	// (config.ConfigBuilder.WithObserver), joined after them as observe.Join
	// joins them: each hook calls the session's first, then this one's, and
	// the context this Request hook receives is the one the session's
	// returned. The zero Hooks adds nothing. To observe an execution with
	// Observer alone, set NoSessionObserver too.
	Observer observe.Hooks
	// NoSessionObserver, set true, leaves the session's hooks out of the
	// execution, so Observer alone observes it, or nothing does when
	// Observer is the zero Hooks. Set false, it keeps them in, for a call on
	// a view whose defaults leave them out.
	NoSessionObserver cql.Option[bool]
}

// CompiledOptions is an immutable snapshot of execution overrides, made by
// gocql.Session.CompileOptions; the session chooses its compiled form, which
// may depend on its dialect and protocol. One-shot calls take it per call,
// and Prepared.With and PreparedStream.With take it as the defaults of a view
// and of its workers. Reuse it for recurring execution settings; the zero value uses session
// defaults. Compiling validates overrides, copies payloads and precomputes
// request settings. Options compiled for another session resolve their
// overrides against the executing session's defaults, and that session's
// dialect checks them, at each execution. CompiledOptions controls
// execution; PrepareOptions controls statement preparation.
type CompiledOptions implSession.CompiledOptions

// Values returns an independent copy of the original overrides for deriving
// another set. It does not include inherited session defaults. Policy and
// observer objects remain shared and must support concurrent use.
func (o CompiledOptions) Values() Options {
	return publicOptions(implSession.CompiledOptions(o).Values())
}

// PrepareOptions selects the keyspace and host of preparation.
// The zero value uses the session's keyspace and any eligible host.
// Use CompiledOptions for execution settings.
type PrepareOptions struct {
	// Keyspace is the keyspace to prepare in; empty uses the session's.
	// Only native protocol 5 (CassandraV5) carries it: on a ScyllaV4 or
	// CassandraV4 session, a keyspace other than the session's fails
	// Prepare with a cqlerr.UnsupportedSettingError. Qualify the table names
	// instead.
	Keyspace string
	// HostID prepares on the host with this host ID when set, and on any
	// eligible host otherwise.
	HostID cql.Option[cql.UUID]
}

// StreamOptions chooses caller-storage decoding and its receive mode. The zero
// value buffers one response page on a multiplexed connection. Incremental
// reserves a connection for bounded receive scratch. Both modes require seeded
// output capacity and disable prefetch and speculation. Cancelling a stream
// while it waits for a response never reuses its stream ID early: a buffered
// stream leaves the ID in use until the response arrives, while an
// incremental stream, which reads its reserved connection itself, closes that
// connection. Closing an incremental stream between rows instead reads the
// rest of a current response of up to 1 MiB and keeps the connection.
//
// Back-pressure comes from paging: a stream requests the next page only when
// NextInto reaches the end of the current one. An incremental stream also
// reads the current response from its socket only as the decoder needs it,
// never in the background, so a slow consumer keeps its reserved connection
// and lets the transport's flow control hold back the server.
//
// The profile's ExecutionTimeout bounds the whole stream, and PageTimeout each page:
// by default only the page, by 30s. A buffered stream's page ends when its
// response has arrived. An incremental stream reads its page as NextInto
// decodes it, so the page lasts until the stream moves to the next one, and
// the time the consumer spends on that page's rows counts toward
// PageTimeout; a consumer slower than that sets a longer PageTimeout.
//
// Execution overrides come from the CompiledOptions of
// gocql.PreparedStream.With, as for a prepared statement.
type StreamOptions struct {
	// Limits bounds the receive scratch of the stream. Only DiscardBytes and
	// MaxGrowBytes apply to a buffered stream: a non-zero MaxMetadataBytes,
	// ReadAheadBytes or MaxTransformBytes without Incremental is rejected
	// with a cql.ValidationError.
	Limits StreamLimits
	// Incremental decodes the response as it arrives on a reserved
	// connection, instead of buffering one page.
	Incremental bool
}

// StreamLimits bounds the receive scratch of an incremental stream, which
// holds no response page: its memory is these budgets, whatever the size of
// the result. A buffered stream instead holds one response page at a time,
// bounded by the session's frame and decompression limits; of these fields
// only DiscardBytes and MaxGrowBytes apply to it. Streams never prefetch.
//
// Zero or unset fields take defaults, so the zero StreamLimits is ready to
// use. A negative field, or a MaxTransformBytes below 16, is rejected with a
// cql.ValidationError.
type StreamLimits struct {
	// MaxMetadataBytes caps a page's result metadata. Default 1 MiB.
	MaxMetadataBytes int64
	// ReadAheadBytes is how much the stream reads ahead of the decoder.
	// Default 32 KiB.
	ReadAheadBytes int
	// DiscardBytes is the scratch used to skip unread data, by a buffered
	// stream as well as an incremental one. Default 32 KiB.
	DiscardBytes int
	// MaxTransformBytes caps the scratch a decompressing stream holds.
	// Default two maximum protocol v5 segment payloads, about 256 KiB.
	MaxTransformBytes int64
	// MaxGrowBytes lets a row outgrow its seeded storage, buffered or
	// incremental: a []byte or slice destination, at any depth (a blob, a
	// list or set, a map's entries, a StreamCell, a Decimal's digits),
	// whose value needs more than its capacity grows to fit while the row's
	// growth stays within this many bytes, counted as elements times their
	// size; a value that would exceed it fails the row with a
	// cql.StreamCapacityError. A grown destination keeps its capacity for
	// later rows, so growth is paid once per destination. Unset, the
	// default, allows 1 MiB per row; cql.Some(int64(0)) allows none, for a
	// stream whose seeded capacities are exact, so that an oversized value
	// fails instead of allocating.
	MaxGrowBytes cql.Option[int64]
}

func publicOptions(o implSession.Options) Options {
	v := Options{
		Retry: o.Retry, Speculation: o.Speculation, Routing: implRouting.PublicPolicy(o.Routing),
		CQLTraceSampler: o.CQLTraceSampler, Observer: o.Observer, Keyspace: o.Keyspace,
		CustomPayload: o.CustomPayload, ExecutionTimeout: o.ExecutionTimeout, PageTimeout: o.PageTimeout,
		Prefetch: prefetchFlag(o.Prefetch), PageSize: o.PageSize, ShardID: o.ShardID,
		SerialConsistency: o.SerialConsistency, Consistency: o.Consistency,
		HostID: o.HostID, Idempotent: o.Idempotent, CQLTrace: o.CQLTrace,
		NoSessionObserver: o.NoSessionObserver, AnyShardFallback: o.AnyShardFallback,
	}
	if o.Now.Set {
		v.Now = cql.Some(time.Unix(int64(o.Now.Value), 0).UTC())
	}
	return v
}

// prefetchFlag is the public form of an internal prefetch override.
func prefetchFlag(pages cql.Option[int]) cql.Option[bool] {
	return cql.Option[bool]{Value: pages.Value != 0, Set: pages.Set}
}
