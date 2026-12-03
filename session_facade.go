// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql

import (
	"context"
	"errors"
	"iter"

	"github.com/scylladb/gocql/v2/config"
	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/event"
	"github.com/scylladb/gocql/v2/execopt"
	implSession "github.com/scylladb/gocql/v2/internal/session"
	implSettings "github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/metrics"
)

// Session owns cluster metadata, pooled connections and typed executions.
// Connect opens a session of the config's config.Dialect:
// [config.ScyllaV4], [config.CassandraV4] or [config.CassandraV5].
// Session.Dialect reports which; one Session type
// serves every dialect. Sessions and their prepared statements are safe for concurrent
// use. Close the session when the application stops using it.
//
// A zero Session was never open: Closed reports true, Dialect returns the zero
// Dialect, Keyspace returns "", Metadata returns nil, Close returns nil, and
// its methods that do work return a cql.ValidationError.
type Session implSession.Session

func (s *Session) internal() *implSession.Session { return (*implSession.Session)(s) }

// Dialect returns the dialect s was opened with.
func (s *Session) Dialect() config.Dialect {
	if s.internal().Core() == nil {
		return 0
	}
	cfg := &s.internal().Data().InternalCfg
	return config.Dialect(implSettings.DialectOf(cfg.Server, cfg.ProtoVersion))
}

// Keyspace returns the session's keyspace, set with
// config.Builder.WithKeyspace, in which Prepare and unqualified table
// names resolve. It returns "" when none was set, and for a nil or zero
// Session. It is fixed for the life of the session.
func (s *Session) Keyspace() string {
	if s.internal().Core() == nil {
		return ""
	}
	return s.internal().Data().InternalCfg.Keyspace
}

// Prepare prepares statement for repeated execution. The returned handle is
// immutable and safe to share between goroutines. It prepares on any eligible
// host, in the session's keyspace (config.Builder.WithKeyspace, which
// Keyspace reports): qualify table names to use another. Prepare is bounded, as a one-page execution is, by ctx and the session's
// default PageTimeout (30s by default) and ExecutionTimeout, whichever expires
// first. Concurrent calls for the same statement and
// keyspace share one PREPARE; a call never fails because another caller's
// context ended. A later call for the same statement and keyspace reuses the
// cached preparation without sending a PREPARE, while the session's prepared
// statement cache (config.Builder.WithPreparedCacheSize, 1000
// statements by default) holds it and no schema change has made it stale.
// The cache spares only that round trip: each call still compiles the
// statement's parameter and row mappings against the metadata and returns a
// new handle with its own, empty pool of queries. Prepare a statement once,
// at setup, and keep and share the handle rather than preparing it per
// request.
func (s *Session) Prepare[P, R any](ctx context.Context, statement cql.Statement[P, R]) (*Prepared[P, R], error) {
	p, err := s.internal().Prepare(ctx, internalStatement(statement), implSession.PrepareOptions{})
	return (*Prepared[P, R])(p), err
}

// PrepareStream prepares a statement for decoding into caller-owned storage.
// The immutable handle can be shared between workers. It validates the streaming
// decoder against server metadata when available; conditional result metadata
// unavailable during preparation is checked on execution. Where and how long
// it prepares are as for Prepare.
func (s *Session) PrepareStream[P, R any](ctx context.Context, statement cql.StreamStatement[P, R]) (*PreparedStream[P, R], error) {
	p, err := s.internal().PrepareStream(ctx, internalStreamStatement(statement), implSession.PrepareOptions{})
	return (*PreparedStream[P, R])(p), err
}

// CompileOptions validates options and compiles them for this session: it
// runs the checks that depend on the session's dialect now, rather than at
// each execution, resolves the overrides against the session's defaults once,
// and picks the compiled form the session's protocol uses. It is the only way
// to make an execopt.CompiledOptions other than the zero value, which uses the
// session defaults. The result belongs to this session: a call, view or
// worker of another session given it fails with a cql.ValidationError whose
// Field is "options", as one given another session's prepared statement
// does. Use context deadlines for per-request time limits. Policy and
// observer objects remain shared and must be safe for concurrent use. An
// invalid value is rejected with a cql.ValidationError, and a setting the
// dialect lacks with a cql.ValidationError wrapping a
// cqlerr.UnsupportedSettingError.
func (s *Session) CompileOptions(options execopt.Options) (execopt.CompiledOptions, error) {
	values, err := internalOptions(options)
	if err != nil {
		return execopt.CompiledOptions{}, err
	}
	o, err := s.internal().CompileOptions(values)
	return execopt.CompiledOptions(o), err
}

// MustCompileOptions is CompileOptions that panics on error, for options
// written from constants and compiled once at setup, such as call options
// shared by many executions:
//
//	quorum := session.MustCompileOptions(execopt.Options{Consistency: cql.Some(cql.ConsistencyQuorum)})
//
// Do not call it in a request path, or on options built from request input:
// a value CompileOptions rejects would panic there. Call CompileOptions and
// return its error instead, as for a Session.UnpreparedExec whose
// consistency a client chose:
//
//	options, err := session.CompileOptions(execopt.Options{Consistency: cql.Some(requested)})
//	if err != nil {
//		return err
//	}
//	result, err := session.UnpreparedExec(ctx, insert, value, options)
func (s *Session) MustCompileOptions(options execopt.Options) execopt.CompiledOptions {
	o, err := s.CompileOptions(options)
	if err != nil {
		panic(err)
	}
	return o
}

// UnpreparedExec executes an occasional statement without preparing it or
// leaving a worker to close. It must return no result columns: a statement
// whose first word is SELECT is rejected with a cql.ValidationError before
// it is sent, as Prepared.Exec rejects one, and any other statement whose
// result has columns fails with that error once it has run. Parameters are
// described by statement.BindMarkers. Without them, cql.DynamicParams takes
// the markers' types from the values, and a positional typed mapping
// (cql.OneParam, cql.OneParamOf, cql.Params of cql.ParamAt fields) the default
// CQL type of each field's Go type: text for string, int for int32, bigint
// for int64, uuid for cql.UUID, timestamp for time.Time and so on. Go int
// has no default, since its width is the platform's and the column may be
// an int or a bigint: a field of int fails before anything is sent; use
// int32 or int64, or set BindMarkers. A wrong width is caught by the server
// only, which rejects the request as invalid: the error then names the
// marker types the driver inferred. A mapping
// by name (cql.Param, cql.ParamsOf), whose marker order only the CQL gives,
// sends its values named, with the protocol's names-for-values flag: one
// value per field, in field order, named after the field and typed by the
// same defaults. The server binds each to the marker of its name, the column
// of a ? marker or x of a :x marker, so every field needs a marker of its
// name and every marker a field: a statement that binds one column twice, or
// a struct with a field the statement does not bind, needs BindMarkers. A Go
// type without a default fails with a cql.ValidationError before anything is
// sent; set BindMarkers with WithBindMarkers. At most one
// execopt.CompiledOptions may be passed; omitting it uses the session defaults.
// A failed execution returns its Result alongside the error, as
// Prepared.Exec does.
func (s *Session) UnpreparedExec[P any](ctx context.Context, statement cql.Statement[P, cql.EmptyRow], value P, options ...execopt.CompiledOptions) (cql.Result, error) {
	o, ok := oneOption(options)
	if !ok {
		return tooManyOptionsResult()
	}
	return s.internal().UnpreparedExec(ctx, internalStatement(statement), value, o)
}

// UnpreparedCommand executes statement, CQL text without bind markers or
// result columns such as DDL, once and unprepared. It is
// UnpreparedExec(ctx, cql.Write(statement, cql.NoParams), cql.NoParams, options...)
// without the statement and parameter values to spell out, and so a
// documented exception to the execution grid: the none cell of the throwaway
// row for a statement with nothing to bind. At most one execopt.CompiledOptions may
// be passed, as for UnpreparedExec.
func (s *Session) UnpreparedCommand(ctx context.Context, statement string, options ...execopt.CompiledOptions) (cql.Result, error) {
	o, ok := oneOption(options)
	if !ok {
		return tooManyOptionsResult()
	}
	return s.internal().UnpreparedExec(ctx, internalStatement(cql.Write(statement, cql.NoParams)), cql.NoParams, o)
}

// UnpreparedOne executes an occasional statement and decodes its first row.
// It reports whether a row exists, clearing dst if none exists. Borrowed fields
// are detached before return; there is no worker or cursor to close. Parameters
// are described by statement.BindMarkers, as for UnpreparedExec. With a nil
// dst it only reports whether a row exists; on a conditional statement a nil
// dst is rejected with a cql.ValidationError before anything is sent: use
// UnpreparedApply. On a conditional statement found is always true, as for
// Prepared.One. At most one execopt.CompiledOptions may be
// passed; omitting it uses the session defaults.
func (s *Session) UnpreparedOne[P, R any](ctx context.Context, statement cql.Statement[P, R], value P, dst *R, options ...execopt.CompiledOptions) (bool, cql.Result, error) {
	o, ok := oneOption(options)
	if !ok {
		return tooManyOptionsFound()
	}
	return s.internal().UnpreparedOne(ctx, internalStatement(statement), value, dst, o)
}

// UnpreparedApply executes an occasional conditional statement, an INSERT,
// UPDATE or DELETE with IF, without preparing it, and reports whether its
// condition applied, as Prepared.Apply does: it reads only the [applied]
// column of the first row, through cql.CASApplied, whatever R is, and
// releases the response before it returns. The Result is that of the
// execution, and with an error that of the failed execution. A statement
// known not to be conditional, such as one whose CQL has no IF, is rejected
// with a cql.ValidationError before it is sent; run it with UnpreparedExec.
// Parameters are described by statement.BindMarkers, as for UnpreparedExec.
// A conditional write that runs often is prepared once and run with
// Prepared.Apply. At most one execopt.CompiledOptions may be passed; omitting
// it uses the session defaults.
func (s *Session) UnpreparedApply[P, R any](ctx context.Context, statement cql.Statement[P, R], value P, options ...execopt.CompiledOptions) (bool, cql.Result, error) {
	o, ok := oneOption(options)
	if !ok {
		return tooManyOptionsFound()
	}
	return s.internal().UnpreparedApply(ctx, internalStatement(statement), value, o)
}

// UnpreparedEach executes an occasional statement, calling fn for every row
// across all pages. Borrowed fields are valid only during fn. Returning StopIteration
// from fn stops successfully; other callback errors are returned. There is no worker or cursor to close. Parameters are
// described by statement.BindMarkers, as for UnpreparedExec. At most one
// execopt.CompiledOptions may be passed; omitting it uses the session defaults. dst is decoded into as for Worker.Each: the
// same pointer for every row, or a new R for each row when dst is nil.
func (s *Session) UnpreparedEach[P, R any](ctx context.Context, statement cql.Statement[P, R], value P, dst *R, fn func(*R) error, options ...execopt.CompiledOptions) (cql.Result, error) {
	o, ok := oneOption(options)
	if !ok {
		return tooManyOptionsResult()
	}
	return s.internal().UnpreparedEach(ctx, internalStatement(statement), value, dst, fn, o)
}

// UnpreparedAll executes an occasional statement and iterates every row
// across all pages, decoding each into dst, as Worker.All does. The statement's
// execution is closed when the loop ends; there is nothing to close.
// A successful run's cql.Result, its warnings, CQL trace and achieved
// consistency, is not available; use UnpreparedEach when the Result
// matters. Parameters are described by statement.BindMarkers, as for
// UnpreparedExec. At most one
// execopt.CompiledOptions may be passed; omitting it uses the session defaults.
func (s *Session) UnpreparedAll[P, R any](ctx context.Context, statement cql.Statement[P, R], value P, dst *R, options ...execopt.CompiledOptions) iter.Seq2[*R, error] {
	o, ok := oneOption(options)
	if !ok {
		return func(yield func(*R, error) bool) { yield(nil, tooManyOptionsUnsent()) }
	}
	return s.internal().UnpreparedAll(ctx, internalStatement(statement), value, dst, o)
}

// ID returns the session's random identifier, sent to nodes as text in the
// SESSION_ID startup option. It remains valid after Close and can correlate
// client observations with system.clients.client_options, where ID().String()
// appears. A zero Session's ID is the zero UUID.
func (s *Session) ID() cql.UUID { return s.internal().ID() }

// AwaitSchemaAgreement waits until every host the host filter accepts and
// the driver considers up reports the same schema version, and returns that
// version, the one the hosts agreed on. It is the version to compare with
// metadata.HostSnapshot.SchemaVersion, which a snapshot reads when it is
// built and does not follow later schema changes. The wait is bounded by ctx
// and the configured schema agreement timeout (config.SchemaChange.Timeout,
// default one minute). A host that is down is skipped, unless
// config.SchemaChange.Hosts is config.SchemaAgreementAllHosts: then it
// counts, cannot report a version, and the wait lasts until it comes back
// or the timeout ends. An up host with no open connection always blocks
// agreement until it reconnects or the timeout ends.
//
// A failure is a *cqlerr.SchemaAgreementError: its Versions, Unreachable
// and Skipped describe the last check, and its Err is
// cqlerr.ErrRequestTimeout when the agreement timeout ran out, ctx's error
// when ctx ended, an error wrapping cqlerr.ErrNoConnections when no host
// is left to wait for,
// or a check's error.
// A schema change statement waits the same way, unless
// config.SchemaChangeWaitNone is set, and fails with the same error, its
// Applied set. On a failure the returned version is the zero UUID.
func (s *Session) AwaitSchemaAgreement(ctx context.Context) (cql.UUID, error) {
	return s.internal().AwaitSchemaAgreement(ctx)
}

// Close stops new work, cancels in-flight requests and returns at once, as
// Worker.Close does. Connections, writers, background goroutines and the
// callbacks still running close and drain in the background; Wait joins them.
// Close is idempotent, returns nil, also for a nil or zero Session, and is
// safe to call from an Each or All callback, a loop body or an observer
// callback. Retained output page leases
// remain valid. Rows, CASBatchRows, Page and RowStream handles left open
// report cqlerr.ErrClosed; close them as usual. Event subscriptions close:
// their Events channels close and their Err reports cqlerr.ErrClosed. Workers
// and StreamWorkers stop with the session: their later calls return
// cqlerr.ErrClosed, and closing them afterwards does nothing more. Prepared
// statements have no Close.
//
// Close cannot interrupt application code: a running Each or All callback,
// or loop body, keeps running, because the borrowed fields that code may
// hold stay valid until it returns. The cancelled iteration then ends at its
// next row.
func (s *Session) Close() error { return s.internal().Close() }

// Wait is meaningful only after Close: before Close, Wait returns nil at
// once. After it, Wait waits until the shutdown Close started has finished:
// connections are closed, and the callbacks, loop bodies, accepted writes and
// goroutines that were running have returned. It returns ctx.Err() if ctx
// ends first, and the shutdown goes on in the background.
// Call Wait after Close when code that follows must not race those
// callbacks, for example before tearing down state an observe.Hooks uses. A
// callback that blocks holds Wait until ctx ends; calling Wait from a
// callback of the same session waits for that callback itself, so bound its
// ctx. Unlike Worker.Wait, which waits for a worker's executions whether or
// not it is closed, Session.Wait waits only for a shutdown Close started.
func (s *Session) Wait(ctx context.Context) error { return s.internal().Wait(ctx) }

// Closed reports whether session shutdown has started.
func (s *Session) Closed() bool { return s.internal().Closed() }

// Metadata returns the current cluster metadata snapshot. It never returns
// nil from a connected session, also after Close, when it keeps returning
// the last snapshot published; a zero Session returns nil, which, as a nil
// *metadata.Snapshot, knows no cluster. It is cheap: it copies nothing,
// returning the session's immutable snapshot, which the lookups then copy
// from. Two calls may return different snapshots, since the session
// publishes a new one for every change, so hold one snapshot for a group of
// lookups that must agree, such as a table and its keyspace's replication.
func (s *Session) Metadata() *metadata.Snapshot { return s.internal().Metadata().Public() }

// Defaults returns the session's execution defaults
// (config.Builder.WithDefaults), which every execution starts from,
// with every field that can be a default set: Consistency,
// SerialConsistency, ExecutionTimeout, PageTimeout, AttemptTimeout,
// PageSize, Prefetch, RetryPolicy, RoutingPolicy and SpeculationPolicy, and
// CQLTraceSampler when the session has one. Idempotent is left unset:
// config.Builder.WithDefaultIdempotence chooses the session's, which
// DefaultIdempotence reports; carry it to a derived configuration with
// WithDefaultIdempotence(s.DefaultIdempotence()).
// To change some settings for some executions, set
// the matching execopt.Options fields; the settings they leave unset stay
// the session's:
//
//	options, err := session.CompileOptions(execopt.Options{Consistency: cql.Some(cql.ConsistencyOne)})
//
// The result is meant for config.Builder.WithDefaults: change it and
// pass it there to start another configuration from this session's
// defaults. Compiled as call options, every field it sets overrides the
// value a Prepared.With view sets. A zero Session returns the driver's
// defaults.
func (s *Session) Defaults() execopt.Options {
	return implSettings.InternalDefaultsToPublic[execopt.Options](s.defaultProfile())
}

// DefaultIdempotence reports whether the session's ordinary statements are
// idempotent by default (config.Builder.WithDefaultIdempotence), which
// Defaults leaves out. A zero Session returns false, the driver's default.
func (s *Session) DefaultIdempotence() bool { return s.defaultProfile().Idempotent }

// defaultProfile returns the session's execution defaults, or the driver's
// for a zero Session.
func (s *Session) defaultProfile() *implSettings.Profile {
	p := s.internal().DefaultProfile()
	if p == nil {
		p = implSettings.DefaultConfig().DefaultProfile
	}
	return p
}

// Metrics returns a copy of the session's counters; see package metrics.
func (s *Session) Metrics() metrics.Snapshot { return s.internal().Metrics() }

// HostMetrics appends a metrics.Host for each host of the session's
// metadata, in the order of Metadata().Hosts(), and then for each host the
// session has a pool for but has not identified yet, such as a contact
// point, to dst and returns the extended slice, as append does, so that a
// caller polling it can reuse one slice: hosts =
// session.HostMetrics(hosts[:0]). A reused slice belongs to one goroutine
// at a time: a caller that polls from several, such as a metrics collector
// a registry calls concurrently, guards it with a lock or appends to a
// slice of its own each time. A host that is down, or that the host
// filter rejects, is listed too, with no connections: its Up and Enabled
// say which. Each Host is read from counters the session keeps per host,
// without stopping requests; reading the connections and requests in flight
// takes each pool's lock. Package cqltrace's reads are not counted. A zero
// Session appends nothing.
func (s *Session) HostMetrics(dst []metrics.Host) []metrics.Host {
	return s.internal().HostMetrics(dst)
}

// RefreshMetadata reloads the topology, the client routes, when the session
// uses them, and the schema Mode loads, then publishes a new Snapshot. A
// topology refresh already under way is shared rather than repeated. ctx
// bounds the wait; the queries themselves use the configured metadata
// timeout.
//
// A part that fails to reload keeps its previous metadata. A failed topology
// or client routes reload is a *cqlerr.PartialRefreshError naming it, and so
// is a keyspace whose schema failed to load. A failed schema listing returns
// the query's error. When both happen, the errors are joined: errors.As
// finds the PartialRefreshError.
// RefreshMetadata also returns ctx's error, cqlerr.ErrClosed once the
// session closes, and cqlerr.ErrNoControl when the session has no control
// connection.
//
// Before it returns, it delivers to subscribers a Schema event of each
// keyspace whose schema it changed in the published snapshot, as Subscribe
// describes, so that a change no server event reported reaches them.
//
// It returns the session's snapshot once the refresh ended, as Metadata
// would: the one published with what reloaded, also beside a
// PartialRefreshError, or an earlier one when the refresh did not run to its
// publication. A zero Session returns nil.
func (s *Session) RefreshMetadata(ctx context.Context) (*metadata.Snapshot, error) {
	err := s.internal().RefreshMetadata(ctx)
	return s.Metadata(), err
}

// RefreshSchema reloads the schema of keyspace, the name as the server
// stores it, over the control connection, then publishes a new Snapshot. It
// leaves the topology and the other keyspaces as they are, so it costs
// less than RefreshMetadata after a schema change the session has not seen
// an event for yet. It loads what config.Metadata.Mode loads: under
// metadata.ModeReplication only the keyspace's options, and nothing under
// metadata.ModeNone or for a keyspace config.Metadata.Keyspaces leaves out,
// for which it returns the current snapshot. ctx bounds the wait; the
// queries themselves use the configured metadata timeout.
//
// A keyspace the server does not hold is removed from the metadata and
// reported as an error that wraps cqlerr.ErrNoKeyspace, and so, as a
// cql.ValidationError, are an empty name and one with a character no
// keyspace name has, anything but ASCII letters, digits and underscores,
// as event.Filter.Keyspace checks: a quoted CQL identifier, with its
// quotes, is not a keyspace name, and metadata.Name converts it. A schema that fails to load keeps the
// keyspace's previous schema and is a *cqlerr.PartialRefreshError naming
// it. RefreshSchema also returns ctx's error, cqlerr.ErrClosed once the
// session closes, and cqlerr.ErrNoControl when the session has no control
// connection.
//
// Before it returns, it delivers to subscribers a Schema event of the
// keyspace when it changed its schema in the published snapshot: an
// event.ChangeDropped of metadata.ObjectKeyspace when it removed the keyspace,
// so a drop no server event reported reaches them, as Subscribe describes.
//
// It returns the session's snapshot once the refresh ended, as Metadata
// would, beside any error. A zero Session returns nil.
func (s *Session) RefreshSchema(ctx context.Context, keyspace string) (*metadata.Snapshot, error) {
	err := s.internal().RefreshSchema(ctx, keyspace)
	return s.Metadata(), err
}

// RefreshPlacement reads the tablets of keyspace.table, a table or materialized
// view, from ScyllaDB's system.tablets and publishes them as the table's
// placement, replacing the tablets the session learned from the responses
// to its requests, and returns the snapshot that holds them. The session
// otherwise learns a tablet only once a request reaches a replica that does
// not own it, so a snapshot's Replicas, PartitionReplicas and TokenRanges
// fail with cqlerr.ErrPlacementUnknown, or report incomplete ranges, for a
// tablet no request has reached; call RefreshPlacement before such a lookup.
// Tablets move afterwards, and the session follows them from responses as
// usual.
//
// It reads every tablet of the table in one query over the control
// connection, bounded by ctx and the metadata request timeout. A keyspace
// that does not use tablets, which includes every keyspace on Cassandra, is
// placed by the snapshot's token ring already: RefreshPlacement then returns
// the current snapshot without a query. A keyspace the snapshot does not
// hold is a cql.ValidationError that wraps cqlerr.ErrNoKeyspace, and a
// table of a tablet keyspace it does not hold, as under
// metadata.ModeReplication, one that wraps cqlerr.ErrNoTable: the session
// keys a table's tablets by its schema. It returns cqlerr.ErrClosed once
// the session closes, and the latest snapshot beside any error but a closed
// session's.
func (s *Session) RefreshPlacement(ctx context.Context, keyspace, table string) (*metadata.Snapshot, error) {
	m, err := s.internal().RefreshPlacement(ctx, keyspace, table)
	return m.Public(), err
}

// WaitMetadata returns the first snapshot pred accepts: the current one, or
// one the session publishes later. It calls pred on the current snapshot,
// then again on the current snapshot after every publication, whatever
// changed it: an event, RefreshSchema, RefreshMetadata, RefreshPlacement or a
// tablet learned from a response. It takes the publication signal before
// each check, so no publication falls between the check and the wait.
// Publications that follow each other quickly may wake it once: pred sees
// the latest snapshot, not every one. pred is not called concurrently.
//
// It returns ctx's error, with the last snapshot pred rejected, when ctx
// ends first, and cqlerr.ErrClosed when the session closes. A nil pred is a
// cql.ValidationError.
//
//	snapshot, err := session.WaitMetadata(ctx, func(m *metadata.Snapshot) bool {
//		_, ok := m.Table("app", "events")
//		return ok
//	})
func (s *Session) WaitMetadata(ctx context.Context, pred func(*metadata.Snapshot) bool) (*metadata.Snapshot, error) {
	if ctx == nil {
		return nil, &cql.ValidationError{Field: "context", Err: errors.New("nil context")}
	}
	if pred == nil {
		return nil, &cql.ValidationError{Field: "predicate", Err: errors.New("nil metadata predicate")}
	}
	for {
		published, done, err := s.internal().MetadataSignal()
		if err != nil {
			return nil, err
		}
		m := s.Metadata()
		if pred(m) {
			return m, nil
		}
		select {
		case <-ctx.Done():
			return m, ctx.Err()
		case <-done:
			return m, cqlerr.ErrClosed
		case <-published:
		}
	}
}

// Subscribe subscribes to matching session events. Close the subscription when
// done consuming it.
//
// Subscribe before reading Session.Metadata, so that no change falls between
// the snapshot and the first event; WaitMetadata does both for a wait on a
// condition. Each event is delivered after the metadata publication that
// reflects it, so a snapshot whose Generation is at least the event's
// already holds the change, unless the event is Incomplete: its schema or
// ring refresh failed, the session retries it and, once it publishes the
// change, delivers a Schema event of the keyspace with
// event.ChangeSchemaComplete, or a Topology event with
// event.ChangeTopologyComplete. A Schema event of a keyspace the session does
// not load, under metadata.ModeNone or outside config.Metadata.Keyspaces,
// is delivered, but no snapshot holds that keyspace. When a metadata
// publication fails, a KindOverflow event with
// event.ChangePublicationResync takes the place of its events. When the queue is full, the queued
// events are discarded and one KindOverflow event takes their place, with
// event.ChangeResync unless it is the session's own Overflow event that
// found the queue full; the subscription stays open, and reading
// Session.Metadata again catches up.
//
// A filter whose Kinds name event.KindStatus while
// config.Metadata.IgnoreEvents turns status events off fails with a
// cql.ValidationError, since the session never receives such an event; the
// other kinds IgnoreEvents takes are still raised by the driver's own
// refreshes. So does a filter whose Kinds name KindOverflow, which every
// subscription receives, one whose Keyspace is set while its non-empty
// Kinds leave out KindSchema, the only kind Keyspace narrows, and one whose
// Capacity is negative or above 65536.
//
// RefreshSchema and RefreshMetadata deliver a Schema event of each keyspace
// whose schema their publication changed, since no server event may report
// what they found: event.ChangeDropped or event.ChangeCreated of
// metadata.ObjectKeyspace for a keyspace dropped or added, and
// event.ChangeSchemaRefreshed for one changed; metadata.Diff finds what
// changed in it. Every ring refresh, periodic, after a control reconnect or
// RefreshMetadata's, delivers a Topology event of each host it found added
// (event.ChangeNewNode) or removed (event.ChangeRemovedNode), so a change
// whose server event was lost, or that IgnoreEvents turned off, reaches
// subscribers too; a change a server event reported is delivered once. After
// the control connection reconnects and reloads the metadata, every
// subscription receives a KindOverflow event with
// event.ChangeControlResync, since server events may have been lost while
// it was down.
//
// The subscription's Events channel closes when the subscription is closed
// and when the session shuts down; event.Subscription.Err then reports
// cqlerr.ErrClosed for a shutdown. Subscribe on a closed session fails with
// cqlerr.ErrClosed.
func (s *Session) Subscribe(filter event.Filter) (*event.Subscription, error) {
	sub, err := s.internal().Subscribe(filter)
	return sub.Public(), err
}
