// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package link

// The slots, grouped by the API they serve. Each comment names the function
// type the slot holds, and says who fills it when the engine does.
var (
	// ConfigResolve holds func(config.Config) (settings.Config, error).
	ConfigResolve = NewSlot("config.Config.resolve")
	// DefaultsFromEngine holds func(*settings.Profile) execopt.Options.
	DefaultsFromEngine = NewSlot("config.defaultsOf")
)

// Package cql's codec runtime, which the engine drives. Each comment names the
// function type, with cql's types.
var (
	// NewParamWriter holds func(*wire.Builder, cql.Columns, bool) *cql.ParamWriter.
	NewParamWriter = NewSlot("cql.newParamWriter")
	// ResetParamWriter holds func(*cql.ParamWriter, *wire.Builder, cql.Columns, bool).
	ResetParamWriter = NewSlot("cql.resetParamWriter")
	// FinishParamWriter holds func(*cql.ParamWriter) error.
	FinishParamWriter = NewSlot("cql.finishParamWriter")
	// CaptureParamCells holds func(*cql.ParamWriter, unsafe.Pointer, int): the
	// pointer is the first element of n cells laid out as ParamCellType.
	CaptureParamCells = NewSlot("cql.captureParamCells")
	// ParamCellType holds func() reflect.Type, the type CaptureParamCells writes.
	ParamCellType = NewSlot("cql.paramCellType")
	// SetParamOwnership holds func(*cql.ParamWriter, bool).
	SetParamOwnership = NewSlot("cql.setParamOwnership")
	// EncodeDynamicBorrowed holds func(cql.DataType, cql.Value) (cql.Bytes,
	// cql.CellState, error), which encodes with cql.ValueCodec without
	// copying borrowed payloads.
	EncodeDynamicBorrowed = NewSlot("cql.encodeDynamicBorrowed")
	// ReadValue holds func(*wire.Cursor, cql.DataType, *wire.Lease, bool) (cql.ValueReader, error).
	ReadValue = NewSlot("cql.readValue")
	// NewValueReader holds func(cql.DataType, cql.CellState, wire.Chain, *wire.Lease) cql.ValueReader.
	NewValueReader = NewSlot("cql.newValueReader")
	// RowReaderFromCursor holds func(cql.Columns, *wire.Cursor, *wire.Lease) cql.RowReader.
	RowReaderFromCursor = NewSlot("cql.rowReaderFromCursor")
	// NewRowReader holds func(cql.Columns, wire.Chain, *wire.Lease) *cql.RowReader.
	NewRowReader = NewSlot("cql.newRowReader")
	// FinishRowReader holds func(*cql.RowReader) error.
	FinishRowReader = NewSlot("cql.finishRowReader")
	// BeginStreamRow holds func(*cql.StreamRowReader).
	BeginStreamRow = NewSlot("cql.beginStreamRow")
	// FinishStreamRow holds func(*cql.StreamRowReader) error: it fails
	// unless every column of the row was read or skipped.
	FinishStreamRow = NewSlot("cql.finishStreamRow")
	// NewStreamRowReader holds func(cql.Columns, *wire.Stream, *cql.StreamRowReader) (*cql.StreamRowReader, error);
	// a nil prior validates the columns afresh.
	NewStreamRowReader = NewSlot("cql.newStreamRowReader")
	// StreamReaderStorageBytes holds func(*cql.StreamRowReader) int64.
	StreamReaderStorageBytes = NewSlot("cql.streamReaderStorageBytes")
	// DetachRow holds func(plan any, dst any) bool: it detaches the
	// row at dst when plan is a built-in plan, and reports whether it did.
	DetachRow = NewSlot("cql.detachRow")
	// ManagesRowDestination holds func(plan any) bool.
	ManagesRowDestination = NewSlot("cql.managesRowDestination")
	// PreservesRowDestination holds func(plan any) bool.
	PreservesRowDestination = NewSlot("cql.preservesRowDestination")
	// ConditionalRows holds func(decoder any) bool: it reports whether
	// decoder is a cql.CASDecoder decoder.
	ConditionalRows = NewSlot("cql.conditionalRows")
	// DynamicParams holds func(encoder any) bool: it reports whether
	// encoder is cql.DynamicParams, whatever the variable now holds.
	DynamicParams = NewSlot("cql.dynamicParams")
	// CASApplied holds func() cql.RowDecoder[cql.CASRow[cql.EmptyRow]]:
	// the driver's own cql.CASApplied.
	CASApplied = NewSlot("cql.casApplied")
	// BuiltinCodec holds func(reflect.Type) any: the driver's own copy of the
	// predeclared cql codec for a Go type, such as cql.UUIDCodec for
	// cql.UUID, or nil when cql keeps no copy for the type.
	BuiltinCodec = NewSlot("cql.builtinCodec")
	// RepeatedMarkers holds func(encoder any, markers cql.Columns) error: it
	// rejects a built-in parameter mapping that binds one named field to two
	// markers of one name.
	RepeatedMarkers = NewSlot("cql.repeatedMarkers")
	// InferBindMarkers holds func(encoder any, byName bool) (cql.Columns,
	// bool, error): it returns the bind markers of an unprepared execution
	// of a built-in positional parameter mapping, or with byName of a
	// mapping by name, named after its fields, from its fields' default CQL
	// types, and whether encoder can infer them at all.
	InferBindMarkers = NewSlot("cql.inferBindMarkers")
)

// Package cql's Result, which the engine fills in. The functions take and
// return Results by value, so no Result escapes through the indirect call.
var (
	// CloneResult holds func(cql.Result) cql.Result.
	CloneResult = NewSlot("cql.cloneResult")
	// MergeResult holds func(dst, src cql.Result) cql.Result.
	MergeResult = NewSlot("cql.mergeResult")
	// ResultAddWarnings holds func(cql.Result, []string) cql.Result.
	ResultAddWarnings = NewSlot("cql.Result.addWarnings")
	// ResultAddCQLTrace holds func(cql.Result, cql.CQLTraceRef) cql.Result.
	ResultAddCQLTrace = NewSlot("cql.Result.addCQLTrace")
	// ResultAddCustomPayload holds func(cql.Result, cql.PayloadEntry) cql.Result.
	ResultAddCustomPayload = NewSlot("cql.Result.addCustomPayload")
	// ResultSetDiagnostics holds func(cql.Result, []string, []cql.CQLTraceRef, []cql.PayloadEntry) cql.Result.
	ResultSetDiagnostics = NewSlot("cql.Result.setDiagnostics")
)

// BuiltinFieldTypes holds func(stream bool) []structmap.BuiltinFieldType: the
// Go field types package cql maps without configuration, for RowOf and
// ParamsOf, or for cql.StreamRowOf. cmd/cqlgen reads it.
var BuiltinFieldTypes = NewSlot("cql.builtinFieldTypes")

// Package cqlerr's server errors, which the engine decodes and builds.
var (
	// DecodeServerError holds func(body any, warnings []string,
	// failureReasonMap bool, rateLimitCode int) cqlerr.ServerError. body has
	// the methods I32, U16, U8, Str, Strings, ShortBytes and ReadErrorMap of a
	// response body positioned at an ERROR's code.
	DecodeServerError = NewSlot("cqlerr.decodeServerError")
	// ServerErrorMessage holds func(cqlerr.ServerError, string, []string): it
	// sets a server error's message and warnings, for engine tests.
	ServerErrorMessage = NewSlot("cqlerr.serverErrorMessage")
	// NewAttemptError holds func(err error, timeout time.Duration, inFlight
	// int, executed bool) error: the failure of one attempt on one
	// connection.
	NewAttemptError = NewSlot("cqlerr.newQueryError")
	// PartialBatchAttempt holds func(err error) error: the error of an
	// attempt of an unlogged or counter batch, err, reporting an
	// Unavailable or Overloaded rejection as MaybeExecuted.
	PartialBatchAttempt = NewSlot("cqlerr.partialBatchAttempt")
	// UnsupportedSetting holds func(error) (string, bool): the Setting of
	// err when it is a *cqlerr.UnsupportedSettingError, so that
	// cql.ValidationError does not repeat it.
	UnsupportedSetting = NewSlot("cqlerr.unsupportedSetting")
)

// Package metadata's Snapshot, a handle on the engine's snapshot.
var (
	// NewSnapshot holds func(src any) *metadata.Snapshot: it wraps the
	// engine's snapshot src.
	NewSnapshot = NewSlot("metadata.newSnapshot")
	// SnapshotSource holds func(*metadata.Snapshot) any: it returns the
	// engine's snapshot a Snapshot wraps.
	SnapshotSource = NewSlot("metadata.snapshotSource")
	// SchemaDataType holds func(*metadata.Keyspace, string) (cql.DataType,
	// error): it parses a schema type string, resolving user types from
	// the keyspace. Package internal/metadata fills it.
	SchemaDataType = NewSlot("metadata.schemaDataType")
	// FunctionSignature holds func(name string, args []string) string: the
	// key of a function or aggregate in metadata.Keyspace's maps. Package
	// metadata fills it.
	FunctionSignature = NewSlot("metadata.signature")
)

// Package routing's policies and package metadata's routes, which the engine
// implements. The engine fills these slots; the public packages call them
// once a session exists.
var (
	// BuildPolicy holds func(single bool, options routing.Options, target
	// metadata.Target) routing.Policy: the session's
	// implementation of a policy NewPolicy (or, with single, SingleTarget)
	// describes.
	BuildPolicy = NewSlot("routing.buildPolicy")
	// BuiltinPolicy holds func(routing.Policy) (routing.Policy, bool): the
	// session's implementation behind a policy NewPolicy or SingleTarget
	// returned. Package routing fills it.
	BuiltinPolicy = NewSlot("routing.builtinPolicy")
	// PolicyConfigError holds func(routing.Policy) error: the configuration
	// error of a policy, found without a snapshot: a nil argument given to a
	// routing combinator, such as FilterHosts, a Forward or Funcs without
	// its policy or function, or a NewPolicy given invalid options, at any
	// depth of combinators and Forward wrappers; nil for any other policy.
	// Package routing fills it.
	PolicyConfigError = NewSlot("routing.configError")
	// PolicyLocality holds func(routing.Policy) (datacenter, rack string):
	// the Options.Datacenter and Options.Rack of the NewPolicy a policy is,
	// or wraps through Forward, FilterHosts, Prefer or Concat's first
	// policy; empty for any other policy. Package routing fills it.
	PolicyLocality = NewSlot("routing.policyLocality")
	// BuiltinOptionsError holds func(routing.Policy) error: the error of the
	// options of the session's implementation of a NewPolicy policy, as
	// BuildPolicy built it, and nil for any other policy. Package
	// internal/routing fills it.
	BuiltinOptionsError = NewSlot("routing.builtinOptionsError")
	// ReplicaTargets holds func(*metadata.Snapshot, routing.Info)
	// []metadata.Target: the replicas of the request's token, in placement
	// order, as the snapshot holds them, read-only.
	ReplicaTargets = NewSlot("routing.replicaTargets")
	// ReplicaTargetRoute holds func(*metadata.Snapshot, metadata.Target,
	// token int64) (metadata.Route, bool): the route routing.ReplicaRoutes gives a
	// replica of the token, and false when the snapshot has no such host.
	ReplicaTargetRoute = NewSlot("routing.replicaTargetRoute")
	// RouteTo holds func(*metadata.Snapshot, cql.UUID) (metadata.Route,
	// bool): a route to any shard of the host with the ID.
	RouteTo = NewSlot("routing.routeTo")
	// HostPlan holds func(*metadata.Snapshot) routing.Plan: a lazy plan of
	// a route to every host.
	HostPlan = NewSlot("routing.hostPlan")
	// ReplicaPlan holds func(*metadata.Snapshot, routing.Info)
	// routing.Plan: a lazy plan of the routes routing.ReplicaRoutes yields.
	ReplicaPlan = NewSlot("routing.replicaPlan")
	// PlanRoutes holds func(routing.Policy, routing.Info, *metadata.Snapshot)
	// ([]metadata.Route, error): the routes a session tries for a request.
	PlanRoutes = NewSlot("routing.planRoutes")
	// RouteHost holds func(host unsafe.Pointer) (id cql.UUID, usable bool):
	// what a metadata.Route's host reports.
	RouteHost = NewSlot("metadata.routeHost")
	// RouteShardOf holds func(host unsafe.Pointer, token int64) int32.
	RouteShardOf = NewSlot("metadata.routeShardOf")
	// RouteLocality holds func(host unsafe.Pointer) (datacenter, rack
	// string).
	RouteLocality = NewSlot("metadata.routeLocality")
	// RouteEnabled holds func(host unsafe.Pointer) bool: whether the host
	// filter accepts a metadata.Route's host.
	RouteEnabled = NewSlot("metadata.routeEnabled")
)

// NewSubscription holds func(events <-chan event.Event, close func())
// *event.Subscription: package event's handle on a session's subscription.
var NewSubscription = NewSlot("event.newSubscription")

// IsMurmur3Partitioner holds func(routing.TokenPartitioner) bool: whether a
// partitioner is routing's built-in Murmur3 one.
var IsMurmur3Partitioner = NewSlot("routing.isMurmur3Partitioner")

// NewBoundValues holds func(columns cql.Columns, n int, src any, at
// func(src any, i int) cql.ValueReader) observe.BoundValues: a view of n
// values whose i-th at reads from src.
var NewBoundValues = NewSlot("observe.newBoundValues")

// CompileUntracked holds func(*gocql.Session, execopt.Options)
// (execopt.CompiledOptions, error): Session.CompileOptions for executions the
// session's metrics leave out, such as package cqltrace's reads.
var CompileUntracked = NewSlot("gocql.compileUntracked")

// SnapshotErrorCounts holds func(metrics.Snapshot, []atomic.Uint64)
// metrics.Snapshot, and HostErrorCounts func(*metrics.Host,
// []atomic.Uint64): they load the session's per-cqlerr.Kind error counts,
// indexed by kind, into a metrics.Snapshot's or metrics.Host's ErrorsOf.
var (
	SnapshotErrorCounts = NewSlot("metrics.snapshotErrorCounts")
	HostErrorCounts     = NewSlot("metrics.hostErrorCounts")
)
