// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

// Statement pairs CQL text with a typed parameter encoder and row decoder.
// Nil Params or Rows means none when its type is EmptyParams or EmptyRow.
// NewStatement, Select and Write build one with its type arguments inferred.
// BindMarkers supplies parameter metadata for unprepared execution; Prepare
// takes that metadata from the server. Idempotent marks a statement safe to
// run more than once. The driver classifies a statement as ordinary or
// conditional from its CQL and Rows, unless WithKind declares its Kind; see
// StatementKind.
//
// The zero Statement has no CQL, which preparation and execution reject with a
// ValidationError.
type Statement[P, R any] struct {
	// CQL is the statement text sent to the server.
	CQL string
	// Params encodes P. It may be nil when P is EmptyParams.
	Params ParamEncoder[P]
	// Rows decodes R. It may be nil when R is EmptyRow.
	Rows RowDecoder[R]
	// BindMarkers supplies parameter metadata for unprepared execution.
	// Without it, DynamicParams takes its markers' types from the values,
	// and a positional mapping (OneParam, OneParamOf, Params of ParamAt
	// fields, ParamsOf with ByPosition) the default CQL type of each
	// field's Go type, the type its built-in codec maps first: text for
	// string, int for int32, bigint for int64, uuid for UUID, timestamp
	// for time.Time, blob for []byte, a list for a slice. Go int has none,
	// since its width is the platform's: use int32 or int64. A
	// mapping by name (Param, ParamsOf without ByPosition), whose markers'
	// order only the CQL gives, sends its values named, one per field typed
	// by the same defaults, so the server binds each to the marker of its
	// name; a batch cannot name its values and needs BindMarkers for it.
	// Unprepared execution rejects any other statement with parameters (P
	// other than EmptyParams) without BindMarkers, such as one of a Go type
	// without a default, such as int or a struct with a CQLCodec method.
	// Only the server checks an inferred type against its column: one of
	// the wrong width, int64 for an int column, fails with a server
	// InvalidQuery error that names the inferred marker types. Preparation
	// obtains this metadata from the server instead.
	BindMarkers Columns
	// Kind is the statement's kind. Left unset, UnknownStatement, the driver
	// infers it when the statement is prepared or bound: from Rows and from a
	// scan of CQL for an IF (see StatementKind). A Kind set in a literal is
	// only a hint, checked against that inference as before; WithKind sets it
	// and declares it, UnknownStatement included, and the driver then trusts
	// it and does not scan CQL for it. A declared kind is a promise the driver cannot check for a statement
	// executed without preparation. A prepared statement that the server
	// reports as conditional, as ScyllaDB does, is conditional whatever was
	// declared.
	Kind StatementKind
	// Idempotent marks the statement safe to run more than once: speculative
	// execution requires it, and retry.Safe moves a request that may have
	// executed to another host only when it is set. Prepared statements,
	// their queries and batch members carry it; a batch is idempotent when
	// every member is. The session's default idempotence
	// (config.Builder.WithDefaultIdempotence) marks every ordinary
	// statement idempotent, and execopt.Options.Idempotent overrides both
	// for one execution.
	Idempotent bool
	// CounterUpdate declares that the statement updates a counter, an UPDATE of a
	// counter column such as SET n = n + ?. The driver recognizes a counter
	// update by the counter columns of a prepared statement's bind markers; a
	// statement executed without preparation has no column types to show it,
	// so only this declaration tells the driver. A counter statement gets no
	// client timestamp, is not idempotent by the session's default (only
	// Idempotent or execopt.Options.Idempotent makes it so), and as a batch
	// member it is a counter update. CounterUpdate does not change Kind: a counter
	// update is ordinary. CounterUpdate on a conditional statement, declared or
	// inferred, or on one Select built, is rejected with a ValidationError.
	// WithCounterUpdate sets it.
	CounterUpdate bool
	// selectBuilt marks a statement Select built: preparation and
	// unprepared execution reject one that is not a SELECT. Copies and the
	// With methods keep it.
	selectBuilt bool
	// declared marks Kind as set by WithKind, so that the driver trusts it.
	declared bool
}

// NoParams is the one spelling of "no parameters", at both ends: pass it to
// NewStatement, Select or Write as the encoder, where a nil one leaves P
// without a type to infer, and to Exec, One, Run and the other calls as the
// value. It is the EmptyParams value, which is its own encoder (see
// EmptyParams.Compile), so cql.EmptyParams{} is the same thing spelled longer.
var NoParams EmptyParams

// Compile makes EmptyParams, the input type of a statement without bind
// markers, its own ParamEncoder, so NoParams serves as both the encoder and
// the value. It rejects bind markers.
func (EmptyParams) Compile(columns Columns) (CompiledParams[EmptyParams], error) {
	return emptyParams.Compile(columns)
}

// NewStatement returns a statement of text with params and rows, its type
// arguments inferred from them. It is not Idempotent; use WithIdempotent.
func NewStatement[P, R any](text string, params ParamEncoder[P], rows RowDecoder[R]) Statement[P, R] {
	return Statement[P, R]{CQL: text, Params: params, Rows: rows}
}

// Select returns a statement that reads rows, a SELECT, with params and rows,
// its type arguments inferred from them. A read runs as often as it is
// retried without changing anything, so it is Idempotent. The statement
// remembers that Select built it, also in its copies: preparation and
// unprepared execution reject it with a ValidationError when its CQL is not
// a SELECT, so a write (an INSERT, UPDATE, DELETE or BATCH, a conditional
// one or one of a counter included) never runs Idempotent by accident.
// Build any other statement with NewStatement, and mark it with
// WithIdempotent(true) when running it twice is safe.
func Select[P, R any](text string, params ParamEncoder[P], rows RowDecoder[R]) Statement[P, R] {
	return Statement[P, R]{CQL: text, Params: params, Rows: rows, Idempotent: true, selectBuilt: true}
}

// Write returns a statement that returns no rows, such as an INSERT, UPDATE
// or DELETE, with params, P inferred from it; a conditional one, with an IF,
// returns the [applied] row instead and is run with Apply. It is not
// Idempotent; use WithIdempotent when running it twice is safe.
func Write[P any](text string, params ParamEncoder[P]) Statement[P, EmptyRow] {
	return Statement[P, EmptyRow]{CQL: text, Params: params, Rows: emptyRows}
}

// WithKind returns a copy of s with Kind set to kind and declared: the driver
// trusts the kind and does not scan the CQL for an IF. Declare
// OrdinaryStatement for a statement that is not conditional,
// ConditionalStatement for a lightweight transaction, and UnknownStatement
// for a statement the caller cannot or will not classify, such as DDL or
// text typed by a user: it stays unknown, is not inferred, and the driver
// runs it as it runs any statement not known to be ordinary, with no client
// timestamp, no speculation, replicas in a fixed order, and not idempotent by
// the session's default. A statement left undeclared, never passed to
// WithKind, is classified by the driver as StatementKind describes.
func (s Statement[P, R]) WithKind(kind StatementKind) Statement[P, R] {
	s.Kind = kind
	s.declared = true
	return s
}

// WithCounterUpdate returns a copy of s with CounterUpdate set: it declares that the
// statement updates a counter, which the driver cannot tell for a statement
// executed without preparation. See Statement.CounterUpdate.
func (s Statement[P, R]) WithCounterUpdate() Statement[P, R] {
	s.CounterUpdate = true
	return s
}

// WithIdempotent returns a copy of s with Idempotent set to idempotent.
func (s Statement[P, R]) WithIdempotent(idempotent bool) Statement[P, R] {
	s.Idempotent = idempotent
	return s
}

// WithBindMarkers returns a copy of s whose BindMarkers are markers, the
// parameter metadata of unprepared execution, for a statement whose markers
// unprepared execution cannot infer (see BindMarkers). Columns.Specs
// passes metadata the driver returned, such as a prepared statement's
// BindMarkers.
func (s Statement[P, R]) WithBindMarkers(markers ...ColumnSpec) Statement[P, R] {
	s.BindMarkers = NewColumns(markers...)
	return s
}
