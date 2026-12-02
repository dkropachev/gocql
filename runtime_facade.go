// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql

import (
	"context"

	"github.com/scylladb/gocql/v2/config"
	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/execopt"
	implCluster "github.com/scylladb/gocql/v2/internal/cluster"
	"github.com/scylladb/gocql/v2/internal/codec"
	implSession "github.com/scylladb/gocql/v2/internal/session"
	implSettings "github.com/scylladb/gocql/v2/internal/settings"
)

// Batch collects statements, each with its values, to send as one CQL
// BATCH request. Add and AddUnprepared append a statement; Exec sends the batch, and Apply or RunConditional sends a
// conditional one and reports whether it applied, or returns its rows. The
// batch sends itself on the session its members belong to, as a prepared
// statement executes on the session that prepared it. Reset empties it for
// reuse. Once a batch has grown to its working size,
// appending allocates nothing. A Batch is not safe for
// concurrent use and must not be copied.
//
// Every member must come from one session, which Add and AddUnprepared check; members
// may write tables of different keyspaces. The batch routes by its first member
// whose partition key is known, which needs a prepared member; a batch of
// unprepared members only has no replica to route to. A batch holds at most
// MaxBatchStatements statements.
//
// Kind selects the batch's kind and is sent with every execution. It
// belongs to the batch rather than to each send because the contents decide
// it: a counter batch holds only counter updates, and an unlogged batch is
// chosen because its members share a partition. Set it once when building:
//
//	batch := gocql.Batch{Kind: cql.UnloggedBatch}
//
// Sending checks the members against Kind, with a cql.ValidationError naming
// cql.CounterBatch, as far as the driver can tell a counter update from its
// bind markers and CQL: a member that binds a counter value cannot be in a
// logged batch, an INSERT, which a counter table rejects, cannot be in a
// counter batch, and the two cannot share an unlogged one. A counter update
// that adds only literals is not recognized; the server rejects a wrong
// batch of those. A batch with a counter update is never
// sent with a client timestamp and is not idempotent through the session's
// defaults,
// as a counter statement is not.
//
// The zero Batch is a logged batch, ready to use.
type Batch struct {
	_ noCopy
	b implSession.Batch
	// Kind is the batch's kind, read each time the batch is sent:
	// cql.LoggedBatch (the zero value), cql.UnloggedBatch or
	// cql.CounterBatch. Reset keeps it.
	Kind cql.BatchKind
}

// noCopy makes go vet's copylocks check report a copy of the struct that
// holds it.
type noCopy struct{}

// Lock and Unlock exist only for go vet's copylocks check.
func (*noCopy) Lock()   {}
func (*noCopy) Unlock() {}

// internal returns b's engine with b.Kind applied, or nil for a nil b.
func (b *Batch) internal() *implSession.Batch {
	if b == nil {
		return nil
	}
	b.b.Kind = b.Kind
	return &b.b
}

// StopIteration may be returned by an Each callback to stop successfully.
// A single-error wrapper has the same effect; joined errors remain failures.
// The execution is recorded as successful and all response storage is released.
// Other callback errors are returned unchanged. Borrowed callback fields still
// expire when the callback returns.
var StopIteration = implSession.StopIteration

// Len returns the number of statements in the batch.
func (b *Batch) Len() int { return b.internal().Len() }

// Size returns the bytes of the encoded values of the batch's statements,
// each value's length prefix included. Statement texts and prepared IDs are
// not counted. The server's batch_size_warn_threshold and
// batch_size_fail_threshold measure the mutations the batch makes, which
// follow from these values but also count per-cell overhead and values
// written as CQL literals, so Size is an estimate a caller can use to split a
// batch well below the threshold.
func (b *Batch) Size() int { return b.internal().Size() }

// Reset clears statements while preserving the batch's reusable capacity and
// its Kind.
func (b *Batch) Reset() { b.internal().Reset() }

// Add encodes value with p's parameters straight into storage b owns and
// appends p's statement. Calls on p are concurrency-safe and take no pooled
// query, but appending to b requires exclusive ownership of it. A batch that
// holds members of another session, or already holds MaxBatchStatements, is
// rejected with a *cql.ValidationError and left unchanged, as is a statement
// whose prepared metadata has result columns, such as a SELECT, unless it is
// conditional: the error's Field is "Add", by the rule Prepared.Exec applies.
// The defaults of a
// view made by Prepared.With, such as its Idempotent, do not apply to the
// member: the batch's options are those passed to Exec, Apply or
// RunConditional.
func (b *Batch) Add[P, R any](p *Prepared[P, R], value P) error {
	return p.internal().AddToBatch(b.internal(), value)
}

// AddUnprepared appends an occasional statement of s with value to b without
// preparing it. Parameters are described by statement.BindMarkers, as for
// Session.UnpreparedExec, except that a BATCH cannot name its values: a
// mapping by name without BindMarkers fails with a cql.ValidationError. The
// statement is validated and its parameters compiled on every call, so a
// statement added often is prepared once and added with Add. A member added
// this way gives the batch no routing token; the batch routes by its first
// prepared member's token. Session ownership and MaxBatchStatements are
// checked as by Add.
func (b *Batch) AddUnprepared[P, R any](s *Session, statement cql.Statement[P, R], value P) error {
	return s.internal().UnpreparedAddToBatch(b.internal(), internalStatement(statement), value)
}

// Exec sends b as one CQL BATCH request of b.Kind on the session its members
// belong to. A batch with no members is rejected with a cql.ValidationError
// before anything is sent. A batch known to be conditional is rejected with
// a cql.ValidationError whose Field is "Exec" before it is sent; send it
// with Apply, or with
// RunConditional to read its rows. At most one execopt.CompiledOptions may
// be passed. A BATCH response is a single page, so the paging options,
// execopt.Options.PageSize and Prefetch, do not apply and are ignored: the
// options compiled for statements serve batches too. Options are
// compiled once with Session.CompileOptions and reused, for a one-off batch
// too, so that sending resolves nothing. Do not modify b until the call
// returns. A reused batch sends without allocating.
func (b *Batch) Exec(ctx context.Context, options ...execopt.CompiledOptions) (cql.Result, error) {
	o, ok := oneOption(options)
	if !ok {
		return tooManyOptionsResult()
	}
	return b.internal().Exec(ctx, o)
}

// RunConditional sends a conditional batch as one CQL BATCH request of b.Kind
// and returns its rows as CASBatchRows, whose Applied reports whether the
// batch applied. decoder is a cql.CASRows decoder, typically the Rows of a
// member's statement; it maps the previous values of the columns it names
// and skips the rest. To read [applied] alone, pass cql.CASApplied (X is
// then cql.EmptyRow); Apply does that with nothing to close. A nil decoder
// is rejected with a cql.ValidationError whose Field is "decoder" before
// anything is sent. Which rows the server returns differs between Cassandra and
// ScyllaDB: on ScyllaDB row i belongs to statement i, on Cassandra rows
// belong to rows of the partition. A batch without a conditional member,
// inferred as cql.UnknownStatement describes, is rejected before it is
// sent: it has no [applied] to report, so send it with Exec. An empty batch,
// execopt.CompiledOptions and batch ownership are as for Exec. The rows hold
// a pooled query until they are closed, as Prepared.Run's do. Once they are
// closed, a batch sent again with the same X and decoder reuses their
// storage and allocates nothing.
func (b *Batch) RunConditional[X any](ctx context.Context, decoder cql.RowDecoder[cql.CASResult[X]], options ...execopt.CompiledOptions) (CASBatchRows[X], error) {
	o, ok := oneOption(options)
	if !ok {
		return CASBatchRows[X]{}, tooManyOptionsUnsent()
	}
	rows, err := b.internal().RunConditional(ctx, decoder, o)
	return CASBatchRows[X](rows), err
}

// Apply sends a conditional batch as one CQL BATCH request of b.Kind and
// reports whether it applied, as RunConditional's CASBatchRows.Applied does,
// without the rows to close: it reads only the [applied] column, through
// cql.CASApplied, and releases the response before it returns. The Result is
// that of the execution, and with an error that of the failed execution, as
// for Exec. A batch whose members are all known not to be conditional is
// rejected before it is sent, as by RunConditional. An empty batch,
// execopt.CompiledOptions and batch ownership are as for Exec.
func (b *Batch) Apply(ctx context.Context, options ...execopt.CompiledOptions) (bool, cql.Result, error) {
	rows, err := b.RunConditional(ctx, codec.CASApplied, options...)
	if err != nil {
		return false, implSession.InternalExecutionErrorResult(err), err
	}
	applied, err := rows.Applied()
	result := rows.Result()
	if closeErr := rows.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return false, result, err
	}
	return applied, result, nil
}

// MaxBatchStatements is the most statements one Batch can hold: the native
// protocol counts a BATCH request's statements in an unsigned 16-bit field.
// Add and AddUnprepared reject the statement after it.
const MaxBatchStatements = implCluster.MaxBatchStatements

// Connect opens a session with cfg, which must come from
// config.ConfigBuilder.Build. The config's dialect fixes the protocol version
// and the database: Connect fails when the cluster does not speak that
// version, or is not that database (cqlerr.ServerMismatchError). The zero
// Config is rejected with a *cql.ValidationError. ctx bounds only connecting:
// the session outlives it, and ending ctx later does not close the session.
func Connect(ctx context.Context, cfg config.Config) (*Session, error) {
	settings, err := implSettings.InternalResolvePublic(cfg)
	if err != nil {
		return nil, err
	}
	session, err := implSession.Connect(ctx, settings)
	return (*Session)(session), err
}

// PreparedInfo describes a prepared statement.
//
// The driver fills it; its zero value is empty.
type PreparedInfo struct {
	// Keyspace and Table name the statement's table, when the server
	// reported it.
	Keyspace, Table string
	// PartitionKeyIndexes are the positions of the bind markers that hold the
	// partition key, in key order; the session routes with them.
	PartitionKeyIndexes []int
	// StatementKind classifies the statement: the statement's own Kind, an
	// UnknownStatement resolved as cql.UnknownStatement describes, except
	// that it is ConditionalStatement when the server flagged a lightweight
	// transaction while preparing it, as ScyllaDB does. It is the
	// StatementKind that cqlerr.ExecutionError, retry.Attempt and routing.Info
	// report for the statement's executions.
	StatementKind cql.StatementKind
}
