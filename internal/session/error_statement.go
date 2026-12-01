// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"errors"
	"unicode/utf8"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
)

// describeStatement records request's resolved idempotence, statement kind, batch
// kind, batch size, keyspace and table in the ExecutionError in err, and adds its
// statement when the session reports statements in errors
// (ConfigBuilder.WithErrorStatementText): its CQL text cut to the configured
// limit, and for a batch its first statement. Bound values are never added.
// An error that already names a statement keeps it.
func (rt *InternalSessionRuntime) describeStatement(err error, request *InternalExecutionRequest) {
	if request == nil {
		return
	}
	var entries []batchEntry
	if request.batch != nil {
		entries = request.batch.entries
	}
	if failure, ok := errors.AsType[*ExecutionError](err); ok {
		failure.StatementKind = request.statementKind()
		failure.Batch = request.batchKind()
		failure.Keyspace, failure.Table = request.routing.Keyspace, request.routing.Table
		if request.options != nil {
			// A request refused before its options were resolved keeps
			// what the resolved request recorded, if anything.
			failure.Idempotent = request.isIdempotent()
		}
		describeBatchSize(failure, entries, request.batch != nil)
	}
	rt.describe(err, request.statement, entries, request.batch != nil)
}

// describeBatch is describeStatement for a batch refused before it became a
// request.
func (rt *InternalSessionRuntime) describeBatch(err error, batch *Batch) {
	if batch == nil {
		return
	}
	if failure, ok := errors.AsType[*ExecutionError](err); ok {
		failure.Batch = cql.Some(batch.Kind)
		describeBatchSize(failure, batch.entries, true)
	}
	rt.describe(err, "", batch.entries, true)
}

// describeBatchSize records a batch's statement count in failure, whatever
// the statement setting, unless failure already holds one: the count holds
// no CQL text.
func describeBatchSize(failure *ExecutionError, entries []batchEntry, batch bool) {
	if batch && failure.BatchSize == 0 {
		failure.BatchSize = len(entries)
	}
}

// describe adds statement, or the first of a batch's entries, to the
// ExecutionError in err; see describeStatement.
func (rt *InternalSessionRuntime) describe(err error, statement string, entries []batchEntry, batch bool) {
	if rt == nil {
		return
	}
	limit := rt.config.ErrorStatementBytes
	if limit <= 0 {
		return
	}
	failure, ok := errors.AsType[*ExecutionError](err)
	if !ok || failure.Statement != "" {
		return
	}
	if batch {
		if len(entries) == 0 {
			return
		}
		statement = entries[0].statement
	}
	if statement == "" {
		return
	}
	failure.Statement = truncateStatement(statement, limit)
}

// schemaChanged returns the SchemaChangedError for statement, carrying the
// statement's text under the rule and limit describe applies to an
// ExecutionError: only when the session reports statements in errors, cut to
// the configured limit.
func (rt *InternalSessionRuntime) schemaChanged(statement string, reason cqlerr.SchemaChangedReason, previous, current cql.Columns) *cqlerr.SchemaChangedError {
	failure := &cqlerr.SchemaChangedError{Reason: reason, Previous: previous, Current: current}
	if rt != nil && rt.config.ErrorStatementBytes > 0 {
		failure.Statement = truncateStatement(statement, rt.config.ErrorStatementBytes)
	}
	return failure
}

// truncateStatement returns statement cut to at most limit bytes at a
// character boundary, followed by "..." when it was cut.
func truncateStatement(statement string, limit int) string {
	if len(statement) <= limit {
		return statement
	}
	cut := limit
	for cut > 0 && !utf8.RuneStart(statement[cut]) {
		cut--
	}
	return statement[:cut] + "..."
}
