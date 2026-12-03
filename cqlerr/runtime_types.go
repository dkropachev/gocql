// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cqlerr

import (
	"errors"
	"fmt"

	"github.com/scylladb/gocql/v2/cql"
)

// Query and paging errors.
var (
	// ErrClosed reports use of a closed session, worker, handle or reserved
	// connection.
	ErrClosed = errors.New("gocql: closed")
	// ErrPagingStateLimit reports a paging state over the size limit, or a
	// paging history that grew past its limits.
	ErrPagingStateLimit = errors.New("gocql: paging state history limit exceeded")
	// ErrPagingNoProgress reports that the server returned a paging state
	// the query had already seen, so paging would loop.
	ErrPagingNoProgress = errors.New("gocql: paging made no progress")
	// ErrNoCurrentRow reports that there is no current row: Clone or Retain on
	// Rows, Page or CASBatchRows was called before NextInto returned true,
	// after it returned false, or after Close. An execution that finds no
	// row does not return it: One reports found == false.
	ErrNoCurrentRow = errors.New("gocql: no current row")
)

// SchemaChangedError reports that a schema change invalidated a prepared
// statement: preparing it again on a host, or continuing a row stream, found
// what the statement was compiled for changed, as Reason says. The request
// was not sent. Prepare the statement again; this *Prepared keeps failing.
//
// The driver returns it filled in; its zero value is an error without detail.
type SchemaChangedError struct {
	// Statement is the statement's CQL text when the session was
	// configured with config.Builder.WithErrorStatementText, cut to
	// that setting's limit as ExecutionError.Statement is, and empty
	// otherwise. Error does not print it; the ExecutionError that holds this
	// error names the statement under the same setting.
	Statement string
	// Previous holds the bound parameters the statement had, and Current
	// those the server now reports. They differ when Reason is
	// SchemaChangedParameters.
	Previous, Current cql.Columns
	// Reason is what changed.
	Reason SchemaChangedReason
}

// Error says that a schema change invalidated the prepared statement, and
// why.
func (e *SchemaChangedError) Error() string {
	return "gocql: schema change invalidated the prepared statement: " + e.Reason.String() + "; prepare it again"
}

// SchemaChangedReason is what a schema change changed in a prepared
// statement; see SchemaChangedError. The zero value reports an unspecified
// change. Later releases may add values, so a switch over them needs a
// default case.
type SchemaChangedReason uint8

// Reasons of a SchemaChangedError.
const (
	// SchemaChangedParameters reports that the bound parameters' names,
	// types or order changed.
	SchemaChangedParameters SchemaChangedReason = iota + 1
	// SchemaChangedRouting reports that the statement's routing changed:
	// the order of its partition key parameters, its keyspace or table, or
	// the table's partitioner.
	SchemaChangedRouting
	// SchemaChangedStatementKind reports that the server now classifies the
	// statement differently, as conditional or not
	// (cql.StatementKind).
	SchemaChangedStatementKind
	// SchemaChangedDependency reports that a table or user-defined type the
	// statement depends on changed while a row stream that had already
	// returned rows still needed it.
	SchemaChangedDependency
)

// String describes the change, or returns SchemaChangedReason(n) for a value
// it does not define.
func (r SchemaChangedReason) String() string {
	switch r {
	case 0:
		return "schema changed"
	case SchemaChangedParameters:
		return "bound parameters changed"
	case SchemaChangedRouting:
		return "partition key, table or partitioner changed"
	case SchemaChangedStatementKind:
		return "statement kind changed"
	case SchemaChangedDependency:
		return "a table or type it depends on changed during a row stream"
	default:
		return fmt.Sprintf("SchemaChangedReason(%d)", uint8(r))
	}
}

// Kind returns KindInvalid.
func (e *SchemaChangedError) Kind() Kind { return KindInvalid }
