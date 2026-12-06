// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import "fmt"

// StatementKind classifies a statement as ordinary or conditional (a
// lightweight transaction). The driver infers it when the statement is
// prepared or, unprepared, bound, and reports it as gocql.PreparedInfo.StatementKind,
// retry.Attempt.Routing.StatementKind and routing.Info.StatementKind. A
// statement may instead declare its kind with Statement.WithKind, as the
// builders of Session.Query do: the driver then trusts it and does not scan
// the CQL. A declared UnknownStatement stays unknown and is run
// conservatively: see Statement.WithKind. The zero StatementKind is UnknownStatement. Later releases may
// add values, so a switch over them needs a default case.
type StatementKind uint8

// Statement kinds.
const (
	// UnknownStatement is a statement not yet classified, such as a
	// routing.Info a test builds without a kind, which routes as possibly
	// conditional. The driver classifies every statement it runs: it is
	// conditional when its Rows is a CASRows decoder, or when its CQL is an
	// INSERT, UPDATE, DELETE or BATCH with an IF outside string literals,
	// quoted identifiers and comments; otherwise it is ordinary, a SELECT
	// included. ScyllaDB also reports whether a prepared statement is
	// conditional, which makes it conditional. A SELECT run at SERIAL or
	// LOCAL_SERIAL consistency stays ordinary in every report, but runs a
	// Paxos round, so the driver routes it as a conditional statement: a
	// custom routing policy checks routing.Info.Conditional().
	UnknownStatement StatementKind = iota

	// OrdinaryStatement is a statement known not to be conditional.
	OrdinaryStatement

	// ConditionalStatement is a conditional (lightweight transaction) statement,
	// which returns an [applied] row. The driver sends it no client
	// timestamp, tries replicas in a fixed order without shuffling, keeps a
	// strict shard pin, and never speculates it. Only an INSERT, UPDATE,
	// DELETE or BATCH can be one: any other statement, a SELECT included,
	// decoded with CASRows is rejected with a ValidationError before it is
	// sent.
	ConditionalStatement
)

// String returns the statement kind name, or StatementKind(n) for a value it
// does not define.
func (k StatementKind) String() string {
	switch k {
	case UnknownStatement:
		return "unknown"
	case OrdinaryStatement:
		return "ordinary"
	case ConditionalStatement:
		return "conditional"
	default:
		return fmt.Sprintf("StatementKind(%d)", uint8(k))
	}
}
