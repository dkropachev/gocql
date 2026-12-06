// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql

import "github.com/scylladb/gocql/v2/cql"

// Returns returns a builder whose rows are one scalar column of type T, not a
// cql.DynamicRow: a SELECT of one column, such as
// Session.Query().Select("SELECT name FROM ks.t WHERE id = ?").Returns[string]().
// T is any type with a codec that reads a single column, cql.OneColumnOf[T]'s.
// Build checks T against the result metadata, once, so a statement of more
// than one column, or of another type, fails there, or at the first call of an
// unprepared query. The builder keeps b's mode and defaults.
func (b SelectBuilder[R]) Returns[T any]() SelectBuilder[T] {
	return SelectBuilder[T]{spec: b.spec, rows: cql.OneColumnOf[T]()}
}

// appliedRows returns the decoder of a lightweight transaction's result with
// the existing row decoded into R: [applied] alone for cql.EmptyRow, dynamic
// columns for cql.DynamicRow, and the fields of a struct R matched to the
// columns by name, as cql.RowOf does.
func appliedRows[R any]() cql.RowDecoder[cql.CASRow[R]] {
	var rows cql.RowDecoder[R]
	switch any(*new(R)).(type) {
	case cql.EmptyRow:
		// nil skips the existing row's columns.
	case cql.DynamicRow:
		rows = any(cql.DynamicRows).(cql.RowDecoder[R])
	default:
		rows = cql.RowOf[R]()
	}
	return cql.CASRows(rows)
}
