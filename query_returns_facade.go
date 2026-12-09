// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql

import "github.com/scylladb/gocql/v2/cql"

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
