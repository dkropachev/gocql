// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

//go:build !apidiff

// This method lives in its own file because golang.org/x/exp/cmd/apidiff
// cannot load it: Returns turns SelectBuilder[R] into SelectBuilder[T], and
// apidiff instantiates that without end until it runs out of memory.
// ci/apidiff.sh builds with the apidiff tag, which leaves this file out, so the
// method is not part of the recorded baseline or its check. Every other build
// includes it.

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
