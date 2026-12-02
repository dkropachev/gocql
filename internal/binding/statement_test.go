// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package binding

import (
	"errors"
	"strings"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/link"
)

func TestStatement(t *testing.T) {
	t.Run("statementDefaults", func(t *testing.T) {
		t.Run("FillsEmptyTypes", func(t *testing.T) {
			s := Statement[cql.EmptyParams, cql.EmptyRow]{CQL: "TRUNCATE ks.t"}
			statementDefaults(&s)
			if s.Params == nil || s.Rows == nil {
				t.Fatalf("empty defaults not filled: %+v", s)
			}
		})
		t.Run("LeavesTypedCodecsUnset", func(t *testing.T) {
			s := Statement[int32, string]{CQL: "SELECT v FROM ks.t WHERE k = ?"}
			statementDefaults(&s)
			if s.Params != nil || s.Rows != nil {
				t.Fatalf("typed statement got empty defaults: %+v", s)
			}
		})
	})

	t.Run("validateStatement", func(t *testing.T) {
		t.Run("AcceptsDefaultedEmptyTypes", func(t *testing.T) {
			s := Statement[cql.EmptyParams, cql.EmptyRow]{CQL: "TRUNCATE ks.t"}
			statementDefaults(&s)
			if err := validateStatement(s); err != nil {
				t.Fatal(err)
			}
		})
		t.Run("RejectsTypedWithoutCodecs", func(t *testing.T) {
			s := Statement[int32, string]{CQL: "SELECT v FROM ks.t WHERE k = ?"}
			statementDefaults(&s)
			if err := validateStatement(s); err == nil {
				t.Fatal("statement without codecs accepted")
			}
		})
	})
}

// TestResolveKind checks how an unclassified statement resolves: a CASDecoder
// decoder or a lexical IF in a DML statement makes it conditional, an IF in
// a string, a comment, a quoted identifier, a longer word or DDL does not,
// and an explicit kind wins unless an ordinary one is conditional or a
// statement other than INSERT, UPDATE, DELETE or BATCH is declared
// conditional or decoded with CASDecoder.
func TestResolveKind(t *testing.T) {
	conditional := []string{
		"INSERT INTO t(k) VALUES(1) IF NOT EXISTS",
		"update t SET v = 1 WHERE k = 1 if v = 0",
		"DELETE FROM t WHERE k = 1 IF EXISTS",
		"  /* lead */ UPDATE t SET v = 'x' WHERE k = 1 IF EXISTS",
		"BEGIN BATCH INSERT INTO t(k) VALUES(1) IF NOT EXISTS; APPLY BATCH",
		"BEGIN UNLOGGED BATCH UPDATE t SET v = 1 WHERE k = 1 IF v = 0 APPLY BATCH",
		"UPDATE t SET v = 1 WHERE k = 1\nIF\tv = 0",
		"// lead\nUPDATE t SET v = 1 WHERE k = 1 IF v = 0",
		"-- lead\r\nDELETE FROM t WHERE k = 1 IF EXISTS",
		"INSERT INTO t(k, v) VALUES(1, $$ it's $$) IF NOT EXISTS",
		"BEGIN COUNTER BATCH UPDATE t SET c = c + 1 WHERE k = 1 IF EXISTS APPLY BATCH",
	}
	ordinary := []string{
		"SELECT v FROM t WHERE k = 1",
		"INSERT INTO t(k, v) VALUES(1, 'IF')",
		"INSERT INTO t(k, v) VALUES(1, 'it''s IF')",
		"UPDATE t SET \"if\" = 1 WHERE k = 1",
		"UPDATE t SET v = 1 WHERE k = 1 -- IF v = 0",
		"UPDATE t SET v = 1 WHERE k = 1 /* IF v = 0 */",
		"UPDATE t SET iff = 1, if_x = 2 WHERE k = 1",
		"CREATE TABLE IF NOT EXISTS t (k int PRIMARY KEY)",
		"DROP KEYSPACE IF EXISTS ks",
		"SELECT * FROM t WHERE k = 1 /* UPDATE IF */",
		"BEGIN BATCH INSERT INTO t(k) VALUES(1); APPLY BATCH",
		"INSERT INTO t(k, v) VALUES(1, $$ IF $$)",
		"INSERT INTO t(k, v) VALUES(1, $$it's 'IF'$$)",
		"UPDATE t SET v = 1 WHERE k = 1 // IF v = 0",
		"// UPDATE t SET v = 1 WHERE k = 1 IF v = 0\nSELECT * FROM t",
		"UPDATE t SET v = 1 WHERE k = 1 /* IF",
		"INSERT INTO t(k, v) VALUES(1, $$ IF",
	}
	for _, text := range conditional {
		if got, err := ResolveKind(cql.UnknownStatement, text, nil); err != nil || got != cql.ConditionalStatement {
			t.Errorf("%q: %v, %v; want conditional", text, got, err)
		}
		if got, err := ResolveKind(cql.ConditionalStatement, text, nil); err != nil || got != cql.ConditionalStatement {
			t.Errorf("conditional %q: %v, %v", text, got, err)
		}
		if _, err := ResolveKind(cql.OrdinaryStatement, text, nil); !errors.As(err, new(*cql.ValidationError)) {
			t.Errorf("ordinary %q: %v, want a ValidationError", text, err)
		}
	}
	for _, text := range ordinary {
		if got, err := ResolveKind(cql.UnknownStatement, text, nil); err != nil || got != cql.OrdinaryStatement {
			t.Errorf("%q: %v, %v; want ordinary", text, got, err)
		}
		// An ordinary DML statement may be declared conditional; any other
		// statement cannot be conditional at all.
		got, err := ResolveKind(cql.ConditionalStatement, text, nil)
		if conditionalVerb(firstCQLWord(text)) {
			if err != nil || got != cql.ConditionalStatement {
				t.Errorf("explicit conditional %q: %v, %v; want it kept", text, got, err)
			}
		} else if !errors.As(err, new(*cql.ValidationError)) {
			t.Errorf("explicit conditional %q: %v, %v; want a ValidationError", text, got, err)
		}
	}
	// A CASDecoder decoder makes a DML statement conditional whatever its text.
	for _, text := range []string{"INSERT INTO t(k) VALUES(1)", "update t SET v = 1 WHERE k = 1", "DELETE FROM t WHERE k = 1", "BEGIN BATCH INSERT INTO t(k) VALUES(1) APPLY BATCH"} {
		if got, err := ResolveKind(cql.UnknownStatement, text, cql.CASApplied); err != nil || got != cql.ConditionalStatement {
			t.Errorf("CASDecoder %q: %v, %v; want conditional", text, got, err)
		}
		if got, err := ResolveKind(cql.UnknownStatement, text, cql.CASDecoder(cql.OneColumn(cql.Int32Codec))); err != nil || got != cql.ConditionalStatement {
			t.Errorf("CASDecoder of a decoder %q: %v, %v; want conditional", text, got, err)
		}
		if _, err := ResolveKind(cql.OrdinaryStatement, text, cql.CASApplied); !errors.As(err, new(*cql.ValidationError)) {
			t.Errorf("ordinary CASDecoder %q: %v, want a ValidationError", text, err)
		}
	}
	// A statement that can never be conditional, a SELECT or DDL, rejects a
	// CASDecoder decoder whatever its declared kind.
	for _, text := range []string{"SELECT * FROM t", "select v FROM t WHERE k = 1 /* UPDATE IF */", "CREATE TABLE IF NOT EXISTS t (k int PRIMARY KEY)", "// INSERT\nSELECT * FROM t"} {
		for _, kind := range []cql.StatementKind{cql.UnknownStatement, cql.OrdinaryStatement, cql.ConditionalStatement} {
			if got, err := ResolveKind(kind, text, cql.CASApplied); !errors.As(err, new(*cql.ValidationError)) {
				t.Errorf("%v CASDecoder %q: %v, %v; want a ValidationError", kind, text, got, err)
			}
		}
	}
	sel := Statement[cql.EmptyParams, cql.CASRow[cql.EmptyRow]]{CQL: "SELECT v FROM t", Rows: cql.CASApplied}
	if err := ValidateStatement(&sel); !errors.As(err, new(*cql.ValidationError)) {
		t.Errorf("ValidateStatement of a CASDecoder SELECT: %v, want a ValidationError", err)
	}
	// ValidateStatement stores the resolved kind.
	s := Statement[cql.EmptyParams, cql.EmptyRow]{CQL: "DELETE FROM t WHERE k = 1 IF EXISTS"}
	if err := ValidateStatement(&s); err != nil || s.Kind != cql.ConditionalStatement {
		t.Errorf("ValidateStatement: kind %v, %v", s.Kind, err)
	}
}

func TestInternalNamedMarkers(t *testing.T) {
	for text, want := range map[string]bool{
		"SELECT * FROM t WHERE a > ? AND a < ?":            false,
		"SELECT * FROM t WHERE a > :from AND a < :to":      true,
		`SELECT * FROM t WHERE a = :"Quoted"`:              true,
		"INSERT INTO t (m) VALUES ({'k': ?})":              false,
		"SELECT * FROM t WHERE a = ':x' -- :y\n AND b = ?": false,
		"SELECT * FROM t WHERE a = ? /* :y */":             false,
	} {
		if got := InternalNamedMarkers(text); got != want {
			t.Errorf("InternalNamedMarkers(%q) = %v", text, got)
		}
	}
}

// TestPublicStatementLayout checks that publicStatement mirrors cql.Statement,
// whose field types do not depend on its type arguments.
func TestPublicStatementLayout(t *testing.T) {
	if err := link.CheckLayout[cql.Statement[cql.EmptyParams, cql.EmptyRow], publicStatement[cql.EmptyParams, cql.EmptyRow]](); err != nil {
		t.Fatal(err)
	}
	if err := link.CheckLayout[cql.Statement[[]int64, map[string]any], publicStatement[[]int64, map[string]any]](); err != nil {
		t.Fatal(err)
	}
}

// TestSelectBuilt checks that a statement cql.Select built keeps its mark
// through copies and With methods, that a SELECT validates, and that a
// conditional write, a counter write or any other write is rejected with a
// ValidationError pointing to cql.NewStatement, while the same text built
// by cql.NewStatement, Idempotent or not, is accepted.
func TestSelectBuilt(t *testing.T) {
	read := cql.Select("SELECT v FROM ks.t WHERE k = 1", cql.NoParams, cql.Row[cql.EmptyRow]())
	s := FromPublic(&read)
	if !s.SelectBuilt || !s.Idempotent {
		t.Fatalf("FromPublic(Select) = SelectBuilt %v, Idempotent %v", s.SelectBuilt, s.Idempotent)
	}
	if err := ValidateStatement(&s); err != nil {
		t.Fatalf("SELECT rejected: %v", err)
	}
	copied := read.WithBindMarkers().WithIdempotent(true)
	if s := FromPublic(&copied); !s.SelectBuilt {
		t.Fatal("With methods dropped the Select mark")
	}
	// ToPublic keeps the mark, so a statement a Prepared returns from
	// Statement prepares as the one it was prepared from.
	if back := ToPublic(&s); !FromPublic(&back).SelectBuilt || back.CQL != read.CQL || !back.Idempotent || back.Rows == nil {
		t.Fatalf("ToPublic(FromPublic(Select)) = %+v", back)
	}
	for name, text := range map[string]string{
		"Conditional": "UPDATE ks.t SET v = 1 WHERE k = 1 IF v = 0",
		"Counter":     "UPDATE ks.c SET n = n + 1 WHERE k = 1",
		"Insert":      "INSERT INTO ks.t (k, v) VALUES (1, 2)",
		"Batch":       "BEGIN COUNTER BATCH UPDATE ks.c SET n = n + 1 WHERE k = 1 APPLY BATCH",
	} {
		t.Run(name, func(t *testing.T) {
			statement := read
			statement.CQL = text
			s := FromPublic(&statement)
			err := ValidateStatement(&s)
			var validation *cql.ValidationError
			if !errors.As(err, &validation) || !strings.Contains(err.Error(), "cql.NewStatement") {
				t.Fatalf("ValidateStatement = %v, want a ValidationError naming cql.NewStatement", err)
			}
			for _, idempotent := range []bool{false, true} {
				plain := cql.NewStatement(text, cql.NoParams, cql.Row[cql.EmptyRow]()).WithIdempotent(idempotent)
				s := FromPublic(&plain)
				if err := ValidateStatement(&s); err != nil {
					t.Fatalf("NewStatement(Idempotent %v) rejected: %v", idempotent, err)
				}
			}
		})
	}
}
