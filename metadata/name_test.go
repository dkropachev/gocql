// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package metadata_test

import (
	"fmt"
	"testing"

	"github.com/scylladb/gocql/v2/metadata"
)

func TestName(t *testing.T) {
	for in, want := range map[string]string{
		"users":         "users",
		"Users":         "users",
		`"Users"`:       "Users",
		`"a""b"`:        `a"b`,
		`""`:            "",
		`"`:             `"`,
		`"unterminated`: `"unterminated`,
		"":              "",
	} {
		if got := metadata.Name(in); got != want {
			t.Errorf("Name(%q) = %q, want %q", in, got, want)
		}
	}
}

// TestIdent checks that Ident quotes exactly the names that need it and that
// Name inverts it.
func TestIdent(t *testing.T) {
	for in, want := range map[string]string{
		"users":       "users",
		"user_events": "user_events",
		"t1":          "t1",
		"UserEvents":  `"UserEvents"`,
		"1t":          `"1t"`,
		"_t":          `"_t"`,
		"table":       `"table"`,
		"my table":    `"my table"`,
		`a"b`:         `"a""b"`,
		"":            `""`,
	} {
		got := metadata.Ident(in)
		if got != want {
			t.Errorf("Ident(%q) = %q, want %q", in, got, want)
		}
		if back := metadata.Name(got); back != in {
			t.Errorf("Name(Ident(%q)) = %q", in, back)
		}
	}
}

func ExampleIdent() {
	// Names a snapshot returns are internal names; Ident quotes the ones a
	// statement has to quote.
	fmt.Println(metadata.Ident("events"), metadata.Ident("UserEvents"), metadata.Ident("order"))
	// Output:
	// events "UserEvents" "order"
}

func ExampleName() {
	// A table created as CREATE TABLE app."UserEvents" (...) is looked up
	// as UserEvents, and one created as CREATE TABLE app.UserEvents (...)
	// as userevents.
	fmt.Println(metadata.Name(`"UserEvents"`), metadata.Name("UserEvents"))
	// Output:
	// UserEvents userevents
}
