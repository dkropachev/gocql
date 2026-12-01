// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql_test

import (
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// staleProfileWord matches "profile" as a word, not inside an identifier
// such as DefaultProfile.
var staleProfileWord = regexp.MustCompile(`(?i)\bprofiles?\b`)

// TestDocsSayNoProfile checks that the comments of the listed public
// packages do not speak of execution profiles, which the driver no longer
// has: an execution runs with execopt.Options laid over the session's
// defaults.
func TestDocsSayNoProfile(t *testing.T) {
	for _, dir := range []string{".", "auth", "config", "cql", "cqlerr", "cqltrace", "endpoint", "event", "execopt", "metadata", "metrics", "observe", "retry", "routing", "routing/routingtest"} {
		files, err := filepath.Glob(filepath.Join(dir, "*.go"))
		if err != nil {
			t.Fatal(err)
		}
		if len(files) == 0 {
			t.Fatalf("package %s has no Go files", dir)
		}
		for _, name := range files {
			if strings.HasSuffix(name, "_test.go") {
				continue
			}
			src, err := os.ReadFile(name)
			if err != nil {
				t.Fatal(err)
			}
			fset := token.NewFileSet()
			f, err := parser.ParseFile(fset, name, src, parser.ParseComments)
			if err != nil {
				t.Fatal(err)
			}
			for _, group := range f.Comments {
				for _, c := range group.List {
					if staleProfileWord.MatchString(c.Text) {
						t.Errorf("%s: comment speaks of a profile: %s", fset.Position(c.Pos()), c.Text)
					}
				}
			}
		}
	}
}
