// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// TestDocSnippets compiles the Go snippets of docs/source and README.md, and
// the first code block of the package comment in doc.go, as
// TestClusterExamples runs the examples, so that a renamed or removed symbol
// fails here instead of in a reader's editor.
//
// A snippet is usually a fragment. Its top-level declarations, the lines
// from one that starts a type or a named function at the first column to
// its closing brace, are placed at package level, and its other lines in the
// body of a function returning an error, after the imports and variables of
// snippetPrelude. Names the prose assumes go in an HTML comment directly
// above the fence, which the rendered page does not show:
//
//	<!-- snippet
//	var rows []int32
//	-->
//
// and <!-- snippet: skip --> leaves out a block that is not this driver's
// Go, such as v1 code in the migration guide. Unused variables and imports
// are not errors here: a fragment often declares a value it does not use.
func TestDocSnippets(t *testing.T) {
	if testing.Short() {
		t.Skip("builds a package per snippet")
	}
	root, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	docs, err := filepath.Glob(filepath.Join(root, "docs", "source", "*.md"))
	if err != nil {
		t.Fatal(err)
	}
	nested, err := filepath.Glob(filepath.Join(root, "docs", "source", "*", "*.md"))
	if err != nil {
		t.Fatal(err)
	}
	docs = append(docs, nested...)
	docs = append(docs, filepath.Join(root, "README.md"))

	if err := os.MkdirAll(filepath.Join(root, "testdata"), 0o755); err != nil {
		t.Fatal(err)
	}
	dir, err := os.MkdirTemp(filepath.Join(root, "testdata"), "snippets-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	var packages []string
	for _, doc := range docs {
		rel, err := filepath.Rel(root, doc)
		if err != nil {
			t.Fatal(err)
		}
		text, err := os.ReadFile(doc)
		if err != nil {
			t.Fatal(err)
		}
		for i, s := range docSnippets(string(text)) {
			if s.skip {
				continue
			}
			pkg := fmt.Sprintf("s%03d", len(packages))
			if err := os.Mkdir(filepath.Join(dir, pkg), 0o755); err != nil {
				t.Fatal(err)
			}
			src := snippetSource(pkg, doc, rel, i, s)
			if err := os.WriteFile(filepath.Join(dir, pkg, "snippet.go"), []byte(src), 0o644); err != nil {
				t.Fatal(err)
			}
			packages = append(packages, "./"+filepath.ToSlash(filepath.Join(must(filepath.Rel(root, dir)), pkg)))
		}
	}
	// The first code block of the package comment in doc.go.
	docGo := filepath.Join(root, "doc.go")
	goText, err := os.ReadFile(docGo)
	if err != nil {
		t.Fatal(err)
	}
	if s, ok := packageDocSnippet(string(goText)); ok {
		pkg := fmt.Sprintf("s%03d", len(packages))
		if err := os.Mkdir(filepath.Join(dir, pkg), 0o755); err != nil {
			t.Fatal(err)
		}
		src := snippetSource(pkg, docGo, "doc.go", 0, s)
		if err := os.WriteFile(filepath.Join(dir, pkg, "snippet.go"), []byte(src), 0o644); err != nil {
			t.Fatal(err)
		}
		packages = append(packages, "./"+filepath.ToSlash(filepath.Join(must(filepath.Rel(root, dir)), pkg)))
	} else {
		t.Fatal("doc.go: no code block in the package comment")
	}
	if len(packages) < 20 {
		t.Fatalf("found only %d snippets", len(packages))
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", append([]string{"build", "-o", os.DevNull, "-gcflags=-e"}, packages...)...)
	cmd.Dir = root
	out, err := cmd.CombinedOutput()
	if err == nil {
		return
	}
	var failures []string
	for _, line := range strings.Split(string(out), "\n") {
		switch {
		case line == "", strings.HasPrefix(line, "#"),
			strings.Contains(line, "declared and not used"), strings.Contains(line, "imported and not used"):
		default:
			failures = append(failures, strings.TrimPrefix(strings.TrimPrefix(line, root+string(filepath.Separator)), "./"))
		}
	}
	if len(failures) > 0 {
		t.Fatalf("doc snippets do not compile:\n%s", strings.Join(failures, "\n"))
	}
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

// docSnippet is one Go block of a document.
type docSnippet struct {
	prelude string // declarations from the comment above the fence
	code    string
	line    int // the 1-based line of the block's first code line
	skip    bool
}

var (
	snippetFence   = regexp.MustCompile("(?ms)^```go\n(.*?)^```")
	snippetComment = regexp.MustCompile(`(?s)^<!-- snippet(: skip)?\n?(.*)-->\s*$`)
)

// docSnippets returns the Go blocks of a document with what the comment
// above each says.
func docSnippets(text string) []docSnippet {
	var out []docSnippet
	for _, m := range snippetFence.FindAllStringSubmatchIndex(text, -1) {
		s := docSnippet{code: text[m[2]:m[3]], line: strings.Count(text[:m[2]], "\n") + 1}
		before := text[:m[0]]
		if i := strings.LastIndex(before, "<!-- snippet"); i >= 0 && !strings.Contains(before[i:], "```") {
			before = before[i:]
		}
		if c := snippetComment.FindStringSubmatch(before); c != nil && strings.Count(c[2], "-->") == 0 {
			s.skip = c[1] != ""
			s.prelude = c[2]
		}
		out = append(out, s)
	}
	return out
}

// packageDocSnippet returns the first code block of the package comment
// of a Go file: the lines that start with a tab after the comment marker,
// up to the first line that does not.
func packageDocSnippet(src string) (docSnippet, bool) {
	var s docSnippet
	var code []string
	started := false
	for i, line := range strings.Split(src, "\n") {
		switch {
		case strings.HasPrefix(line, "//\t"):
			if !started {
				started = true
				s.line = i + 1
			}
			code = append(code, strings.TrimPrefix(line, "//\t"))
		case started && line == "//":
			code = append(code, "")
		case started:
			s.code = strings.TrimRight(strings.Join(code, "\n"), "\n") + "\n"
			return s, true
		}
	}
	return s, false
}

// snippetTopLevel matches the first line of a top-level declaration.
var snippetTopLevel = regexp.MustCompile(`^(type |func [A-Za-z(])`)

// snippetSource returns a Go file of package pkg that holds snippet s of
// document doc, named rel in the repository, with line directives that point
// compiler errors at doc.
func snippetSource(pkg, doc, rel string, index int, s docSnippet) string {
	var decls, body strings.Builder
	lines := strings.Split(strings.TrimSuffix(s.code, "\n"), "\n")
	for i := 0; i < len(lines); i++ {
		if !snippetTopLevel.MatchString(lines[i]) {
			fmt.Fprintf(&body, "//line %s:%d\n%s\n", doc, s.line+i, lines[i])
			continue
		}
		fmt.Fprintf(&decls, "//line %s:%d\n", doc, s.line+i)
		for ; i < len(lines); i++ {
			decls.WriteString(lines[i] + "\n")
			// The declaration ends with a closing brace at the first
			// column, or on its own line when it opens no block there.
			if lines[i] == "}" || (strings.HasPrefix(lines[i], "type ") || strings.HasPrefix(lines[i], "func ")) && !strings.HasSuffix(lines[i], "{") {
				break
			}
		}
	}
	return fmt.Sprintf("// Snippet %d of %s.\n\npackage %s\n\n%s\n%s\n%s\nfunc snippet() error {\n%s\treturn nil\n}\n",
		index, rel, pkg, snippetPrelude, s.prelude, decls.String(), body.String())
}

// snippetPrelude imports the packages the snippets use and declares the
// names every document assumes.
const snippetPrelude = `import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	gocql "github.com/scylladb/gocql/v2"
	"github.com/scylladb/gocql/v2/auth"
	"github.com/scylladb/gocql/v2/config"
	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/cqltrace"
	"github.com/scylladb/gocql/v2/endpoint"
	"github.com/scylladb/gocql/v2/event"
	"github.com/scylladb/gocql/v2/execopt"
	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/observe"
	"github.com/scylladb/gocql/v2/retry"
	"github.com/scylladb/gocql/v2/routing"
)

var (
	ctx     context.Context
	session *gocql.Session
	cfg     config.Config
	err     error
)
`

// statementLiteral matches a cql.Statement composite literal: the type,
// its type arguments (which may nest brackets), then the opening brace.
var statementLiteral = regexp.MustCompile(`cql\.Statement\[(?:[^\[\]]|\[[^\[\]]*\])*\]\{`)

// TestExamplesUseStatementConstructors keeps examples and user-facing docs on
// cql.Select, cql.Write and cql.NewStatement: a cql.Statement[...]{...}
// literal leaves Idempotent false where Select would set it, and spells type
// arguments the constructors infer. It scans every example_test.go and
// example_*_test.go, the programs under examples/, docs/source and the
// README.
func TestExamplesUseStatementConstructors(t *testing.T) {
	root, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	examples := filepath.Join(root, "examples") + string(filepath.Separator)
	docs := filepath.Join(root, "docs", "source") + string(filepath.Separator)
	var files []string
	err = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		name := d.Name()
		if d.IsDir() {
			if path != root && (strings.HasPrefix(name, ".") || name == "testdata" || name == "tests") {
				return filepath.SkipDir
			}
			return nil
		}
		switch {
		case name == "example_test.go", strings.HasPrefix(name, "example_") && strings.HasSuffix(name, "_test.go"),
			strings.HasPrefix(path, examples) && strings.HasSuffix(name, ".go"),
			strings.HasPrefix(path, docs) && strings.HasSuffix(name, ".md"),
			path == filepath.Join(root, "README.md"):
			files = append(files, path)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(files) < 10 {
		t.Fatalf("found only %d files to scan; the walk is broken", len(files))
	}
	for _, path := range files {
		text, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		rel, _ := filepath.Rel(root, path)
		for _, loc := range statementLiteral.FindAllIndex(text, -1) {
			line := 1 + strings.Count(string(text[:loc[0]]), "\n")
			t.Errorf("%s:%d: %s...}: build the statement with cql.Select, cql.Write or cql.NewStatement", rel, line, text[loc[0]:loc[1]])
		}
	}
}
