// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// staleStreamDoc matches the wording of the streaming contract before
// execopt.StreamOptions.MaxGrowBytes: a destination no longer needs seeded
// or provisioned capacity, nor fails for a value beyond its existing
// capacity, since a stream decoder grows it.
var staleStreamDoc = regexp.MustCompile(`(?i)\b(seed|provision)|existing capacity|does not fit`)

// TestStreamDocsNoSeeding fails when the godoc of a streaming declaration in
// package gocql or cql, or either package's documentation, tells users to
// seed or provision destination capacity, or that a value beyond its
// existing capacity does not fit: stream decoders reuse the
// destination's storage, growing it within MaxGrowBytes.
func TestStreamDocsNoSeeding(t *testing.T) {
	for _, dir := range []string{".", "cql"} {
		files, err := filepath.Glob(filepath.Join(dir, "*.go"))
		if err != nil {
			t.Fatal(err)
		}
		fset := token.NewFileSet()
		for _, path := range files {
			if strings.HasSuffix(path, "_test.go") {
				continue
			}
			src, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			file, err := parser.ParseFile(fset, path, src, parser.ParseComments)
			if err != nil {
				t.Fatal(err)
			}
			check := func(name string, doc *ast.CommentGroup) {
				if doc != nil && staleStreamDoc.MatchString(doc.Text()) {
					t.Errorf("%s: the doc of %s says %q; say that the decoder reuses the destination's storage, growing it within execopt.StreamOptions.MaxGrowBytes", path, name, staleStreamDoc.FindString(doc.Text()))
				}
			}
			check("package "+file.Name.Name, file.Doc)
			for _, decl := range file.Decls {
				switch d := decl.(type) {
				case *ast.FuncDecl:
					name := d.Name.Name
					if d.Recv != nil && len(d.Recv.List) == 1 {
						name = receiverName(d.Recv.List[0].Type) + "." + name
					}
					if ast.IsExported(d.Name.Name) && strings.Contains(name, "Stream") {
						check(name, d.Doc)
					}
				case *ast.GenDecl:
					for _, spec := range d.Specs {
						var names []*ast.Ident
						doc := d.Doc
						switch s := spec.(type) {
						case *ast.TypeSpec:
							names = []*ast.Ident{s.Name}
							if s.Doc != nil {
								doc = s.Doc
							}
							if st, ok := s.Type.(*ast.StructType); ok && s.Name.IsExported() && strings.Contains(s.Name.Name, "Stream") {
								for _, f := range st.Fields.List {
									for _, n := range f.Names {
										if n.IsExported() {
											check(s.Name.Name+"."+n.Name, f.Doc)
										}
									}
								}
							}
						case *ast.ValueSpec:
							names = s.Names
							if s.Doc != nil {
								doc = s.Doc
							}
						}
						for _, n := range names {
							if n.IsExported() && strings.Contains(n.Name, "Stream") {
								check(n.Name, doc)
							}
						}
					}
				}
			}
		}
	}
}

// receiverName returns the type name of a method receiver.
func receiverName(expr ast.Expr) string {
	for {
		switch e := expr.(type) {
		case *ast.StarExpr:
			expr = e.X
		case *ast.IndexExpr:
			expr = e.X
		case *ast.IndexListExpr:
			expr = e.X
		case *ast.Ident:
			return e.Name
		default:
			return ""
		}
	}
}
