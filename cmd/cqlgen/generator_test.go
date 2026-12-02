// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package main

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The tests generate many mappings left partly to reflection; their
// warnings would bury the test output.
func init() { warningOutput = io.Discard }

func TestGenerator(t *testing.T) {
	// The committed fixture output must be what cqlgen generates now; regenerate
	// with go generate ./cmd/cqlgen/internal/fixture or go test ./cmd/cqlgen
	// -update after changing either.
	t.Run("Generate", func(t *testing.T) {
		dir := filepath.Join("internal", "fixture")
		name, got, err := generateUDT(dir, []string{"Fixture", "Point", "StreamFixture", "Customer"}, []string{"Address"})
		if err != nil {
			t.Fatal(err)
		}
		if name != "fixture_cql.go" {
			t.Fatalf("output name %q", name)
		}
		if *update {
			if err := os.WriteFile(filepath.Join(dir, name), got, 0o644); err != nil {
				t.Fatal(err)
			}
			return
		}
		want, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != string(want) {
			t.Fatalf("%s is stale; run go generate ./cmd/cqlgen/internal/fixture or go test ./cmd/cqlgen -update\n%s", name, got)
		}
	})

	t.Run("GenerateSource", func(t *testing.T) {
		t.Run("Vector", func(t *testing.T) {
			_, out, err := generateSource(t, "x.go", "package x\n\ntype T struct { Values []int32 `cql:\"values,codec=VectorCodec,stream=Vector\"` }\n", "T")
			if err != nil {
				t.Fatal(err)
			}
			for _, want := range []string{
				`cql.Param("values", cql.VectorCodec(cql.Int32Codec),`,
				`cql.Column("values", cql.VectorCodec(cql.Int32Codec),`,
				`cql.StreamColumn("values", cql.StreamVector(cql.StreamInt32),`,
			} {
				if !strings.Contains(out, want) {
					t.Errorf("missing %s in:\n%s", want, out)
				}
			}
		})

		// -udt gives a type a CQLCodec method, which the other mappings
		// of the run use for fields of the type and of types derived from it.
		t.Run("UDT", func(t *testing.T) {
			dir, err := os.MkdirTemp(".", "_gentest")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { os.RemoveAll(dir) })
			src := "package x\n\ntype Addr struct{ Street string }\n\ntype T struct {\n\tHome Addr\n\tAll []Addr\n\tByName map[string]*Addr\n}\n"
			if err := os.WriteFile(filepath.Join(dir, "x.go"), []byte(src), 0o644); err != nil {
				t.Fatal(err)
			}
			_, got, err := generateUDT(dir, []string{"T"}, []string{"Addr"})
			if err != nil {
				t.Fatal(err)
			}
			out := string(got)
			for _, want := range []string{
				`func (Addr) CQLCodec() cql.Codec[Addr] { return cqlgenUDTAddr() }`,
				`return cql.UDTCodec(cql.ParamsOf[Addr](), cql.RowOf[Addr]())`,
				`func (Addr) CQLFields() cql.StructFields[Addr]`,
				`cql.Param("home", new(Addr).CQLCodec(), func(v T) Addr { return v.Home })`,
				`cql.Column("all", cql.SliceCodec(new(Addr).CQLCodec()), func(v *T) *[]Addr { return &v.All })`,
				`cql.Column("by_name", cql.MapCodec(cql.StringCodec, cql.PointerCodec(new(Addr).CQLCodec())), func(v *T) *map[string]*Addr { return &v.ByName })`,
			} {
				if !strings.Contains(out, want) {
					t.Errorf("missing %s in:\n%s", want, out)
				}
			}
		})

		// -udt=Type=keyspace.name and -udt=Type=name give the codec the
		// UDT's name.
		t.Run("UDTName", func(t *testing.T) {
			dir, err := os.MkdirTemp(".", "_gentest")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { os.RemoveAll(dir) })
			src := "package x\n\ntype Addr struct{ Street string }\n\ntype Zip struct{ Code string }\n"
			if err := os.WriteFile(filepath.Join(dir, "x.go"), []byte(src), 0o644); err != nil {
				t.Fatal(err)
			}
			_, got, err := generateUDT(dir, nil, []string{"Addr=ks.address", "Zip=zip"})
			if err != nil {
				t.Fatal(err)
			}
			for _, want := range []string{
				`return cql.UDTCodec(cql.ParamsOf[Addr](), cql.RowOf[Addr](), cql.UDTName("ks", "address"))`,
				`return cql.UDTCodec(cql.ParamsOf[Zip](), cql.RowOf[Zip](), cql.UDTName("", "zip"))`,
				`It expects the UDT ks.address.`,
			} {
				if !strings.Contains(string(got), want) {
					t.Errorf("missing %s in:\n%s", want, got)
				}
			}
			for _, bad := range []string{"Addr=", "Addr=ks.", "=x", "Addr=a.b.c"} {
				if _, _, err := generateUDT(dir, nil, []string{bad}); err == nil {
					t.Errorf("-udt=%s accepted", bad)
				}
			}
		})

		// A BindValue field reads back through BindDecoder, and a mapping
		// left to reflection is reported on stderr and not named in the
		// method's doc.
		t.Run("Warnings", func(t *testing.T) {
			var warnings strings.Builder
			old := warningOutput
			warningOutput = &warnings
			t.Cleanup(func() { warningOutput = old })
			src := "package x\n\nimport \"github.com/scylladb/gocql/v2/cql\"\n\ntype T struct {\n\tID int64\n\tName cql.BindValue[string]\n}\n"
			_, out, err := generateSource(t, "x.go", src, "T")
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(out, `cql.Column("name", cql.BindDecoder(cql.StringCodec),`) {
				t.Errorf("no BindDecoder column in:\n%s", out)
			}
			if !strings.Contains(out, "// cql.ParamsOf and cql.RowOf use instead of\n// deriving each field's codec.") {
				t.Errorf("doc names a mapping not generated:\n%s", out)
			}
			if !strings.Contains(warnings.String(), "cqlgen: warning: T: no StreamColumns, so cql.StreamRowOf reflects it: field Name") {
				t.Errorf("warnings: %q", warnings.String())
			}
		})

		// Without -udt, a struct field maps a UDT or a tuple through
		// CodecOf, as reflection maps it; a recursive one terminates.
		t.Run("Record", func(t *testing.T) {
			src := "package x\n\ntype Addr struct{ Street string }\n\ntype Node struct{ Name string; Kids []Node }\n\ntype T struct {\n\tHome Addr\n\tAll []Addr\n\tTree Node\n}\n"
			_, out, err := generateSource(t, "x.go", src, "T")
			if err != nil {
				t.Fatal(err)
			}
			for _, want := range []string{
				`cql.Param("home", cql.CodecOf[Addr](), func(v T) Addr { return v.Home })`,
				`cql.Column("all", cql.SliceCodec(cql.CodecOf[Addr]()), func(v *T) *[]Addr { return &v.All })`,
				`cql.Param("tree", cql.CodecOf[Node](),`,
			} {
				if !strings.Contains(out, want) {
					t.Errorf("missing %s in:\n%s", want, out)
				}
			}
			_, _, err = generateSource(t, "x.go", "package x\n\ntype Bad struct{ C chan int }\n\ntype T struct{ B Bad }\n", "T")
			if err == nil || !strings.Contains(err.Error(), "no codec") {
				t.Fatalf("mapped a struct with a channel: %v", err)
			}
		})

		// A type with marshaling methods maps through CodecOf, which picks
		// the methods or, for a struct, its fields by the column's kind;
		// a database/sql nullable type maps as Nullable of its value.
		t.Run("MarshalerAndSQLNull", func(t *testing.T) {
			src := "package x\n\nimport \"database/sql\"\n\ntype Civil struct{ Y, M, D int }\n\nfunc (Civil) MarshalText() ([]byte, error) { return nil, nil }\n\nfunc (*Civil) UnmarshalText([]byte) error { return nil }\n\n" +
				"type Opaque struct{ c chan int }\n\nfunc (Opaque) MarshalBinary() ([]byte, error) { return nil, nil }\n\nfunc (*Opaque) UnmarshalBinary([]byte) error { return nil }\n\n" +
				"type Blobby func()\n\nfunc (Blobby) MarshalText() ([]byte, error) { return nil, nil }\n\n" +
				"type T struct {\n\tDay Civil\n\tO Opaque\n\tB Blobby\n\tName sql.NullString\n\tAt sql.Null[int64]\n\tAll []sql.NullInt32\n}\n"
			_, out, err := generateSource(t, "x.go", src, "T")
			if err != nil {
				t.Fatal(err)
			}
			for _, want := range []string{
				`cql.Param("day", cql.CodecOf[Civil](), func(v T) Civil { return v.Day })`,
				`cql.Param("o", cql.CodecOf[Opaque](), func(v T) Opaque { return v.O })`,
				`cql.Param("b", cql.CodecOf[Blobby](), func(v T) Blobby { return v.B })`,
				`cql.Param("name", cql.NullableEncoder(cql.StringCodec), func(v T) cql.Nullable[string] { return *(*cql.Nullable[string])(unsafe.Pointer(&v.Name)) })`,
				`cql.Column("at", cql.NullableDecoder(cql.Int64Codec), func(v *T) *cql.Nullable[int64] { return (*cql.Nullable[int64])(unsafe.Pointer(&v.At)) })`,
				`cql.Column("all", cql.SliceCodec(cql.NullableCodec(cql.Int32Codec)), func(v *T) *[]cql.Nullable[int32] { return (*[]cql.Nullable[int32])(unsafe.Pointer(&v.All)) })`,
			} {
				if !strings.Contains(out, want) {
					t.Errorf("missing %s in:\n%s", want, out)
				}
			}
		})

		t.Run("GoMap", func(t *testing.T) {
			_, out, err := generateSource(t, "x.go", "package x\n\nimport \"github.com/scylladb/gocql/v2/cql\"\n\ntype T struct { Attrs map[string]int64; Blobs map[cql.UUID][]byte }\n", "T")
			if err != nil {
				t.Fatal(err)
			}
			for _, want := range []string{
				`cql.Param("attrs", cql.MapCodec(cql.StringCodec, cql.Int64Codec), func(v T) map[string]int64 { return v.Attrs }),`,
				`cql.Column("blobs", cql.MapCodec(cql.UUIDCodec, cql.ByteSliceCodec), func(v *T) *map[cql.UUID][]byte { return &v.Blobs }),`,
			} {
				if !strings.Contains(out, want) {
					t.Errorf("missing %s in:\n%s", want, out)
				}
			}
			// Go maps have no streaming decoder, so only the buffered
			// mapping is generated.
			if strings.Contains(out, "StreamColumns") {
				t.Errorf("stream mapping generated for a map field:\n%s", out)
			}
		})

		t.Run("AliasedImportTestFile", func(t *testing.T) {
			name, out, err := generateSource(t, "model_test.go", `package model_test

import q "github.com/scylladb/gocql/v2/cql"

type Row struct {
	ID   q.UUID
	Name q.Nullable[string] `+"`cql:\"full_name\"`"+`
}
`, "Row")
			if err != nil {
				t.Fatal(err)
			}
			if name != "model_cql_test.go" {
				t.Fatalf("output name %q", name)
			}
			for _, want := range []string{
				`q "github.com/scylladb/gocql/v2/cql"`,
				`q.Param("id", q.UUIDCodec, func(v Row) q.UUID { return v.ID })`,
				`q.Column("full_name", q.NullableDecoder(q.StringCodec), func(v *Row) *q.Nullable[string] { return &v.Name })`,
			} {
				if !strings.Contains(out, want) {
					t.Errorf("missing %s in:\n%s", want, out)
				}
			}
		})

		// Embedded structs flatten like reflection flattens them: an outer field
		// hides an embedded one, and structs from other packages work.
		t.Run("Embedded", func(t *testing.T) {
			_, out, err := generateSource(t, "x.go", `package x

import (
	"time"

	"github.com/scylladb/gocql/v2/cql"
)

type audit struct {
	CreatedAt cql.Timestamp
	ID        int64
}

type stamped struct {
	time.Time
	Note string
}

type T struct {
	ID int64
	audit
	cql.Duration
	stamped
	UserIDs []int64
	Skipped audit `+"`cql:\"-\"`"+`
}
`, "T")
			if err != nil {
				t.Fatal(err)
			}
			for _, want := range []string{
				`cql.Param("id", cql.Int64Codec, func(v T) int64 { return v.ID })`,
				`cql.Column("created_at", cql.TimestampCodec, func(v *T) *cql.Timestamp { return &v.audit.CreatedAt })`,
				// A struct with a codec of its own is one field; one that
				// only gets methods from an embedded time.Time is flattened.
				`cql.Column("duration", cql.DurationCodec, func(v *T) *cql.Duration { return &v.Duration })`,
				`cql.StreamColumn("duration", cql.StreamDuration, func(v *T) *cql.Duration { return &v.Duration })`,
				`cql.Param("time", cql.TimestampTimeCodec, func(v T) time.Time { return v.stamped.Time })`,
				`cql.Param("note", cql.StringCodec, func(v T) string { return v.stamped.Note })`,
				`cql.Param("user_ids", `,
			} {
				if !strings.Contains(out, want) {
					t.Errorf("missing %s in:\n%s", want, out)
				}
			}
			if strings.Contains(out, "v.audit.ID") {
				t.Errorf("embedded ID not hidden by T.ID:\n%s", out)
			}
		})

		// A shallower field hides a same-depth pair declared before it, as
		// reflection does.
		t.Run("LateShallowerField", func(t *testing.T) {
			_, out, err := generateSource(t, "x.go", `package x

type A struct{ ID int64 }
type B struct{ ID int64 }

type T struct {
	A
	B
	ID int64
}
`, "T")
			if err != nil {
				t.Fatal(err)
			}
			if want := `cql.Param("id", cql.Int64Codec, func(v T) int64 { return v.ID })`; !strings.Contains(out, want) {
				t.Errorf("missing %s in:\n%s", want, out)
			}
			if strings.Contains(out, "v.A.ID") || strings.Contains(out, "v.B.ID") {
				t.Errorf("embedded ID not hidden by T.ID:\n%s", out)
			}
		})

		t.Run("Errors", func(t *testing.T) {
			for want, src := range map[string]string{
				"no codec for type uint":       "type T struct{ A uint }",
				"is not a built-in for string": "type T struct{ A string `cql:\"a,codec=Int32Codec\"` }",
				"no codec for type Defined":    "import \"github.com/scylladb/gocql/v2/cql\"\ntype Defined cql.Duration\ntype T struct{ A Defined }",
				"embedded pointer field E":     "type E struct{ A int32 }\ntype T struct{ *E }",
				"un-embed it":                  "type E struct{ A int32 }\ntype T struct{ E `cql:\"e\"` }",
				"tagged unexported field":      "type T struct{ a int32 `cql:\"a\"` }",
				"both map column \"a\"":        "type E struct{ A int32 }\ntype F struct{ A int32 }\ntype T struct{ E; F }",
				"both map column":              "type T struct{ A int32; B int32 `cql:\"a\"` }",
				"unknown cql tag option":       "type T struct{ A int32 `cql:\"a,omitempty\"` }",
				"generic structs":              "type T[X any] struct{ A X }",
				"is not a struct":              "type T int",
				"type T not found":             "type U struct{}",
			} {
				_, _, err := generateSource(t, "x.go", "package x\n\n"+src+"\n", "T")
				if err == nil || !strings.Contains(err.Error(), want) {
					t.Errorf("%q: got %v", want, err)
				}
			}
		})

		// An alias maps like the type it names, as reflection sees it; a type defined
		// from it is a different type.
		t.Run("ResolvesAliases", func(t *testing.T) {
			_, out, err := generateSource(t, "x.go", `package x

import "github.com/scylladb/gocql/v2/cql"

type ID = cql.UUID
type Blobs = [][]byte

type T struct {
	A ID
	B Blobs
}
`, "T")
			if err != nil {
				t.Fatal(err)
			}
			for _, want := range []string{
				`cql.StreamColumn("a", cql.StreamUUID, func(v *T) *ID { return &v.A })`,
				`cql.StreamColumn("b", cql.StreamSlice(cql.StreamByteSlice), func(v *T) *Blobs { return &v.B })`,
			} {
				if !strings.Contains(out, want) {
					t.Errorf("missing %s in:\n%s", want, out)
				}
			}
			if want := `cql.Column("b", cql.SliceCodec(cql.ByteSliceCodec), func(v *T) *Blobs { return &v.B })`; !strings.Contains(out, want) {
				t.Errorf("missing %s in:\n%s", want, out)
			}
		})

		// A named type without an entry of its own maps like its underlying
		// type, as reflection maps it, converting the field.
		t.Run("NamedTypes", func(t *testing.T) {
			_, out, err := generateSource(t, "x.go", `package x

import "github.com/scylladb/gocql/v2/cql"

type Status string
type Tags []string
type Count int
type Blob []byte

type T struct {
	S Status
	G Tags
	C Count
	L []Status
	P *Status
	N cql.Nullable[Status]
	M map[Status]Count
	B Blob
}
`, "T")
			if err != nil {
				t.Fatal(err)
			}
			for _, want := range []string{
				`cql.Param("s", cql.StringCodec, func(v T) string { return string(v.S) })`,
				`cql.Column("s", cql.StringCodec, func(v *T) *string { return (*string)(&v.S) })`,
				`cql.Param("g", cql.SliceCodec(cql.StringCodec), func(v T) []string { return []string(v.G) })`,
				`cql.Column("c", cql.IntCodec, func(v *T) *int { return (*int)(&v.C) })`,
				// Go does not convert these, so the accessors convert the pointer.
				`"unsafe"`,
				`cql.Param("l", cql.SliceCodec(cql.StringCodec), func(v T) []string { return *(*[]string)(unsafe.Pointer(&v.L)) })`,
				`cql.Column("l", cql.SliceCodec(cql.StringCodec), func(v *T) *[]string { return (*[]string)(unsafe.Pointer(&v.L)) })`,
				`cql.Column("p", cql.PointerCodec(cql.StringCodec), func(v *T) **string { return (**string)(unsafe.Pointer(&v.P)) })`,
				`cql.Column("n", cql.NullableDecoder(cql.StringCodec), func(v *T) *cql.Nullable[string] { return (*cql.Nullable[string])(unsafe.Pointer(&v.N)) })`,
				`cql.Column("m", cql.MapCodec(cql.StringCodec, cql.IntCodec), func(v *T) *map[string]int { return (*map[string]int)(unsafe.Pointer(&v.M)) })`,
				`cql.Column("b", cql.ByteSliceCodec, func(v *T) *[]byte { return (*[]byte)(&v.B) })`,
			} {
				if !strings.Contains(out, want) {
					t.Errorf("missing %s in:\n%s", want, out)
				}
			}
		})

		// codec=TimestampCodec maps an int64 of milliseconds, as v1 bound
		// one, in both mappings.
		t.Run("TimestampInt64", func(t *testing.T) {
			_, out, err := generateSource(t, "x.go", `package x

type Millis int64

type T struct {
	At   int64  `+"`cql:\"at,codec=TimestampCodec\"`"+`
	Seen Millis `+"`cql:\"seen,codec=TimestampCodec\"`"+`
}
`, "T")
			if err != nil {
				t.Fatal(err)
			}
			for _, want := range []string{
				`cql.Param("at", cql.TimestampCodec, func(v T) cql.Timestamp { return *(*cql.Timestamp)(unsafe.Pointer(&v.At)) })`,
				`cql.Column("seen", cql.TimestampCodec, func(v *T) *cql.Timestamp { return (*cql.Timestamp)(unsafe.Pointer(&v.Seen)) })`,
				`cql.StreamTimestamp`,
			} {
				if !strings.Contains(out, want) {
					t.Errorf("missing %s in:\n%s", want, out)
				}
			}
		})

		// A type only one table covers gets only that mapping.
		t.Run("StreamOnly", func(t *testing.T) {
			_, out, err := generateSource(t, "x.go", `package x

import "github.com/scylladb/gocql/v2/cql"

type T struct{ D cql.DecimalParts }
`, "T")
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(out, "Params:") || strings.Contains(out, "\tColumns:") || !strings.Contains(out, "StreamColumns: []cql.StreamColumnField[T]") || !strings.Contains(out, "cql.StreamDecimalParts,") {
				t.Errorf("expected only a stream mapping:\n%s", out)
			}
		})
	})
}

func generateSource(t *testing.T, file, src string, types ...string) (string, string, error) {
	t.Helper()
	// Inside the module, so go list resolves the cql import; the leading
	// underscore keeps ./... patterns away from it.
	dir, err := os.MkdirTemp(".", "_gentest")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	if err := os.WriteFile(filepath.Join(dir, file), []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	name, out, err := generate(dir, types)
	return name, string(out), err
}
