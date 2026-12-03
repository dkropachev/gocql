// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

// Command cqlgen generates the mappings of Go structs, so cql.ParamsOf,
// cql.RowOf and cql.StreamRowOf use generated field accessors and codec
// expressions instead of deriving each field's codec by reflection. A
// mapping still reads the struct's fields and tags once, when it is built,
// to apply its options and the tags' rules and to check that the generated
// names still match the tags (a mismatch fails, asking to rerun cqlgen);
// encoding and decoding do not reflect either way. What generation saves
// is the codec derivation, and it evaluates a `codec=` tag naming a Go
// expression, which reflection cannot. The mappings match what reflection builds: the same
// `cql:"name,codec=X,stream=Y"` tags, the same Go type to codec tables, and
// the same type identity, so an alias maps like the type it names. A
// derived field type, such as [][]int32 or map[string]*Address, maps with
// nested codec expressions, such as cql.SliceCodec(cql.SliceCodec(
// cql.Int32Codec)), a type with a CQLCodec method with its codec, and any
// other struct with cql.CodecOf, which maps it as a UDT or a tuple,
// whichever the column is, as reflection does. A
// field type with no built-in or derived codec needs a tag naming a Go
// expression, such as `cql:"location,codec=geo.PointCodec"`, which
// reflection rejects unless cql.WithNamedCodec names it. The buffered mapping (ParamsOf,
// RowOf) and the streaming one (cql.StreamRowOf) are each generated when every
// field has a codec for it. A `stream=` tag names a stream decoder without
// its Stream prefix, such as stream=TextBytes; without one, a `codec=` tag
// stands for the tag of the same decoder, as in cql.StreamRowOf, such as
// codec=SetCodec for stream=Set, and a struct with a field whose `codec=`
// tag has no stream counterpart gets no streaming mapping, so
// cql.StreamRowOf reports the field. cqlgen prints a warning on stderr for
// each mapping it leaves to reflection that way. Structs embedded by value
// are flattened as reflection flattens them, and one whose type has a codec
// of its own is one field named after its type, as there. Field names map
// columns as cql.ParamsOf maps them: UserIDs is user_ids.
//
// Usage, in the file that declares the struct:
//
//	//go:generate go run github.com/scylladb/gocql/v2/cmd/cqlgen -type=Tweet
//
// The output lands next to that file, as <file>_cql.go (or <file>_cql_test.go
// for a struct declared in a test file), as a CQLFields method of each type,
// its cql.FieldMapper, which cql.ParamsOf, cql.RowOf and cql.StreamRowOf
// find through the method set: Params and Columns hold the buffered mapping
// and StreamColumns the streaming one. Nothing is registered, so a package-level variable such as
// `var rows = cql.RowOf[Tweet]()` uses the generated mapping too.
//
// -udt=Address also gives each named struct a CQLCodec method, its
// cql.CodecProvider, that maps it
// as a UDT only, with cql.UDTCodec over its generated mappings, built once,
// so every struct mapping maps fields of Address, []Address, *Address and
// map values of Address with it, where a struct with no CQLCodec method
// maps a UDT or a tuple; the other types of the run use it too. Without a
// name the codec matches any UDT by its fields; -udt=Address=ks.address
// makes it expect the UDT address of keyspace ks, and -udt=Address=address
// a UDT named address in any keyspace (cql.UDTName):
//
//	//go:generate go run github.com/scylladb/gocql/v2/cmd/cqlgen -type=Customer -udt=Address=ks.address
//
// cqlgen type-checks the package against export data from go list, so the
// package must compile.
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

func main() {
	types := flag.String("type", "", "comma-separated struct type names")
	udts := flag.String("udt", "", "comma-separated struct type names that also map as UDTs (a CQLCodec method), each as Type, Type=udt_name or Type=keyspace.udt_name")
	output := flag.String("output", "", "output file name; default <file>_cql.go next to the first type")
	flag.Parse()
	if *types == "" && *udts == "" {
		fmt.Fprintln(os.Stderr, "cqlgen: -type or -udt is required")
		flag.Usage()
		os.Exit(2)
	}
	dir := "."
	if flag.NArg() > 0 {
		dir = flag.Arg(0)
	}
	name, src, err := generateUDT(dir, splitList(*types), splitList(*udts))
	if err != nil {
		fmt.Fprintln(os.Stderr, "cqlgen:", err)
		os.Exit(1)
	}
	if *output != "" {
		name = *output
	}
	if err := os.WriteFile(filepath.Join(dir, name), src, 0o644); err != nil {
		fmt.Fprintln(os.Stderr, "cqlgen:", err)
		os.Exit(1)
	}
}

// splitList splits a comma-separated flag value, dropping empty names.
func splitList(s string) []string {
	var out []string
	for _, v := range strings.Split(s, ",") {
		if v = strings.TrimSpace(v); v != "" {
			out = append(out, v)
		}
	}
	return out
}
