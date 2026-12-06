// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

// Command queryargs writes query_args_gen.go in the current directory, the
// root package's typed positional arguments; see package queryargs.
package main

import (
	"fmt"
	"os"

	"github.com/scylladb/gocql/v2/internal/gen/queryargs"
)

func main() {
	src, err := queryargs.Generate()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := os.WriteFile("query_args_gen.go", src, 0o644); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
