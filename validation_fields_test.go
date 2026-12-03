// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// documentedValidationFields are the cql.ValidationError Field values a doc
// names, the only ones callers may match on (see ValidationError.Field).
// Naming another value in a doc makes it stable: add it here.
var documentedValidationFields = []string{
	"Add",
	"AttemptTimeout",
	"Consistency",
	"CustomPayload",
	"Exec",
	"ExecutionTimeout",
	"FilterHosts",
	"New",
	"NewPartitionKey",
	"Now",
	"Options.Datacenter",
	"Options.Latency.ExclusionThreshold",
	"Options.Rack",
	"Options.Remote.Fallback",
	"Options.Remote.MaxHostsPerDC",
	"PageSize",
	"PageTimeout",
	"Partition.Table",
	"RetryPolicy",
	"SerialConsistency",
	"SingleTarget.HostID",
	"SingleTarget.ShardID",
	"SpeculationPolicy",
	"Target",
	"WithAddressTranslator",
	"WithAuth",
	"WithConnectRetry",
	"WithContactPoints",
	"WithConviction",
	"WithDefaults.RetryPolicy",
	"WithDefaults.RoutingPolicy",
	"WithDefaults.SpeculationPolicy",
	"WithDefaults.Target",
	"WithDialer",
	"WithKeyspace",
	"WithLocalDatacenter",
	"WithLocalRack",
	"WithMetadata",
	"WithPool",
	"WithResolver",
	"WithSchemaChange",
	"WithSocket",
	"WithStartup",
	"WithTLS",
	"batch kind",
	"compression",
	"consistency",
	"decoder",
	"dialect",
	"options",
	"page state",
	"pageSize",
	"ref",
	"tag",
	"type",
}

// TestDocumentedValidationFields lists the ValidationError Field values the
// driver's docs name, in a sentence about Field, and checks that the list
// above is that set and that the driver's code spells each one.
func TestDocumentedValidationFields(t *testing.T) {
	var comments, code strings.Builder
	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			switch d.Name() {
			case ".claude", ".git", "testdata", "tests", "examples", "cmd":
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		block := false
		for line := range strings.SplitSeq(string(data), "\n") {
			trimmed := strings.TrimSpace(line)
			if text, ok := strings.CutPrefix(trimmed, "//"); ok {
				comments.WriteString(strings.TrimSpace(text) + " ")
				block = true
				continue
			}
			if block {
				comments.WriteString("\n")
				block = false
			}
			code.WriteString(line + "\n")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	var found []string
	field := regexp.MustCompile(`\bField\b`)
	for block := range strings.SplitSeq(comments.String(), "\n") {
		for _, at := range field.FindAllStringIndex(block, -1) {
			found = append(found, quotedInSentence(block[at[1]:])...)
		}
	}
	slices.Sort(found)
	found = slices.Compact(found)
	if !slices.Equal(found, documentedValidationFields) {
		t.Errorf("documented ValidationError Field values = %q, want %q", found, documentedValidationFields)
	}
	for _, name := range documentedValidationFields {
		if !strings.Contains(code.String(), `"`+name+`"`) {
			t.Errorf("documented Field %q is not spelled in the driver's code", name)
		}
	}
}

// quotedInSentence returns the double-quoted strings of s up to the end of
// its first sentence or clause, a '.' or ';' outside quotes.
func quotedInSentence(s string) []string {
	var out []string
	start := -1
	for i, r := range s {
		switch {
		case r == '"' && start < 0:
			start = i + 1
		case r == '"':
			out = append(out, s[start:i])
			start = -1
		case start < 0 && (r == '.' || r == ';'):
			return out
		}
	}
	return out
}
