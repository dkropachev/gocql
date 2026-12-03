// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package metadata_test

import (
	"strings"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/metadata"
)

// eventsTable is a hand-built table with a partition key, a clustering
// column and a value, and opts.
func eventsTable(flags metadata.TableFlags, opts metadata.TableOptions) *metadata.Table {
	id := &metadata.Column{Keyspace: "app", Table: "events", Name: "id", Type: "int", Kind: metadata.ColumnKindPartitionKey}
	at := &metadata.Column{Keyspace: "app", Table: "events", Name: "at", Type: "timestamp", Kind: metadata.ColumnKindClusteringKey}
	body := &metadata.Column{Keyspace: "app", Table: "events", Name: "body", Type: "text", Kind: metadata.ColumnKindRegular}
	return &metadata.Table{
		Keyspace: "app", Name: "events", Flags: flags, Options: opts,
		Columns:           map[string]*metadata.Column{"id": id, "at": at, "body": body},
		PartitionKey:      []*metadata.Column{id},
		ClusteringColumns: []*metadata.Column{at},
		OrderedColumns:    []*metadata.Column{id, at, body},
	}
}

// TestTableOptionsToCQLLeavesUnsetOut checks that ToCQL of a hand-built
// table leaves the options it does not state to the server, instead of
// writing gc_grace_seconds = 0, and writes the options it states.
func TestTableOptionsToCQLLeavesUnsetOut(t *testing.T) {
	t.Parallel()
	stmt, err := eventsTable(0, metadata.TableOptions{Compaction: map[string]string{"class": "IncrementalCompactionStrategy"}}).ToCQL()
	if err != nil {
		t.Fatal(err)
	}
	for _, option := range []string{"gc_grace_seconds", "bloom_filter_fp_chance", "crc_check_chance", "min_index_interval", "max_index_interval", "speculative_retry", "caching", "compression", "COMPACT STORAGE"} {
		if strings.Contains(stmt, option) {
			t.Errorf("unset %s written:\n%s", option, stmt)
		}
	}
	if !strings.Contains(stmt, "compaction = {'class': 'IncrementalCompactionStrategy'}") {
		t.Errorf("compaction missing:\n%s", stmt)
	}

	stmt, err = eventsTable(metadata.TableCompound, metadata.TableOptions{
		GCGrace:             cql.Some(time.Duration(0)),
		BloomFilterFPChance: cql.Some(0.01),
		CRCCheckChance:      cql.Some(1.0),
		MinIndexInterval:    cql.Some(128),
		MaxIndexInterval:    cql.Some(2048),
		SpeculativeRetry:    "99.0PERCENTILE",
		Caching:             map[string]string{"keys": "ALL"},
		Compression:         map[string]string{},
		// The read repair chances are never written.
		ReadRepairChance:        cql.Some(0.1),
		DCLocalReadRepairChance: cql.Some(0.1),
	}).ToCQL()
	if err != nil {
		t.Fatal(err)
	}
	for _, option := range []string{
		"gc_grace_seconds = 0", "bloom_filter_fp_chance = 0.01", "crc_check_chance = 1",
		"min_index_interval = 128", "max_index_interval = 2048", "speculative_retry = '99.0PERCENTILE'",
		"caching = {'keys': 'ALL'}", "compression = {}",
	} {
		if !strings.Contains(stmt, option) {
			t.Errorf("%s missing:\n%s", option, stmt)
		}
	}
	if strings.Contains(stmt, "read_repair_chance") || strings.Contains(stmt, "COMPACT STORAGE") {
		t.Errorf("unexpected option:\n%s", stmt)
	}
}

// TestTableOptionsEqualPresence checks that an unset option differs from
// its zero, and a nil Compression from an empty one.
func TestTableOptionsEqualPresence(t *testing.T) {
	t.Parallel()
	if (metadata.TableOptions{}).Equal(metadata.TableOptions{GCGrace: cql.Some(time.Duration(0))}) {
		t.Error("unset GCGrace equals zero GCGrace")
	}
	if (metadata.TableOptions{}).Equal(metadata.TableOptions{Compression: map[string]string{}}) {
		t.Error("nil Compression equals empty Compression")
	}
	if !(metadata.TableOptions{Caching: map[string]string{}}).Equal(metadata.TableOptions{}) {
		t.Error("empty Caching differs from nil Caching")
	}
}

// TestTableFlags checks TableFlags.Has and String.
func TestTableFlags(t *testing.T) {
	t.Parallel()
	f := metadata.TableCompound | metadata.TableCounter
	if !f.Has(metadata.TableCompound) || !f.Has(metadata.TableCompound|metadata.TableCounter) || f.Has(metadata.TableDense) || f.Has(metadata.TableCompound|metadata.TableDense) {
		t.Errorf("Has of %v", f)
	}
	for flags, want := range map[metadata.TableFlags]string{
		0:                      "none",
		metadata.TableCompound: "compound",
		metadata.TableDense | metadata.TableSuper:      "dense|super",
		metadata.TableCompound | metadata.TableCounter: "compound|counter",
		metadata.TableCounter | 0x80:                   "counter|0x80",
	} {
		if got := flags.String(); got != want {
			t.Errorf("%#x.String() = %q, want %q", uint8(flags), got, want)
		}
	}
}

// TestTableToCQLCompactStorage checks that ToCQL writes WITH COMPACT
// STORAGE for a dense table, leaving out its hidden value column of the
// empty type, and refuses the compact tables it cannot recreate.
func TestTableToCQLCompactStorage(t *testing.T) {
	t.Parallel()
	for _, flags := range []metadata.TableFlags{metadata.TableDense, metadata.TableDense | metadata.TableCompound} {
		stmt, err := eventsTable(flags, metadata.TableOptions{}).ToCQL()
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(stmt, ") WITH COMPACT STORAGE\n    AND CLUSTERING ORDER BY (at ASC)") {
			t.Errorf("%v: no COMPACT STORAGE:\n%s", flags, stmt)
		}
	}

	dense := eventsTable(metadata.TableDense, metadata.TableOptions{})
	dense.OrderedColumns[2].Name, dense.OrderedColumns[2].Type = "value", "empty"
	stmt, err := dense.ToCQL()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(stmt, "value") {
		t.Errorf("hidden value column written:\n%s", stmt)
	}

	// A CQL table, loaded or built by hand, has no COMPACT STORAGE.
	for _, flags := range []metadata.TableFlags{0, metadata.TableCompound, metadata.TableCompound | metadata.TableCounter} {
		stmt, err := eventsTable(flags, metadata.TableOptions{}).ToCQL()
		if err != nil || strings.Contains(stmt, "COMPACT") {
			t.Errorf("%v: %v\n%s", flags, err, stmt)
		}
	}

	for _, flags := range []metadata.TableFlags{metadata.TableSuper | metadata.TableDense, metadata.TableCounter} {
		if _, err := eventsTable(flags, metadata.TableOptions{}).ToCQL(); err == nil || !strings.Contains(err.Error(), "not supported") {
			t.Errorf("%v: %v, want an error", flags, err)
		}
		ks := &metadata.Keyspace{Name: "app", Tables: map[string]*metadata.Table{"events": eventsTable(flags, metadata.TableOptions{})}}
		if _, err := ks.ToCQL(); err == nil {
			t.Errorf("Keyspace.ToCQL of a %v table: no error", flags)
		}
	}
}

// TestObjectSameSchema checks that Type, Function, Aggregate and
// Column SameSchema ignore the keyspace's name, which Equal compares.
func TestObjectSameSchema(t *testing.T) {
	t.Parallel()
	typ := func(ks string) *metadata.Type {
		return &metadata.Type{Keyspace: ks, Name: "addr", FieldNames: []string{"street"}, FieldTypes: []string{"text"}}
	}
	fn := func(ks string) *metadata.Function {
		return &metadata.Function{Keyspace: ks, Name: "add", ArgumentNames: []string{"a"}, ArgumentTypes: []string{"int"}, ReturnType: "int", Language: "lua", Body: "return a"}
	}
	agg := func(ks string) *metadata.Aggregate {
		return &metadata.Aggregate{Keyspace: ks, Name: "total", ArgumentTypes: []string{"int"}, StateType: "int", ReturnType: "int", StateFunc: cql.Some(*fn(ks))}
	}
	col := func(ks string) *metadata.Column {
		return &metadata.Column{Keyspace: ks, Table: "events", Name: "id", Type: "int", Kind: metadata.ColumnKindPartitionKey}
	}
	if !typ("app").SameSchema(typ("staging")) || typ("app").Equal(typ("staging")) || typ("app").SameSchema(nil) || !(*metadata.Type)(nil).SameSchema(nil) {
		t.Error("Type.SameSchema")
	}
	if !fn("app").SameSchema(fn("staging")) || fn("app").Equal(fn("staging")) || fn("app").SameSchema(nil) {
		t.Error("Function.SameSchema")
	}
	if !agg("app").SameSchema(agg("staging")) || agg("app").Equal(agg("staging")) || agg("app").SameSchema(nil) {
		t.Error("Aggregate.SameSchema")
	}
	if !col("app").SameSchema(col("staging")) || col("app").Equal(col("staging")) || col("app").SameSchema(nil) {
		t.Error("Column.SameSchema")
	}
	other := typ("staging")
	other.FieldTypes = []string{"int"}
	if typ("app").SameSchema(other) {
		t.Error("Type.SameSchema of a different type")
	}
}
