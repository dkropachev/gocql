// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package metadata

import (
	"context"
	"encoding/binary"
	"strings"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/model"
	"github.com/scylladb/gocql/v2/internal/wire"
	"github.com/scylladb/gocql/v2/metadata"
)

// schemaRowsSource answers one system_schema query with fixed rows of
// columns, each cell already encoded (nil is null).
type schemaRowsSource struct {
	table   string
	columns []cql.ColumnSpec
	rows    [][][]byte
}

func (s schemaRowsSource) InternalSchemaSettings() QuerySettings {
	return QuerySettings{SystemSchema: true, Available: true}
}
func (s schemaRowsSource) InternalSchemaContext() context.Context { return context.Background() }
func (s schemaRowsSource) InternalQuerySystem(_ context.Context, request *model.AttemptRequest) (*model.ResponseData, error) {
	if !strings.Contains(request.Statement, "system_schema."+s.table) {
		panic("unexpected query " + request.Statement)
	}
	var body []byte
	for _, row := range s.rows {
		for _, cell := range row {
			if cell == nil {
				body = binary.BigEndian.AppendUint32(body, 0xffffffff)
				continue
			}
			body = binary.BigEndian.AppendUint32(body, uint32(len(cell)))
			body = append(body, cell...)
		}
	}
	chain := wire.ChainOf(body)
	return &model.ResponseData{Owner: wire.NewLease(chain, nil), Rows: chain, RowCount: int32(len(s.rows)), Columns: cql.NewColumns(s.columns...)}, nil
}

func mustCell[T any](t *testing.T, typ cql.DataType, codec cql.Encoder[T], v T) []byte {
	t.Helper()
	b, err := fixtureBody(typ, codec, v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestLoaderReadsDurationsAndExtensions checks that the loader reads the
// duration options in their units and the options ScyllaDB stores as schema
// extensions, of tables and views.
func TestLoaderReadsDurationsAndExtensions(t *testing.T) {
	extType := cql.MustParseDataType("map<text, blob>")
	ext := func(m map[string][]byte) []byte {
		entries := make([]cql.Entry[string, cql.Bytes], 0, len(m))
		for k, v := range m {
			entries = append(entries, cql.Entry[string, cql.Bytes]{Key: k, Value: cql.BorrowBytes(v)})
		}
		return mustCell(t, extType, cql.MapEntriesEncoder(cql.StringCodec, cql.BytesViewCodec), entries)
	}
	col := func(table, name string, typ cql.DataType) cql.ColumnSpec {
		return cql.ColumnSpec{Keyspace: "system_schema", Table: table, Name: name, Type: typ}
	}
	id := cql.NewRandomUUID()
	durations := func(table string) ([]cql.ColumnSpec, [][]byte) {
		return []cql.ColumnSpec{
			col(table, "gc_grace_seconds", cql.IntType),
			col(table, "memtable_flush_period_in_ms", cql.IntType),
			col(table, "default_time_to_live", cql.IntType),
		}, [][]byte{
			mustCell(t, cql.IntType, cql.Int32Codec, 864000),
			mustCell(t, cql.IntType, cql.Int32Codec, 1500),
			mustCell(t, cql.IntType, cql.Int32Codec, 90),
		}
	}
	tombstone := scyllaMapBlob([2]string{"mode", "repair"})

	columns, cells := durations("tables")
	tables := schemaRowsSource{
		table: "tables",
		columns: append([]cql.ColumnSpec{
			col("tables", "id", cql.UUIDType),
			col("tables", "table_name", cql.TextType),
			col("tables", "extensions", extType),
			col("tables", "flags", cql.MustParseDataType("set<text>")),
			col("tables", "bloom_filter_fp_chance", cql.DoubleType),
			col("tables", "min_index_interval", cql.IntType),
		}, columns...),
		rows: [][][]byte{append([][]byte{
			mustCell(t, cql.UUIDType, cql.UUIDCodec, id),
			mustCell(t, cql.TextType, cql.StringCodec, "t"),
			ext(map[string][]byte{"tombstone_gc": tombstone, "paxos_grace_seconds": le32(3600)}),
			mustCell(t, cql.MustParseDataType("set<text>"), cql.SetEncoder[string](cql.StringCodec), []string{"compound", "counter", "unknown"}),
			mustCell(t, cql.DoubleType, cql.Float64Codec, 0.01),
			nil,
		}, cells...)},
	}
	got, err := InternalGetV2TableMetadata(context.Background(), tables, "ks", "")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("%d tables, want 1", len(got))
	}
	o := got[0].Options
	if got[0].Flags != metadata.TableCompound|metadata.TableCounter {
		t.Errorf("flags %v, want compound|counter", got[0].Flags)
	}
	// A value sets an option; a NULL or a missing column leaves it unset.
	if o.BloomFilterFPChance != cql.Some(0.01) || o.MinIndexInterval.Set || o.CRCCheckChance.Set {
		t.Errorf("options: BloomFilterFPChance %v, MinIndexInterval %v, CRCCheckChance %v", o.BloomFilterFPChance, o.MinIndexInterval, o.CRCCheckChance)
	}
	if o.GCGrace != cql.Some(864000*time.Second) || o.MemtableFlushPeriod != 1500*time.Millisecond || o.DefaultTTL != 90*time.Second {
		t.Errorf("durations: GCGrace %v, MemtableFlushPeriod %v, DefaultTTL %v", o.GCGrace, o.MemtableFlushPeriod, o.DefaultTTL)
	}
	if o.TombstoneGC["mode"] != "repair" || o.PaxosGrace != (cql.Option[time.Duration]{Value: time.Hour, Set: true}) {
		t.Errorf("extensions: TombstoneGC %v, PaxosGrace %v", o.TombstoneGC, o.PaxosGrace)
	}

	columns, cells = durations("views")
	views := schemaRowsSource{
		table: "views",
		columns: append([]cql.ColumnSpec{
			col("views", "id", cql.UUIDType),
			col("views", "view_name", cql.TextType),
			col("views", "base_table_id", cql.UUIDType),
			col("views", "base_table_name", cql.TextType),
			col("views", "include_all_columns", cql.BooleanType),
			col("views", "where_clause", cql.TextType),
			col("views", "extensions", extType),
		}, columns...),
		rows: [][][]byte{append([][]byte{
			mustCell(t, cql.UUIDType, cql.UUIDCodec, cql.NewRandomUUID()),
			mustCell(t, cql.TextType, cql.StringCodec, "v"),
			mustCell(t, cql.UUIDType, cql.UUIDCodec, id),
			mustCell(t, cql.TextType, cql.StringCodec, "t"),
			mustCell(t, cql.BooleanType, cql.BoolCodec, false),
			mustCell(t, cql.TextType, cql.StringCodec, "pk IS NOT NULL"),
			ext(map[string][]byte{"scylla_tags": scyllaMapBlob([2]string{"system:synchronous_view_updates", "true"}), "tombstone_gc": tombstone}),
		}, cells...)},
	}
	gotViews, err := InternalGetV2ViewMetadata(context.Background(), views, "ks", "")
	if err != nil {
		t.Fatal(err)
	}
	if len(gotViews) != 1 {
		t.Fatalf("%d views, want 1", len(gotViews))
	}
	v := gotViews[0]
	if v.SynchronousUpdates != cql.Some(true) || v.Options.TombstoneGC["mode"] != "repair" || v.Options.GCGrace != cql.Some(864000*time.Second) {
		t.Errorf("view: SynchronousUpdates %v, TombstoneGC %v, GCGrace %v", v.SynchronousUpdates, v.Options.TombstoneGC, v.Options.GCGrace)
	}
}

// scyllaSchemaSource answers each system_schema query with the rows of the
// schemaRowsSource of its table, as a ScyllaDB node.
type scyllaSchemaSource []schemaRowsSource

func (s scyllaSchemaSource) InternalSchemaSettings() QuerySettings {
	return QuerySettings{SystemSchema: true, Available: true, Scylla: true}
}
func (s scyllaSchemaSource) InternalSchemaContext() context.Context { return context.Background() }
func (s scyllaSchemaSource) InternalQuerySystem(ctx context.Context, request *model.AttemptRequest) (*model.ResponseData, error) {
	for _, table := range s {
		if strings.Contains(request.Statement, "system_schema."+table.table+" ") {
			return table.InternalQuerySystem(ctx, request)
		}
	}
	panic("unexpected query " + request.Statement)
}

// TestLoaderReadsSchemaVersions checks that on ScyllaDB the loader reads
// the schema version of a table, and of a view, from scylla_tables into
// Table.Version and View.Version.
func TestLoaderReadsSchemaVersions(t *testing.T) {
	col := func(table, name string, typ cql.DataType) cql.ColumnSpec {
		return cql.ColumnSpec{Keyspace: "system_schema", Table: table, Name: name, Type: typ}
	}
	text := func(s string) []byte { return mustCell(t, cql.TextType, cql.StringCodec, s) }
	uuid := func(u cql.UUID) []byte { return mustCell(t, cql.UUIDType, cql.UUIDCodec, u) }
	tableVersion, viewVersion := cql.NewRandomUUID(), cql.NewRandomUUID()
	scyllaTables := schemaRowsSource{
		table:   "scylla_tables",
		columns: []cql.ColumnSpec{col("scylla_tables", "table_name", cql.TextType), col("scylla_tables", "version", cql.UUIDType)},
		rows:    [][][]byte{{text("t"), uuid(tableVersion)}, {text("v"), uuid(viewVersion)}},
	}
	tables := schemaRowsSource{
		table:   "tables",
		columns: []cql.ColumnSpec{col("tables", "id", cql.UUIDType), col("tables", "table_name", cql.TextType)},
		rows:    [][][]byte{{uuid(cql.NewRandomUUID()), text("t")}},
	}
	views := schemaRowsSource{
		table:   "views",
		columns: []cql.ColumnSpec{col("views", "id", cql.UUIDType), col("views", "view_name", cql.TextType), col("views", "base_table_id", cql.UUIDType), col("views", "base_table_name", cql.TextType), col("views", "include_all_columns", cql.BooleanType), col("views", "where_clause", cql.TextType)},
		rows:    [][][]byte{{uuid(cql.NewRandomUUID()), text("v"), uuid(cql.NewRandomUUID()), text("t"), mustCell(t, cql.BooleanType, cql.BoolCodec, false), text("pk IS NOT NULL")}},
	}
	source := scyllaSchemaSource{scyllaTables, tables, views}
	gotTables, err := InternalGetV2TableMetadata(context.Background(), source, "ks", "")
	if err != nil {
		t.Fatal(err)
	}
	if len(gotTables) != 1 || gotTables[0].Version != tableVersion {
		t.Errorf("tables %+v, want t at version %v", gotTables, tableVersion)
	}
	gotViews, err := InternalGetV2ViewMetadata(context.Background(), source, "ks", "t")
	if err != nil {
		t.Fatal(err)
	}
	if len(gotViews) != 1 || gotViews[0].Version != viewVersion {
		t.Errorf("views %+v, want v at version %v", gotViews, viewVersion)
	}
}
