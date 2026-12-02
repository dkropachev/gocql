// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"bytes"
	"reflect"
	"strings"
	"testing"

	"github.com/scylladb/gocql/v2/internal/wire"
)

func TestStructMapping(t *testing.T) {
	// ScyllaDB sends the previous row's columns whatever the outcome; all null,
	// they decode as no previous row, so a struct with non-nullable fields
	// still decodes the result.
	t.Run("CASRow", func(t *testing.T) {
		type previous struct {
			K int32
			V string
		}
		columns := NewColumns(
			ColumnSpec{Name: "[applied]", Type: rowTestType(t, KindBoolean)},
			ColumnSpec{Name: "k", Type: rowTestType(t, KindInt)},
			ColumnSpec{Name: "v", Type: rowTestType(t, KindText)},
		)
		plan, err := CASDecoder(RowOf[previous]()).Compile(columns)
		if err != nil {
			t.Fatal(err)
		}
		decode := func(cells ...[]byte) (CASRow[previous], error) {
			var data []byte
			for _, c := range cells {
				data = append(data, c...)
			}
			chain, err := wire.NewChain(wire.Borrow(data))
			if err != nil {
				t.Fatal(err)
			}
			reader := newRowReader(columns, chain, wire.NewLease(chain, nil))
			result, err := decodeRow(plan, reader)
			if err == nil {
				err = finishRowReader(reader)
			}
			return result, err
		}
		null := rowScalarFrame(-1, nil)
		if got, err := decode(rowScalarFrame(1, []byte{1}), null, null); err != nil || !got.Applied || got.Previous.Set {
			t.Fatalf("applied with null previous: %+v %v", got, err)
		}
		got, err := decode(rowScalarFrame(1, []byte{0}), rowScalarFrame(4, []byte{0, 0, 0, 7}), rowScalarFrame(1, []byte("x")))
		if err != nil || got.Applied || !got.Previous.Set || got.Previous.Value != (previous{K: 7, V: "x"}) {
			t.Fatalf("not applied: %+v %v", got, err)
		}
		// An applied result with a previous value still decodes it.
		got, err = decode(rowScalarFrame(1, []byte{1}), rowScalarFrame(4, []byte{0, 0, 0, 8}), rowScalarFrame(1, []byte("y")))
		if err != nil || !got.Applied || got.Previous.Value != (previous{K: 8, V: "y"}) {
			t.Fatalf("applied with previous: %+v %v", got, err)
		}
		// ScyllaDB answers a statement that did not apply to a missing row
		// with a null previous row too.
		if got, err := decode(rowScalarFrame(1, []byte{0}), null, null); err != nil || got.Applied || got.Previous.Set {
			t.Fatalf("not applied with null previous: %+v %v", got, err)
		}
	})
	// CASApplied, CASDecoder with a nil decoder, decodes [applied] and skips
	// the previous row's columns, null or not.
	t.Run("CASApplied", func(t *testing.T) {
		columns := NewColumns(
			ColumnSpec{Name: "[applied]", Type: rowTestType(t, KindBoolean)},
			ColumnSpec{Name: "k", Type: rowTestType(t, KindInt)},
			ColumnSpec{Name: "v", Type: rowTestType(t, KindText)},
		)
		for _, decoder := range []RowDecoder[CASRow[EmptyRow]]{CASApplied, CASDecoder[EmptyRow](nil)} {
			for _, cols := range []Columns{columns, NewColumns(ColumnSpec{Name: "[applied]", Type: rowTestType(t, KindBoolean)})} {
				plan, err := decoder.Compile(cols)
				if err != nil {
					t.Fatal(err)
				}
				var data []byte
				data = append(data, rowScalarFrame(1, []byte{0})...)
				if cols.Len() > 1 {
					data = append(data, rowScalarFrame(4, []byte{0, 0, 0, 7})...)
					data = append(data, rowScalarFrame(-1, nil)...)
				}
				chain, err := wire.NewChain(wire.Borrow(data))
				if err != nil {
					t.Fatal(err)
				}
				reader := newRowReader(cols, chain, wire.NewLease(chain, nil))
				got, err := decodeRow(plan, reader)
				if err == nil {
					err = finishRowReader(reader)
				}
				if err != nil || got.Applied || got.Previous.Set {
					t.Fatalf("%d columns: %+v %v", cols.Len(), got, err)
				}
			}
		}
	})
	// The previous row's columns differ by server and outcome: a field-mapped
	// decoder skips columns it has no field for and leaves fields without a
	// column zero.
	t.Run("CASResultLenient", func(t *testing.T) {
		type previous struct {
			K int32
			W string
		}
		columns := NewColumns(
			ColumnSpec{Name: "[applied]", Type: rowTestType(t, KindBoolean)},
			ColumnSpec{Name: "k", Type: rowTestType(t, KindInt)},
			ColumnSpec{Name: "v", Type: rowTestType(t, KindText)},
		)
		for name, decoder := range map[string]RowDecoder[previous]{
			"struct": RowOf[previous](),
			"row": Row(
				Column("k", Int32Codec, func(p *previous) *int32 { return &p.K }),
				Column("w", StringCodec, func(p *previous) *string { return &p.W }),
			),
		} {
			plan, err := CASDecoder(decoder).Compile(columns)
			if err != nil {
				t.Fatal(name, err)
			}
			var data []byte
			for _, c := range [][]byte{rowScalarFrame(1, []byte{0}), rowScalarFrame(4, []byte{0, 0, 0, 7}), rowScalarFrame(1, []byte("x"))} {
				data = append(data, c...)
			}
			chain, err := wire.NewChain(wire.Borrow(data))
			if err != nil {
				t.Fatal(err)
			}
			reader := newRowReader(columns, chain, wire.NewLease(chain, nil))
			got, err := decodeRow(plan, reader)
			if err == nil {
				err = finishRowReader(reader)
			}
			if err != nil || got.Applied || !got.Previous.Set || got.Previous.Value != (previous{K: 7}) {
				t.Fatalf("%s: %+v %v", name, got, err)
			}
		}
	})
	t.Run("Collections", func(t *testing.T) {
		// CQL stores an empty collection as null; both decode as an empty slice.
		t.Run("NullDecodesAsEmpty", func(t *testing.T) {
			columns := collectionColumns(t)
			nulls := Params(
				Param("id", Int64Codec, func(collectionRow) int64 { return 1 }),
				Param("names", NullableEncoder(ListEncoder(StringCodec)), func(collectionRow) Nullable[[]string] { return Nullable[[]string]{} }),
				Param("scores", SetEncoder(Int32Codec), func(collectionRow) []int32 { return nil }),
				Param("blobs", NullableEncoder(ListEncoder(ByteSliceCodec)), func(collectionRow) Nullable[[][]byte] { return Nullable[[][]byte]{} }),
				Param("attrs", NullableEncoder(MapEntriesEncoder(StringCodec, Int64Codec)), func(collectionRow) Nullable[[]Entry[string, int64]] {
					return Nullable[[]Entry[string, int64]]{}
				}),
			)
			row := decodeTestRow(t, columns, RowOf[collectionRow](attrsCodec), encodeTestParams(t, columns, nulls, collectionRow{}))
			if len(row.Names) != 0 || len(row.Scores) != 0 || len(row.Blobs) != 0 || len(row.Attrs) != 0 {
				t.Fatalf("null collections: %+v", row)
			}
		})
		// With ReuseBuffers, decoding into the same row keeps the storage of slice
		// fields and of their []byte elements.
		t.Run("ReuseBuffers", func(t *testing.T) {
			type blobsRow struct {
				ID    int64
				Blobs [][]byte
			}
			columns := NewColumns(
				ColumnSpec{Name: "id", Type: rowTestType(t, KindBigInt)},
				ColumnSpec{Name: "blobs", Type: ListType(rowTestType(t, KindBlob))},
			)
			chain := encodeTestParams(t, columns, ParamsOf[blobsRow](), blobsRow{ID: 1, Blobs: [][]byte{{1, 2}, {3}}})
			allocs := func(rows RowDecoder[blobsRow]) (float64, blobsRow) {
				plan, err := rows.Compile(columns)
				if err != nil {
					t.Fatal(err)
				}
				dst := blobsRow{Blobs: [][]byte{make([]byte, 0, 8), make([]byte, 0, 8)}[:0]}
				n := testing.AllocsPerRun(100, func() {
					reader := RowReader{columns: columns, cursor: wire.NewCursor(chain)}
					if err := plan.DecodeInto(&reader, &dst); err != nil {
						t.Fatal(err)
					}
				})
				return n, dst
			}
			fresh, _ := allocs(RowOf[blobsRow]())
			reused, row := allocs(RowOf[blobsRow](ReuseBuffers()))
			// Without reuse: the outer slice and both elements.
			if fresh-reused != 3 {
				t.Fatalf("allocations: default %.1f, ReuseBuffers %.1f", fresh, reused)
			}
			if !reflect.DeepEqual(row.Blobs, [][]byte{{1, 2}, {3}}) {
				t.Fatalf("reused row: %+v", row)
			}
		})
		t.Run("RoundTrip", func(t *testing.T) {
			columns := collectionColumns(t)
			value := collectionRow{
				ID: 1, Names: []string{"a", "bc"}, Scores: []int32{3, 1},
				Blobs: [][]byte{{1}, {2, 3}}, Attrs: []Entry[string, int64]{{"x", 1}, {"y", 2}},
			}
			chain := encodeTestParams(t, columns, ParamsOf[collectionRow](attrsCodec), value)
			// The bytes match the existing slice encoders.
			hand := Params(
				Param("id", Int64Codec, func(v collectionRow) int64 { return v.ID }),
				Param("names", ListEncoder(StringCodec), func(v collectionRow) []string { return v.Names }),
				Param("scores", SetEncoder(Int32Codec), func(v collectionRow) []int32 { return v.Scores }),
				Param("blobs", ListEncoder(ByteSliceCodec), func(v collectionRow) [][]byte { return v.Blobs }),
				Param("attrs", MapEntriesEncoder(StringCodec, Int64Codec), func(v collectionRow) []Entry[string, int64] { return v.Attrs }),
			)
			if got, want := chainBytes(t, chain), chainBytes(t, encodeTestParams(t, columns, hand, value)); !reflect.DeepEqual(got, want) {
				t.Fatalf("collection encoding:\ngot  %x\nwant %x", got, want)
			}
			rows := RowOf[collectionRow](attrsCodec)
			row := decodeTestRow(t, columns, rows, chain)
			if !reflect.DeepEqual(row, value) {
				t.Fatalf("round trip:\nwant %+v\ngot  %+v", value, row)
			}
			clone := rows.Clone(row)
			clone.Blobs[0][0], clone.Names[0] = 9, "z"
			if row.Blobs[0][0] != 1 || row.Names[0] != "a" {
				t.Fatal("Clone shares collection storage")
			}
		})
	})
	t.Run("Reflect", func(t *testing.T) {
		// A reflected mapping encodes without allocating, like a hand-written one,
		// and decodes with the same allocations.
		t.Run("AllocatesLikeHandWritten", func(t *testing.T) {
			type small struct {
				ID   int64
				Name string
				Blob []byte
			}
			columns := NewColumns(
				ColumnSpec{Name: "id", Type: rowTestType(t, KindBigInt)},
				ColumnSpec{Name: "name", Type: rowTestType(t, KindText)},
				ColumnSpec{Name: "blob", Type: rowTestType(t, KindBlob)},
			)
			hand := Params(
				Param("id", Int64Codec, func(v small) int64 { return v.ID }),
				Param("name", StringCodec, func(v small) string { return v.Name }),
				Param("blob", ByteSliceCodec, func(v small) []byte { return v.Blob }),
			)
			handRows := Row(
				Column("id", Int64Codec, func(v *small) *int64 { return &v.ID }),
				Column("name", StringCodec, func(v *small) *string { return &v.Name }),
				Column("blob", ByteSliceCodec, func(v *small) *[]byte { return &v.Blob }),
			)
			value := small{ID: 1, Name: "x", Blob: []byte{1}}
			encodeAllocs := func(params ParamEncoder[small]) float64 {
				plan, err := params.Compile(columns)
				if err != nil {
					t.Fatal(err)
				}
				builder := wire.NewBuilder(64)
				var w ParamWriter
				var storage []byte
				return testing.AllocsPerRun(100, func() {
					builder.BeginOwned(storage)
					resetParamWriter(&w, builder, columns, false)
					if err := plan.Encode(&w, value); err != nil {
						t.Fatal(err)
					}
					storage = builder.OwnedBytes()[:0]
				})
			}
			if hand, reflected := encodeAllocs(hand), encodeAllocs(ParamsOf[small]()); hand != 0 || reflected != 0 {
				t.Fatalf("params encode allocations: hand-written %.1f, reflected %.1f", hand, reflected)
			}
			chain := encodeTestParams(t, columns, hand, value)
			decodeAllocs := func(rows RowDecoder[small]) float64 {
				plan, err := rows.Compile(columns)
				if err != nil {
					t.Fatal(err)
				}
				var dst small
				return testing.AllocsPerRun(100, func() {
					reader := RowReader{columns: columns, cursor: wire.NewCursor(chain)}
					if err := plan.DecodeInto(&reader, &dst); err != nil {
						t.Fatal(err)
					}
				})
			}
			if hand, reflected := decodeAllocs(handRows), decodeAllocs(RowOf[small]()); reflected != hand {
				t.Fatalf("row decode allocations: hand-written %.1f, reflected %.1f", hand, reflected)
			}
		})
		// Value-embedded structs map their fields as the outer struct's, at their
		// offset in it; an outer field hides an embedded one with the same column.
		t.Run("Embedded", func(t *testing.T) {
			columns := NewColumns(
				ColumnSpec{Name: "id", Type: rowTestType(t, KindBigInt)},
				ColumnSpec{Name: "created_at", Type: rowTestType(t, KindTimestamp)},
				ColumnSpec{Name: "updated_at", Type: rowTestType(t, KindTimestamp)},
				ColumnSpec{Name: "owner", Type: rowTestType(t, KindText)},
				ColumnSpec{Name: "text", Type: rowTestType(t, KindText)},
			)
			value := embeddedRow{ID: 1, auditFields: auditFields{CreatedAt: 2, UpdatedAt: 3, ID: 99}, EmbeddedOwner: EmbeddedOwner{"me"}, Text: "t"}
			chain := encodeTestParams(t, columns, ParamsOf[embeddedRow](), value)
			row := decodeTestRow(t, columns, RowOf[embeddedRow](), chain)
			value.auditFields.ID = 0 // hidden: neither encoded nor decoded
			if row != value {
				t.Fatalf("round trip:\nwant %+v\ngot  %+v", value, row)
			}
			type ambiguous struct {
				auditFields
				Inner
			}
			if err := mappingErr(RowOf[ambiguous]()); err == nil || !strings.Contains(err.Error(), "both map column \"created_at\"") {
				t.Fatalf("same-depth conflict: %v", err)
			}
			type tagged struct {
				EmbeddedOwner `cql:"owner"`
			}
			if err := mappingErr(RowOf[tagged]()); err == nil || !strings.Contains(err.Error(), "un-embed it") {
				t.Fatalf("tagged embedded field: %v", err)
			}
		})
		t.Run("Errors", func(t *testing.T) {
			type embedded struct{ *EmbeddedFixture }
			type duplicate struct {
				A int32 `cql:"x"`
				B int32 `cql:"x"`
			}
			type badOption struct {
				A int32 `cql:"a,omitempty"`
			}
			type badCodec struct {
				A string `cql:"a,codec=Int32Codec"`
			}
			for name, err := range map[string]error{
				"not a struct":     func() error { return mappingErr(ParamsOf[int]()) }(),
				"embedded pointer": func() error { return mappingErr(ParamsOf[embedded]()) }(),
				"both map":         func() error { return mappingErr(ParamsOf[duplicate]()) }(),
				"omitempty":        func() error { return mappingErr(RowOf[badOption]()) }(),
				"\"Int32Codec\"":   func() error { return mappingErr(RowOf[badCodec]()) }(),
			} {
				if err == nil || !strings.Contains(err.Error(), name) {
					t.Errorf("%s: got %v", name, err)
				}
			}
		})
		// The reflected fields are ordinary Param/Column fields, so built-in codecs
		// still compile to direct ops.
		t.Run("KeepsDirectOps", func(t *testing.T) {
			columns := structFixtureColumns(t)
			params := ParamsOf[structFixture]()
			plan, err := params.Compile(columns)
			if err != nil {
				t.Fatal(err)
			}
			direct := 0
			for _, op := range plan.(compiledParams[structFixture]).ops {
				if op.kind != directNone {
					direct++
				}
			}
			if direct == 0 {
				t.Fatal("no reflected parameter compiled to a direct op")
			}
			rows := RowOf[structFixture]()
			compiledRowValue, err := rows.Compile(columns)
			if err != nil {
				t.Fatal(err)
			}
			direct = 0
			for _, op := range compiledRowValue.(compiledRow[structFixture]).ops {
				if op.kind != directNone {
					direct++
				}
			}
			if direct == 0 {
				t.Fatal("no reflected column compiled to a direct op")
			}
		})
		t.Run("MatchesHandWritten", func(t *testing.T) {
			columns := structFixtureColumns(t)
			value := structFixtureValue()
			wantParams, wantRows := handWrittenFixture()
			gotParams := ParamsOf[structFixture]()
			gotRows := RowOf[structFixture]()
			want := encodeTestParams(t, columns, wantParams, value)
			got := encodeTestParams(t, columns, gotParams, value)
			if !bytes.Equal(chainBytes(t, want), chainBytes(t, got)) {
				t.Fatalf("reflected params encode differently:\nwant %x\ngot  %x", chainBytes(t, want), chainBytes(t, got))
			}
			wantRow := decodeTestRow(t, columns, wantRows, want)
			gotRow := decodeTestRow(t, columns, gotRows, got)
			if !reflect.DeepEqual(wantRow, gotRow) {
				t.Fatalf("reflected row decodes differently:\nwant %+v\ngot  %+v", wantRow, gotRow)
			}
			value.Skipped, value.internal = "", 0
			if !reflect.DeepEqual(gotRow, value) {
				t.Fatalf("round trip:\nwant %+v\ngot  %+v", value, gotRow)
			}
		})
		t.Run("ReuseBuffers", func(t *testing.T) {
			type blobRow struct {
				ID    int64
				Blob  []byte
				Other []byte // not selected: emptied, keeping its storage
			}
			columns := NewColumns(
				ColumnSpec{Name: "id", Type: rowTestType(t, KindBigInt)},
				ColumnSpec{Name: "blob", Type: rowTestType(t, KindBlob)},
			)
			chain := encodeTestParams(t, columns, ParamsOf[blobRow](), blobRow{ID: 1, Blob: []byte("payload")})
			storage := make([]byte, 0, 16)
			decodeAllocs := func(rows RowDecoder[blobRow]) (float64, blobRow) {
				plan, err := rows.Compile(columns)
				if err != nil {
					t.Fatal(err)
				}
				dst := blobRow{Blob: storage, Other: []byte("stale")}
				allocs := testing.AllocsPerRun(100, func() {
					reader := RowReader{columns: columns, cursor: wire.NewCursor(chain)}
					if err := plan.DecodeInto(&reader, &dst); err != nil {
						t.Fatal(err)
					}
				})
				return allocs, dst
			}
			fresh, _ := decodeAllocs(RowOf[blobRow]())
			reused, row := decodeAllocs(RowOf[blobRow](ReuseBuffers()))
			// The reader in this harness allocates on its own; the blob is the difference.
			if reused != fresh-1 {
				t.Fatalf("blob decode allocations: default %.1f, ReuseBuffers %.1f", fresh, reused)
			}
			if &row.Blob[:1][0] != &storage[:1][0] {
				t.Fatal("ReuseBuffers did not decode into the seeded storage")
			}
			if row.ID != 1 || string(row.Blob) != "payload" || len(row.Other) != 0 {
				t.Fatalf("ReuseBuffers row: %+v", row)
			}
		})
		t.Run("SubsetOfColumns", func(t *testing.T) {
			type tweet struct {
				ID       int64
				Timeline string
				Text     string
			}
			update := NewColumns(
				ColumnSpec{Name: "text", Type: rowTestType(t, KindText)},
				ColumnSpec{Name: "id", Type: rowTestType(t, KindBigInt)},
			)
			value := tweet{ID: 3, Timeline: "unused", Text: "edited"}
			chain := encodeTestParams(t, update, ParamsOf[tweet](), value)
			row := decodeTestRow(t, update, RowOf[tweet](), chain)
			if row != (tweet{ID: 3, Text: "edited"}) {
				t.Fatalf("subset round trip: %+v", row)
			}
			// Every column still needs a field.
			extra := NewColumns(
				ColumnSpec{Name: "id", Type: rowTestType(t, KindBigInt)},
				ColumnSpec{Name: "author", Type: rowTestType(t, KindText)},
			)
			if _, err := ParamsOf[tweet]().Compile(extra); err == nil || !strings.Contains(err.Error(), "author") {
				t.Fatalf("unmapped column: %v", err)
			}
			if _, err := RowOf[tweet]().Compile(extra); err == nil || !strings.Contains(err.Error(), "author") {
				t.Fatalf("unmapped result column: %v", err)
			}
		})
		t.Run("WithCodec", func(t *testing.T) {
			type shape struct {
				Origin structPoint
				Corner Nullable[structPoint]
			}
			columns := NewColumns(
				ColumnSpec{Name: "origin", Type: rowTestType(t, KindBigInt)},
				ColumnSpec{Name: "corner", Type: rowTestType(t, KindBigInt)},
			)
			// Without WithCodec the point maps a UDT or a tuple.
			if _, err := ParamsOf[shape]().Compile(columns); err == nil || !strings.Contains(err.Error(), "maps a UDT or a tuple") {
				t.Fatalf("unsupported type: %v", err)
			}
			value := shape{Origin: structPoint{1, -2}, Corner: Nullable[structPoint]{Value: structPoint{3, 4}, Valid: true}}
			chain := encodeTestParams(t, columns, ParamsOf[shape](WithCodec(Codec[structPoint](pointCodec{}))), value)
			row := decodeTestRow(t, columns, RowOf[shape](WithCodec(Codec[structPoint](pointCodec{}))), chain)
			if row != value {
				t.Fatalf("round trip: %+v", row)
			}
		})
	})
	t.Run("GeneratedFields", func(t *testing.T) {
		type generated struct{ ID int64 }
		called := false
		fields := StructFields[generated]{
			Params: []InputField[generated]{Param("id", Int64Codec, func(v generated) int64 { called = true; return v.ID })},
		}
		columns := NewColumns(ColumnSpec{Name: "id", Type: rowTestType(t, KindBigInt)})
		params, err := generatedParams(fields, targetParams)
		if err != nil {
			t.Fatal(err)
		}
		plan, err := params.Compile(columns)
		if err != nil {
			t.Fatal(err)
		}
		if err := plan.Encode(newParamWriter(wire.NewBuilder(8), columns, false), generated{ID: 1}); err != nil {
			t.Fatal(err)
		}
		if !called {
			t.Fatal("GeneratedParams did not use the generated mapping")
		}
		// Columns is nil, so the rows reflect the struct.
		rows, err := generatedRow(fields, targetRows)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := rows.Compile(columns); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("StreamRowOf", func(t *testing.T) {
		t.Run("MatchesHandWritten", func(t *testing.T) {
			columns := streamFixtureColumns(t)
			value := streamFixture{
				ID: 7, Key: UUID{1, 2, 3}, Payload: []byte("payload"), Name: []byte("héllo"),
				Pieces: [][]byte{[]byte("a"), []byte("bc")}, Tags: []int32{1, 2},
				Maybe: Nullable[int64]{Value: 5, Valid: true}, At: 1234,
			}
			data := streamFixtureRow(t, columns, value)
			hand := StreamRowWithReset(func(*streamFixture) {},
				StreamColumn("id", StreamInt32, func(v *streamFixture) *int32 { return &v.ID }),
				StreamColumn("key", StreamUUID, func(v *streamFixture) *UUID { return &v.Key }),
				StreamColumn("payload", StreamByteSlice, func(v *streamFixture) *[]byte { return &v.Payload }),
				StreamColumn("name", StreamTextBytes, func(v *streamFixture) *[]byte { return &v.Name }),
				StreamColumn("pieces", StreamList(StreamByteSlice), func(v *streamFixture) *[][]byte { return &v.Pieces }),
				StreamColumn("tags", StreamSet(StreamInt32), func(v *streamFixture) *[]int32 { return &v.Tags }),
				StreamColumn("maybe", StreamNullable(StreamInt64), func(v *streamFixture) *Nullable[int64] { return &v.Maybe }),
				StreamColumn("at", StreamTimestamp, func(v *streamFixture) *Timestamp { return &v.At }),
			)
			want, got := seededStreamFixture(), seededStreamFixture()
			streamDecodeRow(t, columns, hand, data, &want)
			streamDecodeRow(t, columns, StreamRowOf[streamFixture](), data, &got)
			if !reflect.DeepEqual(want, got) {
				t.Fatalf("reflected stream row decodes differently:\nwant %+v\ngot  %+v", want, got)
			}
			if !reflect.DeepEqual(got, value) {
				t.Fatalf("round trip:\nwant %+v\ngot  %+v", value, got)
			}
		})
		// Decoding into the same row keeps the storage of []byte and slice fields.
		t.Run("ReusesStorage", func(t *testing.T) {
			columns := streamFixtureColumns(t)
			rows := StreamRowOf[streamFixture]()
			first := streamFixtureRow(t, columns, streamFixture{Payload: []byte("long payload"), Pieces: [][]byte{[]byte("abc")}})
			second := streamFixtureRow(t, columns, streamFixture{Payload: []byte("short"), Pieces: [][]byte{[]byte("d")}})
			dst := seededStreamFixture()
			streamDecodeRow(t, columns, rows, first, &dst)
			payload, piece := &dst.Payload[0], &dst.Pieces[0][0]
			streamDecodeRow(t, columns, rows, second, &dst)
			if string(dst.Payload) != "short" || string(dst.Pieces[0]) != "d" {
				t.Fatalf("second row: %+v", dst)
			}
			if &dst.Payload[0] != payload || &dst.Pieces[0][0] != piece {
				t.Fatal("streaming struct row did not reuse slice storage")
			}
		})
		t.Run("SubsetAndErrors", func(t *testing.T) {
			type pair struct {
				ID      int32
				Payload []byte
				Extra   int64
			}
			columns := NewColumns(
				ColumnSpec{Name: "id", Type: rowTestType(t, KindInt)},
				ColumnSpec{Name: "payload", Type: rowTestType(t, KindBlob)},
			)
			data := chainBytes(t, encodeTestParams(t, columns, ParamsOf[pair](), pair{ID: 3, Payload: []byte("x"), Extra: 9}))
			dst := pair{Payload: make([]byte, 0, 8), Extra: 1}
			streamDecodeRow(t, columns, StreamRowOf[pair](), data, &dst)
			if dst.ID != 3 || string(dst.Payload) != "x" {
				t.Fatalf("subset row: %+v", dst)
			}
			// Every column still needs a field.
			wider := NewColumns(
				ColumnSpec{Name: "id", Type: rowTestType(t, KindInt)},
				ColumnSpec{Name: "author", Type: rowTestType(t, KindBlob)},
			)
			if _, err := StreamRowOf[pair]().Compile(wider); err == nil {
				t.Fatal("unmapped streaming column accepted")
			}
			// A string field maps with the allocating StreamString, and a
			// map field with a derived decoder; a channel has none.
			type text struct{ Name string }
			if err := mappingErr(StreamRowOf[text]()); err != nil {
				t.Fatalf("string field: %v", err)
			}
			type mapped struct{ Tags map[string]string }
			if err := mappingErr(StreamRowOf[mapped]()); err != nil {
				t.Fatalf("map field: %v", err)
			}
			type channel struct{ C map[string]chan int }
			if err := mappingErr(StreamRowOf[channel]()); err == nil || !strings.Contains(err.Error(), "stream decoder for type chan int") || !strings.Contains(err.Error(), "cql.WithStreamDecoder with a cql.StreamDecoder[chan int]") {
				t.Fatalf("channel field: %v", err)
			}
			type badTag struct {
				Name []byte `cql:"name,stream=Int32"`
			}
			if err := mappingErr(StreamRowOf[badTag]()); err == nil || !strings.Contains(err.Error(), "Int32") {
				t.Fatalf("wrong stream tag: %v", err)
			}
		})
		t.Run("WithStreamDecoder", func(t *testing.T) {
			type hitCount int64 // the option replaces the underlying type's decoder
			type counted struct {
				ID   int32
				Hits hitCount
				Seen []hitCount
			}
			columns := NewColumns(
				ColumnSpec{Name: "id", Type: rowTestType(t, KindInt)},
				ColumnSpec{Name: "hits", Type: rowTestType(t, KindBigInt)},
				ColumnSpec{Name: "seen", Type: SetType(rowTestType(t, KindBigInt))},
			)
			type source struct {
				ID   int32
				Hits int64
				Seen []int64 `cql:",codec=SetCodec"`
			}
			data := chainBytes(t, encodeTestParams(t, columns, ParamsOf[source](), source{ID: 1, Hits: 42, Seen: []int64{7}}))
			hits := streamInteger[hitCount](KindBigInt, 8)
			dst := counted{Seen: make([]hitCount, 0, 1)}
			// A []V field takes the column's kind, here a set.
			streamDecodeRow(t, columns, StreamRowOf[counted](WithStreamDecoder(hits)), data, &dst)
			if dst.ID != 1 || dst.Hits != 42 || len(dst.Seen) != 1 || dst.Seen[0] != 7 {
				t.Fatalf("custom stream codec: %+v", dst)
			}
		})
	})
}
