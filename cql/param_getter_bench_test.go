// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"testing"

	"github.com/scylladb/gocql/v2/internal/wire"
)

// getterBenchUser is a cqlgen-style struct of sixteen fields, strings and
// slices among them, for BenchmarkParamGetter.
type getterBenchUser struct {
	ID       UUID
	Name     string
	Email    string
	Country  string
	City     string
	Street   string
	Tags     []string
	Phones   []string
	Avatar   []byte
	Age      int32
	Score    float64
	Visits   int64
	Created  Timestamp
	Updated  Timestamp
	Verified bool
	Note     string
}

var getterBenchColumns = NewColumns(
	ColumnSpec{Name: "id", Type: UUIDType},
	ColumnSpec{Name: "name", Type: TextType},
	ColumnSpec{Name: "email", Type: TextType},
	ColumnSpec{Name: "country", Type: TextType},
	ColumnSpec{Name: "city", Type: TextType},
	ColumnSpec{Name: "street", Type: TextType},
	ColumnSpec{Name: "tags", Type: ListType(TextType)},
	ColumnSpec{Name: "phones", Type: ListType(TextType)},
	ColumnSpec{Name: "avatar", Type: BlobType},
	ColumnSpec{Name: "age", Type: IntType},
	ColumnSpec{Name: "score", Type: DoubleType},
	ColumnSpec{Name: "visits", Type: BigIntType},
	ColumnSpec{Name: "created", Type: TimestampType},
	ColumnSpec{Name: "updated", Type: TimestampType},
	ColumnSpec{Name: "verified", Type: BooleanType},
	ColumnSpec{Name: "note", Type: TextType},
)

// getterBenchByValue is the mapping cmd/cqlgen generates: getters take the
// struct by value.
var getterBenchByValue = Params(
	Param("id", UUIDCodec, func(v getterBenchUser) UUID { return v.ID }),
	Param("name", StringCodec, func(v getterBenchUser) string { return v.Name }),
	Param("email", StringCodec, func(v getterBenchUser) string { return v.Email }),
	Param("country", StringCodec, func(v getterBenchUser) string { return v.Country }),
	Param("city", StringCodec, func(v getterBenchUser) string { return v.City }),
	Param("street", StringCodec, func(v getterBenchUser) string { return v.Street }),
	Param("tags", SliceCodec(StringCodec), func(v getterBenchUser) []string { return v.Tags }),
	Param("phones", SliceCodec(StringCodec), func(v getterBenchUser) []string { return v.Phones }),
	Param("avatar", ByteSliceCodec, func(v getterBenchUser) []byte { return v.Avatar }),
	Param("age", Int32Codec, func(v getterBenchUser) int32 { return v.Age }),
	Param("score", Float64Codec, func(v getterBenchUser) float64 { return v.Score }),
	Param("visits", Int64Codec, func(v getterBenchUser) int64 { return v.Visits }),
	Param("created", TimestampCodec, func(v getterBenchUser) Timestamp { return v.Created }),
	Param("updated", TimestampCodec, func(v getterBenchUser) Timestamp { return v.Updated }),
	Param("verified", BoolCodec, func(v getterBenchUser) bool { return v.Verified }),
	Param("note", StringCodec, func(v getterBenchUser) string { return v.Note }),
)

// getterBenchByPointer binds a *getterBenchUser, whose getters take the
// struct's address: the most a func(*P) V getter could save, since it also
// avoids copying the struct through every field's encode.
var getterBenchByPointer = Params(
	Param("id", UUIDCodec, func(v *getterBenchUser) UUID { return v.ID }),
	Param("name", StringCodec, func(v *getterBenchUser) string { return v.Name }),
	Param("email", StringCodec, func(v *getterBenchUser) string { return v.Email }),
	Param("country", StringCodec, func(v *getterBenchUser) string { return v.Country }),
	Param("city", StringCodec, func(v *getterBenchUser) string { return v.City }),
	Param("street", StringCodec, func(v *getterBenchUser) string { return v.Street }),
	Param("tags", SliceCodec(StringCodec), func(v *getterBenchUser) []string { return v.Tags }),
	Param("phones", SliceCodec(StringCodec), func(v *getterBenchUser) []string { return v.Phones }),
	Param("avatar", ByteSliceCodec, func(v *getterBenchUser) []byte { return v.Avatar }),
	Param("age", Int32Codec, func(v *getterBenchUser) int32 { return v.Age }),
	Param("score", Float64Codec, func(v *getterBenchUser) float64 { return v.Score }),
	Param("visits", Int64Codec, func(v *getterBenchUser) int64 { return v.Visits }),
	Param("created", TimestampCodec, func(v *getterBenchUser) Timestamp { return v.Created }),
	Param("updated", TimestampCodec, func(v *getterBenchUser) Timestamp { return v.Updated }),
	Param("verified", BoolCodec, func(v *getterBenchUser) bool { return v.Verified }),
	Param("note", StringCodec, func(v *getterBenchUser) string { return v.Note }),
)

// BenchmarkParamGetter binds a sixteen-field struct with getters taking it
// by value, as Param and cmd/cqlgen do, and by pointer, and through
// ParamsOf, whose erased getters take its address.
func BenchmarkParamGetter(b *testing.B) {
	user := getterBenchUser{
		ID: UUID{1, 2, 3}, Name: "Ada Lovelace", Email: "ada@example.com", Country: "UK", City: "London",
		Street: "St James's Square", Tags: []string{"math", "engines"}, Phones: []string{"+44 20 0000 0000"},
		Avatar: []byte("avatar bytes"), Age: 36, Score: 9.5, Visits: 1842, Created: Timestamp(1), Updated: Timestamp(2),
		Verified: true, Note: "first programmer",
	}
	run := func(b *testing.B, encode func(*ParamWriter) error) {
		builder := wire.NewBuilder(512)
		w := newParamWriter(builder, getterBenchColumns, true)
		var storage []byte
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			builder.BeginOwned(storage)
			resetParamWriter(w, builder, getterBenchColumns, true)
			if err := encode(w); err != nil {
				b.Fatal(err)
			}
			storage = builder.OwnedBytes()[:0]
		}
	}
	b.Run("value", func(b *testing.B) {
		plan := CodecTestMust(getterBenchByValue.Compile(getterBenchColumns))
		run(b, func(w *ParamWriter) error { return plan.Encode(w, user) })
	})
	b.Run("pointer", func(b *testing.B) {
		plan := CodecTestMust(getterBenchByPointer.Compile(getterBenchColumns))
		run(b, func(w *ParamWriter) error { return plan.Encode(w, &user) })
	})
	b.Run("ParamsOf", func(b *testing.B) {
		plan := CodecTestMust(ParamsOf[getterBenchUser]().Compile(getterBenchColumns))
		run(b, func(w *ParamWriter) error { return plan.Encode(w, user) })
	})
}
