// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

// StructFields is a struct's generated mapping. cmd/cqlgen generates it as
// the struct's FieldMapper method, which ParamsOf, RowOf and StreamRowOf
// call instead of reflecting the struct. A nil slice means that mapping
// reflects the struct, and reports a field it cannot map. The names of a
// non-nil slice must be those reflection gives the struct's fields, by
// their tags or in snake_case, each once, so that the tags' rules and the
// options apply: a mapping whose names differ, as when a tag changed after
// cqlgen ran, fails with a ValidationError asking to rerun cqlgen.
//
// The zero StructFields reflects the struct in every mapping.
type StructFields[P any] struct {
	// Params maps the struct's fields to bind markers, or is nil to reflect
	// them.
	Params []ParamField[P]
	// Columns maps result columns to the struct's fields, or is nil to
	// reflect them.
	Columns []ColumnField[P]
	// StreamColumns maps streamed result columns to the struct's fields, or
	// is nil to reflect them (StreamRowOf).
	StreamColumns []StreamColumnField[P]
}

// FieldMapper is implemented by a struct, or a pointer to one, whose
// mapping is generated, as cmd/cqlgen generates it:
//
//	func (T) CQLFields() cql.StructFields[T]
//	var _ cql.FieldMapper[T] = T{}
//
// ParamsOf, RowOf and StreamRowOf use the mapping of a T or *T that
// implements it instead of reflecting T. The method is found through the
// type's method set, so a package-level variable built with RowOf sees it
// whatever the initialization order.
type FieldMapper[T any] interface {
	// CQLFields returns the struct's mapping.
	CQLFields() StructFields[T]
}

// CodecProvider is implemented by a type, or a pointer to one, that maps
// as one column value with its own codec, as cmd/cqlgen -udt generates it
// for a UDT struct:
//
//	func (T) CQLCodec() cql.Codec[T]
//	var _ cql.CodecProvider[T] = T{}
//
// Struct mappings and CodecOf map a field or value of the type, and of the
// types derived from it, such as []T or *T, with that codec. The method
// must not return CodecOf[T]() alone, which calls the method again and fails
// with a ValidationError; CodecOf[T] with an option such as UDTName maps T
// by its fields without calling it, so the method can return a package
// variable that CodecOf sets (see CodecOf):
//
//	var addressCodec = cql.CodecOf[address](cql.UDTName("ks", "address"))
//
//	func (address) CQLCodec() cql.Codec[address] { return addressCodec }
type CodecProvider[T any] interface {
	// CQLCodec returns the codec of a value of the type.
	CQLCodec() Codec[T]
}

// ParamsOf binds a statement's parameters from the exported fields of struct
// P by column name. A field's column is its `cql:"name"` tag, or its name in
// snake_case, as gocqlx maps it (CreatedAt is created_at, UserID user_id),
// except that an acronym's plural s stays in its word (UserIDs is
// user_ids, where gocqlx has user_i_ds);
// `cql:"-"` skips it and `cql:"name,codec=ListCodec"` picks a
// built-in codec other than the type's default (`cql:",codec=..."` keeps the
// snake_case name). Names match the column exactly, so a quoted mixed-case
// column, or a name snake_case splits otherwise, needs a tag. Unexported fields other than embedded
// structs are ignored, and one with a cql tag other than "-" is an error,
// also inside an embedded struct. A field without a matching parameter is
// skipped, so one struct serves statements that bind a subset of its
// columns, but every parameter needs a field. A named marker (:name) that the
// statement repeats binds the same field each time; two ? markers the server
// names alike, as it names WHERE a > ? AND a < ? after their column, are
// rejected when the statement is prepared, since one field would bind both:
// name them, as in WHERE a > :low AND a < :high, or map the struct by
// position with ByPosition. The server names some ? markers itself rather
// than after a column: x IN ? is in(x), which a field of column x binds,
// and USING TTL ?, USING TIMESTAMP ?, LIMIT ?, PER PARTITION LIMIT ? and
// JSON ? are [ttl], [timestamp], [limit], [per_partition_limit] and
// [json], which only a field tagged with that name binds; name such a
// marker (USING TTL :ttl), or bind it with PairParams beside the struct
// when it is the last one. The fields of a struct
// embedded by value, exported or not, map as if declared in P. Like Go's
// field promotion, but by column rather than Go name, a shallower field
// hides deeper ones with the same column whatever their order, and two at
// the shallowest depth of a column are an error. An embedded field tagged
// `cql:"-"` is skipped; otherwise embedding by pointer, or any other tag on
// an embedded struct, is rejected. An embedded non-struct, and an embedded
// struct whose type has a codec of its own (a built-in one such as
// time.Time's or Decimal's, a CQLCodec method, or MarshalText or
// MarshalBinary declared on the type), is an ordinary field named after its
// type, so an embedded netip.Prefix maps the column prefix.
//
// A field's codec is derived from its Go type, recursively. A leaf type has
// a built-in codec: bool, int8, int16, int32, int64, int (bigint),
// float32, float64, string (text and ascii, StringCodec), []byte
// (blob, text and ascii, ByteSliceCodec), cql.Text and cql.Bytes (borrowed views, TextViewCodec and
// BytesViewCodec), UUID, TimeUUID, netip.Addr, Varint, *big.Int, Decimal,
// Date, TimeOfDay, Timestamp, Duration, time.Time (timestamp,
// TimestampTimeCodec), time.Duration (duration, TimeDurationCodec) and
// cql.Value (a column of any type, ValueCodec). A
// named type defined from one of the predeclared ones, such as type Status
// string, maps like it. An array of bytes, such as [32]byte, maps a blob of
// exactly its length, and [16]byte a uuid or a timeuuid too, as UUID does,
// whichever the column is (ByteArrayCodec). A
// type with a CQLCodec method, func (T) CQLCodec() cql.Codec[T] or the same
// on *T, as cmd/cqlgen -udt generates for a UDT struct, maps with its codec.
// A type with no other codec that has MarshalText and UnmarshalText maps a
// text or ascii column through them, and a decimal, varint, uuid, timeuuid,
// inet, date, time, timestamp or duration column through the value's
// canonical text, so *inf.Dec maps a decimal; one with MarshalBinary and
// UnmarshalBinary maps a blob; the column's kind when the statement is
// prepared chooses, as TextMarshalerCodec and BinaryMarshalerCodec map it.
// A struct type with such methods, such as civil.Date, maps a UDT or a
// tuple by its fields and any other column through its methods. cmd/cqlgen
// spells such a type as CodecOf[T](). An int64 field, or one of a type
// defined from int64, tagged codec=TimestampCodec maps a timestamp as
// milliseconds since the epoch, as v1 bound one. The database/sql nullable
// types, sql.Null[V], sql.NullString and the like, map as Nullable of
// their value.
// From those, []V and [N]V map a list, a set or a vector, whichever the
// column is (`codec=ListCodec`, `codec=SetCodec` or `codec=VectorCodec`
// requires one; an array needs exactly N elements), *V maps V with NULL as
// nil, Nullable[V] maps V with NULL as invalid, MaybeEmpty[V] maps V with
// an empty value as Empty, map[K]V maps a map and map[K]struct{} a set,
// Pair[A, B] maps a tuple of two members, and BindValue[V] binds V, NULL or
// UNSET and decodes a value as Bind(v) and NULL as BindNull; the forms nest, as in
// [][]int32, map[string][]string or *Nullable[[]Status]. Any other struct
// maps a UDT or a tuple, whichever the column is when the statement is
// prepared: a UDT by field name and a tuple by position, with the same tags
// as a row, as CodecOf maps it. Every UDT field needs a struct field and
// every struct field a UDT field; pass CodecOf with UDTName,
// IgnoreUnknownFields or AllowMissingFields to WithCodec, or return UDTCodec
// from a CQLCodec method, to relax that or check the UDT's name. A `codec=` tag naming a leaf
// codec, such as `codec=IntCodec`, applies to the leaves of the
// field's type it maps, and so does one naming a codec WithNamedCodec
// gives. Any other tag is a Go expression, which only cmd/cqlgen evaluates
// into the struct's FieldMapper: reflection rejects it rather than ignore
// it. WithCodec maps a type wherever it appears, and overrides its default
// and a generated expression, but not a codec a tag names.
//
// A nil pointer, slice or map binds NULL, and a non-nil empty slice or map
// an empty collection, unless the field's tag has nilunset,
// `cql:"name,nilunset"`, or NilAsUnset is given: then a nil one binds
// UNSET, which leaves the column unchanged. A time.Time or TimeUUID field
// with its default codec binds its zero value, which no column holds, as
// NULL, the mirror of RowOf reading NULL into it as zero, so a row read
// with a NULL timestamp or timeuuid writes back; TimestampTimeCodec and
// TimeUUIDCodec used directly, as in OneParamOf, still reject it. The
// notnull tag, `cql:"name,notnull"`, says the column is never NULL: a field
// holding a nil pointer, slice or map, an invalid Nullable, or the zero
// time.Time or TimeUUID then fails to bind with a ValidationError, and a
// tag with both notnull and nilunset is an error. ParamsOf[*P] maps P's
// fields through the pointer, so binding a large struct copies one
// pointer; a nil pointer fails to bind with a ValidationError.
//
// ParamsOf applies WithCodec, WithNamedCodec, WithEncoder, NilAsUnset,
// ByPosition and AllowMissingFields, its default, and the parts of a Types
// group it uses, and rejects other options.
//
// ParamsOf never fails: a struct it cannot map, or an option it rejects,
// makes the encoder's Compile fail, at Prepare, with an error naming the
// field; see the package documentation, Reading rows.
//
// When P or *P has a CQLFields method, as cmd/cqlgen generates, its mapping
// is used; otherwise P is reflected once, here. Either way encoding is
// reflection-free, and a scalar field is as fast as hand-written Params. The
// method is found through P's method set, so a package-level variable built
// with ParamsOf sees it whatever the initialization order.
func ParamsOf[P any](opts ...StructOption) ParamEncoder[P] {
	enc, err := generatedParams(generatedFields[P](), targetParams, opts...)
	if err != nil {
		return paramsCodec[P]{err: err}
	}
	return enc
}

// RowOf decodes rows into struct R by column name, mapped like ParamsOf. A
// field whose column is not selected stays zero (AllowMissingFields is its
// default), but every result column needs a field, unless
// IgnoreUnknownFields is given, which also skips the UDT fields no field
// maps of the structs RowOf derives as UDTs, and a result with two columns of the same
// name needs ByPosition, or positional Row and ColumnAt, instead. A []byte field decodes a
// blob, not text or ascii.
//
// A NULL cell leaves a field that cannot hold NULL at its zero value, as v1
// and gocqlx read it, so a row written through ParamsOf with some fields
// nil or unset, or a column added by ALTER TABLE ADD, reads back into the
// same struct; ParamsOf binds a zero time.Time or TimeUUID field back as
// NULL. NullAsError makes such a NULL fail with an error matching ErrNull
// instead. A Nullable, pointer or Value field holds NULL as invalid, nil
// or a NULL Value, and a slice or map field as nil; an empty collection
// decodes as a non-nil empty one. The notnull tag, `cql:"name,notnull"`,
// makes any NULL fail with an error matching ErrNull, whatever the
// field's type, Nullable, pointer and Value included. R must be a struct:
// RowOf[*R] fails, since RowOf[R] already decodes into a *R destination.
//
// Explicit Params and Row are stricter: every field needs a column, and
// every column a field.
//
// RowOf applies WithCodec, WithNamedCodec, WithDecoder, ReuseBuffers,
// IgnoreUnknownFields, AllowMissingFields, NullAsError and ByPosition, and
// the parts of a Types group it uses, and rejects other options. Like ParamsOf, it never
// fails: its errors surface when the decoder is compiled, at Prepare.
func RowOf[R any](opts ...StructOption) RowDecoder[R] {
	dec, err := generatedRow(generatedFields[R](), targetRows, opts...)
	if err != nil {
		return rowCodec[R]{err: err}
	}
	return dec
}

// generatedFields returns the mapping of P's FieldMapper method, with a
// value or pointer receiver, or the zero StructFields, which reflects P.
func generatedFields[P any]() StructFields[P] {
	if g, ok := any(new(P)).(FieldMapper[P]); ok {
		return g.CQLFields()
	}
	return StructFields[P]{}
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}
