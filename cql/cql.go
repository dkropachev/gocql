// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

// Package cql holds the CQL data vocabulary: statements, types, values,
// codecs and consistency levels, and the errors of its own values and codecs.
// It does no I/O.
//
// A Statement pairs CQL text with a ParamEncoder and a RowDecoder. Params,
// Param and ParamAt map parameters; Row, RowWithReset, Column, ColumnAt and
// OneColumn map buffered result rows; ParamsOf and RowOf map the fields of a
// struct, deriving each field's codec from its Go type: built-in codecs for
// the scalar types, a type's own CQLCodec method, slices, arrays, pointers,
// maps, Nullable, MaybeEmpty and Pair built from those, and for any other
// struct a UDT or a tuple of its fields, whichever the column is. CodecOf
// returns that codec for one type, and OneParamOf and OneColumnOf bind or
// decode one value with it. Types groups the type overrides that every
// mapping accepts. Select, Write and NewStatement build a statement, and
// WithIdempotent and WithBindMarkers return a copy with those fields set.
//
// ListCodec, SetCodec and VectorCodec encode and eagerly decode []T. MapEntriesCodec
// uses []Entry[K, V], preserving server order and supporting non-comparable
// keys; MapCodec uses a Go map[K]V. The corresponding Encoder and Decoder
// constructors provide either direction independently, with the same Go
// container types. A nil slice or map binds NULL, and buffered collection
// decoding reads NULL as nil and an empty collection as a non-nil empty one,
// so the two round-trip. Vectors require their declared dimension and use
// Nullable for NULL.
//
// Buffered Bytes and Text elements may borrow a page, including when held in
// an eagerly decoded slice. Clone recursively detaches borrowed values before
// their page is released. StringCodec and ByteSliceCodec decode owned copies,
// and a Varint or Decimal always owns its value.
//
// DataType and ColumnSpec describe public CQL types and columns. Option is for
// inherited settings, Nullable for nullable application data and results,
// BindValue for parameters that also need UNSET, and MaybeEmpty for supported
// empty CQL values. Their zero values mean inherited, NULL, UNSET, and
// ordinary zero value, respectively.
//
// ParseConsistency and ParseUUID return errors. Their MustParseConsistency and
// MustParseUUID forms panic and are useful for checked program constants.
//
// # Reading rows
//
// A statement's RowDecoder decides what each row decodes into:
//
//	To read                                   Use
//	a struct, by column name                  RowOf (ExampleRowOf)
//	a struct, by column position              RowOf with ByPosition (ExampleByPosition)
//	one column's value                        OneColumnOf (ExampleOneColumnOf)
//	columns known only at run time            DynamicRows (ExampleDynamicRows)
//	full control, or a repeated column name   Row with Column and ColumnAt (ExampleRow)
//	two decoders side by side                 PairRows (ExamplePairRows)
//	a row checked or computed from another    ConvertRows (ExampleConvertRows)
//	rows into reused storage, zero-copy       StreamRowOf with Session.PrepareStream
//	a conditional write's outcome             CASRows, or Apply for applied alone
//
// RowOf, ParamsOf and StreamRowOf never fail: a struct they cannot map, an
// option they do not apply, or a `codec=` tag they cannot resolve makes the
// mapping fail when it is compiled, at Prepare, with an error naming the
// field, as OneColumnOf defers its errors; a CodecError of a struct
// mapping names the Go field in GoField. CheckMapping reports such an
// error without columns, for an init function or a unit test, and DecodeRow
// decodes one row of Values with any RowDecoder, as a result row decodes,
// for a test or an example without a cluster, as DecodeStreamRow does with
// a StreamRowDecoder. They use the struct's
// FieldMapper, which cmd/cqlgen generates, or else reflect the struct once.
// A type that maps as one value with a codec of its own implements
// CodecProvider.
//
// ByPosition maps a struct's fields by declaration order instead of by
// name, field i to bind marker or result column i, with one field per
// marker or column: for WHERE pk = ? AND ck > ? AND ck < ?, whose two ck
// markers the server names alike, a struct {PK int64; From, To int32}
// with ParamsOf[T](ByPosition()) binds pk, the lower and the upper bound.
// Such a mapping has a fixed number of fields, so it can be either side of
// PairRows and PairParams, and a statement run without preparation or in
// a batch infers its markers from it without WithBindMarkers.
//
// Struct mapping strictness follows one rule. A database field that no
// struct field maps, a result column or a UDT field, is an error unless
// IgnoreUnknownFields is given; a bind marker always needs a field. A
// struct field that no database field maps is an error unless
// AllowMissingFields is given, and ParamsOf, RowOf and StreamRowOf imply
// AllowMissingFields: a statement binds or selects the columns it names,
// so one struct serves its table's INSERT, UPDATE and SELECT statements, a
// field whose column is not selected stays zero, and a misspelled column
// or tag still fails, as a column without a field. With ByPosition every
// marker or column needs a field and every field one, and neither option
// applies. CodecOf and the UDT
// codecs do not imply it: a UDT's fields are its whole type, so a struct
// field the UDT lacks is a mismatch to opt in to. A struct mapped as a
// tuple matches by position, and both options leave it strict. The
// explicit Row and RowWithReset are strict both ways, and IgnoreColumn
// skips a column.
//
// A []byte field decodes a blob only: RowOf and StreamRowOf reject a text
// or ascii column for it, where v1 scanned either into []byte. Use a
// string field, or cql.Text for a borrowed view; StreamRowOf takes
// `cql:"name,stream=TextBytes"` on a []byte field.
//
// # Dynamic values
//
// Value holds a CQL value whose type is known only from metadata at run time.
// It carries its DataType and cell state explicitly; the constructors
// (BooleanValue, TextValue, ListValue, UDTValue, ...) validate the payload, so
// binding does not check it again. DynamicParams and NamedDynamicParams bind
// []Value and []ValueField, DynamicRows decodes a DynamicRow, and ValueCodec
// encodes and decodes a single Value, as in Statement[[]Value, DynamicRow].
// A Value binds a cell by the rules of the typed codecs: an integer binds any
// integer type and a float either float type, with a range check, text and
// ascii bind each other, and a UDT value binds its UDT after fields were
// added, which bind NULL.
//
// Values decoded from a response may borrow its page: Rows, Page and Each values
// expire with their page, while One and Clone detach them. Constructors that
// take slices or bytes borrow them until the parameters are captured; keep
// them unchanged until then.
//
// # Streaming
//
// The Stream declarations decode streamed rows into caller-owned storage.
// They are the streaming counterparts of the buffered decoders:
// StreamRowWithReset, StreamRowOf, StreamColumn, StreamColumnAt, StreamOneColumn,
// StreamTuple and StreamUDT mirror RowWithReset, RowOf, Column, ColumnAt,
// OneColumn, TupleDecoder and UDTDecoder. Both share column matching and
// struct tags, but compile separate plans because their storage and lifetime
// contracts differ: StreamRowOf reads a field's `stream=` tag, and without
// one reads its `codec=` tag as the tag of the same decoder, such as
// `codec=SetCodec` as `stream=Set` and `codec=StringCodec` as
// `stream=String`, and rejects any other `codec=` tag rather than ignore
// it. RowOf and ParamsOf check that a `stream=` tag naming a decoder names
// a built-in one.
//
// A StreamStatement pairs CQL and a ParamEncoder with a StreamRowDecoder;
// StreamSelect (a SELECT, Idempotent) or NewStreamStatement builds one and
// Session.PrepareStream prepares it.
// Stream decoders write payloads directly into the destination's storage and
// reuse it from row to row, growing a buffer that is too small within the
// row's budget, execopt.StreamOptions.MaxGrowBytes (1 MiB unless set), as
// StreamValueReader.Reserve does for a custom decoder; beyond it they report
// StreamCapacityError. StreamString, StreamPointer, StreamTimestampTime,
// StreamTimeDuration and StreamDecimal allocate each value instead, for
// fields an application keeps, so one row struct serves both RowOf and
// StreamRowOf for the common field types; StreamMap allocates a map only
// for a nil destination and otherwise clears and refills it. Varint,
// *big.Int, Text, Bytes and Pair fields have no stream decoder: StreamRowOf
// names the field type to use instead.
//
// StreamList, StreamSet, StreamVector and StreamMapEntries decode into the same Go
// containers as ListCodec, SetCodec, VectorCodec and MapEntriesCodec, with streaming
// element decoders. StreamNullable preserves NULL; the unwrapped list, set
// and map entry decoders decode NULL as an empty slice that keeps its
// storage, where buffered decoding gives nil, StreamMap and a map field
// decode it as a nil map, as buffered decoding does, and vectors reject it.
package cql
