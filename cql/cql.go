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
// # Names
//
// A name's suffix says what it builds. One ending in Rows is, or builds, a
// RowDecoder of whole rows: PairRows, ConvertRows, CASRows, DynamicRows,
// MapRows. One ending in Params is, or builds, a ParamEncoder: PairParams,
// ConvertParams, DynamicParams; EncodeParams runs one. One ending in
// Decoder, Encoder or Codec works on one value: NullableDecoder,
// SliceDecoder, UDTDecoder (which takes a RowDecoder of a UDT's fields and
// returns a value Decoder), CodecOf. The struct mappings ParamsOf, RowOf
// and StreamRowOf are named for what they return; Param, ParamAt, Column,
// ColumnAt and SkipColumn are the ParamField and ColumnField of an explicit
// Params or Row mapping, and StreamColumn and StreamSkipColumn the
// StreamColumnField of a StreamRow one. The names of codecs and stream
// decoders follow the Go type they produce (see StreamScalar).
//
// # Go and CQL types
//
// Each CQL type has a default Go type, which a struct field of that type
// maps with the codec named, and other Go types that map it too, through
// the codec named or, for a field, a `codec=` tag:
//
//	CQL type           Default Go type (codec)        Also
//	ascii, text        string (StringCodec)           Text (TextViewCodec); []byte (ByteSliceCodec); a TextMarshaler
//	blob               []byte (ByteSliceCodec)        Bytes (BytesViewCodec); [N]byte (ByteArrayCodec); a BinaryMarshaler
//	boolean            bool (BoolCodec)
//	tinyint            int8 (Int8Codec)               a wider integer type; Varint; *big.Int
//	smallint           int16 (Int16Codec)             as tinyint
//	int                int32 (Int32Codec)             as tinyint
//	bigint, counter    int64 (Int64Codec)             int (IntCodec); Varint; *big.Int
//	varint             Varint (VarintCodec)           *big.Int (VarintBigIntCodec); Bytes (VarintViewCodec); an integer type; a TextMarshaler
//	float              float32 (Float32Codec)         float64 (Float64Codec)
//	double             float64 (Float64Codec)
//	decimal            Decimal (DecimalCodec)         a TextMarshaler, such as *inf.Dec
//	date               Date (DateCodec)               time.Time (TimestampTimeCodec); a TextMarshaler
//	time               TimeOfDay (TimeOfDayCodec)     time.Duration (TimeDurationCodec); a TextMarshaler
//	timestamp          time.Time (TimestampTimeCodec) Timestamp (TimestampCodec); int64 with codec=TimestampCodec; a TextMarshaler
//	duration           Duration (DurationCodec)       time.Duration (TimeDurationCodec); a TextMarshaler
//	uuid               UUID (UUIDCodec)               TimeUUID (TimeUUIDCodec) for version 1; [16]byte; a TextMarshaler
//	timeuuid           TimeUUID (TimeUUIDCodec)       UUID (UUIDCodec); [16]byte; a TextMarshaler
//	inet               netip.Addr (AddrCodec)         net.IP (IPCodec); a TextMarshaler
//	list, set, vector  []T, [N]T (SliceCodec)         ListCodec, SetCodec, VectorCodec; map[T]struct{} for a set
//	map                map[K]V (MapCodec)             []Entry[K, V] (MapEntriesCodec)
//	tuple              a struct, by position          Pair[A, B] (PairCodec); TupleCodec
//	UDT                a struct, by field name        UDTCodec
//	any                Value (ValueCodec)
//
// A named type maps like the type it is defined from, and *T, Nullable[T],
// MaybeEmpty[T] and BindValue[T] map T's column, as RowOf describes; so
// do the database/sql nullable types, sql.Null[T], sql.NullString,
// sql.NullInt64 and the like, as Nullable of their value. A type with a
// CQLCodec method maps with that codec, and a TextMarshaler, a type with
// MarshalText and UnmarshalText and no other codec, maps through its text.
// A struct with such methods, such as civil.Date, maps a UDT or a tuple
// by its fields and any other column through its methods. The streaming decoders are named after the
// Go type they fill: StreamString, StreamInt64, StreamTimestampTime and so
// on, plus StreamTextBytes, StreamVarintBytes and StreamDecimalParts.
//
// Zero values bind as they are, but for two that are almost always a
// field the application forgot to set: the zero time.Time fails to bind a
// timestamp or a date, and the zero TimeUUID a timeuuid, with a
// ValidationError that says to bind a Nullable or a nil pointer for NULL.
// The zero Value fails to bind anything, with a message that names the
// constructors to use. The zero UUID binds the nil UUID, the zero
// Timestamp and Date bind 1970-01-01, and the zero Decimal and Varint bind
// 0. NULL decodes into a pointer as nil, into a Nullable as invalid and
// into a slice or a map as nil; a struct field of any other type reads it
// as its zero value, while a Codec, such as OneColumn(Int64Codec), fails
// with ErrNull.
//
// # Reading rows
//
// A statement's RowDecoder decides what each row decodes into:
//
//	To read                                   Use
//	a struct, by column name                  RowOf (ExampleRowOf)
//	a struct, by column position              RowOf with ByPosition (ExampleByPosition)
//	one column's value                        OneColumnOf (ExampleOneColumnOf)
//	columns known only at run time            DynamicRows (ExampleDynamicRows), or MapRows
//	full control, or a repeated column name   Row with Column and ColumnAt (ExampleRow)
//	two decoders side by side                 PairRows (ExamplePairRows)
//	a row checked or computed from another    ConvertRows (ExampleConvertRows)
//	rows into reused storage                  StreamRowOf with Session.PrepareStream
//	a conditional write's outcome             CASRows, or Apply for applied alone
//
// RowOf, ParamsOf and StreamRowOf never fail: a struct they cannot map, an
// option they do not apply, or a `codec=` tag they cannot resolve makes the
// mapping fail when it is compiled, at Prepare, with an error naming the
// field, as OneColumnOf defers its errors; a CodecError of a struct
// mapping names the Go field in GoField. A mapping with several problems,
// such as two columns without a field and a field of the wrong type,
// reports them all at once in a MappingError, which wraps each CodecError. CheckMapping reports such an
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
// explicit Row and RowWithReset are strict both ways, and SkipColumn
// skips a column; IgnoreColumns skips named columns in RowOf and
// StreamRowOf.
//
// A []byte field decodes a blob by default: RowOf and StreamRowOf reject a
// text or ascii column for it, where v1 scanned either into []byte. Use a
// string field, cql.Text for a borrowed view, or tag the []byte field
// `cql:"name,stream=TextBytes"`, which RowOf reads as
// `codec=TextBytesCodec`: without a `codec=` tag, a `stream=` tag naming a
// leaf decoder X stands for the codec XCodec where there is one.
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
// `stream=String`, and decodes a field with any other `codec=` tag, a
// built-in one or one WithNamedCodec gives, whole with that codec through
// StreamDecoderOf. RowOf and ParamsOf check that a `stream=` tag naming a
// decoder names a built-in one.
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
// for a nil destination and otherwise clears and refills it. A field type
// with a buffered codec but no stream decoder, such as Varint, *big.Int,
// Pair, Value, a type with a CQLCodec method or marshaling methods, or one
// WithCodec maps, decodes whole through StreamDecoderOf, which allocates
// each value. So StreamRowOf reads into reused storage with no per-row
// allocation for fixed-size fields and []byte fields, such as a text
// column into a []byte tagged `stream=TextBytes`; it is not zero-copy, as
// it copies each value out of the response.
//
// StreamList, StreamSet, StreamVector and StreamMapEntries decode into the same Go
// containers as ListCodec, SetCodec, VectorCodec and MapEntriesCodec, with streaming
// element decoders. StreamNullable preserves NULL; the unwrapped list, set
// and map entry decoders decode NULL as an empty slice that keeps its
// storage, where buffered decoding gives nil, StreamMap and a map field
// decode it as a nil map, as buffered decoding does, and vectors reject it.
package cql
