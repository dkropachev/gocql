# Typed codecs

Use immutable `DataType` and `Columns` descriptors. `ScalarType`, `ListType`,
`SetType`, `MapType`, `TupleType`, `UDTType` and `VectorType` construct them
without returning an error; predeclared scalars such as `TextType` and
`IntType` are `ScalarType` of their kind.
`ParseDataType("map<text, frozen<list<int>>>")` parses a type as CQL writes
it; a user-defined type needs its fields, so it is built with `UDTType` or
read from metadata.
Text and varchar are one CQL type, `KindText`: a column declared either way
has that kind. `CustomType("com.example.MyType")` is a custom type of a
server-side class, kind `KindCustom`, whose values are opaque bytes:
`ByteSliceCodec`, `BytesViewCodec` and `ValueCodec` read and write them,
`DataType.CustomClass` returns the class, `String` quotes it and
`ParseDataType` parses it quoted. Result metadata maps the classes of native
types, such as `DurationType`, and vectors to those types, and any other
class to a custom type. The invalid zero `DataType` has kind `KindInvalid`.
`DataType.UDTName` returns a UDT's keyspace and name, which the `UDTName`
option takes.
`Encoder[T]`/`Decoder[T]` compile typed value plans; `ParamEncoder[P]` and
`RowDecoder[R]` compose statement plans. `Params(Param(...))` and
`Row(Column(...))` map struct fields explicitly. `CodecOf[T]()` returns the
codec a struct field of type T derives, such as `[]int32` or
`map[string]Address`; like `RowOf`, it defers an error to the codec's
`CheckType`, so `ValueOf(...).Err()`, `ValueAs`, `cql.CheckMapping` and
Prepare report it. The codec is strict on NULL: a NULL that T cannot hold
fails with `ErrNull`, where a struct field reads zero. `OneParamOf[T](opts...)` and `OneColumnOf[T](opts...)`
bind or decode one value with it, taking the options `CodecOf` takes, as
`OneParam` and `OneColumn` do with an explicit codec. `ValueOf(t, enc, v)`
and `ValueAs(v, dec)` convert between a typed value and a dynamic `Value`;
`ValueOf`, as the other `Value` constructors do, reports a value it cannot
encode through `Value.Err`, which binding the value and its accessors also
return.

## Go and CQL types

Each CQL type has a default Go type, which a struct field of that type maps
with the codec named, and other Go types that map it too, through the codec
named or, for a struct field, a `codec=` tag. The last column names the
stream decoders `cql.StreamRowOf` uses.

| CQL type | Default Go type (codec) | Also | Stream decoders |
| --- | --- | --- | --- |
| ascii, text | `string` (`StringCodec`) | `cql.Text` (`TextViewCodec`); `[]byte`, such as `json.RawMessage` (`ByteSliceCodec`, `TextBytesCodec`); a text marshaler | `StreamString`, `StreamTextBytes`, `StreamByteSlice` |
| blob | `[]byte` (`ByteSliceCodec`) | `cql.Bytes` (`BytesViewCodec`); `[N]byte` (`ByteArrayCodec`); a binary marshaler | `StreamByteSlice` |
| boolean | `bool` (`BoolCodec`) | | `StreamBool` |
| tinyint, smallint, int | `int8`, `int16`, `int32` (`Int8Codec`, `Int16Codec`, `Int32Codec`) | a wider integer type; `cql.Varint`; `*big.Int` | `StreamInt8`, `StreamInt16`, `StreamInt32` |
| bigint, counter | `int64` (`Int64Codec`) | `int` (`IntCodec`); `cql.Varint`; `*big.Int` | `StreamInt64`, `StreamInt` |
| varint | `cql.Varint` (`VarintCodec`) | `*big.Int` (`VarintBigIntCodec`); `cql.Bytes` (`VarintViewCodec`); an integer type; a text marshaler | `StreamVarintBytes` |
| float | `float32` (`Float32Codec`) | `float64` (`Float64Codec`) | `StreamFloat32`, `StreamFloat64` |
| double | `float64` (`Float64Codec`) | | `StreamFloat64` |
| decimal | `cql.Decimal` (`DecimalCodec`) | a text marshaler, such as `*inf.Dec` | `StreamDecimal`, `StreamDecimalParts` |
| date | `cql.Date` (`DateCodec`) | `time.Time` (`TimestampTimeCodec`); a text marshaler, such as `civil.Date` | `StreamDate`, `StreamTimestampTime` |
| time | `cql.TimeOfDay` (`TimeOfDayCodec`) | `time.Duration` (`TimeDurationCodec`); a text marshaler, such as `civil.Time` | `StreamTimeOfDay`, `StreamTimeDuration` |
| timestamp | `time.Time` (`TimestampTimeCodec`) | `cql.Timestamp` (`TimestampCodec`); `int64` with `codec=TimestampCodec`; a text marshaler | `StreamTimestampTime`, `StreamTimestamp` |
| duration | `cql.Duration` (`DurationCodec`) | `time.Duration` (`TimeDurationCodec`); a text marshaler | `StreamDuration`, `StreamTimeDuration` |
| uuid | `cql.UUID` (`UUIDCodec`) | `cql.TimeUUID` (`TimeUUIDCodec`) for version 1 values; `[16]byte`; a text marshaler | `StreamUUID`, `StreamTimeUUID` |
| timeuuid | `cql.TimeUUID` (`TimeUUIDCodec`) | `cql.UUID` (`UUIDCodec`); `[16]byte`; a text marshaler | `StreamTimeUUID`, `StreamUUID` |
| inet | `netip.Addr` (`AddrCodec`) | `net.IP` (`IPCodec`); a text marshaler | `StreamAddr`, `StreamIP` |
| list, set, vector | `[]T`, `[N]T` (`SliceCodec`) | `ListCodec`, `SetCodec`, `VectorCodec`; `map[T]struct{}` for a set | `StreamSlice`, `StreamList`, `StreamSet`, `StreamVector` |
| map | `map[K]V` (`MapCodec`) | `[]cql.Entry[K, V]` (`MapEntriesCodec`) | `StreamMap`, `StreamMapEntries` |
| tuple | a struct, by position (`CodecOf`) | `cql.Pair[A, B]` (`PairCodec`); `TupleCodec` | `StreamTuple` |
| UDT | a struct, by field name (`CodecOf`) | `UDTCodec` | `StreamUDT` |
| any | `cql.Value` (`ValueCodec`) | | `StreamEncoded`, into a `cql.StreamCell` |

A named type maps like the type it is defined from, and `*T`,
`Nullable[T]`, `MaybeEmpty[T]` and `BindValue[T]` map `T`'s column with
NULL, an empty value or UNSET as the section on struct fields describes.
The `database/sql` nullable types, `sql.Null[T]`, `sql.NullString`,
`sql.NullInt64`, `sql.NullInt32`, `sql.NullInt16`, `sql.NullFloat64`,
`sql.NullBool` and `sql.NullTime`, map as `Nullable` of their value, so
DTOs shared with `database/sql` code need no conversion; `sql.NullByte`
has no column, since CQL integers are signed. A text marshaler is a type
with `MarshalText` and `UnmarshalText` and no other codec; a binary
marshaler one with `MarshalBinary` and `UnmarshalBinary`. A struct
marshaler, such as `civil.Date`, maps a UDT or a tuple by its fields and
any other column through its methods, whichever the column is.

## NULL, empty and zero values

| Go type | NULL decodes as | Zero value binds |
| --- | --- | --- |
| `*T`, `Nullable[T]`, `sql.Null[T]` and the other `sql.NullXxx` | nil, invalid | NULL |
| `[]T`, `map[K]V`, `[]byte`, `net.IP`, `*big.Int` | nil | NULL (a non-nil empty one: an empty value) |
| `BindValue[T]` | `BindNull` | UNSET |
| `MaybeEmpty[T]` | as `T` | as `T`; `Empty` binds an empty value |
| `cql.Value` | a NULL `Value` | fails: the zero `Value` has no type |
| `time.Time` | zero (a struct field), else `ErrNull` | NULL (a struct field), else fails: almost always a value left unset |
| `cql.TimeUUID` | zero (a struct field), else `ErrNull` | NULL (a struct field), else fails: almost always a value left unset |
| `cql.UUID` into a timeuuid | zero (a struct field), else `ErrNull` | fails: almost always a field left unset |
| `cql.UUID` | zero (a struct field), else `ErrNull` | the nil UUID |
| `cql.Timestamp`, `cql.Date` | zero (a struct field), else `ErrNull` | 1970-01-01 |
| any other type | zero (a struct field), else `ErrNull` | its zero value, such as 0 or `""` |

"A struct field" covers `RowOf`, `cql.StreamRowOf` and `OneColumnOf` when
decoding, and `ParamsOf` and the UDT and tuple fields of `CodecOf` with
the type's default codec when binding, so a NULL read into a `time.Time`
field binds back as NULL; `cql.NullAsError()` asks for `ErrNull` instead,
and a `notnull` tag makes both directions fail (see Struct fields); a codec
used directly, such as `OneColumn(cql.Int64Codec)` or one `CodecOf`
returns, fails with an error matching `cql.ErrNull`. A failed binding
returns a `cql.ValidationError` that names what to bind instead: a
`Nullable` or a nil pointer for NULL, `BindUnset` to keep the column
unchanged, or a constructor such as `NewTimeUUID` or `IntValue`.
`ValueAs(cql.NullValue(), dec)` decodes the untyped NULL as a NULL of the
first type `dec` accepts, so `ValueAs(cql.NullValue(),
cql.PointerCodec(cql.Int64Codec))` returns nil.

## Scalar codecs

Native scalars have explicit codecs such as Int32Codec, Int64Codec, BoolCodec, UUIDCodec,
TimestampCodec and DurationCodec. `Int64Codec` also reads and writes a counter
column, so an `int64` field maps one. An integer codec widens: `Int64Codec`
and `IntCodec` also decode int, smallint and tinyint, `Int32Codec` smallint
and tinyint, and `Int16Codec` tinyint, losslessly; encoding into the narrower
column fails with a `CodecError` for a value outside its range. Every
integer codec also maps varint: it encodes into one losslessly, and decoding
fails with a `ValidationError` for a value outside its Go type's range.
`VarintCodec` and `VarintBigIntCodec` map the integer kinds the other way:
decoding is lossless, and encoding fails with a `ValidationError` for a
value outside the column's range. A codec given a column type it does not
map fails with a `ValidationError` naming the codec, the kinds it maps and
the column's type, such as `Int64Codec maps bigint, counter, tinyint,
smallint, int, varint; column is text`.
`Float64Codec` likewise decodes float, and encodes into it rounding to the
nearest float32, failing beyond float32's range. A non-nullable destination,
such as `OneColumn(cql.Int64Codec)`, fails on NULL with an error matching `cql.ErrNull`;
a struct mapping reads NULL into such a field as its zero value, and
`OneColumnOf[int64]()` reads it as 0 likewise, unless `cql.NullAsError()`
or a `notnull` tag asks for the error. Use `Nullable[T]` or
`*T` (or `cql.NonNull(v)` to build a present one) to tell NULL apart;
`Nullable.Get` returns the value and whether it is present, and `Or(def)`
the value or a default for NULL, as `Option`'s do. `Nullable`, `BindValue`
and `MaybeEmpty` print as `Option` does: the value, or `null`, `unset` or
`empty`, and under `%#v` the Go expression that builds them.
`StringCodec` and `ByteSliceCodec` encode a Go string and []byte and decode
an owned copy; TextViewCodec and BytesViewCodec decode a borrowed Text and Bytes
without copying. `Text.Equal` and `Bytes.Equal` compare a view with a string
or a slice, and `Bytes.AppendTo` appends it to a slice with room, without
allocating; `Len`, `At` and `Slice` count bytes as `int`. `ByteSliceCodec` encodes a nil `[]byte` as NULL and
`[]byte{}` as an empty blob, and decodes NULL to nil and an empty blob to a
non-nil empty slice. A list, set, vector or map element cannot be NULL, so
there a nil `[]byte` encodes an empty blob; a tuple or UDT field keeps it
NULL. In a stream, `cql.StreamByteSlice` reads a NULL blob as an empty slice
that keeps its capacity, the same as an empty blob; streaming code that must
tell them apart uses `cql.StreamNullable(cql.StreamByteSlice)` (a
`Nullable[[]byte]` field in `cql.StreamRowOf`) or `cql.StreamEncoded`, whose
`StreamCell` carries the cell state. `IPCodec` maps inet to `net.IP`, nil for NULL;
`AddrCodec` maps it to `netip.Addr`. The text codecs, `StreamTextBytes` included, map both text and
ascii, and check a value is valid UTF-8 for text and ASCII for ascii.
`UUIDCodec` maps uuid and timeuuid; it rejects encoding a UUID that is not
version 1 into a timeuuid. Collection decoders eagerly produce slices whose payload elements may borrow pages;
nullable/empty wrappers distinguish null, empty and present values. Unset is
an explicit binding state and is invalid in results.

## Dynamic values

Dynamic values (`cql.DynamicParams`, `cql.DynamicRows`, `cql.Value`)
support metadata-driven applications. Scalar constructors such as `cql.TextValue("a")` return a
`Value` with no error, so a parameter list is written inline; an invalid
payload, such as a `TextValue` that is not UTF-8, an `InetValue` of the zero
`netip.Addr`, a `DurationValue` of mixed signs or a `TimestampValue` of a
`time.Time` outside the millisecond range, makes a failed `Value` whose `Err`
returns a `cql.ValidationError`, as binding it does.
`TimeOfDayValue` builds a time value and `TimestampValue` a timestamp from a
`time.Time`, as `Value.TimeOfDay` and `Value.Time` read them; `DateValue`
takes a `Date`, which `Value.Date` returns and `DateFromTime` converts from a
`time.Time`, as `TimeOfDayFromTime` converts its clock reading to a
`TimeOfDay`; both read the time in its own location.
`TimeOfDay.TimeDuration` returns the time since midnight as a
`time.Duration` (`Duration` is the CQL duration type).
`BigIntValue` also binds a counter. `NullValue()` and `UnsetValue()` have no
type: they bind NULL or UNSET of whatever type the marker has, and
`NullValue()` a NULL tuple or UDT member; a list or set element and a map key
or value cannot be NULL. `NullValueOf(t)` is a NULL of type `t`, which
`DecodeRow` needs for a NULL column. Accessors such
as `Int64`, `Float64`, `Text` and `Time` read a present value; `Int64` reads
the integer kinds and a varint that fits, `Varint` a varint or any integer
kind, and `Time` and `TimeOfDay` a date,
time or timestamp; `Addr` reads an inet as a `netip.Addr`; `Text` copies
text into a string and `TextView` borrows it; `Len`, `At(i)` and
`Field(name)` read a collection's size, a tuple member or a list, set or
vector element, and a UDT's field, each `At` or `Field` of a decoded value
reading it from its start, and `Elements`,
`Entries` and `Fields` return an `iter.Seq2` that ranges over every member,
ending with an error for a malformed member or a value of another kind.
An accessor's error names it and the kinds it reads, such as
`Text: int is not text or ascii`.
`Any` returns a value as the natural Go type of its kind, such as `int32`
for an int, `time.Time` for a timestamp, `cql.Date` for a date, `[]any` for
a list, set, vector or tuple, `map[string]any` for a UDT and
`[]cql.Entry[any, any]` for a map, whose keys may be blobs or collections a Go
map cannot hold; NULL is nil.
`ListValue`, `SetValue` and `VectorValue` take the element type and the
values: `cql.ListValue(cql.TextType, cql.TextValue("a"))`; `MapValue` takes
the key and value types and the entries, each a `ValueEntry`, which is
`cql.Entry[cql.Value, cql.Value]`, and `TupleValue` and `UDTValue` the
type and the members. `UDTValue` may name some of the fields, in any order;
the others bind NULL. These constructors, `EmptyValue`, and the type constructors return no error
either: a value or type they cannot build, such as a list of an element of
another type, a set with a repeated element or a map with a repeated key
(compared as encoded bytes; a Go map cannot decode either), a UDT with a
repeated field name or `ScalarType(cql.KindList)`,
is invalid, of `KindInvalid`, and binding it, its accessors and
`ValueAs` fail with the reason, which `Value.Err` and `DataType.Err` return
(nil for a valid value or type, `NullValue` and `UnsetValue`) and `String`
prints as `<invalid: reason>`. A dynamic value binds a marker or member by the rules
of the typed codecs: an integer, varint included, binds any integer type and a float either
float type, checking the range when it is encoded; text and ascii bind each
other, validated for the marker's kind; and a UDT value binds its UDT after
`ALTER TYPE ADD`, the added fields as NULL. `Bytes` copies a blob and
`BytesView` borrows it. `IsNull` reports a NULL `Value`, typed or not.

## Numbers, times and text forms

`String` prints a `Value`,
and `Varint`, `Decimal`, `Date`, `TimeOfDay`, `Timestamp` and `Duration`
print, in a CQL literal form; their `MarshalText` and `UnmarshalText` use
that form, so `encoding/json` writes a date as `"2026-01-02"`. `VarintFromInt64`
and `Varint.Int64` convert a varint that fits an `int64`, `VarintFromBigInt`
and `BigInt` any other; `ParseVarint` reads a varint as `String` prints
it, and `Varint.Bytes` returns the two's-complement bytes `VarintFromBytes`
takes. `Compare` orders varints and decimals, and `Sign` gives their sign.
`TimeUUID.Compare` orders timeuuids as the server does, by timestamp and
then by the remaining bytes compared signed, unlike `bytes.Compare` on
their 16 bytes, which puts the timestamp's low bits first; `UUID.Compare`
orders uuids as a uuid column does, by version, then a version 1 UUID by its
timestamp, then by its bytes. A `Varint`, and
so a `Decimal`, owns its bytes: a decoded one outlives its response, and two
`Varint`s of one integer are `==`; `VarintViewCodec` reads a varint's bytes without
copying them. Two `Decimal`s are `==` only at the same scale: 1.0 and 1
compare equal with `Compare` but are not `==` and are distinct map keys, so
compare decimals with `Compare`. `ParseDecimal` reads a decimal as `Decimal.String` prints it,
`DecimalFromRat(r, scale)` converts a `*big.Rat` that the scale holds
exactly, failing rather than rounding, and
`Decimal.Rat` returns its exact value. `ParseUUID`, `UUIDFromBytes`, the
`TimeUUID` constructors, `ParseDate`, `ParseTimeOfDay`, `ParseTimestamp`,
`ParseDuration`, `ParseVarint`, `ParseDecimal`, `VarintFromBytes` and
`Duration.TimeDuration` fail with a `cql.ValidationError`; `MustParseDate`,
`MustParseTimeOfDay`, `MustParseTimestamp`, `MustParseDuration`,
`MustParseVarint` and `MustParseDecimal` panic with it instead.
`ParseTimestamp` also reads the milliseconds-since-epoch form, such as
`"1767323045123"`, and truncates a finer fraction to the millisecond, so a
`Timestamp` field reads the RFC 3339 text `encoding/json` writes for a
`time.Time`. A codec fails to encode a value its column cannot hold, such as
text that is not UTF-8 or an int out of a smallint's range, with a
`cql.ValidationError` of `Field` `"value"`, and to decode a cell body that is
not a value of its type, such as a boolean byte other than 0 or 1, with a
`cql.ProtocolError`. `Duration.TimeDuration` and
`DurationFromTimeDuration` convert a duration without months or days to and
from `time.Duration`. `DateFromTime`, which takes the calendar date in the
time's own location, and `TimestampFromTime` do not fail: a time outside the
CQL range saturates at its nearest end, where `TimestampTimeCodec` and
`TimestampValue` reject it. A vector type has kind `KindVector`, the
driver's own kind: the protocol sends a vector as a custom type. Outside a
session, `ValueOf(typ, enc, v)` encodes a typed value into a dynamic `Value`
and `ValueAs(v, dec)` decodes one with a typed decoder, with the codec
implementation execution uses; a `Value` owns what `ValueOf` encodes. A
decoder sees an empty value as a response holds it, CellPresent with an empty
body. `Value.Clone` copies a decoded value out of its page, so it outlives
the response; like `DynamicRow.Clone`, it panics with `ErrReleased` once the
page it borrows is released. Custom codecs use checked reader/writer
interfaces and preserve metadata validation and lifetime rules.

## Collections

Streaming has separate `cql.StreamDecoder` and `cql.StreamRowDecoder` plans; these
incremental readers cannot call buffered decoders. See [streaming](statements/streaming.md).

`MapEntriesCodec` decodes a map into `[]Entry[K, V]` in server order and accepts keys
that Go cannot compare; `MapCodec` decodes into a Go `map[K]V`, rejects a
repeated key, and is what struct mappings use for `map[K]V` fields of built-in
key and value types. `ListCodec`, `SetCodec`, `MapEntriesCodec` and `MapCodec`
encode a nil slice or map as NULL and a non-nil empty one as an empty
collection, as `ByteSliceCodec` does for a blob, and decode NULL as nil and
an empty collection as a non-nil empty one, so the two round-trip in a
frozen collection, the only kind that stores them apart. As a collection
element, a nil slice is an empty collection. The streaming list, set and
map entry decoders, which keep the destination's storage, decode NULL as an
empty slice that keeps its capacity, and `cql.StreamMap` and a map field
as a nil map; use `cql.StreamNullable` to preserve NULL there. Vectors retain their
declared dimension and reject NULL without a nullable wrapper.

## UUIDs and timeuuids

`TimeUUID` is distinct from `UUID`, so struct mappings choose the appropriate
codec automatically. `NewTimeUUID`, `NewTimeUUIDAt`, `MinTimeUUID`,
`MaxTimeUUID`, and `TimeUUIDWith` return `TimeUUID`; a version 1 UUID holds
times from 15 October 1582 to early in the year 5236, and they saturate a
time outside that range to its nearer end. `NewRandomUUID` returns a
version 4 `UUID`. Both support canonical string formatting and
`MarshalText`/`UnmarshalText`, which `encoding/json` uses, so a JSON null
leaves either unchanged and a `*UUID` nil, and text that does not parse
leaves the receiver unchanged; only `TimeUUID` has the version 1
accessors `Time`, `Ticks` (the 100-nanosecond intervals since 1582), `Clock`
and `Node`. `ParseTimeUUID` and `TimeUUIDFromUUID` validate version 1; use
`TimeUUIDFromUUID` to read the timestamp of a `UUID`, and `cql.UUID(id)` to
store a `TimeUUID` in a regular UUID column. The zero `TimeUUID`, an unset
field, marshals as the nil UUID, which unmarshals back to it; any other
non-version-1 UUID fails to marshal, and CQL binding requires version 1:
binding the zero `TimeUUID` fails with a message that says to use
`Nullable` or a pointer for NULL, or `BindUnset` to leave the column
unchanged.

## Struct fields

Struct mappings (`ParamsOf`, `RowOf`, `cql.StreamRowOf`, `CodecOf`) name
a field's column by its `cql:"name"` tag or, untagged, by its name in
snake_case as gocqlx does: `CreatedAt` maps `created_at` and `UserID`
`user_id`; unlike gocqlx, an acronym's plural s stays in its word, so
`UserIDs` maps `user_ids` and `URLs` `urls`. A struct embedded by value
maps its fields as the outer struct's, unless its type has a codec of its
own (`time.Time`, `cql.Decimal`, a `CQLCodec` method, or `MarshalText` or
`MarshalBinary` declared on the type): then it is one field named after
its type, so an embedded `netip.Prefix` maps the column `prefix`. A field's codec is derived from its Go type, recursively. A leaf
type has a built-in codec: `cql.Value` (a column of any type, with
`ValueCodec`), the Go scalars, `string`, `[]byte`, `cql.Text`
and `cql.Bytes` (borrowed views, `TextViewCodec` and `BytesViewCodec`), the
cql scalar types, `netip.Addr`, `net.IP` (an inet with `IPCodec`, nil
for NULL, not a blob), `*big.Int`, `time.Time` (a timestamp or a date with
`TimestampTimeCodec`, which decodes a UTC time, or midnight UTC of a date,
encodes the instant truncated to the millisecond, or into a date a time at
midnight in its own location as that calendar date, as `DateFromTime` takes
it, or a time at midnight UTC as its UTC date, and rejects the zero `time.Time`, almost always a field left
unset; bind a `Nullable[time.Time]` or nil `*time.Time` for NULL; an empty
value, which v1 wrote for the zero time, decodes as the zero time) and
`time.Duration` (a CQL duration with `TimeDurationCodec`, never a bigint,
decoding a duration with months or days failing, or a time, the time since
midnight, 0 to 24h). An `int` field maps a bigint
with `IntCodec`. A named type defined from a predeclared one, such as `type
Status string`, maps like it, and any array of 16 bytes maps a uuid or
timeuuid like `UUID`. A type with a `CQLCodec() cql.Codec[T]` method, as
`cqlgen -udt` generates for a UDT struct, maps with its codec. From those,
`[]V` and `[N]V` map a list, a set or a vector, whichever the column is
(`cql.SliceCodec`; an array needs exactly N elements), and `codec=ListCodec`,
`codec=SetCodec` or `codec=VectorCodec` requires one; `*V` maps `V` with
NULL as nil, `Nullable[V]` with NULL as invalid, `MaybeEmpty[V]` with an
empty value as `Empty` (for the types that have one, such as the numbers,
`time.Time` and `UUID`), `map[K]V` a map (`MapCodec`), `map[K]struct{}` a
set, `cql.Pair[A, B]` a two-member tuple (`PairCodec`), and the forms nest:
`[][]int32`, `map[string][]Status` or `*Nullable[[]string]`. Any other
struct maps a UDT or a tuple, whichever the column is; see below. A
`codec=` tag naming a leaf codec, such as `codec=IntCodec`, applies to the
leaves it maps. A `stream=` tag names a stream decoder without its `Stream`
prefix, such as `stream=Addr` or `stream=TextBytes`; `cql.StreamRowOf` reads
a `codec=` tag without one as the tag of the same decoder, or decodes the
field whole with that codec through `cql.StreamDecoderOf` where there is no
such decoder, and `RowOf` and `ParamsOf` read a `stream=` tag without a
`codec=` one as the codec of the same name where one maps the field, such
as `stream=TextBytes` as `codec=TextBytesCodec`, which maps a `[]byte` to
text, and reject a `stream=` name no decoder has. Any other
`codec=` tag is a Go expression, such as `codec=geo.PointCodec`, which
`cmd/cqlgen` evaluates into the struct's generated `cql.FieldMapper`;
reflection rejects it rather than ignore it, unless
`cql.WithNamedCodec("geo.PointCodec", geo.PointCodec)` names it, which then
applies to the leaves of type `V` it maps, as a built-in tag does. A `BindValue[V]` field binds a `V`, NULL or UNSET;
`RowOf` and `StreamRowOf` read it back, a value as `Bind(v)` and NULL as
`BindNull` (`cql.BindDecoder`), a column not selected staying UNSET, and it is only ever a
field's own type. `cql.Bind(v)`, `cql.BindNull[T]()` and `cql.BindUnset[T]()`
build one and `Get` reads it; its zero value binds UNSET, so a struct of
`BindValue` fields writes only the fields the application set. A nil
pointer, slice or map field binds NULL, and a non-nil empty slice or map an
empty collection, unless its tag has `nilunset` (`cql:"name,nilunset"`) or
the mapping has `cql.NilAsUnset()`: then a nil one binds UNSET, which leaves
the column unchanged.

`cql.Option` is a settings and result type, not a column type: a struct
mapping rejects an `Option` field. Use `*V` or `Nullable[V]` for a nullable
column, and `BindValue[V]` for a parameter that may be left unset.

A field that cannot hold NULL reads a NULL cell as its zero value, as v1
and gocqlx read it: a row written through `ParamsOf` with some fields nil or
unset, or a column added by `ALTER TABLE ADD`, reads back into the same
struct; `ParamsOf` binds a zero `time.Time` or `cql.TimeUUID` field back as
NULL. `cql.NullAsError()` makes such a NULL fail with an error matching
`cql.ErrNull` instead; a `Nullable`, pointer or `cql.Value` field still
holds NULL as invalid, nil or a NULL `Value`. A UDT's fields decode NULL as
zero, and so does a trailing field the server leaves out of a value
written before `ALTER TYPE ADD` added it, so a UDT keeps decoding after its
type grows.

The `notnull` tag, `cql:"name,notnull"`, says the column is never NULL, in
both directions and for every field type: reading NULL into the field,
a pointer, `Nullable`, `cql.Value`, slice, map or UDT field included,
fails with an error matching `cql.ErrNull`, and binding a nil pointer,
slice or map, an invalid `Nullable`, or the zero `time.Time` or
`cql.TimeUUID` fails with a `cql.ValidationError`. A tag with both
`notnull` and `nilunset` is rejected.

`ParamsOf` binds a named marker (`:name`) that a statement repeats from one
field. The server names a `?` marker after its column, so the two markers of
`WHERE ck > ? AND ck < ?` are both `ck`; `ParamsOf` rejects them when the
statement is prepared rather than bind one field to both. Name them, as in
`WHERE ck > :low AND ck < :high`, or bind them by position with `ParamAt`.

## UDTs and tuples

A struct field with no codec of its own maps a UDT or a tuple, whichever
the column is when the statement is prepared, as `cql.SliceCodec` picks a
list, a set or a vector. A UDT maps by field name, with the `cql` tag or
snake_case as for rows, and a tuple by position, as `CodecOf` maps
them; every UDT field or tuple member needs a struct
field and every struct field one of them. This also covers `[]Address`,
`*Address`, map values and the other derived forms, `CodecOf[Address]`, and
`cql.OneParamOf[Address]()` for one UDT marker. `cql.StreamRowOf` maps a
struct field so too, and the derived forms, such as `[]Address` or
`map[string]Address`, with stream decoders derived the same way.

```go
type Address struct {
	Street string
	Zip    int32 `cql:"zip_code"`
}

type User struct {
	Name string
	Home Address // a UDT column, matched by field name
}

users := cql.RowOf[User]()
_ = users
```

For the UDT options, pass `CodecOf` with them to `cql.WithCodec`, as in
`cql.WithCodec(cql.CodecOf[Address](cql.UDTName("", "address")))`, or
give the type a `CQLCodec` method returning a package variable set from
`CodecOf` with them, as `Example_userDefinedTypes` does:

<!-- snippet: skip -->
```go
var addressCodec = cql.CodecOf[Address](cql.UDTName("ks", "address"))

func (Address) CQLCodec() cql.Codec[Address] { return addressCodec }
```

Passed alone, `UDTName`, `IgnoreUnknownFields`, `AllowMissingFields` and
`NullAsError` make `CodecOf[Address]` map the struct by its fields without
calling its `CQLCodec` method, so the variable is set before the method
returns it. `CodecOf[Address]()` with none of them calls the method, so
the method must not build its codec that way: a call that comes back to it
fails with a `cql.ValidationError`. `go run
github.com/scylladb/gocql/v2/cmd/cqlgen -udt=Address` generates a method
returning `cql.UDTCodec(cql.ParamsOf[Address](), cql.RowOf[Address]())`
over the generated mappings instead, and `-udt=Address=ks.address` (or
`-udt=Address=address`, for any keyspace) adds `cql.UDTName("ks",
"address")` to it. `UDTName(keyspace, name)` names the UDT the codec expects, an
empty keyspace matching the UDT in any keyspace and an empty name a UDT of
any name, and makes `CodecOf` reject a tuple column.
`cql.IgnoreUnknownFields()` accepts UDT fields the struct lacks, and
`cql.AllowMissingFields()` struct fields the UDT lacks; neither relaxes a
tuple, which `CodecOf` matches by position. A NULL tuple member decodes as
zero, unless `cql.NullAsError()` or its field's `notnull` tag; a UDT field
decodes NULL as zero unless its `notnull` tag, so `CodecOf` rejects `NullAsError` beside
`UDTName`, which rules a tuple out. Either way the
codec also maps `[]Address`, `*Address` and map values of `Address`;
`UDTName` and `NullAsError` apply to the struct the codec maps, not to the
structs of its fields, while `IgnoreUnknownFields` applies to every struct
it derives as a UDT, at any depth. A tuple field maps by position without a codec, or with
`cql.PairCodec(a, b)` for a two-member tuple, or
`cql.TupleCodec(params, rows)`.

## Mapping options

Options are not generic: `cql.WithCodec(statusCodec)` infers the field type
from the codec. They honor generated and reflected mappings alike. A
codec a field tag names, built-in or given by `cql.WithNamedCodec`, takes
precedence over a type-wide override; the override takes precedence over the
generated/default codec, including a custom-expression default. Other generated expressions keep their codecs.
Each call constructs an independent mapping; options never mutate generated
defaults. Each option applies to some constructors, and the others reject it
with a `ValidationError`: `WithCodec` and `WithNamedCodec` apply to
`ParamsOf`, `RowOf`, `CodecOf` and `cql.StreamRowOf`, which decodes the
type through `cql.StreamDecoderOf`; `WithEncoder` to `ParamsOf` and `OneParamOf`, `NilAsUnset` to
`ParamsOf`; `WithDecoder`, the decode-only counterpart of `WithEncoder`, to
`RowOf`, `cql.StreamRowOf` and `CodecOf`, which then fails for a type it could not encode, so
`OneColumnOf` decodes it; `ReuseBuffers` to `RowOf`, keeping the storage of
the struct's own slice fields between rows, but not of slices nested in a
pointer, map, `Nullable` or UDT field (`cql.StreamRowOf` always reuses
slice storage); `IgnoreColumns(names...)` to `RowOf` and `cql.StreamRowOf`,
which skip the named columns when no field maps them; `NullAsError` to
`RowOf`, `cql.StreamRowOf` and `CodecOf`;
`IgnoreUnknownFields` to `RowOf`, `cql.StreamRowOf`, `CodecOf` and the UDT
encoder and decoders, which otherwise require a field for every result
column or UDT field, so `SELECT *` keeps working after `ALTER TABLE ADD`,
and, applied by `RowOf`, `cql.StreamRowOf` and `CodecOf` to the UDT structs
they derive at any depth, a UDT after `ALTER TYPE ADD`;
`AllowMissingFields` to every mapping; `UDTName` to `CodecOf`, `UDTCodec`,
`UDTEncoder`, `UDTDecoder` and `cql.StreamUDT`; and `cql.WithStreamDecoder`
to `cql.StreamRowOf`.

Struct mappings follow one strictness rule. A database field that no struct
field maps (a result column or a UDT field) is an error unless
`IgnoreUnknownFields` is given; a bind marker always needs a field. A struct
field that no database field maps is an error unless `AllowMissingFields` is
given, and `ParamsOf`, `RowOf` and `cql.StreamRowOf` imply it: a statement
binds or selects the columns it names, so one struct serves a table's INSERT,
UPDATE and SELECT statements and a field whose column is not selected stays
zero, while a misspelled tag still fails as a column without a field.
`CodecOf` and the UDT codecs do not imply it, since a UDT's fields are its
whole type. A struct mapped as a tuple matches by position and stays strict.
`RowOf`, `ParamsOf` and `cql.StreamRowOf` never return an error themselves:
a struct they cannot map fails when the statement is prepared, with an error
naming the field.

`cql.Types` groups the type overrides, `WithCodec`, `WithNamedCodec`,
`WithEncoder`, `WithDecoder` and `cql.WithStreamDecoder`, and the null rules, `NullAsError` and `NilAsUnset`,
into one option that every mapping accepts. Each applies the parts it uses
and ignores the others, so one list serves a struct's INSERT, SELECT and
streamed mappings, or every struct of an application: a group holding
`WithEncoder` and `WithDecoder` for one type gives `ParamsOf` the encoder
and `RowOf` the decoder. An option passed alone is still checked strictly.

An array of bytes, such as a `[32]byte` hash or a type defined from one,
maps a blob of exactly its length (`cql.ByteArrayCodec`), and one of 16
bytes a uuid or a timeuuid too, whichever the column is; `cql.UUID` and
`cql.TimeUUID` map both a uuid and a timeuuid, `cql.TimeUUID` only version 1
values. A `[]byte`, or a type defined from it such as `json.RawMessage`,
maps a blob or a text or ascii column, whichever the column is. A field type with no other codec
that has `MarshalText` and `UnmarshalText`, such as `netip.Prefix`, maps a
text or ascii column through them, and one with `MarshalBinary` and
`UnmarshalBinary` a blob column, chosen by the column's kind when the
statement is prepared, as `TextMarshalerCodec` and `BinaryMarshalerCodec`
map it. The text methods also map a decimal, varint, uuid, timeuuid,
inet, date, time, timestamp or duration column through the value's
canonical text, as v1 converted such types: `*inf.Dec` or shopspring's
`decimal.Decimal` maps a decimal, google/uuid's `UUID` a uuid and
`civil.Date` a date with no codec of their own. Encoding parses the text
as `ParseDecimal`, `ParseVarint`, `ParseUUID`, `netip.ParseAddr`,
`ParseDate`, `ParseTimeOfDay`, `ParseTimestamp` or `ParseDuration` does;
decoding passes `UnmarshalText` a decimal in plain notation, without an
exponent, a varint in base 10, a uuid in its hyphenated form, an address
as `netip.Addr` prints it, and a date, time, timestamp (RFC 3339 in UTC)
or duration as `Date`, `TimeOfDay`, `Timestamp` or `Duration` prints it.
An `int64` field, or one of a type defined from `int64`, tagged
`codec=TimestampCodec` maps a timestamp as milliseconds since the epoch,
as v1 bound an `int64`. A struct type with marshaling methods, such as
`civil.Date`, maps a UDT or a tuple column by its fields and any other
column through its methods, whatever its fields; a type defined from a
built-in one, such as `type Level int`, maps like it. `cql.StreamRowOf`
decodes through the methods with `cql.StreamDecoderOf`, and cmd/cqlgen
spells such a type as `cql.CodecOf[T]()`.

<!-- snippet
type Money struct{ Units int64 }

type Order struct {
	ID    int32
	Total Money
}

var moneyCodec cql.Codec[Money]
var moneyStream cql.StreamDecoder[Money]
-->
```go
appTypes := cql.Types(cql.WithCodec(moneyCodec), cql.WithStreamDecoder(moneyStream), cql.NullAsError())

insert := cql.ParamsOf[Order](appTypes)
query := cql.RowOf[Order](appTypes)
stream := cql.StreamRowOf[Order](appTypes)
_, _, _ = insert, query, stream
```


`cql.StreamRowOf` never decodes a field whose type has a `CQLCodec` method
as its underlying type: that codec decodes whole values, so the field needs
`cql.WithStreamDecoder` or a `stream=` tag. For a UDT struct, pass
`cql.WithStreamDecoder(cql.StreamUDT(cql.StreamRowOf[Address](), cql.UDTName("", "address")))`.


See [custom codec contracts](custom-codecs.md) for extension interfaces and plan
ownership requirements.
