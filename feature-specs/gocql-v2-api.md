# gocql v2 API contract

Status: implementation contract, distinct from the six reviewed Rust reference
specifications. Performance acceptance is incomplete; see
[redesign status](../tests/driver-comparison/REDESIGN.md). Integration tests
exercise typed behavior with focused testkit hooks.

Module: `github.com/scylladb/gocql/v2`. The public packages are:

| Package | Contents |
|---|---|
| `gocql` (module root) | dialects, `Connect`, `Session`, `Prepared`, `Worker`, `Batch`, cursors, results |
| `config` | cluster configuration, execution defaults, observers |
| `execopt` | per-execution options: `Options`, `CompiledOptions`, `StreamOptions`, `IncrementalLimits` |
| `event` | cluster events delivered by `Session.Subscribe` |
| `cqltrace` | server-side CQL trace sessions read by `cqltrace.Fetch` |
| `cql` | statements, data types, values, buffered codecs, parameter and row mappings, consistency |
| `cql/stream` | decoders that write streamed rows into caller storage |
| `cql/dynamic` | values whose types are known only from metadata at run time |
| `cqlerr` | errors and sentinels the driver returns |
| `routing` | routing policies, plans, targets and token partitioners |
| `metadata` | cluster topology and schema snapshots |
| `metrics` | session-wide counter snapshot |
| `retry` | retry policies |
| `endpoint` | address translation, DNS resolution and dialers |
| `auth` | authentication providers |
| `scylla` | API only ScyllaDB supports |

Everything else lives under `internal/`. In the code blocks below, unqualified
names belong to the package the block names, or to `gocql` when it names none;
`cql` names are unqualified inside the `cql`, `stream` and `dynamic` blocks.

## Type metadata and codec contracts

The signatures below are normative. `Kind` constants denote CQL kinds;
`DataType` is the immutable descriptor of all wire-available type structure. It
contains nested element/key and value types, ordered tuple/UDT fields, UDT
identity, vector dimension and frozen state. Construction and access copy
descriptor slices, never value payloads. An invalid/zero descriptor fails
validation. Native protocol metadata does not carry collection/UDT frozen
annotations: Frozen reports known false for that source; WithFrozen records an
explicitly known annotation. Equal and codec compatibility compare nested wire
structure/identity/names and ignore frozen annotations. Schema validation may
separately compare annotations when both are known. Fingerprints include all
compared structure and names; equality never relies solely on a hash.

```go
// package cql
type DataType struct { /* immutable private descriptor */ }
type ColumnSpec struct { Keyspace, Table, Name string; Type DataType }
type Columns struct { /* immutable private ordered column specs */ }
func ScalarType(kind Kind) DataType // shared descriptor; invalid for a non-scalar kind or Kind(0x000A)
var ASCIIType, BigIntType, BlobType, BooleanType, CounterType, DecimalType,
    DoubleType, FloatType, IntType, TextType, TimestampType, UUIDType,
    VarintType, TimeUUIDType, InetType, DateType, TimeType,
    SmallIntType, TinyIntType, DurationType DataType // predeclared scalars; treat as constants
func ListType(element DataType) DataType // an invalid element makes an invalid type
func SetType(element DataType) DataType
func MapType(key, value DataType) DataType
func TupleType(fields ...DataType) DataType
func UDTType(keyspace, name string, fields ...ColumnSpec) DataType // invalid for an empty or repeated name
func VectorType(element DataType, dimension uint16) DataType
func NewColumns(columns ...ColumnSpec) Columns
func ParseDataType(string) (DataType, error) // "map<text, frozen<list<int>>>"; no UDTs
func MustParseDataType(string) DataType
func (t DataType) Kind() Kind
func (t DataType) Equal(other DataType) bool
func (t DataType) Frozen() (frozen, known bool)
func (t DataType) WithFrozen(frozen bool) DataType
func (t DataType) Element() (DataType, bool)
func (t DataType) KeyValue() (DataType, DataType, bool)
func (t DataType) Fields() Columns
func (t DataType) UDTName() (keyspace, name string, ok bool)
func (t DataType) Dimension() (uint16, bool)
func (c Columns) Len() int
func (c Columns) At(index int) (ColumnSpec, bool)
func (c Columns) Equal(other Columns) bool
func (c Columns) Specs() []ColumnSpec // a copy, for WithBindMarkers(prepared.BindMarkers().Specs()...)

type Encoder[T any] interface {
    CheckType(DataType) error
    Encode(*ValueWriter, T) error
}
type Decoder[T any] interface {
    CheckType(DataType) error
    Decode(ValueReader) (T, error)
    Clone(T) T
}
type Codec[T any] interface { Encoder[T]; Decoder[T] }

type ParamEncoder[P any] interface {
    Compile(Columns) (CompiledParams[P], error)
}
type CompiledParams[P any] interface { Encode(*ParamWriter, P) error }
type RowDecoder[R any] interface {
    Compile(Columns) (CompiledRow[R], error)
    Clone(R) R
}
type CompiledRow[R any] interface {
    DecodeInto(*RowReader, *R) error
}
```

`CheckType` runs when compiling a plan, including all children even for empty,
null or unset values. It runs again when the actual metadata changes. A compiled
plan is immutable, safe for concurrent use, and does not capture mutable
per-call state. Encode/Decode get the checked full descriptor. Custom
implementations must not assume their callers have run CheckType; public entry
points always do. Custom `Clone` must recursively detach all borrowed storage;
scalar implementations return the value unchanged. Compilation may allocate
descriptor/mapping storage; row and scalar decoding must not repeat it. Built-in
compositions recursively bind child codecs and tuple/UDT field mappings during
Compile, including children of collections/vectors. Execution of those checked
plans reuses the bindings without recursive CheckType, Fields copies, name
lookup or nested plan construction per value/element. Value-dependent width,
state, text and framing validation still runs on every value. Standalone public
encode/decode calls validate their supplied descriptor on each call; arbitrary
custom codec work is accounted for separately.

CompiledRow.DecodeInto is the only method of a row plan. It fills a non-nil
caller-supplied destination using the checked metadata without retaining the
destination in the shared plan. Built-in plans replace the previous value,
including zeroing unmapped Go fields; the driver clears the destination to the
zero R before it calls a custom plan, which then writes the row's fields. Built-in
Row field plans decode directly into destination fields: implementing DecodeInto
as Decode followed by assignment of an entire temporary R is not sufficient.
Compositions propagate destination fields to child plans where their semantics
permit; ConvertRows still invokes its explicitly supplied value-returning mapper,
whose work is accounted for separately. On an error, low-level DecodeInto may
have partially written the destination; the public iterator clears it before
returning false. Nil returns ValidationError. Plans must never retain reader or
destination pointers or capture per-call mutable state.

RowDecoder.Clone is required independently of Compile: it recursively detaches
the logical Go value using its declared field codecs, without needing actual
server metadata, a prior successful plan, or retained decode state. This makes
TupleDecoder/UDTDecoder.Clone correct after standalone ValueAs as well as
normal row execution. The driver detaches a custom plan's rows with the Clone
of the RowDecoder that compiled it; a plan has no Clone of its own. Row, OneColumn, PairRows,
ConvertRows, CASRows, DynamicRows and every custom RowDecoder implement the
schema-independent method; custom decoders must supply explicit clone logic.
Caching the first successful plan to implement Clone or panicking because no
plan was previously compiled is not permitted.

```go
// package cql
type ValueWriter struct { /* current checked type, framed sink */ }
func (w *ValueWriter) Type() DataType
func (w *ValueWriter) Null() error
func (w *ValueWriter) Unset() error
func (w *ValueWriter) Empty() error
func (w *ValueWriter) BorrowBytes([]byte) error
func (w *ValueWriter) WriteString(string) (int, error)
func (w *ValueWriter) Uint8(uint8) error
func (w *ValueWriter) Uint16(uint16) error
func (w *ValueWriter) Uint32(uint32) error
func (w *ValueWriter) Uint64(uint64) error
func (w *ValueWriter) Child(DataType, func(*ValueWriter) error) error

type ValueReader struct { /* checked type, cell state, segmented bytes, lease */ }
func (r ValueReader) Type() DataType
func (r ValueReader) State() CellState
func (r ValueReader) Bytes() Bytes
func (r ValueReader) Cursor() *ValueCursor

type ValueCursor struct { /* checked segmented cursor */ }
func (c *ValueCursor) Remaining() int
func (c *ValueCursor) Uint8() (uint8, error)
func (c *ValueCursor) Uint16() (uint16, error)
func (c *ValueCursor) Uint32() (uint32, error)
func (c *ValueCursor) Uint64() (uint64, error)
func (c *ValueCursor) Take(int) (Bytes, error)
func (c *ValueCursor) Child(DataType) (ValueReader, error)
func (c *ValueCursor) RequireEnd() error

type ParamWriter struct { /* exact metadata count, framing transaction */ }
func (w *ParamWriter) WriteParam[T any](encoder Encoder[T], value T) error
type RowReader struct { /* current physical row, checked cursor */ }
func (r *RowReader) ReadColumn[T any](decoder Decoder[T]) (T, error)
func (r *RowReader) SkipColumn() error
```

Native cells have three framing states: present, null (-1), and unset (-2).
CellEmpty is a logical supported-type state over present zero-length wire
bytes, never a fourth negative sentinel. A decoder sees one shape for it:
ValueAs passes a Value in CellEmpty as CellPresent with an empty body,
as a response holds it. Empty() checks type support, writes no
body, and cannot coexist with payload/Null/Unset writes. Unknown CellState
values fail validation. Null/Unset cannot follow or precede payload writes in a
cell. A value encoder writes the body; the enclosing writer owns the length.
Child writes a length-framed nested cell; raw scalar methods write network byte
order. Decode readers are value snapshots; independent cursors do not advance
other readers. Invalid custom framing or a failed encoder rolls back the entire
cell and causes binding to fail before network submission. A failed complete
parameter encoding never sends a request.

## Standalone serialization

Applications can use the same checked generic codecs without opening a
session, through a dynamic Value: ValueOf encodes a typed value with its
encoder and decodes the bytes into a Value, which owns them, and ValueAs
encodes a Value and decodes it with a typed decoder. There is no public
encoded-bytes type (the thirteenth review pass removed EncodedValue,
NewEncodedValue, EncodeValue and DecodeValue). A Value's logical Empty state
is normalized to CellPresent zero bytes for ValueReader, so the selected
decoder determines meaning. Wire readers likewise report CellPresent for length zero;
text/blob zero bytes always remain ordinary present values. MaybeEmptyCodec
interprets supported zero-byte bodies as Empty, while ordinary fixed-width
codecs reject invalid zero widths. Dynamic Value exposes logical Empty only for
its explicitly supported empty kinds. Outbound unset is permitted only in this
standalone representation or a top-level binding, never in a result decode.

```go
// package cql
func ValueOf[T any](DataType, Encoder[T], T) Value // owned; Err reports an encode failure
func ValueAs[T any](Value, Decoder[T]) (T, error)
```

These synchronous helpers start no background work and do not retain source
page leases. ValueOf copies caller-backed payload; Clone detaches a decoded
Value's bytes explicitly. These functions call the exact
ValueWriter/ValueReader used in request binding and result decoding; no second
serialization implementation is permitted.

## Typed parameter and result composition

Applications compose typed accessors (`Params`, `Row`, `RowWithReset`), generate
them with cmd/cqlgen, or map a struct with `ParamsOf`/`RowOf`, which reflect
the struct once at construction; encoding and decoding never reflect. Named
parameters are
mapped to server order once. Named result plans likewise resolve names once and
decode in physical wire order, assigning each value through its compiled field
accessor. Fragmented cells remain immutable range views; sequential traversal
does not rescan earlier spans or allocate descriptor arrays per cell. Duplicate
marker names may reuse one input field;
unused or missing source names fail with deterministic diagnostics. Result
aliases are the column names. Duplicate selected names require positional
mapping. All selected columns must be accounted for, including explicit ignored
fields.

```go
// package cql
type Statement[P, R any] struct {
    CQL string
    Params ParamEncoder[P]   // nil when P is EmptyParams
    Rows RowDecoder[R]       // nil when R is EmptyRow
    BindMarkers Columns      // parameter metadata for unprepared execution
    Idempotent bool          // carried into Prepared, Worker and batch members
}
func (Statement[P, R]) WithIdempotent(bool) Statement[P, R]
func (Statement[P, R]) WithBindMarkers(...ColumnSpec) Statement[P, R]
type StatementKind uint8
const (UnknownStatement StatementKind = iota; OrdinaryStatement; ConditionalStatement)
// A conditional statement sends no client timestamp, keeps a fixed replica
// order and a strict shard pin, and never speculates. The driver classifies a
// statement, prepared, unprepared or as a batch member: it is Conditional
// when Rows is a CASRows decoder or its CQL is an INSERT, UPDATE, DELETE or
// BATCH with a lexical IF, else Ordinary. StatementKind is an output only
// (PreparedInfo.Kind, retry.Attempt, routing.Info); a statement has no kind
// to declare. A batch is idempotent when every member is; execopt.Options.Idempotent,
// when set, overrides the statement's flag.
func NewStatement[P, R any](text string, params ParamEncoder[P], rows RowDecoder[R]) Statement[P, R]
func Select[P, R any](text string, params ParamEncoder[P], rows RowDecoder[R]) Statement[P, R] // Idempotent
func Write[P any](text string, params ParamEncoder[P]) Statement[P, EmptyRow]
var NoParams EmptyParams // the encoder and the value of "no parameters"
func (EmptyParams) Compile(Columns) (CompiledParams[EmptyParams], error) // EmptyParams is its own encoder

type EmptyParams struct{} // distinct from EmptyRow
type EmptyRow struct{}
type Pair[A, B any] struct { First A; Second B }
type ParamField[P any] interface { /* sealed descriptor */ }
type ColumnField[R any] interface { /* sealed descriptor */ }
func Param[P, V any](name string, codec Encoder[V], get func(P) V) ParamField[P]
func ParamAt[P, V any](index int, codec Encoder[V], get func(P) V) ParamField[P]
func Params[P any](fields ...ParamField[P]) ParamEncoder[P]
func Column[R, V any](name string, codec Decoder[V], field func(*R) *V) ColumnField[R]
func ColumnAt[R, V any](index int, codec Decoder[V], field func(*R) *V) ColumnField[R]
func SkipColumn[R any](name string) ColumnField[R]
func StreamSkipColumn[R any](name string) StreamColumnField[R]
func Row[R any](fields ...ColumnField[R]) RowDecoder[R]
func RowWithReset[R any](reset func(*R), fields ...ColumnField[R]) RowDecoder[R]
func OneParam[T any](Encoder[T]) ParamEncoder[T]
func OneColumn[T any](Decoder[T]) RowDecoder[T]
func PairParams[A, B any](a ParamEncoder[A], b ParamEncoder[B]) ParamEncoder[Pair[A, B]]
func PairRows[A, B any](a RowDecoder[A], b RowDecoder[B]) RowDecoder[Pair[A, B]]
func ConvertParams[A, B any](ParamEncoder[B], func(A) (B, error)) ParamEncoder[A]
func ConvertRows[A, B any](RowDecoder[A], func(A) (B, error), func(B) B) RowDecoder[B] // nil clone: A detached per row

// Struct mapping.
type StructFields[P any] struct { Params []ParamField[P]; Columns []ColumnField[P]; StreamColumns []StreamColumnField[P] }
type FieldMapper[T any] interface { CQLFields() StructFields[T] } // generated by cmd/cqlgen
type CodecProvider[T any] interface { CQLCodec() Codec[T] }
type StructOption /* opaque */
func ParamsOf[P any](...StructOption) ParamEncoder[P] // errors at Compile
func RowOf[R any](...StructOption) RowDecoder[R] // errors at Compile
func CheckMapping(any) error // the struct-level error of a mapping or a Statement, through the package's wrappers and nested codecs; nil for a custom one
func DecodeRow[R any](RowDecoder[R], ...ValueField) (R, error) // one row of Values, through the row path
func EncodeParams[P any](ParamEncoder[P], Columns, P) ([]ValueField, error) // one Value per marker, through the parameter path
func DecodeStreamRow[R any](StreamRowDecoder[R], *R, ...ValueField) error // one row of Values into *R, through the stream row path; 1 MiB growth budget
func UDTCodec[T any](ParamEncoder[T], RowDecoder[T], ...StructOption) Codec[T]
func PairCodec[A, B any](Codec[A], Codec[B]) Codec[Pair[A, B]] // tuple<a, b>
func CodecOf[T any](...StructOption) Codec[T] // a field's derived codec; a struct maps a UDT or a tuple; errors at CheckType
func OneParamOf[T any](...StructOption) ParamEncoder[T] // OneParam(derived); errors at Compile
func OneColumnOf[T any](...StructOption) RowDecoder[T]  // OneColumn(derived), NULL as zero unless NullAsError; errors at Compile
func WithCodec[V any](Codec[V]) StructOption
func WithNamedCodec[V any](name string, c Codec[V]) StructOption // resolves `codec=name` tags for reflection
func WithEncoder[V any](Encoder[V]) StructOption
func WithDecoder[V any](Decoder[V]) StructOption
func ReuseBuffers() StructOption
func IgnoreUnknownFields() StructOption    // RowOf, StreamRowOf, CodecOf, UDTs: skip unmapped database fields
func AllowMissingFields() StructOption   // every mapping; implied by ParamsOf, RowOf, StreamRowOf
func UDTName(keyspace, name string) StructOption
func NullAsError() StructOption          // RowOf, StreamRowOf, CodecOf, OneColumnOf: NULL fails a field that cannot hold it
func ByPosition() StructOption           // ParamsOf, RowOf, StreamRowOf: field i maps marker or column i
func NilAsUnset() StructOption           // ParamsOf: a nil pointer, slice or map binds UNSET
func Bind[T any](T) BindValue[T]
func BindNull[T any]() BindValue[T]
func BindUnset[T any]() BindValue[T]
```

`RowWithReset` calls its reset callback before decoding each row; the callback
clears application state and may keep owned slices for reuse. `ParamsOf` and
`RowOf` map exported fields by column name: the `cql:"name"` tag or the field
name in snake_case as gocqlx maps it (`CreatedAt` is `created_at`, `UserID`
`user_id`), `cql:"-"` to skip, `cql:"name,codec=..."` to pick a built-in
codec. `ParamsOf` skips fields without a matching marker but requires a field
for every marker; `RowOf` leaves fields of unselected columns zero and
requires a field for every column unless given `IgnoreUnknownFields`, which
also skips the unmapped fields of the UDT structs it derives, at any depth. A
field's codec is derived from its Go type recursively, by reflection and by
cmd/cqlgen alike: a leaf type (the Go and cql scalars, `string`, `[]byte`,
`cql.Text`, `cql.Bytes`, `netip.Addr`, `*big.Int`, `time.Time` as a
timestamp and `time.Duration` as a duration, a named type defined from a
predeclared one, an array of bytes as a blob of its length, and any
`[16]byte` as a uuid, a timeuuid or a blob) has a built-in codec; a type
with a `CQLCodec() Codec[T]` method on T or *T has its own; and `[]V`,
`[N]V` (list, set or vector), `*V`, `Nullable[V]`, `map[K]V`, `Pair[A, B]`
(a two-member tuple) and, as a field's own type only, `BindValue[V]` are
built from the codecs of their parts, nested to any depth. A `codec=` tag
naming a leaf codec applies to the leaves it maps; `ListCodec`, `SetCodec`
and `VectorCodec` fix the outermost collection's kind. `WithCodec(c)` maps V
wherever a field's type is derived from it. `CodecOf[T]` returns the codec a
field of type T derives, and `OneParamOf[T]`/`OneColumnOf[T]` bind or decode one
value with it. A NULL cell leaves a field that
cannot hold it zero, as v1 and gocqlx read it, and fails it with `ErrNull`
under the mapping's `NullAsError`; a nil pointer, slice or map binds NULL unless the tag
has `nilunset` or the mapping `NilAsUnset`, which bind UNSET, and a zero
`time.Time` or `TimeUUID` field with its default codec binds NULL. The
`notnull` tag rejects NULL both ways for every field type: decoding fails
with `ErrNull`, a pointer's and a `Nullable`'s included, and binding a nil
pointer, slice or map, an invalid `Nullable` or a zero `time.Time` or
`TimeUUID` fails with a ValidationError. `ParamsOf[*S]` maps S's fields
through the pointer and rejects a nil one; `RowOf[*S]` fails, naming
`RowOf[S]`. `CodecOf`
maps a UDT's fields to struct T the same way, by name, with `UDTName`
(which also rejects a tuple), `IgnoreUnknownFields` and
`AllowMissingFields`; its fields decode NULL, and a trailing field the
value predates, as zero, unless tagged `notnull`. It maps a tuple's members to T's fields by
position, NULL as zero unless `notnull` or `NullAsError`. Options are not generic, so
`WithCodec(c)` infers V from c; a constructor rejects an option it does not
apply with a ValidationError. A struct mapping's parameters reject two
`?` markers the server names alike, as it names both markers of
`ck > ? AND ck < ?` `ck`, when the statement is prepared; named markers
(`:low`, `:high`) bind distinct fields.

`Column`/`ColumnAt` use a typed field-address accessor so decoding and recursive
cloning both reach the same field without reflection. Accessors must return a
non-nil address belonging to the supplied row; they must not capture an external
mutable destination. `PairParams`/`PairRows` split Columns at the left side's fixed arity
(OneParam/OneColumn: one; Params/Row/RowWithReset of only ParamAt/ColumnAt: the
highest index plus one; a ByPosition struct mapping: its fields; a nested pair:
the sum of its sides), or, when only the right side has one, before the right
side's trailing columns, computed at Compile, and concatenate positional plans.
Compile rejects a pair neither side of which has one; named composition
uses `Params`/`Row` with accessors. `ConvertRows`' final function is its
ownership-detaching clone, or nil to detach each A before mapping it; a wrong clone is a custom codec
contract violation. The empty row decoder (a nil `Rows` of a `Statement[P, EmptyRow]`) accepts only results with zero physical columns;
use a real decoder for conditional writes. Ignored result fields still have
validated framing.

## Scalar values, null, unset and empty

```go
// package cql
type CellState uint8
const (CellPresent CellState = iota; CellNull; CellUnset; CellEmpty)
type Option[T any] struct { Value T; Set bool }
func Some[T any](T) Option[T]
func (Option[T]) Get() (T, bool)
func (Option[T]) Or(def T) T
func (Option[T]) Format(fmt.State, rune) // "unset", or Value with the same verb; %#v cql.Some(v)
type Nullable[T any] struct { Value T; Valid bool }
func NonNull[T any](T) Nullable[T]
var ErrNull error
type BindValue[T any] struct { /* unexported; the zero value binds UNSET */ }
func (BindValue[T]) Get() (T, CellState)
func NullableCodec[T any](Codec[T]) Codec[Nullable[T]]
func NullableEncoder[T any](Encoder[T]) Encoder[Nullable[T]]
func NullableDecoder[T any](Decoder[T]) Decoder[Nullable[T]]
func BindEncoder[T any](Encoder[T]) Encoder[BindValue[T]]
func BindDecoder[T any](Decoder[T]) Decoder[BindValue[T]] // a value as Bind(v), NULL as BindNull
type MaybeEmpty[T any] struct { Value T; Empty bool }
func MaybeEmptyCodec[T any](Codec[T]) Codec[MaybeEmpty[T]]
func MaybeEmptyEncoder[T any](Encoder[T]) Encoder[MaybeEmpty[T]]
func MaybeEmptyDecoder[T any](Decoder[T]) Decoder[MaybeEmpty[T]]

type UUID [16]byte
type Duration struct { Months, Days int32; Nanoseconds int64 }
type Date int32                  // days relative to Unix epoch
type TimeOfDay int64             // nanoseconds since midnight
type Timestamp int64             // milliseconds relative to Unix epoch
type TimeUUID UUID
type Varint struct { /* owned shortest two's complement; comparable with == */ }
type Decimal struct { Scale int32; Unscaled Varint } // owned

var BoolCodec Codec[bool]
// The integer codecs also map varint: encoding is lossless, decoding
// checks the range.
var Int8Codec Codec[int8]
var Int16Codec Codec[int16]
var Int32Codec Codec[int32]
var Int64Codec Codec[int64]              // bigint and counter
var IntCodec Codec[int]                  // bigint and counter; decode checks the range
var Float32Codec Codec[float32]
var Float64Codec Codec[float64]
var DateCodec Codec[Date]
var TimeOfDayCodec Codec[TimeOfDay]
var TimestampCodec Codec[Timestamp]
var TimestampTimeCodec Codec[time.Time] // timestamp: UTC, millisecond instant; date: midnight UTC only
var DurationCodec Codec[Duration]
var UUIDCodec Codec[UUID]                     // uuid and timeuuid; version 1 checked into timeuuid
var TimeUUIDCodec Codec[TimeUUID]
var AddrCodec Codec[netip.Addr]
var IPCodec Codec[net.IP]           // inet; nil is NULL; the net.IP field default
var VarintCodec Codec[Varint]            // decodes an owned Varint; also the integer kinds, range-checked on encode
var VarintViewCodec Codec[Bytes]         // varint body as a borrowed view
var VarintBigIntCodec Codec[*big.Int]    // varint and the integer kinds; nil is NULL
var DecimalCodec Codec[Decimal]
var StringCodec Codec[string]                 // text and ascii; decodes an owned copy
var ByteSliceCodec Codec[[]byte]               // blob or custom; nil is NULL, []byte{} empty; decodes an owned copy
var TextViewCodec Codec[Text]                     // text and ascii; borrowed view
var BytesViewCodec Codec[Bytes]
func ConvertCodec[A, B any](Codec[B], func(A) (B, error), func(B) (A, error)) Codec[A]
func ConvertEncoder[A, B any](Encoder[B], func(A) (B, error)) Encoder[A]
func ConvertDecoder[A, B any](Decoder[B], func(B) (A, error)) Decoder[A]
var TimeDurationCodec Codec[time.Duration] // duration without months or days; time in [0, 24h)
func ScalarCodec[T any](kinds []Kind, encode func(*ValueWriter, T) error, decode func(DataType, []byte) (T, error)) Codec[T] // decode borrows
func ByteArrayCodec[A any]() Codec[A]
func TextMarshalerCodec[T any, PT interface{ *T; encoding.TextMarshaler; encoding.TextUnmarshaler }]() Codec[T]
func BinaryMarshalerCodec[T any, PT interface{ *T; encoding.BinaryMarshaler; encoding.BinaryUnmarshaler }]() Codec[T]
type NullDecoder[T any] interface{ DecodeNull(DataType) (T, error) } // opts a Decoder in to NULL
func ValueAs[T any](Value, Decoder[T]) (T, error)
func ValueOf[T any](DataType, Encoder[T], T) Value
func (v Value) IsNull() bool
func (c *ValueCursor) Read([]byte) (int, error) // io.Reader
func CustomType(class string) DataType
func (t DataType) CustomClass() (string, bool)
func ParseDate(string) (Date, error)
func ParseTimeOfDay(string) (TimeOfDay, error)
func ParseTimestamp(string) (Timestamp, error) // ms since epoch or a date and time; truncates to the ms
func ParseDuration(string) (Duration, error) // units, ISO 8601 and its alternative form
func MustParseDate(string) Date
func MustParseTimeOfDay(string) TimeOfDay
func MustParseTimestamp(string) Timestamp
func MustParseDuration(string) Duration
func VarintFromBigInt(*big.Int) Varint
func VarintFromInt64(int64) Varint
func (v Varint) BigInt() *big.Int
func (v Varint) Int64() (int64, error) // fails when v does not fit
func (v Varint) Sign() int
func (v Varint) Compare(Varint) int
func (d Decimal) Compare(Decimal) int     // by value: 1.0 and 1.00 compare equal
func ParseDecimal(string) (Decimal, error) // "12.30", "-7", "1.23E+5"
func MustParseDecimal(string) Decimal
func MustParseVarint(string) Varint
func (d Decimal) Rat() *big.Rat
func DecimalFromRat(r *big.Rat, scale int32) (Decimal, error) // fails unless exact at scale
func VarintFromBytes([]byte) (Varint, error) // copies
func (d Duration) TimeDuration() (time.Duration, error) // fails with months or days
func DurationFromTimeDuration(time.Duration) Duration
func DateFromTime(time.Time) Date // the date in t's own location; saturates
func (d Date) Time() time.Time
func TimeOfDayFromTime(time.Time) TimeOfDay // the clock reading in t's own location
func (t TimeOfDay) TimeDuration() time.Duration
func TimestampFromTime(time.Time) Timestamp // saturates
func (t Timestamp) Time() time.Time
// String on Varint, Decimal, Date, TimeOfDay, Timestamp and Duration;
// MarshalText/UnmarshalText on each, String's form and the Parse function's
func (b Bytes) Format(fmt.State, rune) // %v as hex
func (w *ValueWriter) Write([]byte) (int, error) // copies; io.Writer
func (u UUID) IsZero() bool
func (u UUID) Compare(UUID) int // a uuid column's order: version, timestamp or bytes, unsigned
func ParseUUID(string) (UUID, error)
func MustParseUUID(string) UUID
func UUIDFromBytes([]byte) (UUID, error)
func TimeUUIDFromBytes([]byte) (TimeUUID, error) // checks version 1
func NewRandomUUID() UUID
func NewTimeUUID() TimeUUID
func NewTimeUUIDAt(time.Time) TimeUUID
func TimeUUIDWith(t time.Time, clock uint16, node [6]byte) TimeUUID
func MinTimeUUID(time.Time) TimeUUID
func MaxTimeUUID(time.Time) TimeUUID
func ParseTimeUUID(string) (TimeUUID, error)
func MustParseTimeUUID(string) TimeUUID
func TimeUUIDFromUUID(UUID) (TimeUUID, error)
func (u TimeUUID) Compare(TimeUUID) int // the server's order: timestamp, then signed bytes
```

`TimeUUID` is distinct from `UUID`. `NewTimeUUID`, `NewTimeUUIDAt`,
`MinTimeUUID`, `MaxTimeUUID` and `TimeUUIDWith` return `TimeUUID`;
`NewRandomUUID()` returns a version 4 `UUID` and no error, since crypto/rand does
not fail. TimeUUID provides canonical string and MarshalText/UnmarshalText
(which encoding/json uses; there is no MarshalJSON) and UUID
Ticks/Time/byte helpers. ParseTimeUUID and TimeUUIDFromUUID validate
version 1; codecs and checked unmarshaling do likewise. The zero value is not
an encodable timeuuid, but it text-marshals as the nil UUID, which
unmarshals back to it; Nullable represents NULL. TimeUUIDCodec also maps a
uuid column, of version 1 values. NewTimeUUID and NewTimeUUIDAt use a
random per-process node with the multicast bit set, chosen on first use,
and never repeat a UUID within the process: a repeated timestamp steps by
100 ns.
VectorType has Kind KindVector, a driver-defined kind that is not a native
protocol type ID, plus Dimension. The zero DataType has Kind KindInvalid,
also driver-defined. CustomType(class) is a KindCustom type whose values are
opaque bytes, which ByteSliceCodec, BytesViewCodec and ValueCodec read;
result metadata maps the classes of native types and vectors specially and
any other class to CustomType. ScalarType(KindCustom) is invalid, as is
ScalarType(Kind(0x000A)): the protocol decoder reads that legacy text ID as
KindText, and no Kind constant has it.

A plan never calls the Decode of a decoder outside package cql with a NULL
cell: it fails with ErrNull, or calls DecodeNull when the decoder implements
NullDecoder. The driver's null-aware codecs implement NullDecoder.

A counter is a bigint the server only adds to: Int64Codec, StreamInt64 and
BigIntValue accept it, and there is no separate counter Go type.

Nil `[]byte` passed to ByteSliceCodec is NULL and `[]byte{}` an empty blob;
NULL decodes to nil. Nil collections encode a zero count. Nonnullable scalar and vector decoders
reject null with an error matching `ErrNull`, buffered, streaming and in a
Value accessor alike. List/set/map decoders, buffered and streaming, interpret NULL as
empty while preserving destination capacity; Nullable preserves null independently
of empty. Unset is only an outer bound parameter on v4+; reject unset in results
and nested values. Empty is distinct from zero-byte text/blob. MaybeEmptyCodec
rejects ASCII/text/blob, whose zero-length payload is CellPresent. It accepts
boolean, integers/floats, date, time, timestamp, UUID/timeuuid, inet, varint,
decimal and tuple, but never counter, duration, collection, UDT or vector. The
outbound type remains checked even when null/unset skips payload encoding.

Integer codecs widen: a wider Go integer decodes a narrower integer column
losslessly and encodes into one with a range check that fails with a
CodecError; Float64Codec does the same for float, rounding to the nearest
float32 and rejecting a finite value beyond its range. A narrower codec
rejects a wider column. Fixed values reject wrong lengths. ASCII/UTF-8 are
validated in both directions, including across chunks. Boolean accepts 0 and 1
only. TimeOfDay must be within the day; TimeUUID must be version 1; duration
components have compatible signs and int32/int32/int64 ranges. Checked signed
vints consume the entire duration. Varint retains full signed precision; decimal
preserves the signed scale and the exact unscaled integer. Explicit big.Int,
calendar and owned-string conversions are allocation/representation operations,
not implicit work in typed execution. No numeric coercion silently narrows an
integer.

Public type descriptions use DataType and ColumnSpec only; protocol metadata
descriptors are internal.
ParseConsistency, ParseUUID, UUIDFromBytes, the TimeUUID constructors,
ParseDate, ParseTimeOfDay, ParseTimestamp, ParseDuration, ParseVarint,
ParseDecimal, VarintFromBytes and Duration.TimeDuration return a
*ValidationError, whose text has one gocql: prefix; MustParseConsistency,
MustParseUUID, MustParseTimeUUID, MustParseDataType, MustParseDate,
MustParseTimeOfDay, MustParseTimestamp, MustParseDuration, MustParseVarint and
MustParseDecimal panic with that error on invalid input. EncodeValue owns its output payloads; the
driver's own zero-copy encoding is internal.

The wrapper roles are separate: Option is for inherited settings and for result values that may be unknown; Nullable is
for nullable application data and decoded results; BindValue controls binding
with a value, NULL or UNSET (built by Bind, BindNull and BindUnset, read by
Get); MaybeEmpty represents supported empty CQL values.
Their zero values mean inherited, NULL, UNSET and ordinary zero
value, respectively. NullableEncoder remains useful for nullable struct fields;
BindEncoder is preferred when a parameter also needs UNSET. BindValue has no
empty state; wrap its underlying encoder with MaybeEmptyCodec when needed.

## Borrowed bytes, text and container values

```go
// package cql
type Bytes struct { /* chain range + stable page-owner generation */ }
type Text struct { /* validated UTF-8/ASCII Bytes */ }
func BorrowBytes([]byte) Bytes
func BorrowText(string) Text
func (b Bytes) Len() int
func (b Bytes) At(int) (byte, error)
func (b Bytes) Slice(offset, length int) (Bytes, error)
func (b Bytes) Equal([]byte) (bool, error)          // allocation-free
func (b Bytes) AppendTo(dst []byte) ([]byte, error) // allocation-free when dst has room
func (b Bytes) WriteTo(io.Writer) (int64, error)
func (b Bytes) CopyTo([]byte) (int, error)
func (b Bytes) Clone() Bytes          // panics with cql.ErrReleased on an expired view
func (b Bytes) Copy() ([]byte, error) // checked form: returns cql.ErrReleased
func (t Text) Bytes() Bytes
func (t Text) Clone() Text
func (t Text) Format(fmt.State, rune) // prints the text, or <released>; no String method
func (t Text) Copy() (string, error)  // the one way to extract an owned string
func (t Text) Len() int               // in bytes
func (t Text) Equal(string) (bool, error) // allocation-free

type Entry[K, V any] struct { Key K; Value V }
func SliceCodec[T any](Codec[T]) Codec[[]T] // list, set or vector, per the column
func SliceEncoder[T any](Encoder[T]) Encoder[[]T]
func SliceDecoder[T any](Decoder[T]) Decoder[[]T]
func PointerCodec[T any](Codec[T]) Codec[*T] // nil is NULL
func PointerEncoder[T any](Encoder[T]) Encoder[*T]
func PointerDecoder[T any](Decoder[T]) Decoder[*T]
func ListCodec[T any](Codec[T]) Codec[[]T]
func SetCodec[T any](Codec[T]) Codec[[]T]
func MapEntriesCodec[K, V any](Codec[K], Codec[V]) Codec[[]Entry[K, V]]
func MapCodec[K comparable, V any](Codec[K], Codec[V]) Codec[map[K]V]
func MapEncoder[K comparable, V any](Encoder[K], Encoder[V]) Encoder[map[K]V]
func MapDecoder[K comparable, V any](Decoder[K], Decoder[V]) Decoder[map[K]V]
func VectorCodec[T any](Codec[T]) Codec[[]T]
func ListEncoder[T any](Encoder[T]) Encoder[[]T]
func SetEncoder[T any](Encoder[T]) Encoder[[]T]
func MapEntriesEncoder[K, V any](Encoder[K], Encoder[V]) Encoder[[]Entry[K, V]]
func ListDecoder[T any](Decoder[T]) Decoder[[]T]
func SetDecoder[T any](Decoder[T]) Decoder[[]T]
func MapEntriesDecoder[K, V any](Decoder[K], Decoder[V]) Decoder[[]Entry[K, V]]
func VectorEncoder[T any](Encoder[T]) Encoder[[]T]
func VectorDecoder[T any](Decoder[T]) Decoder[[]T]
func TupleEncoder[T any](ParamEncoder[T]) Encoder[T]
func TupleDecoder[T any](RowDecoder[T]) Decoder[T]
func TupleCodec[T any](ParamEncoder[T], RowDecoder[T]) Codec[T]
func UDTEncoder[T any](ParamEncoder[T], ...StructOption) Encoder[T] // UDTName, IgnoreUnknownFields, AllowMissingFields
func UDTDecoder[T any](RowDecoder[T], ...StructOption) Decoder[T]
func UDTCodec[T any](ParamEncoder[T], RowDecoder[T], ...StructOption) Codec[T]
```

MapCodec decodes into a Go map: a repeated key fails decoding and NULL is a
nil map. Encoding
follows Go's map iteration order. Struct mappings use it for map[K]V fields
whose key and value types have owning built-in codecs; MapEntriesCodec keeps
[]Entry[K, V] for non-comparable keys, server order and streaming slots.

BorrowText does not validate; encoding the Text checks UTF-8 or ASCII.
Value.Text returns an error for invalid UTF-8. StringCodec and
TextViewCodec return ordinary codec errors for invalid encoded input: UTF-8 for
text, ASCII for ascii. Malformed
input is never a reason for a constructor panic.

Buffered Bytes and Text retain fragments; a cell is not flattened when it
crosses a v5 segment. Typed list, set, map and vector decoders eagerly decode
all elements into slices. Codec and decoder-only forms return the same Go
container types; stream forms also use slices and the shared Entry type.
There are no typed lazy collection views. A nil slice or map encodes NULL
and a non-nil empty one an empty collection; buffered list/set/map NULL cells
decode as nil and empty ones as non-nil empty values, while stream forms keep
seeded storage and decode NULL as empty. Vectors require the
declared dimension and reject NULL without a Nullable wrapper.

Eager materialization does not detach borrowed elements. Decoder.Clone
recursively copies collection storage and borrowed Text, Bytes, Value and
nested aggregates so they survive page release. String(), Copy(), Clone()
and explicit big.Int/calendar adapters are requested materializations.
Collection framing and all selected child decoders run before Decode succeeds;
a malformed element returns an error and no partial slice. DecodeInto may reuse
caller storage, whose contents must be discarded after an error. Fixed-width
vectors check the compiled aggregate width before decoding elements; variable
vectors use checked unsigned-vint lengths.

Dynamic Value retains explicit cursor traversal through the Elements, Entries
and Fields range iterators. Each stops at the first error, which it yields once
with a zero member, enforces framing and counts, and does not publish the
failed value; yielded members may borrow the response until Clone. There is no
indexed member access, which would rescan a decoded value. Dynamic traversal
does not imply typed lazy collection decoders.

Tuples preserve physical columns: they never expand implicitly into destination
arguments. Missing serialized trailing tuple/UDT members are null only where the
protocol permits. A tuple's nonnullable destination reads them as zero,
or rejects them under notnull or NullAsError; a UDT field decodes them, and NULL, as its zero value through the
built-in Row/RowOf mappings, since every field ALTER TYPE ADD adds is missing
from older values. UDT matching defaults
to exact field names and full identity/type validation. A non-empty
UDTName name and keyspace must match the UDT's name and keyspace, and equal
layouts under a different identity are then incompatible; an empty one matches
any.
Explicit options permit extra database fields (encode explicit null; decode
checked skips) or application fields absent from the database (encode ignores
those fields; decode sets explicit zero defaults only when allowed).
Unknown application
fields are errors unless AllowMissingFields is explicitly set. All actual
framing is consumed even for ignored suffixes. For a present tuple with an empty
body, ordinary TupleDecoder applies the omitted nullable-suffix rule. Explicit
MaybeEmptyCodec(TupleDecoder/Encoder composition) instead intercepts the zero-byte
body as Empty=true before the tuple codec. These are codec-selected
interpretations of identical wire bytes, not distinguishable native states.
TupleEncoder emits a frame for every declared field, including explicit null
suffix frames, so an ordinary nonzero-arity tuple encoded through MaybeEmptyCodec
with Empty=false cannot accidentally become zero bytes. Zero-arity tuples have
no distinct ordinary/Empty wire representation and an Empty wrapper
canonicalizes their zero bytes to Empty=true. Dynamic Value's tuple-empty
variant uses that explicit empty interpretation. Tuple Empty support is
preserved.

Vectors validate dimension and checked aggregate width; zero dimension is
rejected. They use the server's fixed/variable vector layouts, including nested
fixed vectors; no short vectors, implicit null padding, or surplus elements are
accepted.

## Metadata-driven values

Dynamic behavior uses a tagged representation, never reflection-created Go
values or `map[string]any`. Value's private representation contains the actual
DataType, state, scalar payload or a lazy encoded aggregate. Constructors store
borrowed input payloads; normal binding lifetime rules apply. Decoded Value and
cql.DynamicRow borrow the current page owner without acquiring an independent lease
reference. Their views expire under the same NextInto/Close rule as typed rows; only
an explicit PageLease or Clone extends their usable lifetime. An aggregate may
hold explicitly supplied `[]Value` descriptors on input or encoded bytes on
output, but neither form causes eager payload flattening.

```go
// package cql
type Value struct { /* explicit discriminant; no any field */ }
type ValueField struct { Name string; Value Value }
type ValueEntry = Entry[Value, Value]
func (v Value) Type() DataType
func (v Value) State() CellState
func (v Value) IsNull() bool
func (v Value) Err() error                      // why a constructor could not build it
func (v Value) Clone() Value // copies out of the page; panics with ErrReleased after it is released
func (v Value) Bool() (bool, error)
func (v Value) Int64() (int64, error)          // an integer kind or a varint that fits
func (v Value) Float64() (float64, error)
func (v Value) Text() (string, error)            // owned copy of text or ascii
func (v Value) TextView() (Text, error)          // borrowed view
func (v Value) Bytes() ([]byte, error)          // owned copy of a blob
func (v Value) BytesView() (Bytes, error)        // borrowed view
func (v Value) UUID() (UUID, error)
func (v Value) TimeUUID() (TimeUUID, error)
func (v Value) Addr() (netip.Addr, error)
func (v Value) Time() (time.Time, error)        // timestamp, or date at midnight UTC
func (v Value) Date() (Date, error)
func (v Value) TimeOfDay() (TimeOfDay, error)
func (v Value) Duration() (Duration, error)
func (v Value) Varint() (Varint, error)
func (v Value) Decimal() (Decimal, error)
func (v Value) Len() int
func (v Value) Field(name string) (Value, error) // UDT field
func (v Value) At(i int) (Value, error)          // tuple member, list, set or vector element
func (v Value) String() string                  // CQL literal, for logs
func (v Value) Any() (any, error)               // natural Go type per kind; NULL is nil
func (v Value) Elements() iter.Seq2[Value, error]
func (v Value) Entries() iter.Seq2[ValueEntry, error]
func (v Value) Fields() iter.Seq2[ValueField, error]
func NullValue() Value  // untyped: NULL of whatever type it binds to
func NullValueOf(t DataType) Value // NULL of type t, as DecodeRow needs for a NULL column
func UnsetValue() Value // untyped UNSET
func EmptyValue(t DataType) Value
func BooleanValue(b bool) Value
func TinyIntValue(n int8) Value
func SmallIntValue(n int16) Value
func IntValue(n int32) Value
func BigIntValue(n int64) Value                 // also binds a counter
func FloatValue(n float32) Value
func DoubleValue(n float64) Value
func TextValue(s string) Value                  // payloads are checked at bind
func ASCIIValue(s string) Value
func BlobValue(b []byte) Value
func UUIDValue(u UUID) Value
func TimeUUIDValue(u TimeUUID) Value
func InetValue(a netip.Addr) Value
func DateValue(n Date) Value
func TimeOfDayValue(n TimeOfDay) Value
func TimestampValue(t time.Time) Value          // range checked when built; Err reports it
func DurationValue(d Duration) Value
func VarintValue(n Varint) Value
func DecimalValue(n Decimal) Value
func ListValue(element DataType, values ...Value) Value // a mismatch is reported by Err
func SetValue(element DataType, values ...Value) Value
func MapValue(key, value DataType, entries ...ValueEntry) Value
func TupleValue(t DataType, values ...Value) Value
func UDTValue(t DataType, fields ...ValueField) Value // fields in any order; one not named binds NULL
func VectorValue(element DataType, values ...Value) Value // dimension len(values)
var ValueCodec Codec[Value]
var DynamicParams ParamEncoder[[]Value]
var NamedDynamicParams ParamEncoder[[]ValueField]
var DynamicRows RowDecoder[DynamicRow]
type DynamicRow struct { /* ordered Columns and lazy Values */ }
func (r DynamicRow) Columns() Columns
func (r DynamicRow) At(index int) (Value, error)
func (r DynamicRow) Get(name string) (Value, error)
func (r DynamicRow) All() iter.Seq2[ValueField, error]
func (r DynamicRow) Map() (map[string]any, error)
func (r DynamicRow) Clone() DynamicRow
```

Named dynamic binding uses `cql.Params[[]cql.ValueField]` accessors or
`cql.NamedDynamicParams`, which maps unique input names to server marker order;
repeated server markers reuse one input field, and duplicate or unused input
names are rejected.
cql.DynamicRows compiles column name lookup once per result shape. At/Get use a
single lazily built physical-cell offset index per current row for repeated
random access, without eagerly decoding values; there is no whole-row rescan
for each access. Its descriptors remain owned by that row/page and cannot alias
scratch reused by later rows. Dynamic aggregate variants must match the actual
outer type, including list versus set versus vector, and a UDT's identity.
Dynamic malformed scalars are
rejected with the same rules as typed codecs; no implicit universal Empty
fallback.

## Package-level functions of gocql

Package-level functions exist only where a method cannot express them. Go 1.27
methods may declare their own type parameters, so the generic operations are
methods on the type that owns them (`Session.Prepare`, `Session.PrepareStream`,
`Batch.RunConditional`, `Session.Unprepared*`, `Prepared.Worker`,
`PreparedStream.Worker`). Settings that only refine a builder are methods of
the builder, not values made by a function: pool size and a fixed TLS
configuration are `Builder` methods. Client routes are plain
`config.ClientRoute{ConnectionID, Hostname}` records passed together to
`WithClientRoutes(routes...)`, so a hostname override belongs to its route and
one call replaces the whole setting; `Build` rejects an empty or repeated
connection ID. Routed
connections dial the route's `tls_port` exactly when TLS is configured.

The root package has one function, `Connect(context.Context, config.Config)
(*Session, error)`, which opens a session of the config's dialect. It
cannot be a method of `config.Config`: package `config` cannot import the
`Session` it would return. Every other constructor lives in the package that
owns its type:

| Function | Purpose |
|---|---|
| `config.New(dialect config.Dialect, contactPoints ...string) *config.Builder` | starts a configuration for a dialect |
| `config.NewTLSFileSource(*tls.Config, config.TLSFiles, time.Duration) (*config.TLSFileSource, error)` | a TLS configuration reloaded from files, checked at most once an interval |
| `config.LoadTLSFiles(*tls.Config, config.TLSFiles) (*tls.Config, error)` | a TLS configuration loaded from files once, for `WithTLS` |
| `cql.ParsePageState(string) (cql.PageState, error)` | a state from a `PageState.Cursor` cursor, start and completion included; `PageState` fields are private |

The zero `cql.PageState` is the start state; the root package exports
`var StopIteration` (see below).

## Statements, preparation, queries and execution

A session speaks one dialect, the database and native protocol version passed
to `config.New` as a value; it is not a type parameter, so every session has the
type `*Session`. The caller chooses it; the driver negotiates no protocol
version. Connect fails with `cqlerr.ServerMismatchError` when the cluster does
not speak that version or is not that database; `Build` rejects the zero
Dialect and settings the dialect does not support. API only one dialect
supports at execution time returns an error on a session of another dialect,
before anything is sent. See docs/source/server-differences.md.

```go
// package config
type Dialect uint8
const (
    ScyllaV4    Dialect = iota + 1 // ScyllaDB, native protocol 4
    CassandraV4                    // Apache Cassandra, native protocol 4
    CassandraV5                    // Apache Cassandra 4.0+, native protocol 5
)
func (Dialect) String() string
func New(dialect Dialect, contactPoints ...string) *Builder
type Compression uint8 // NoCompression (zero), LZ4Compression, SnappyCompression; String, MarshalText, UnmarshalText
func ParseCompression(string) (Compression, error)
func (*Builder) WithCompression(Compression) *Builder

// package gocql
type Session struct { /* opaque */ }
func Connect(context.Context, config.Config) (*Session, error)
func (s *Session) Dialect() config.Dialect
func (s *Session) ID() cql.UUID
```

Prepared statements and compiled plans are immutable and shareable. Each
goroutine creates a Worker; it permits one active execution and owns all
captured parameters through retries, pages, accepted writes and callbacks.

```go
// package gocql
func (s *Session) Prepare[P, R any](context.Context, cql.Statement[P, R]) (*Prepared[P, R], error) // any eligible host, in the session's keyspace; qualify table names for another
func (p *Prepared[P, R]) BindMarkers() cql.Columns
func (p *Prepared[P, R]) Columns() cql.Columns // the result metadata last adopted for the statement
func (p *Prepared[P, R]) Statement() cql.Statement[P, R] // a copy of the statement prepared
func (p *Prepared[P, R]) Info() PreparedInfo
type PreparedInfo struct {
    Keyspace, Table string
    PartitionKeyIndexes []int
    StatementKind cql.StatementKind
}

// One-shot calls, safe for concurrent use; each ends in a required execopt.CompiledOptions (execopt.Defaults for none).
func (p *Prepared[P, R]) Exec(context.Context, P, execopt.CompiledOptions) (Result, error) // rejects result columns (any SELECT) before sending
func (p *Prepared[P, R]) Apply(context.Context, P, execopt.CompiledOptions) (applied bool, Result, error) // conditional only
func (p *Prepared[P, R]) One(context.Context, P, *R, execopt.CompiledOptions) (bool, Result, error) // nil dst rejected on a conditional statement
func (p *Prepared[P, R]) Each(context.Context, P, *R, func(*R) error, execopt.CompiledOptions) (Result, error)
func (p *Prepared[P, R]) All(context.Context, P, *R, execopt.CompiledOptions) iter.Seq2[*R, error]
func (p *Prepared[P, R]) Run(context.Context, P, execopt.CompiledOptions) (Rows[R], error)                // holds a pooled query until closed
func (p *Prepared[P, R]) RunPage(context.Context, P, cql.PageState, execopt.CompiledOptions) (Page[R], error) // one page of the options' PageSize, up to cql.Unpaged
func (p *Prepared[P, R]) RunFrom(context.Context, P, cql.PageState, execopt.CompiledOptions) (Rows[R], error) // Run from a saved state, with prefetch
func (p *Prepared[P, R]) ReadPage(context.Context, P, cql.PageState, execopt.CompiledOptions) ([]R, cql.PageState, Result, error) // up to the options' PageSize owned rows across short pages
func (p *Prepared[P, R]) Pages(context.Context, P, cql.PageState, execopt.CompiledOptions) iter.Seq2[Page[R], error] // RunPage loop with prefetch
func (p *Prepared[P, R]) Routing(P, execopt.CompiledOptions) (routing.Info, error)
func (p *Prepared[P, R]) Plan(P, execopt.CompiledOptions) ([]metadata.Route, error) // routing.RoutesFor of Routing under the call's, view's or session's policy
func (p *Prepared[P, R]) With(execopt.Options) *Prepared[P, R] // a view with its own defaults, compiled on p's session (error via Err), sharing the preparation and pool; call options are laid over them field by field
func (p *Prepared[P, R]) Err() error // the cql.ValidationError every call of a view whose defaults cannot run fails with, or nil

// Worker-owned reusable executions.
func (p *Prepared[P, R]) Worker() (*Worker[P, R], error) // the view's defaults: p.With(o).Worker()
func (s *Session) UnpreparedCommand(context.Context, string, execopt.CompiledOptions) (Result, error) // UnpreparedExec of cql.Write(text, cql.NoParams)
func (s *Session) UnpreparedExec[P any](context.Context, cql.Statement[P, cql.EmptyRow], P, execopt.CompiledOptions) (Result, error)
func (s *Session) UnpreparedOne[P, R any](context.Context, cql.Statement[P, R], P, *R, execopt.CompiledOptions) (bool, Result, error)
func (s *Session) UnpreparedEach[P, R any](context.Context, cql.Statement[P, R], P, *R, func(*R) error, execopt.CompiledOptions) (Result, error)
func (s *Session) UnpreparedAll[P, R any](context.Context, cql.Statement[P, R], P, *R, execopt.CompiledOptions) iter.Seq2[*R, error]
func (s *Session) UnpreparedApply[P, R any](context.Context, cql.Statement[P, R], P, execopt.CompiledOptions) (applied bool, Result, error)
func (w *Worker[P, R]) Exec(context.Context, P) (Result, error)
func (w *Worker[P, R]) Each(context.Context, P, *R, func(*R) error) (Result, error)
func (w *Worker[P, R]) One(context.Context, P, *R) (bool, Result, error)
func (w *Worker[P, R]) Apply(context.Context, P) (applied bool, Result, error)
func (w *Worker[P, R]) All(context.Context, P, *R) iter.Seq2[*R, error]
func (w *Worker[P, R]) Run(context.Context, P) (Rows[R], error)
func (w *Worker[P, R]) RunPage(context.Context, P, cql.PageState) (Page[R], error) // one page of the worker's resolved PageSize, up to cql.Unpaged
func (w *Worker[P, R]) Close() error                 // stop at once; returns nil
func (w *Worker[P, R]) Wait(context.Context) error   // join the drain

// A batch sends itself on the session of its members; an empty batch is rejected.
func (b *Batch) Exec(context.Context, execopt.CompiledOptions) (Result, error)          // sends b.Kind; PageSize and Prefetch ignored
func (b *Batch) Apply(context.Context, execopt.CompiledOptions) (bool, Result, error)
func (b *Batch) RunConditional[X any](context.Context, cql.RowDecoder[cql.CASRow[X]], execopt.CompiledOptions) (CASBatchRows[X], error) // cql.CASApplied: [applied] alone
```

A view made by Prepared.With keeps its execopt.CompiledOptions as defaults, and
the options a call passes are laid over them field by field, as options are
laid over the session's defaults: the order, lowest first, is the session's
defaults, the view's fields, then the call's. Observers join, view first; a set
Target replaces the view's as a unit. The combination is compiled once and cached in a
few atomic slots on the view, keyed by the call's compiled options, so a warm
call allocates nothing, also when one set of options is shared by many views.
With on a view lays its options over the view's defaults the same way; With
on the Prepared that Session.Prepare returned replaces them. A view whose execopt.Options.SpeculationPolicy names
a policy for a statement that cannot speculate (conditional, or not
idempotent by the view's options, the statement and the session's defaults) fails every
call, its Worker included, with a cql.ValidationError before sending;
speculation from the session's defaults is reported per call in
Result.SpeculationSkipped. Prepared.Apply and Worker.Apply run a
conditional statement and report its [applied] column through cql.CASApplied,
whatever R is; One with a nil dst on a conditional statement is rejected
before sending, since the row always exists. The default idempotence (config.Builder.WithDefaultIdempotence) does not
mark a conditional request (a SERIAL read included) or a counter write.

Prepared.Exec, One, Each and All run on queries the prepared statement keeps in
a lock-free pool, so they allocate no per-call execution state. Prepared.Run and
RunPage return a handle that holds a pooled query until it is closed: the
session registers that query while the handle is open, so Session.Close stops
the handle, and a handle dropped without Close releases its query once the
garbage collector finds it. A Worker skips the pool hand-off (about
2 to 4 percent of client CPU at 64 workers on the loopback benchmark) and
resolves its execopt.CompiledOptions once; it keeps the same calls for workers that run one
statement repeatedly.

All is the range-over-func form of Each: it yields dst for every row across
all pages, valid until the next iteration, then any error once as (nil, err);
breaking out of the loop releases the execution. All, Each and One, and their
Unprepared forms, accept a nil dst: each row is then decoded into a new R the
caller may keep, and One only reports whether a row exists. It returns no Result. RunPage
takes the page size as an argument rather than an option, so a paginated
endpoint can take it from each request without compiling options: zero uses
the resolved page size and cql.Unpaged requests the whole result. Both forms report results the same way. One detaches borrowed fields before
releasing the response, preserving already-owned built-in destination buffers.
Each lends borrowed fields only during its callback. Custom row/value decoders
fall back to their recursive Clone contract when One detaches results.
Session.UnpreparedExec, UnpreparedOne, UnpreparedEach, UnpreparedAll and UnpreparedApply provide occasional typed
CQL text execution without a caller-owned query, and Batch.AddUnprepared
appends an unprepared statement to a batch. They take at most one
execopt.CompiledOptions, used as compiled. Their cleanup stops admission
on every return and keeps any remaining drain registered with the session.

Input is copied during execution admission,
including custom codec borrowed spans. Encoding records cell boundaries and
computes routing from the same owned bytes; encoders are not called again for
routing, retries, reprepare or paging. The Unprepared calls take parameter
Columns from Statement.BindMarkers. A statement with parameters (P other than
EmptyParams) and no BindMarkers fails with a ValidationError before it is
sent, except with cql.DynamicParams, whose markers take the values' types,
and a positional typed mapping (OneParam, OneParamOf, Params of ParamAt
fields, ParamsOf with ByPosition), whose markers take the default CQL type of each Go type (string
text, int32 int, int64 bigint, UUID uuid, time.Time timestamp, ...). A
mapping by name (Param, ParamsOf without ByPosition) without BindMarkers sends a QUERY with the
names-for-values flag: one value per field, in field order, named after the
field and typed by the same Go-type defaults, which the server binds to the
marker of that name, a ? marker's column or a :x marker's x. A BATCH cannot
name its values, so Batch.AddUnprepared still needs BindMarkers for it, as
does a Go type without a default. Worker options are captured at construction, including owned
custom payload bytes; the session's defaults are loaded per execution, and
never change an active execution's retry or continuation options.

A worker call while a Rows, Page or RowStream of the worker is open, or while another
goroutine's call runs, returns cqlerr.ErrBusy. Cancellation may return while accepted
transport writes or callbacks still drain; the worker's next execution waits for
that drain within its own context instead of returning ErrBusy.
Batch.Add uses storage of its own and works during a worker's drain. Close() stops
the worker, cancels a running call (which returns an error matching
context.Canceled), stops an open handle with cqlerr.ErrClosed, and returns at once; Wait(ctx) joins the drain, returning ctx.Err() when ctx ends
first, and Session.Close joins the rest. The session refers to an open worker
weakly: a worker dropped without Close is closed by a garbage-collector cleanup,
and a session logging at Debug logs where it was created. Cursor handles capture their execution
generation; stale handles cannot advance, close or modify another execution.
Rows is a value handle over iterator storage that a Worker keeps and
reuses for its next execution. A stale Rows reports no rows, Err returns
cqlerr.ErrStaleRows and Close does nothing; the zero Rows has no rows. Rows is not
safe for concurrent use.
Close is idempotent. Close a cursor on early termination before reusing its
worker. Session
shutdown stops all workers before joining their transport/callback drains.

Prepare performs schema-scoped dependency validation and keeps per-host IDs,
LRU eviction independence, codec validation, conditional classification and
routing contracts. The statement kind is inferred from Rows and the CQL;
server-confirmed conditional metadata takes precedence. Unknown statements disable speculation.
SERIAL/LOCAL_SERIAL execution is conditional. Routing uses captured parameters
and the currently selected metadata snapshot, preserving token distribution,
strict shard targeting and tablet feedback.

On reprepare, validate bind metadata against the encoded schema, not merely
marker count. Incompatible type/order/identity yields `cqlerr.SchemaChangedError`
before resend; the application explicitly prepares and binds again. Routing
schema compatibility includes partition-key index order, effective table
identity, selected partitioner and conditional classification, in addition to
parameter types/order/identity. A change to any of these requires a new explicit
prepare/query and fails the old query execution with SchemaChangedError before resend.
Compatible metadata may update per-host prepared IDs without re-encoding or
mutating the query's canonical routing inputs. Actual result metadata always
selects a compatible CompiledRow before rows are exposed, including empty pages.
Reuse the immutable plan when the exact validated result entry is unchanged;
compile only on first use or a changed result shape. A new entry with the same
shape may reuse a plan after structural equality is established once. Plan reuse
is scoped to this handle's RowDecoder, never just CQL or a type fingerprint;
different application decoders cannot share an unchecked plan. Changed or
NO_METADATA responses still pass the generation/ID fences below. Pages retain
their selected plan independently of later cache replacement.
Cached NO_METADATA requires a matching generation, column count and negotiated
ID; otherwise obtain valid metadata or return a protocol error. Atomic
generation/CAS updates prevent a stale response from overwriting newer local
publications. Each attempt captures an immutable result entry and its local
revision plus schema epoch. Publication compares that exact entry/revision and
epoch; on CAS failure it never retries the stale publication against a freshly
loaded entry. A losing response still decodes with its matching retained or
response-supplied metadata. Prepared IDs and result metadata IDs are opaque
equality tokens, not ordered server schema versions. These fences prevent local
stale-update races; conflicting remote observations require a typed metadata
refresh and cannot be represented as proven global schema chronology. Conflict
reconciliation is bounded: it coalesces at most 64 distinct pending keyspaces and queries a known statement's
relevant keyspace through the typed schema path. Required internal validation
can run when optional schema metadata is disabled or filtered, but publication
continues to honor that mode/filter; it does not expose unrelated schema.
Only an unknown statement scope requires full internal enumeration under the
existing metadata limits. Queue exhaustion returns a ProtocolError with stage
"prepared schema reconciliation" through the logical operation. Earlier delivered
matching pages remain valid. Unscheduled/failed conflicts stay dirty, so later
calls can retry and scheduled failures are retried without broadening scope.
No unsafe cache-metadata opt-in bypasses these rules.

## Rows, pages, leases and conditional results

```go
type Rows[R any] struct { /* value handle: iterator storage + generation */ }
func (r Rows[R]) NextInto(dst *R) bool
func (r Rows[R]) All(dst *R) iter.Seq2[*R, error] // closes the rows when the loop ends
func (r Rows[R]) Err() error
func (r Rows[R]) Close() error
func (r Rows[R]) Retain() (*PageLease, error)
func (r Rows[R]) CloneRow() (R, error)
func (r Rows[R]) Result() Result
func (r Rows[R]) PageStart() cql.PageState // state at the start of the page being read; valid after an error; a failed call's input state
func (r Rows[R]) Columns() cql.Columns

type Page[R any] struct { /* value handle: exactly one response page, never reused */ }
func (p Page[R]) NextInto(dst *R) bool
func (p Page[R]) All(dst *R) iter.Seq2[*R, error] // closes the page; State stays readable
func (p Page[R]) Err() error
func (p Page[R]) Close() error
func (p Page[R]) Retain() (*PageLease, error)
func (p Page[R]) CloneRow() (R, error)
func (p Page[R]) State() cql.PageState // after the whole page, read or not; a failed RunPage's input state
func (p Page[R]) Remaining() int       // rows not yet read; kept after Close
func (p Page[R]) Result() Result
func (p Page[R]) Columns() cql.Columns

type PageLease struct { /* stable shared reference to receive storage */ }
func (l *PageLease) Close() error // returns nil

// package cql
type PageState struct { /* start / more / complete, opaque owned token */ }
func ParsePageState(string) (PageState, error) // decodes Cursor; empty is the start
func (p PageState) Cursor() string // unpadded URL-safe base64: empty for the start; else kind byte, then a continuation's token
func (p PageState) NextCursor() string // Cursor, or "" unless More
func (p PageState) SealedCursor(key []byte, bind ...[]byte) string // HMAC-SHA256-sealed cursor
func (p PageState) NextSealedCursor(key []byte, bind ...[]byte) string // SealedCursor, or "" unless More
func OpenPageState(key []byte, cursor string, bind ...[]byte) (PageState, error) // verifies SealedCursor
func (p PageState) More() bool
func (p PageState) Complete() bool
func (p PageState) IsZero() bool
func (p PageState) Equal(PageState) bool // kind and token
func (p PageState) Format(fmt.State, rune)            // every verb prints start, complete or more(<n> bytes), never the token
func (p PageState) LogValue() slog.Value              // the Format form
// No MarshalText/MarshalBinary: encoding/json cannot write the token by itself.

// package cql
type CASRow[R any] struct { Applied bool; Previous Option[R] }
func CASRows[R any](RowDecoder[R]) RowDecoder[CASRow[R]] // a nil decoder skips the previous row
var CASApplied RowDecoder[CASRow[EmptyRow]]           // CASRows[EmptyRow](nil)
```

NextInto is the row iterator; All on Rows, Page and CASBatchRows ranges over
it, decoding into dst (a new R per row when dst is nil), and yields the
handle's error once. Cursor and SealedCursor of PageState encode the whole state,
start and completion included, so a cursor round-trips through text. Views it decodes into the destination
remain valid until the **next** NextInto call or Close, whichever comes first. Retain pins the
current physical page before advancing; its owner has stable identity independent
of pooled parsers.
All views from that page remain valid until that lease closes. CloneRow detaches
the row the last NextInto decoded, using RowDecoder.Clone. Copying a Go row struct does not detach it.
Access through a released view reports cql.ErrReleased where a method returns error;
methods without error results panic with cql.ErrReleased rather than reading
recycled storage. Len/type metadata remain inspectable. Do not concurrently use
a view while closing its last lease. Retained leases are independent of
Session.Close.

### Caller-supplied result destinations

This section decodes from received page storage. Decoding into final caller
storage as rows arrive uses the separate streaming API described under
"Streaming receive into final caller storage"; this NextInto contract is the
buffered path. Applications define the row representation and may provide a
reusable instance for decoding:

```go
type UserView struct {
    ID int32
    Name cql.Text
    Payload cql.Bytes
}

var user UserView
for rows.NextInto(&user) {
    consume(user) // Text and Bytes reference the leased receive storage
}
if err := rows.Err(); err != nil {
    return err
}
```

NextInto advances exactly one logical row, applying framing, plan selection,
metadata validation and automatic (Rows) or explicit (Page) paging rules.
CompiledRow.DecodeInto fills dst directly. The driver does not first
decode a complete temporary row, copy payloads, flatten split cells, or discover
fields through reflection. Text, Bytes and borrowed collection elements preserve
the original immutable receive/decompression backing and its page lease identity.
Fixed-width Go fields hold decoded values; compression/TLS transformations
retain their separately documented cost and ownership boundaries. Neither a Go
string nor an owned byte slice is implicitly materialized.

Every successful call replaces dst, including resetting fields not populated by
the declared decoder. On false, any non-nil dst is set to its zero value, whether
the cause is exhaustion, closure, cancellation, metadata/framing failure or a
codec error, unless the decoder preserves its destination (cql.ReuseBuffers, a
cql.RowWithReset reset), which keeps the last row. Each and All of a statement
or worker follow the same rule when their rows run out or fail; a callback or
loop that stops early leaves the row it stopped at, whose borrowed views have
expired. A RowStream never clears dst: its rows own their storage. Partially decoded rows are never published as successful. The first
error is terminal and available through Err; exhaustion alone is not an error.
On an active iterator, nil dst produces terminal ValidationError before consuming
a row or performing paging I/O. A terminal iterator stays terminal and preserves
its existing error. A failed call does not promise rollback of cursor progress.

Every NextInto call advances. After successful NextInto, CloneRow detaches the
current contents of *dst with the selected CompiledRow.
The iterator may retain that destination pointer only until the next advance or
Close; no shared plan, prefetch worker or other background task may retain or
write it. Caller changes to the current destination are reflected by CloneRow.
Advancing with a different destination or closing the iterator must not modify
the earlier destination, although its borrowed views still expire under the
advance/Close rule. Iteration and access/mutation of its current destination
are not concurrent operations; independent iterators may share compiled plans,
but require separate destination storage.

Retain after successful NextInto pins the current page; it does not pin the Go destination or preserve fields overwritten on reuse. To keep
a borrowed row while reusing dst, copy its view descriptors into another value
and retain the page before advancing, then close that lease after use. Use CloneRow
instead for fully detached data. Simply storing dst or copying its Go struct
without a page lease does not extend buffer lifetime.

### Paging and conditional results

Rows owns one current page and at most the configured bounded prefetch; Each and
All prefetch the same way, one page in flight. NextInto
consumes empty pages with continuations, propagates the first error terminally,
and never loses an error behind partial results. Context governs the entire
pager lifetime; a separate configured per-page timeout may shorten it. Repeated
continuation states are compared against every previously returned continuation
in that automatic pager, including empty tokens: A → B → A therefore returns
cqlerr.ErrPagingNoProgress before another fetch of A. Token equality checks full bytes;
a hash alone is insufficient. Use a hash-indexed history with full-byte collision
checks, giving expected O(token bytes) insertion/lookup rather than scanning all
prior states on every page. Retain one immutable owned token representation for
history, next-page sending and PageState. Count the history entry/index storage under the count
budget and token bytes under the byte budget.
Retained history is bounded by config.Limits.MaxPagingStates (default
65,536) and Limits.MaxPagingStateBytes (default 16 MiB), set by WithLimits;
exhausting either returns terminal cqlerr.ErrPagingStateLimit before storing/fetching
the next state. Both budgets must be positive. Manual RunPage keeps no
cross-call history. RunPage returns an empty page and its continuation as-is;
ReadPage fills it, keeping a history across its fetches, and Pages keeps one
across the pages it yields.
PageState distinguishes an absent start token, present empty continuation, and
completion. State remains available after page closure. The raw server token
is not exported, because it alone cannot tell start from completion; the
Cursor and SealedCursor forms and ParsePageState and OpenPageState carry the whole state. The
zero PageState, cql.PageState{}, means start; use More/Complete to distinguish
the others. A continuation with zero token bytes still has More()==true.
PageState.Cursor() is the unpadded URL-safe base64 form; ParsePageState reads
it back, completion included. Passing a complete state to RunPage returns an
empty page whose State is complete, before admission/I/O. The page size cql.Unpaged (math.MaxInt32) resolves to
a request without a page size and rejects an explicit nonzero prefetch. Exec of a
prepared statement whose PREPARE metadata has result columns, or of an unprepared
SELECT, fails before sending at any consistency; otherwise Exec drains and
closes all rows and fails if result columns exist; conditional writes use
CASRows and consume every row, including multi-row conditional batches. CASRows
handles an applied-only response and checked previous-value metadata; Previous
is absent only if no previous columns were returned.

## Streaming receive into final caller storage

Queries are page-buffered by default and use shared multiplexed connections.
Memory scales with concurrent response pages, bounded by frame/decompression
limits. Streaming codecs still write seeded caller destinations. Set
execopt.StreamOptions.Incremental for explicit bounded receive; the exclusive-connection,
raw receive, transform, read-ahead and working-storage clauses below describe
that explicit mode. The execopt.IncrementalLimits receive budgets are held by
StreamOptions.Incremental, so only an incremental stream has them; DiscardBytes
and MaxGrowBytes apply to both modes.
All framing, malformed-value, cancellation and decoder checks remain mandatory
in both modes. Incremental native read-ahead is bounded by its configured limit
and 4 KiB. Shared connections retain an 8 KiB reader, transferred without losing
unread bytes at a checked frame/unit boundary and restored before shared reads.
The user-facing description is docs/source/statements/streaming.md.

```go
// Streaming is always prepared: Session.PrepareStream, then PreparedStream.Worker.
func (s *Session) PrepareStream[P, R any](context.Context, cql.StreamStatement[P, R]) (*PreparedStream[P, R], error)
func (p *PreparedStream[P, R]) BindMarkers() cql.Columns
func (p *PreparedStream[P, R]) Columns() cql.Columns // the result metadata last adopted for the statement
func (p *PreparedStream[P, R]) Statement() cql.StreamStatement[P, R] // a copy of the statement prepared
func (p *PreparedStream[P, R]) Info() PreparedInfo
func (p *PreparedStream[P, R]) Worker(execopt.StreamOptions) (*StreamWorker[P, R], error) // the zero StreamOptions buffers one page
func (p *PreparedStream[P, R]) With(execopt.Options) *PreparedStream[P, R] // a view whose workers use these overrides, compiled on p's session (error via Err)
func (p *PreparedStream[P, R]) Err() error // the cql.ValidationError Worker of a view fails with, or nil
func (p *PreparedStream[P, R]) Routing(P, execopt.CompiledOptions) (routing.Info, error) // as Prepared.Routing, over the view's defaults
func (p *PreparedStream[P, R]) Plan(P, execopt.CompiledOptions) ([]metadata.Route, error) // as Prepared.Plan
func (w *StreamWorker[P, R]) Run(context.Context, P) (*RowStream[R], error)
func (w *StreamWorker[P, R]) Close() error // returns nil
func (w *StreamWorker[P, R]) Wait(context.Context) error
type RowStream[R any] struct { /* exclusive pull receiver, automatic paging */ }
func (s *RowStream[R]) NextInto(*R) bool // false leaves dst: its rows own their storage; nil dst is a ValidationError
func (s *RowStream[R]) All(*R) iter.Seq2[*R, error] // closes the stream when the loop ends; nil dst decodes into one new R
func (s *RowStream[R]) Err() error
func (s *RowStream[R]) Close() error
func (s *RowStream[R]) Columns() cql.Columns
func (s *RowStream[R]) Result() Result // FetchedRows counts the rows of every received page
func (s *RowStream[R]) OutputStarted() bool // a row reached caller storage

// package execopt
type StreamOptions struct { // overrides come from PreparedStream.With
    Incremental IncrementalLimits // Enabled: incremental, IncrementalLimits{Enabled: true} takes the defaults; zero: buffered
    DiscardBytes int
    MaxGrowBytes cql.Option[int] // per-row growth beyond []byte/slice capacity; unset 1 MiB, Some(0) none
}
type IncrementalLimits struct { // zero: off; with Enabled, a zero field takes its default
    Enabled bool
    MaxMetadataBytes, ReadAheadBytes, MaxTransformBytes int
}

// package cql: the streaming plans carry a Stream prefix.
type StreamStatement[P, R any] struct { // fields in Statement's order
    CQL string
    Params ParamEncoder[P]     // nil when P is EmptyParams
    Rows StreamRowDecoder[R]   // must not be nil
    Idempotent bool
    // unexported: whether StreamSelect built it
}
func StreamSelect[P, R any](text string, params ParamEncoder[P], rows StreamRowDecoder[R]) StreamStatement[P, R] // Idempotent; PrepareStream rejects a non-SELECT
func NewStreamStatement[P, R any](text string, params ParamEncoder[P], rows StreamRowDecoder[R]) StreamStatement[P, R] // not Idempotent
func (StreamStatement[P, R]) WithIdempotent(bool) StreamStatement[P, R]
type StreamRowDecoder[R any] interface {
    Compile(Columns) (CompiledStreamRow[R], error)
    Reset(*R) // no columns are needed; StreamTuple and StreamUDT reset an unset record field with it
}
type CompiledStreamRow[R any] interface {
    Reset(*R)
    DecodeInto(*StreamRowReader, *R) error
}
type StreamDecoder[T any] interface {
    Compile(DataType) (CompiledStreamValue[T], error)
    Reset(*T) // no server DataType is needed
}
type CompiledStreamValue[T any] interface {
    Reset(*T)
    DecodeInto(*StreamValueReader, *T) error
}
type StreamColumnField[R any] interface { /* immutable checked field declaration */ }
func StreamColumn[R, V any](string, StreamDecoder[V], func(*R) *V) StreamColumnField[R]
func StreamColumnAt[R, V any](int, StreamDecoder[V], func(*R) *V) StreamColumnField[R]
func StreamSkipColumn[R any](string) StreamColumnField[R]
func StreamRowWithReset[R any](reset func(*R), fields ...StreamColumnField[R]) StreamRowDecoder[R] // reset may be nil
func StreamRow[R any](fields ...StreamColumnField[R]) StreamRowDecoder[R] // StreamRowWithReset(nil, fields...)
func StreamOneColumn[T any](StreamDecoder[T]) StreamRowDecoder[T]
func StreamRowOf[R any](...StructOption) StreamRowDecoder[R] // errors at Compile; field decoders derived recursively, as CodecOf derives codecs;
// `stream=X` names StreamX; without it `codec=` stands for the same decoder (SetCodec for Set, StringCodec for String), any other codec= fails
func WithStreamDecoder[V any](StreamDecoder[V]) StructOption

// Readers are scoped mutable limited readers, never retained-byte views.
type StreamRowReader struct { /* checked count and column cursor */ }
func (r *StreamRowReader) ReadColumn[T any](CompiledStreamValue[T], *T) error
func (r *StreamRowReader) Context() context.Context
func (r *StreamRowReader) SkipColumn() error
// The driver checks that every column was read or skipped after DecodeInto.

type StreamValueReader struct { /* checked type/state and exact body boundary */ }
func (r *StreamValueReader) Context() context.Context
func (r *StreamValueReader) Type() DataType
func (r *StreamValueReader) State() CellState
func (r *StreamValueReader) Remaining() int
func (r *StreamValueReader) Read([]byte) (int, error)
func (r *StreamValueReader) Uint8() (uint8, error)
func (r *StreamValueReader) Uint16() (uint16, error)
func (r *StreamValueReader) Uint32() (uint32, error)
func (r *StreamValueReader) Uint64() (uint64, error)
func (r *StreamValueReader) Child(DataType, func(*StreamValueReader) error) error
func (r *StreamValueReader) Skip() error
func (r *StreamValueReader) RequireEnd() error

var StreamBool StreamDecoder[bool]
var StreamInt8 StreamDecoder[int8]
var StreamInt16 StreamDecoder[int16]   // widens tinyint
var StreamInt32 StreamDecoder[int32]   // widens smallint and tinyint
var StreamInt64 StreamDecoder[int64]   // bigint, counter; widens the narrower integers
var StreamInt StreamDecoder[int]       // as StreamInt64, into int, as IntCodec
var StreamFloat32 StreamDecoder[float32]
var StreamFloat64 StreamDecoder[float64] // widens float
var StreamDate StreamDecoder[Date]
var StreamTimeOfDay StreamDecoder[TimeOfDay]
var StreamTimestamp StreamDecoder[Timestamp]
var StreamDuration StreamDecoder[Duration]
var StreamUUID StreamDecoder[UUID] // uuid and timeuuid
var StreamTimeUUID StreamDecoder[TimeUUID]
var StreamAddr StreamDecoder[netip.Addr]
var StreamTextBytes StreamDecoder[[]byte] // text and ascii; incremental UTF-8 or ASCII check
var StreamByteSlice StreamDecoder[[]byte]
var StreamVarintBytes StreamDecoder[[]byte] // exact signed two's-complement bytes
// Decimal's unscaled bytes have the same caller-capacity rule.
type DecimalParts struct { Scale int32; Unscaled []byte }
var StreamDecimalParts StreamDecoder[DecimalParts]
// Allocating decoders: each value is newly allocated, never reusing a buffer.
var StreamString StreamDecoder[string]
var StreamTimestampTime StreamDecoder[time.Time]
var StreamTimeDuration StreamDecoder[time.Duration]
var StreamDecimal StreamDecoder[Decimal]
func StreamPointer[T any](StreamDecoder[T]) StreamDecoder[*T]
func StreamMap[K comparable, V any](StreamDecoder[K], StreamDecoder[V]) StreamDecoder[map[K]V]
func StreamNullable[T any](StreamDecoder[T]) StreamDecoder[Nullable[T]]
func StreamMaybeEmpty[T any](StreamDecoder[T]) StreamDecoder[MaybeEmpty[T]]
func StreamSlice[T any](StreamDecoder[T]) StreamDecoder[[]T] // list, set or vector, per the column
func StreamList[T any](StreamDecoder[T]) StreamDecoder[[]T]
func StreamSet[T any](StreamDecoder[T]) StreamDecoder[[]T]
func StreamMapEntries[K, V any](StreamDecoder[K], StreamDecoder[V]) StreamDecoder[[]Entry[K, V]]
func StreamVector[T any](StreamDecoder[T]) StreamDecoder[[]T]
func StreamTuple[R any](StreamRowDecoder[R]) StreamDecoder[R]
func StreamUDT[R any](StreamRowDecoder[R], ...StructOption) StreamDecoder[R]
func StreamScalar[T any](kinds []Kind, decode func(r *StreamValueReader, dst *T) error) StreamDecoder[T] // kind check at Compile; NULL fails with ErrNull; Reset zeroes
// Explicit final encoded storage for dynamic/custom representations.
type StreamCell struct { Type DataType; State CellState; Bytes []byte }
var StreamEncoded StreamDecoder[StreamCell]

// package cqlerr
type StreamCapabilityError struct { Protocol int; Compression string; Reason string } // Compression: "none", "lz4" or "snappy"
type StreamCapacityError struct { Required, Available, ElementBytes, BudgetBytes, UsedBytes int64 } // in a CodecError naming the column; Required/Available count elements; BudgetBytes is MaxGrowBytes, UsedBytes what the row had spent
func (e *StreamCapabilityError) Error() string
func (e *StreamCapacityError) Error() string
```

cql.StreamColumnField[R] is opaque, as for ColumnField[R]. Unmapped physical columns
are skipped with recursive structural/type validation; no ignore field is
needed in cql.StreamRowWithReset.
Compile validates actual metadata recursively, including children of null and
empty values, and returns immutable plans safe for independent cursors. Plans
capture neither readers nor destinations. Scalar rules match the buffered
codecs, including exact widths, UTF-8/ASCII, numeric ranges, null/unset and
logical Empty. cql.StreamMaybeEmpty accepts exactly the types accepted by MaybeEmptyCodec.
No adapter may run an arbitrary buffered Decoder by accumulating its input.
cql.StreamEncoded explicitly writes the entire encoded body into caller storage,
then exposes that caller-owned representation; nested framing/type validation
runs incrementally and does not allocate a complete cell in driver storage.

A streaming execution uses the same parameter encoding, routing, per-host
prepared IDs, metadata revisions and Close/Wait admission as a buffered Worker.
Actual streaming response metadata selects this worker's cql.CompiledStreamRow; cache
reuse is scoped to this decoder and exact metadata. Applications using both modes prepare the statement twice: Session.Prepare with
an ordinary typed decoder, and Session.PrepareStream with a cql.StreamRowWithReset decoder.
Session.PrepareStream takes cql.StreamStatement[P,R] (CQL, Params, Rows as a
cql.StreamRowDecoder, Kind, Idempotent) and returns an immutable PreparedStream[P,R]. Its
Worker(execopt.StreamOptions) creates a worker-owned StreamWorker. Preparation validates
the streaming plan against available metadata, deferring only absent conditional
result metadata. No buffered decoder is needed. Worker-local caches revalidate
actual changed result metadata without changing the shared preparation.

StreamWorker execution installs the stream receiver before sending and returns after checked
response headers/metadata and bounded integrity staging, without waiting for the
complete page. It does not consume row payload waiting for an application
destination. NextInto reads one row into that destination and performs automatic
paging on demand, including empty-page progress checks. RowStream has no
CloneRow or Retain: output already belongs to the caller and no PageLease is needed.
Columns returns current-page checked metadata. Result and Progress counters are cumulative;
Result's warnings and custom payload describe only the latest
page/attempt, bounded by MaxMetadataBytes, rather than accumulating per-page
payloads forever; its CQL trace IDs accumulate across pages and attempts. OutputStarted becomes true before the first decoder operation
that can modify a destination, including Reset; it never becomes false again.
Result().FetchedRows adds each checked page's row count, so it can exceed the rows NextInto delivered. Pages counts checked
response pages, including empty pages. Errors retain this information through
Result and Progress even when a StreamWorker has already returned a cursor. An error before cursor
construction returns normally through the StreamWorker Run method's error result.

Reset is called on a non-nil destination before each active NextInto attempt;
terminal/exhausted calls return false without touching it. Built-in value Reset
clears logical values while preserving byte/element slice capacity and nested
storage. cql.StreamRowWithReset calls its application reset callback, when not nil, for
unmapped Go state, then resets mapped fields through child plans. Like RowWithReset,
it requires a field for every column and a column for every field;
SkipColumn skips a column. The callback must
preserve mapped storage. A custom plan has the same explicit responsibility;
there is no promise to zero an arbitrary R while preserving its unknown storage.
An application UDT field absent from database metadata has no DataType with
which to compile its value plan. StreamDecoder.Reset resets it without one,
preserving caller-seeded byte and nested storage; every decoder has it, so
AllowMissingFields accepts any absent field. Mapped fields use
their compiled cql.CompiledStreamValue.Reset. A custom row declaration used
as a tuple/UDT composition resets through its own Reset(*R) method, when it
has one, or is zeroed.
cql.StreamRowWithReset's application callback retains responsibility for unmapped Go state
and must preserve mapped storage; this optional capability does not shift that
responsibility or relax the complete streaming type-support requirements.

Unlike buffered NextInto, false does not clear the whole destination. After a
failed attempt its contents may be partial and are invalid. Nil on an active
cursor is terminal ValidationError before row consumption. A terminal cursor
preserves its first error; exhaustion alone has nil Err.

Text/blob output reslices the supplied array without growing it. A declared
length beyond capacity yields StreamCapacityError before any body bytes of
that value are written. A null nullable value resets its logical Value and Valid
while preserving Value's capacity; an empty present value has Valid true and
zero length. For slices of nested elements, count/dimension must fit cap(dst)
before element bodies are read; decoding reslices the existing backing and
resets each element immediately before use, preserving its seeded child storage.
Map entries similarly preserve key/value storage. The caller must preseed each
nested destination it wants to reuse, including slots beyond its current length.
Tuple and UDT builders reuse the checked positional/name/evolution rules and
write into application fields; no driver-owned complete-row temporary is used.
Reader Child owns nested length boundaries, and RequireEnd rejects trailing
bytes. Read has io.Reader semantics bounded by Remaining and may write directly
to final caller ranges; custom codecs must honor the same no-gather/capacity and
lifetime rules. Custom callbacks/plans must return promptly on cancellation
using the reader context and must not start asynchronous destination accesses;
Close waits for active custom calls rather than returning with a writable
destination. Skip and SkipColumn validate discarded values with bounded
scratch, including nested structure, rather than trusting lengths alone.

The mode disables inherited prefetch and speculation regardless of options
defaults. An explicit execopt.Options.Prefetch of true fails validation before submission;
false or inherited Prefetch is accepted. Retry and reprepare are permitted only
before OutputStarted and any delivered row, under the ordinary safe-request
rules. A row decoder/reset error or later I/O failure is terminal, with no
transparent replay. StreamWorker.Close() stops the cursor and StreamWorker.Wait(ctx) covers final transport and callback drain;
streamed output remains caller-owned.

Zero stream limits select defaults: 1 MiB simultaneously retained
metadata/control bytes,
32 KiB connection read-ahead, 32 KiB discard scratch, and 262,158 transform bytes
(two maximum 131,071-byte v5 units plus 16 bytes of framing). Negative/overflowing
values fail validation. Positive values are upper bounds, never a reason to
grow with a response. Limits are copied at admission; lower configured protocol limits
(config.Limits MaxFrameBytes, MaxDecompressedBytes, MaxMetadataDepth and the paging
state limits) still apply to total frame/decompressed work, nesting, counts and paging history.
MaxMetadataBytes bounds simultaneously retained current-page metadata/control,
including old data still live while replacement metadata is allocated or
installed. Declared lengths accumulate within an envelope and are checked before
allocation; accounting resets only after the corresponding storage is released.
It is not a lifetime/page-total limit. Paging tokens and retained continuation
history use their separate paging state budgets rather than this counter.
MaxTransformBytes covers simultaneous compressed input and plaintext output plus
unit framing; oversized units fail before allocation. No list of consumed units
is retained. Raw v3/v4 does not allocate transform units. Metadata compilation
and paging control/history have their own explicit limits; caller output is
accounted for separately.

Initial supported modes are native v3/v4 without frame compression, with or
without TLS, and native v5 raw or LZ4 segments, with or without TLS. Validate a
candidate connection's negotiated mode and the decoder's metadata before request
submission when known; otherwise select only eligible candidates and validate
actual response metadata before output. Unsupported protocol/compression or
custom mapping combinations produce StreamCapabilityError, never buffered
fallback. v3/v4 Snappy/LZ4 frame compression is rejected before sending the query.
A pool containing only incompatible connections fails promptly; the driver does
not silently change negotiated compression or create unlimited connections.

The cursor reserves one connection exclusively from the configured pool budget.
A connection is eligible only after its shared writer/read loop is quiescent,
all pending/in-flight/orphan/control operations are absent, and read ownership
has transferred atomically to the stream receiver. Pool acquisition honors
context, routing and strict host/shard targets. Idle cursors retain that bounded
capacity; other work waits or uses other pool connections. Control/event frames
encountered during streaming use bounded nonblocking dispatch and cannot steal
result bytes. No background operation writes caller storage between NextInto
calls. Close is idempotent, may interrupt NextInto, closes an incomplete
connection to unblock reads, and waits for destination access and input writers
to stop before returning. Context cancellation provides the same boundary when
the active NextInto returns. Concurrent NextInto calls are invalid and rejected
before the second call accesses storage. Exact response completion permits pool
reuse only after the shared reader resumes at a proven protocol boundary; early
close, capacity failure, malformed framing, timeout or cancellation discards the
reserved connection and schedules ordinary bounded pool repair. Session.Close
also interrupts active streams; already written caller output remains valid.

## Options, defaults, batches and results

```go
// execopt.Options are plain values, compiled once into execopt.CompiledOptions, the
// one overrides type every execution entry point takes: prepared and
// unprepared calls, batches, Prepared.With, and PreparedStream.With.
// Session.CompileOptions is the only constructor: it runs the dialect checks
// up front, resolves the session's defaults and keyspace once, and
// chooses the compiled form the session's protocol uses, so a later protocol
// can compile differently. Another session rejects non-zero
// execopt.CompiledOptions with a cql.ValidationError (Field "options"). The
// zero execopt.CompiledOptions uses the executing session's defaults.
func (s *Session) CompileOptions(execopt.Options) (execopt.CompiledOptions, error)
func (s *Session) MustCompileOptions(execopt.Options) execopt.CompiledOptions // panics on error
func (s *Session) Defaults() execopt.Options // the session's defaults, every field that can be one set; Options override them field by field

// package execopt
type CompiledOptions struct { /* frozen, resolved options */ }
var Defaults CompiledOptions // the zero CompiledOptions under a name: the session's defaults; do not assign to it
func (CompiledOptions) Values() Options          // a copy, to derive other options

type Options struct {
    Consistency cql.Option[cql.Consistency]
    SerialConsistency cql.Option[cql.Consistency] // cql.ConsistencySerial or cql.ConsistencyLocalSerial; unset inherits
    ExecutionTimeout cql.Option[time.Duration]    // replaces the default execution timeout; Some(0): no limit
    PageTimeout cql.Option[time.Duration]         // replaces the default page timeout; Some(0): no limit
    PageSize cql.Option[int]                      // unset inherits; Some(cql.Unpaged): whole result; below 1 or above it rejected; One unset: min(default, 2)
    Prefetch cql.Option[bool]                     // replaces the default prefetch of Rows, Each and All; ignored when unpaged
    Idempotent cql.Option[bool]                   // overrides cql.Statement.Idempotent and WithDefaultIdempotence; not a WithDefaults field
    Now func(routing.NowInfo) time.Time          // server's now per attempt, sent in Unix seconds; nil inherits; outside int32 fails the attempt
    CQLTrace cql.Option[bool]                     // server-side CQL tracing; Some(false) clears a view's
    CustomPayload []cql.PayloadEntry
    Target cql.Option[metadata.Target]            // pins host and shard; laid over a view as a unit
    RetryPolicy retry.Policy                      // nil inherits; retry.NeverRetry{} disables
    RoutingPolicy routing.Policy                  // nil inherits; invalid routing.NewPolicy options fail compiling
    CQLTraceSampler func(context.Context, routing.Info) bool // ctx: the caller's; nil inherits; a set CQLTrace wins
    SpeculationPolicy retry.SpeculationPolicy     // nil inherits; retry.NoSpeculation{} disables
    Hooks observe.Hooks                        // joined after the session's hooks
    SessionHooks cql.Option[bool]              // Some(false) leaves the session's observer out
}
// package cql
type PayloadEntry struct { Key string; Value []byte } // nil Value is null

// package config
func (*Builder) WithDefaults(execopt.Options) *Builder // laid over the driver's defaults; per-execution fields rejected
func (*Builder) WithDefaultIdempotence(bool) *Builder  // true: every ordinary statement, not conditional or counter writes; v1 DefaultIdempotence; default false
func (Config) Defaults() execopt.Options                          // every field that can be a default set; the zero Config's are the driver's
// Fields that can be defaults: Consistency, SerialConsistency,
// ExecutionTimeout, PageTimeout, PageSize (1 to cql.Unpaged; Prefetch is
// ignored when unpaged), Prefetch, Retry, RoutingPolicy, Speculation,
// CQLTraceSampler. Now, Target, Idempotent, CQLTrace, CustomPayload, Hooks
// and SessionHooks fail Build with Field "WithDefaults.<field>". Every
// request carries a serial consistency, LOCAL_SERIAL by default.

// package cql
type BatchKind byte
const (LoggedBatch BatchKind = 0; UnloggedBatch BatchKind = 1; CounterBatch BatchKind = 2)
func (k BatchKind) String() string // "logged", "unlogged", "counter"
func (k BatchKind) MarshalText() ([]byte, error)
func (k *BatchKind) UnmarshalText([]byte) error // any case; ValidationError Field "batch kind"
func ParseBatchKind(s string) (BatchKind, error)

// package gocql
const MaxBatchStatements                          // 65,535
type Batch struct {
    Kind cql.BatchKind // zero: cql.LoggedBatch; set while building, sent with every execution
    /* reusable owned members appended by Add and AddUnprepared */
}
func (b *Batch) Add[P, R any](*Prepared[P, R], P) error // a non-conditional statement with result columns is a ValidationError of "Add"
func (b *Batch) AddUnprepared[P, R any](*Session, cql.Statement[P, R], P) error
func (b *Batch) Len() int
func (b *Batch) Reset() // keeps storage and Kind

// cql.Node names the node an attempt, a PREPARE, a result or a host's counters
// belong to; routing.AttemptStart, observe.PrepareStart,
// cqlerr.AttemptFailure, metrics.Host and Result embed it. No methods, so
// embedding it adds none.
type Node struct { // package cql
    HostID cql.UUID
    Address string // host:port of the connection, or a Unix socket's path
    AddrPort netip.AddrPort // zero for a Unix socket
    Datacenter, Rack string // empty until the node reports them
}

type Result struct {
    cql.Node // the last completed attempt's coordinator and connection
    RequestID uint64 // as observe.RequestStart.RequestID; zero when not admitted
    Attempts int
    Retries, Speculations int // of the Attempts: retries the driver sent, speculative attempts started; summed over pages
    AttemptLatency time.Duration // summed over completed attempts
    FetchedRows int64
    AchievedConsistency cql.Option[cql.Consistency] // unset when no attempt completed
    SpeculationSkipped SpeculationSkip // why a request with a speculation policy did not speculate
    /* unexported diagnostics */
}
type SpeculationSkip uint8
const (SpeculationNotSkipped SpeculationSkip = iota; SpeculationSkippedConditional; SpeculationSkippedNotIdempotent)
func (r Result) Warnings() []string
func (r Result) CQLTraces() []CQLTraceRef
func (r Result) CustomPayload() []cql.PayloadEntry
func (r Result) CustomPayloadValue(key string) ([]byte, bool) // latest response's value of key
func (r Result) LogValue() slog.Value // group: address, host_id, attempts, attempt_latency, fetched_rows; datacenter, rack, achieved_consistency, speculation_skipped, warnings, trace_ids when set

// CQLTraceRef names a CQL trace session and the attempt it records.
type CQLTraceRef struct {
    ID, HostID cql.UUID
    Page int    // 1-based, within the execution
    Attempt int // 1-based, within its page
    Failed, Speculative bool
}
```

Invalid values fail in Session.CompileOptions, the Worker constructor, or a
call whose options laid over a view's defaults do not combine, before any
execution. A worker uses its options as resolved when it is created; options
passed per call use the resolution CompileOptions made. A zero execopt.Options inherits the session's defaults, is non-idempotent, and has
no tracing/timestamp override. Options have no keyspace: an unprepared
statement qualifies its table names, and a prepared one runs in the keyspace
it was prepared in. Override validation returns typed
errors, not panics. The session's defaults are an execopt.Options that
`WithDefaults` lays over the driver's defaults and `Build` validates; each
field of a call's execopt.Options overrides one default, and a field left
unset keeps the session's value. `WithDefaults` copies the options, so
changing them after they were handed over has no effect. Admission validates nothing and
shares the resolved options across attempts/pages; CustomPayload is copied once,
when the options are compiled.
Defaults:
LOCAL_QUORUM, LOCAL_SERIAL, 30-second request timeout, 5,000-row pages, one-page
prefetch, no speculation, and the safe retry policy. Caller context always
bounds request work, including preparation, metadata refresh, agreement,
queueing and cleanup waits. Cleanup continues independently where required to
release an orphan stream; returning a context error never authorizes reuse of
still-borrowed input before Wait. Worker construction copies custom payload bytes and checks source views while
capturing options. Public batch execution also owns its options payload; batch
parameters are copied into the batch when Add appends them. Returned Result
payloads use owned storage, because Result outlives pages; this explicit escape
is an ownership conversion, not a per-cell receive copy.

A statement is prepared in the session's keyspace; another keyspace requires
a qualified CQL statement or a session established in that keyspace. No
concurrently mutable session-wide USE operation exists. Host pinning still
validates host eligibility; a shard ID is strict unless metadata.Target.AnyShardFallback
is set, in a routing.SingleTarget target or an execopt.Options.Target pin. AnyShardFallback requires a present shard ID; absent,
out-of-range or unavailable strict shards return a typed target error without
same-host shard fallback. HostID pinning never falls back to a different host,
and an execopt.Options pin takes precedence over a SingleTarget policy.
Target strictness survives plan, attempt and pool seams. Unsupported version options fail
before send. Timestamps use one value per logical execution reused across
retries; generated timestamps are concurrency-safe.

A Batch owns its members' encoded parameters in storage it reuses after Reset:
appending to a batch at its working size does not allocate. Add validates
the session and keyspace of each member as it is appended. An execution that
returns before its writer finished, after cancellation, keeps the storage it
reads: a later Reset gives the batch fresh storage instead. At most
MaxBatchStatements (65,535) entries and 65,535 parameters/member; reject size violations before
preparation/I/O. Mixed prepared and QUERY members are legal. Encoded member
parameters are reused unchanged; UNPREPARED repairs only the matching host statement and
validates its new schema. All member statements must have compatible effective
keyspace. Routing chooses the first member with a complete valid partition key,
records this choice, and never claims a cross-partition batch has only one
target replica set. Counters and LWT retain server restrictions. Batch
idempotence defaults false and must be explicit. Batch classification is
conditional if any member is conditional (or regular consistency is serial),
otherwise unknown if any member is unknown, otherwise ordinary. Unknown and
conditional batches are never speculated.

## Policies, metadata, events, configuration and observation

The following seams make policy and lifecycle behavior available to
applications.

```go
// package routing
type Info struct {
    Keyspace, Table string
    Token cql.Option[int64]
    StatementKind cql.StatementKind
    Consistency cql.Consistency
    SerialConsistency cql.Consistency // SERIAL or LOCAL_SERIAL; zero: none sent (the server uses SERIAL)
    Target cql.Option[metadata.Target] // execopt.Options.Target: the session routes a pinned request
                                       // without the Policy, so Pick and Fallback never see it set;
                                       // observers and the CQL trace sampler do
}
func (Info) Conditional() bool // StatementKind is not OrdinaryStatement, or a SERIAL/LOCAL_SERIAL read
// Route and Target are metadata.Route and metadata.Target, below.
type Plan interface { Next() (metadata.Route, bool) }
type Policy interface {
    Pick(Info, *metadata.Snapshot) (metadata.Route, bool) // cheap first route; false: start with Fallback
    Fallback(Info, *metadata.Snapshot) Plan               // every route, in order
}
type PlanFunc func(Info, *metadata.Snapshot) Plan // Policy: Pick returns false, Fallback calls it
type Funcs struct { // Policy and Validator: Pick calls PickFunc (nil: false), Fallback FallbackFunc; nil FallbackFunc fails Validate
    PickFunc     func(Info, *metadata.Snapshot) (metadata.Route, bool)
    FallbackFunc func(Info, *metadata.Snapshot) Plan
}
type Validator interface { Validate(*metadata.Snapshot) error } // optional; once per snapshot
type Learner interface { Learn(event AttemptEvent) }            // optional; on the attempt's goroutine: cheap, never blocks
type HostSelector interface { Uses(*metadata.Snapshot, metadata.HostSnapshot) bool } // optional; the session pools only the hosts the session's default policy uses
func PlanOf(routes ...metadata.Route) Plan                         // a plan of routes, in order
func HostPlan(*metadata.Snapshot) Plan                             // every host once, to any shard, lazily, from a host that rotates per call; filtered-out and down hosts included
func ReplicaPlan(Info, *metadata.Snapshot) Plan                    // Info's replicas, lazily, from the snapshot's own placement, in placement order
func ReplicaRoutes(Info, *metadata.Snapshot) iter.Seq[metadata.Route] // ReplicaPlan's routes, allocation-free, for Pick
func RoutesFor(Policy, Info, *metadata.Snapshot) ([]metadata.Route, error) // the routes a session tries: Validate, Pick, Fallback, de-duplicated; pins honoured
func RouteTo(*metadata.Snapshot, metadata.Target) (metadata.Route, bool) // false: no such host; AnyShardFallback: a missing shard routes to any
func FilterPlan(Plan, keep func(metadata.Route) bool) Plan         // lazy
func ConcatPlans(plans ...Plan) Plan                               // each plan in turn, lazily, skipping repeated routes
func Routes(Plan) iter.Seq[metadata.Route]                         // consumes the plan
// Policy combinators; each forwards Validate and Learn to the policies it wraps,
// and its Validate fails with a cql.ValidationError for a nil policy or function,
// or a wrapped policy's configuration error (a NewPolicy given invalid options),
// so Build and CompileOptions reject it.
func FilterHosts(p Policy, keep func(*metadata.Snapshot, metadata.HostSnapshot) bool) Policy // p to the hosts keep accepts; Uses = p's && keep
func Prefer(p Policy, prefer func(metadata.Route) bool) Policy     // p's preferred routes first
func Concat(policies ...Policy) Policy                             // each policy's routes in turn; validates when any policy does, unless one has a configuration error
type Forward struct{ Policy } // embedded by a wrapper of any policy, built-in or not: forwards Validate, Learn and Uses to Policy; nil Policy or its configuration error fails Validate and Build
type AttemptEvent struct {
    AttemptStart // how the attempt began
    Latency time.Duration
    Err error
    ExecutionStatus cqlerr.ExecutionStatus // Executed when Err is nil
    CQLTraceID cql.Option[cql.UUID]
    Kind cqlerr.Kind // cqlerr.KindOf(Err); KindUnknown when Err is nil
    TabletHint bool // the response carried a tablet routing hint
}
func (AttemptEvent) CQLTrace() (cql.CQLTraceRef, bool) // the reference cqltrace.Fetch takes; false without CQLTraceID
func (AttemptEvent) Outcome() string // "ok" when Err is nil, else Kind.String(); a metrics label
type AttemptStart struct { // here, not in observe, beside AttemptEvent: observe imports routing
    Routing Info // the attempt's request
    RequestID uint64
    SessionID cql.UUID // as RequestStart.SessionID
    Page int    // 1-based, within the request
    Attempt int // 1-based, within the page
    cql.Node // the host and the connection's address
    ShardID cql.Option[uint32] // the connection's; set only on a shard-aware host
    Consistency cql.Consistency
    Started time.Time
    Speculative bool
    ShardMiss bool // sent to another shard of the host than the one it was routed to
    Replica bool   // the host is a replica of the request's token; false without a token (cqlerr.AttemptFailure mirrors it)
}

// package observe
type SpeculationPolicy interface { Delay(Speculation) (time.Duration, bool) }
type SpeculationPolicyFunc func(Speculation) (time.Duration, bool)
type NoSpeculation struct{} // for execopt.Options.SpeculationPolicy: disables it
type FixedSpeculation struct { After time.Duration; MaxAttempts int } // After > 0, validated, and Delay starts none otherwise; attempts of each page, the first included; 0 = 2
// A negative delay fails the execution with a cql.ValidationError.
type Speculation struct {
    Context context.Context // the execution's; carries the caller's values and deadline
    AttemptsStarted int // of the page; every page starts its count again
    Elapsed time.Duration
    Routing routing.Info // the execution's request
    LatencyP50, LatencyP95, LatencyP99 time.Duration
}
type Hooks struct { // a nil hook is skipped; later hooks are new fields
    // Each start hook returns the context its end hook receives; an end
    // hook runs once per request, attempt or PREPARE, start hook or not.
    Request    func(context.Context, RequestStart) context.Context
    RequestEnd func(context.Context, RequestEvent)
    Attempt    func(context.Context, routing.AttemptStart) context.Context
    AttemptEnd func(context.Context, routing.AttemptEvent)
    Prepare    func(context.Context, PrepareStart) context.Context
    PrepareEnd func(context.Context, PrepareEvent)
    Retry      func(ctx context.Context, event RetryEvent) // ctx: Request's; event.Context: the execution's; Applied is Stop where the driver refused Requested's replay
}
func (Hooks) IsZero() bool
type RequestStart struct {
    RequestID uint64 // as routing.AttemptStart.RequestID
    SessionID cql.UUID
    Started time.Time
    Statement string
    BatchStatements []BatchStatement
    Values BoundValues // At(i) returns the i-th bind marker with its value // borrowed until RequestEnd returns
    Routing routing.Info
    PageSize int
    CQLTrace bool // CQLTrace option or a CQLTraceSampler
}
type BatchStatement struct { Statement string; Values BoundValues }
type BoundValues struct { /* borrowed view of the encoded values */ }
func (BoundValues) Len() int
func (BoundValues) At(int) (cql.ColumnSpec, cql.ValueReader)
func (BoundValues) Format(w io.Writer, redact func(cql.ColumnSpec) bool) error
type RequestEvent struct { // what ran is in the RequestStart
    Err error
    Kind cqlerr.Kind // cqlerr.KindOf(Err), as routing.AttemptEvent.Kind
    Result Result
    Finished time.Time
    Waited time.Duration // sum of each page's send-to-response time, the failed page to the end; no row reading
    Pages int // per-request counts are int; metrics' cumulative counters uint64
}
func (RequestEvent) Outcome() string // "ok" when Err is nil, else Kind.String(); PrepareEvent has it too
type RetryEvent struct {
    retry.Attempt // the failed attempt, as the policy saw it
    Requested, Applied retry.Decision // Applied is Stop where the driver refused Requested's replay
}
// Join calls every argument's start hooks in order, field by field, and the
// end hooks in reverse order; each argument's end hooks get the context its
// own start hook returned, and its Attempt, Prepare and Retry the context its
// own Request returned, so two OpenTelemetry hook sets each end their own
// spans. The joined functions are built once; a joined start hook of two or
// more arguments allocates one context per call. A pool
// connecting or a host marked down is an event.KindPool event, not a hook.
func Join(hooks ...Hooks) Hooks
```

Retry types live in the public package `github.com/scylladb/gocql/v2/retry`.
A retry policy depends on packages `cql`, `cqlerr`, `metadata` and `routing` only, not on the root
package:

```go
package retry

type Action uint8
const (Stop Action = iota; Same; Next)
type Attempt struct {
    Context context.Context // the execution's; carries the caller's values
    Err error
    routing.AttemptStart // the failed attempt's Started, Routing, Node (HostID, Address, AddrPort, Datacenter, Rack), ShardID, RequestID, SessionID, Page, Attempt, Target, Consistency, Speculative
    InFlight int // the page's other attempts whose outcome is still pending
    AttemptsStarted int // always set by the driver
    LastRoute bool // the query plan has no route left: Next would Stop
    Idempotent bool // as resolved, as ExecutionError.Idempotent
    Batch cql.Option[cql.BatchKind]
    Elapsed time.Duration // since the page's first attempt started
}
func (a Attempt) ExecutionStatus() cqlerr.ExecutionStatus // cqlerr.ExecutionStatusOf(a.Err)
func (a Attempt) Kind() cqlerr.Kind                       // cqlerr.KindOf(a.Err)
// NotExecuted, or Idempotent and OrdinaryStatement: the driver carries out
// Same or Next without Decision.Replay.
func (a Attempt) ReplaySafe() bool
// Transient Err, and NotExecuted or Idempotent and OrdinaryStatement; never
// an applied schema change whose agreement failed.
func (a Attempt) Retryable() bool
func (a Attempt) StartedCount() int // AttemptsStarted, or Attempt+InFlight when it is zero
type Decision struct { // an invalid decision fails with a ValidationError naming, not wrapping, Err: KindInvalid
    Action Action
    Consistency cql.Option[cql.Consistency]
    Delay time.Duration
    // Same/Next after an attempt that may have executed run only for an
    // idempotent OrdinaryStatement, or when Replay is set; otherwise Stop.
    Replay bool
}
type Policy interface { Decide(Attempt) Decision }
type PolicyFunc func(Attempt) Decision
// MaxAttempts: attempts, speculative ones included; past its server-error
// rules it retries only when Attempt.Retryable(). RetryRateLimited: a
// KindRateLimited attempt moves to Next when Attempt.Retryable(); off: Stop.
// With Attempt.LastRoute it answers Same instead of Next after an error
// cqlerr.ShouldDelayRetry reports or ErrTimeoutNoResponse.
type Safe struct { MaxAttempts int; RetryRateLimited bool }
type NeverRetry struct{}                     // stops after the first failed attempt
// Delays Policy's (nil: Safe{}) retries that set no Delay after an error
// cqlerr.ShouldDelayRetry reports, an Overloaded (not Bootstrapping),
// Unavailable or RateLimited kind:
// Min*2^(Attempt-1) capped at Max (zero: 100ms, 2s), jittered unless
// NoJitter; other retries go at once. Attempt counts speculative attempts.
type Backoff struct { Policy Policy; Min, Max time.Duration; NoJitter bool } // a cql.Validator: negative Min or Max is rejected; zero is 100ms and 2s
```

Built-in routing has a concrete configuration surface. The driver's default selects a
token-aware policy with local preference when configured, replica shuffling for
ordinary requests, deterministic conditional ordering and no remote fallback
unless allowed. Validate runs at session startup and on eligible-topology
changes; missing preferred DC/rack returns a configuration error rather than an
empty plan. Pick and Fallback never do I/O or report a hidden failure through a
panic. The built-in policy reads private immutable host/replica indices and
produces its first eligible replica without enumerating/copying the full host
list or constructing all fallback targets. It advances fallback lazily only
when needed. Public defensive metadata accessors are inspection APIs, not the
built-in routing path. A plan captures a placement/topology snapshot; pool
acquisition still rechecks current availability and target strictness. Custom
policies implement Pick and Fallback themselves and account for their own work.
A request pinned with execopt.Options.Target follows the pinned plan without
consulting any policy. The session validates a policy that implements
routing.Validator once per snapshot. Builder.WithLocalDatacenter and
WithLocalRack set the session's locality, which every built-in policy without a Datacenter of
its own takes. Without either, Connect infers the local datacenter from the
contact points, or the cluster's only one; a cluster with several
datacenters whose contact points span more than one fails Connect with a
cql.ValidationError naming WithLocalDatacenter and the datacenters.

```go
// package routing
type Options struct { // the zero Options is the default policy
    Datacenter, Rack string // empty, or the session's datacenter without a Rack: the session's local datacenter and rack; a Rack alone is in the session's datacenter
    Remote RemoteOptions // zero: requests stay in the local datacenter
    Latency LatencyOptions // Enabled: latency-aware routing, LatencyOptions{Enabled: true} for the defaults; zero: off
    NoTokenAware bool
    FixedReplicaOrder bool
    NoLeaderAware bool
}
type RemoteOptions struct {
    MaxHostsPerDC int       // per remote datacenter, in a plan, not in the pools; 0: every host; requires a Fallback
    Fallback RemoteFallback // which requests may go remote
}
type RemoteFallback uint8 // String: "RemoteNone", ...
const (
    RemoteNone RemoteFallback = iota // zero: every request stays local
    RemoteNonLocal                   // requests not at LOCAL_*, nor conditional at LOCAL_SERIAL; none at the LOCAL_QUORUM default (Connect warns)
    RemoteAll                        // every request, LOCAL_* included
)
type LatencyOptions struct { // other tuning stays at the driver's defaults; zero: off; with Enabled, zero fields take defaults
    Enabled bool
    ExclusionThreshold float64
    RetryPeriod time.Duration
}
func NewPolicy(Options) *Builtin // Builtin implements Policy, Validator and Learner
// Invalid Options fail Builder.Build, Session.CompileOptions and Validate
// with a cql.ValidationError of Field "Options.Remote.MaxHostsPerDC",
// "Options.Remote.Fallback" (MaxHostsPerDC with RemoteNone, or an undefined value) or
// "Options.Latency.<field>",
// also when a combinator or a Forward wraps the policy; a local datacenter or rack without eligible hosts
// fails Validate with Field "Options.Datacenter"/"Options.Rack" when the policy
// names it, else "WithLocalDatacenter"/"WithLocalRack".
func SingleTarget(metadata.Target) *Builtin
type PartitionKey struct { /* logical canonical encoded component stream */ }
func (k PartitionKey) Len() int
func (k PartitionKey) ForEach(func(cql.Bytes) error) error
func (k PartitionKey) WriteTo(io.Writer) (int64, error) // io.WriterTo, for a hash.Hash
type TokenPartitioner interface { Token(PartitionKey) (int64, error) }
type TokenPartitionerFunc func(PartitionKey) (int64, error)
func Murmur3Partitioner() TokenPartitioner
func CDCPartitioner() TokenPartitioner

// package routing/routingtest
type Cluster struct {
    Keyspaces map[string]*metadata.Keyspace // a TokenRanges key adds a vnode keyspace, a Tablets key its table and a tablet keyspace, when missing
    Tables []Table // added without columns; Keyspaces is not modified
    TokenRanges map[string][]metadata.TokenRange // of each replica, Host.HostID and ShardID are read
    Tablets map[Table][]metadata.TokenRange
    LocalDatacenter, LocalRack string // metadata.Snapshot.Locality
    Partitioners map[string]routing.TokenPartitioner // next to the built-in ones
    Hosts []metadata.HostSnapshot
    Generation uint64
}
type Table struct { Keyspace, Name string }
func NewSnapshot(Cluster) (*metadata.Snapshot, error) // links the built-in policies' engine; rejects duplicate hosts, unknown replicas, a vnode range whose Start is not the previous End, overlapping tablets; a host owns the End of each range it is first replica of
func Host(id cql.UUID, datacenter, rack string) metadata.HostSnapshot // enabled, up, connected
func Request(keyspace, table string, token int64) routing.Info        // OrdinaryStatement, LOCAL_QUORUM, serial LOCAL_SERIAL
func Ring(replicationFactor int, tokens map[int64]metadata.HostSnapshot) []metadata.TokenRange // vnode ranges, SimpleStrategy placement
func SetUsable(m *metadata.Snapshot, id cql.UUID, usable bool) bool // Route.Usable starts as Up && Connected
func PartitionKey(components ...[]byte) routing.PartitionKey // composite encoding for several components
```

Tablet v2 takes precedence over v1 when both are negotiated. Every EXECUTE on a
v2 connection writes exactly one trailing version-block byte; QUERY/BATCH never
do. For a known opaque 64-bit version, choose nibble index 0..15 and encode it
in the high nibble with that version's selected least-significant-first nibble
in the low nibble. Unknown range with table/token uses a random byte; absent
table/token uses zero. Retries may reuse the chosen byte. Opaque versions have
equality only, never numeric age ordering. Valid ranges are nonwrapping
(first,last] with first<last; an accepted update replaces every overlapping
cached range entirely. Retain original replica order and shard hints, reject
malformed declared entries as a whole, and never fall back to vnode placement
for unknown tablet ranges.

Feedback carries the request's table identity and schema/placement epochs.
Reject feedback for dropped/recreated or invalidated identities; receipt order
cannot prove server-version freshness. Negotiate/apply only known payload
schemas; malformed optional feedback produces a diagnostic without replacing a
valid query result. For globally strong-consistent tablet keyspaces, a
token-aware plan at regular consistency other than ONE/LOCAL_ONE promotes the
first original v2 replica as leader only when connected, enabled and
locality-eligible. An unresolved original leader never promotes the first
resolved follower. Unknown/ineligible leaders use ordinary replica/nonreplica
fallback. LWT replica ordering remains deterministic; ordinary replica shuffling
and configured latency ordering apply without admitting excluded hosts.
routing.Options.NoLeaderAware disables this leader path.

Builder.WithPartitioner(name, routing.TokenPartitioner) maps a server
partitioner class name to a TokenPartitioner. Built-in Murmur3 and CDC
implementations are installed by default. Unknown
partitioners disable token routing and expose a diagnostic; they do not use the
wrong hash. PartitionKey includes composite length/terminator framing as needed;
ForEach streams it in canonical order without materialization. Custom
partitioners must consume it synchronously and not retain borrowed spans.

Policies may not mutate request inputs; no observer receives `[]any`. Observer
callbacks are synchronous and must not block; panic containment logs observer
failure without corrupting execution. The Request hook receives the caller's
context as the request is admitted; the context it returns is passed to
the Attempt hook for every attempt of that request and to RequestEnd, and is
never used for cancellation. There is one terminal request event and one
terminal event per started attempt, including cancellation and speculative
losers, for each configured observer, delivered to the end hooks with the
context the start hooks returned.
observe.Hooks is the seam for client-side tracing such as OpenTelemetry, which lives
outside the core module; AttemptEvent.CQLTraceID links an attempt to the
server-side CQL trace session it produced, and AttemptEvent.CQLTrace and
AttemptFailure.CQLTrace return it as the cql.CQLTraceRef cqltrace.Fetch takes. When no observer is configured, skip event
construction, batch-statement arrays and diagnostic formatting. Required policy
Learn feedback, metrics and Result accounting still run. Latency percentile
snapshots are maintained outside individual request completion, from each
successful page's send-to-response latency; disabled
speculation does not create a scheduler/timer. Row
cardinality is separate from successful server execution. Trace
IDs/warnings are preserved per response; Result aggregates across consumed
pages. Failed attempts keep their CQL trace references, marked Failed, on the
returned Result and ExecutionError.Result, and their trace IDs on
AttemptFailure.CQLTraceID. Package cqltrace reads trace sessions through the
public Session API with readiness polling bounded by the context and by
FetcherOptions.MaxWait, 10s by default; a session is ready once its duration and at
least one event are visible.

The safe retry policy only retries unknown-outcome writes when explicitly
idempotent. Read timeout/unavailable repair follows server evidence with bounded
attempts; deterministic failures never retry. Optional downgrading is separately
named/configured and reports achieved consistency. Only explicitly or reliably
server-confirmed ordinary statements may speculate, and only when idempotent.
Unknown/conditional statements and batches never speculate; regular
SERIAL/LOCAL_SERIAL and prepared LWT markers force conditional classification
regardless of declarations. Plan advancement is serialized across speculative
branches. Valid feedback accepted from completed responses is applied at most
once even if the branch loses; bounded coalescing may supersede equivalent
updates. Feedback must not block successful execution. Equivalent feedback with
the same
validated identity/epochs, range, version and ordered replicas/shards is a no-op;
version equality alone is insufficient. Publish changed placement with
structural sharing of unaffected tables/ranges instead of rebuilding complete
cluster/schema snapshots for every response. Queued feedback owns only its
bounded decoded control data and does not pin the response page. On queue
saturation,
advance a placement invalidation epoch (globally if necessary), mark affected
mappings unknown and surface a diagnostic; later EXECUTE responses relearn
placement. Do not retain known-stale mappings, leak page owners, or fail a
successful response due solely to saturation. Invalidation takes effect through
a bounded atomic signal even when the normal queue is full.

Package cqltrace reads server-side CQL trace sessions through the public
Session API; it is not a Session method because it needs nothing internal.

```go
// package cqltrace
type Info struct {
    Ref cql.CQLTraceRef // the reference read; Ref.ID is the trace session
    Coordinator, Client netip.Addr
    Started time.Time
    Duration time.Duration
    Command, Request string
    Parameters map[string]string
    RequestSize, ResponseSize cql.Option[int32] // ScyllaDB only
    Events []Event
    Settled bool // events stopped changing for FetcherOptions.Settle
}
type Event struct {
    ID cql.TimeUUID
    Source netip.Addr
    Activity, Thread string
    Elapsed time.Duration
}
func (i Info) Nodes() []netip.Addr
func (i Info) String() string
type FetcherOptions struct {
    Poll cql.Option[time.Duration]    // unset: 100ms; must be positive when set
    Settle cql.Option[time.Duration]  // unset: 200ms; cql.Some[time.Duration](0): return once ready
    MaxWait cql.Option[time.Duration] // unset: 10s; cql.Some[time.Duration](0): only ctx bounds the wait; past it: ErrNotReady
    Consistency cql.Option[cql.Consistency] // unset: One
}
type Fetcher struct{ /* unexported */ } // the zero Fetcher takes the defaults
// NewFetcher checks the options once: a negative MaxWait or Settle, or a Poll not positive, is a *cql.ValidationError.
func NewFetcher(FetcherOptions) (Fetcher, error)
// Fetch reads from ref.HostID, then from any replica once a read there fails;
// its reads skip the session's hooks and metrics.
func (f Fetcher) Fetch(context.Context, *gocql.Session, cql.CQLTraceRef) (Info, error)
func Fetch(context.Context, *gocql.Session, cql.CQLTraceRef) (Info, error)
// FetchAll reads every session of refs in order, one Info per reference, the
// failures joined; Fetcher has the same method.
func FetchAll(context.Context, *gocql.Session, []cql.CQLTraceRef) ([]Info, error)
var ErrNotReady error // ctx ended before the session was ready
```

```go
func (s *Session) Metadata() *metadata.Snapshot
func (s *Session) RefreshMetadata(context.Context) (*metadata.Snapshot, error)
func (s *Session) AwaitSchemaAgreement(context.Context) (cql.UUID, error) // the agreed version
func (s *Session) Subscribe(event.Filter) (*event.Subscription, error)
func (s *Session) Metrics() metrics.Snapshot // session-wide counters
func (s *Session) HostMetrics(dst []metrics.Host) []metrics.Host // appends one per host pool
func (s *Session) Close() error
func (s *Session) Closed() bool

// package event
type Kind uint8
const (KindUnknown Kind = iota; KindTopology; KindStatus; KindSchema; KindControl; KindClientRoute; KindPool; KindOverflow)
type Filter struct { Keyspace string; Kinds []Kind; Capacity int } // Kinds may not name KindOverflow, which every subscription receives; a Keyspace needs KindSchema in non-empty Kinds
type Event struct {
    Kind Kind
    Generation uint64
    cql.Node // Topology, Status, Pool and Control: the node as the snapshot holds it (HostID, connect Address/AddrPort, Datacenter, Rack); REMOVED_NODE from the previous snapshot; HostID is the correlation key
    ServerAddress netip.AddrPort // Topology and Status: the address the server reported, HostSnapshot.RPCAddress
    Change Change // typed string: ChangeNewNode, ChangeUp, ChangeCreated, ChangePoolUp and ChangePoolDown (Pool), ChangeRoutesUpdated (ClientRoute), ChangeSchemaComplete, ChangeSchemaRefreshed (a refresh changed the keyspace), ChangeTopologyComplete, ...
    ObjectKind metadata.ObjectKind // metadata.ObjectKeyspace, ObjectTable, ObjectView, ...; never ObjectIndex
    Keyspace, Object string // Object: a table, view, type, function or aggregate, by internal name
    ArgumentTypes []string  // function/aggregate argument types
    RouteConnectionIDs []string // ClientRoute
    RouteHostIDs []cql.UUID     // ClientRoute
    Incomplete bool         // Schema or Topology: the refresh failed; a ChangeSchemaComplete (per keyspace) or ChangeTopologyComplete follows once a retry publishes
}
func (e Event) String() string // "schema UPDATED TABLE app.events gen=42"
// A server DOWN status event makes the session mark the host down: a Pool
// event with ChangePoolDown precedes the Status event. KindPool also reports
// hosts the session marks down or up from their connections.
// Filter.Keyspace, an internal (case-sensitive) name as metadata.Name gives,
// narrows Schema events only; other kinds follow Kinds. Subscribe rejects one
// that is not a valid keyspace name.
// A queue overflow's ChangeResync and a failed publication's
// ChangePublicationResync go to every subscription. ChangeSchemaComplete is a
// Schema event of the keyspace, filtered as its other Schema events are, and
// ChangeTopologyComplete a Topology event. A Schema event of a keyspace the
// session does not load is delivered, but no snapshot holds that keyspace.
func (s *Subscription) Events() <-chan Event // closes on Close and on session shutdown
func (s *Subscription) All(ctx context.Context) iter.Seq[Event] // ends with ctx or the subscription; nil ctx is Background
func (s *Subscription) Err() error // cqlerr.ErrClosed after session shutdown, nil after Close
func (s *Subscription) Close()

// package metadata
type Snapshot struct { /* immutable */ }
func (m *Snapshot) Hosts() []HostSnapshot // sorted by HostID text
func (m *Snapshot) Host(cql.UUID) (HostSnapshot, bool)
func (m *Snapshot) HostByAddr(netip.AddrPort) (HostSnapshot, bool) // AddrPort, RPCAddress, then BroadcastAddress; port zero matches the IP alone
func (m *Snapshot) HostTokens(cql.UUID) ([]int64, bool) // sorted vnode tokens
func (m *Snapshot) KeyspaceNames() []string // sorted names
func (m *Snapshot) TableNames(keyspace string) []string // sorted names, no views
func (m *Snapshot) ViewNames(keyspace string) []string // sorted names, no tables or index views
func (m *Snapshot) TypeNames(keyspace string) []string // sorted names
func (m *Snapshot) FunctionSignatures(keyspace string) []string // sorted Keyspace.Functions keys, "f(int,text)"
func (m *Snapshot) AggregateSignatures(keyspace string) []string // sorted Keyspace.Aggregates keys
func (m *Snapshot) IndexNames(keyspace string) []string // sorted names
func (m *Snapshot) TableIndexes(keyspace, table string) []*Index // sorted by name, copies only them
func (m *Snapshot) TableViews(keyspace, table string) []*View // sorted by name, copies only them
func (m *Snapshot) Mode() Mode
func (m *Snapshot) Coverage(keyspace string) Coverage // CoverageNone, CoverageReplication or CoverageFull: what the mode and config.Metadata.Keyspaces load, held or not
func (m *Snapshot) ParseType(keyspace, schemaType string) (cql.DataType, error) // any schema type of keyspace, UDTs resolved, without copying it
func (m *Snapshot) FunctionsNamed(keyspace, name string) []*Function
func (m *Snapshot) AggregatesNamed(keyspace, name string) []*Aggregate
func Diff(a, b *Keyspace, opts DiffOptions) []SchemaDiff // DiffOptions{IgnoreKeyspaceName, IgnoreOptions, IgnoreExtensions}; SchemaDiff{ObjectKind, Object, Op, Fields}, Event's spelling
func (m *Snapshot) FunctionBySignature(keyspace, sig string) (*Function, bool) // sig as FunctionSignatures lists it
func (m *Snapshot) AggregateBySignature(keyspace, sig string) (*Aggregate, bool)
func Signature(name string, argTypes ...string) string // "merge(map<text,int>,int)", the key of a function or aggregate
func (m *Snapshot) Keyspace(string) (*Keyspace, bool)
func (m *Snapshot) Replication(keyspace string) (Replication, bool) // without the schema
func (m *Snapshot) Index(keyspace, name string) (*Index, bool)
func (m *Snapshot) Table(keyspace, name string) (*Table, bool)
func (m *Snapshot) View(keyspace, name string) (*View, bool)
func (m *Snapshot) Type(keyspace, name string) (*Type, bool)
// Replicas and TokenRanges read the snapshot's own placement, as routing.ReplicaPlan
// does: table "" is a vnode keyspace's ring (a tablet keyspace rejects it with
// ErrNoTable), a vnode keyspace's ring places a table not loaded, a vnode replica's shard
// is filled in when the host's sharding is known, and a tablet token no known
// tablet covers is cqlerr.ErrPlacementUnknown (KindUnavailable).
func (m *Snapshot) Replicas(keyspace, table string, token int64) ([]Replica, error)
func (m *Snapshot) PartitionReplicas(keyspace, table string, key ...cql.Value) ([]Replica, error) // Token, then Replicas
func (m *Snapshot) TokenRanges(keyspace, table string) (ranges []TokenRange, complete bool, err error) // complete: the ranges cover the ring
func (m *Snapshot) Token(keyspace, table string, key ...cql.Value) (int64, error)
func (m *Snapshot) ColumnType(keyspace, table, column string) (cql.DataType, error) // the column's schema type, UDTs resolved
func (ks *Keyspace) ParseType(schemaType string) (cql.DataType, error) // a schema type string, UDTs resolved from ks
func Name(cqlIdent string) string // a CQL identifier's internal name, as lookups take it
func Ident(name string) string // the inverse: an internal name as a CQL identifier, quoted only when it must be
func (m *Snapshot) Locality() (datacenter, rack string) // the session's WithLocalDatacenter/WithLocalRack
func (m *Snapshot) Generation() uint64
type Replica struct { Host HostSnapshot; ShardID cql.Option[uint32] } // placement
func (r Replica) Target() Target
type Target struct { HostID cql.UUID; ShardID cql.Option[uint32]; AnyShardFallback bool } // pinning
type Replication struct { Options map[string]string; Class string; InitialTablets int; TabletBased bool; Consistency cql.Option[ConsistencyMode] } // Keyspace.Replication
func (r Replication) Factor(dc string) (int, bool) // NTS, Simple (any dc), Local; not Everywhere
type Route struct { /* unexported host route and shard */ }
func (r Route) HostID() cql.UUID
func (r Route) Target() Target
func (r Route) Usable() bool                        // the pool's state now, not the snapshot's HostSnapshot.Up
func (r Route) Enabled() bool                       // the host filter accepts the host
func (r Route) Datacenter() string                  // and Rack, from the latest snapshot that indexed the host
func (r Route) ShardID() cql.Option[uint32]         // unset: any connection of the host
func (r Route) ShardOf(token int64) cql.Option[uint32]
func (r Route) WithShardID(shard cql.Option[uint32]) Route
func (r Route) String() string                      // "<host ID>/shard3 (dc1/r1)", "<host ID> (dc1/r1)", "<none>"
// Schema types: Keyspace, Table, TableOptions, Column, ColumnKind
// (ColumnKindPartitionKey, ...), ColumnOrder (ASC, DESC), Index, IndexKind,
// IndexTargetKind, View, Type, Function, Aggregate, ConsistencyMode
// (ConsistencyEventual, ConsistencyGlobal; Replication.Consistency, unset when unknown). Index.Target is the indexed column and TargetKind
// what of it (column, keys, values, entries, full); Index.BackingView is
// ScyllaDB's view that stores the index, which Keyspace.Views does not list.
// Keyspace.Functions and Aggregates are keyed by signature, "name(int,text)",
// "f(map<text,int>)": the argument types without spaces outside quoted names;
// Keyspace.Function(name, args...), FunctionsNamed(name), Aggregate and
// AggregatesNamed look them up, whatever the spacing of args.
// Aggregate.FinalFunc and StateFunc are cql.Option[Function]: FinalFunc unset
// when the aggregate has none, StateFunc always set on a loaded aggregate
// (Aggregate.ToCQL rejects a hand-built one without it). Keyspace, Table,
// View, Index, Type, Function, Aggregate, Column and TableOptions have Equal, which
// compares IDs and schema versions (Table.Version, View.Version: ScyllaDB's,
// zero on Cassandra) and compares CQL type text ignoring spaces outside quoted
// names; TableOptions hold no identity. Keyspace, Table, View, Index, Type,
// Function, Aggregate and Column have SameSchema, which ignores IDs, versions
// and the containing keyspace's name. HostSnapshot.SchemaVersion is
// read with the topology and goes stale after DDL; AwaitSchemaAgreement returns
// the agreed version. TableOptions.MemtableFlushPeriod and DefaultTTL are
// time.Duration; the options whose zero is not the server default are
// cql.Option, set by the loader and left out of ToCQL when unset:
// GCGrace and PaxosGrace (Option[time.Duration]), Min/MaxIndexInterval,
// BloomFilterFPChance, CRCCheckChance and the read repair chances. ToCQL
// also leaves out an empty SpeculativeRetry, Caching or Compaction and a nil
// Compression. Table.Flags is a TableFlags bit set (TableCompound,
// TableDense, TableSuper, TableCounter; Has, String); ToCQL writes WITH
// COMPACT STORAGE for a dense table and rejects a super or static compact
// one. TombstoneGC, PerPartitionRateLimit and
// Other (CQL literal text) hold ScyllaDB's extension options, and
// View.SynchronousUpdates its synchronous_updates.
// Keyspace.ToCQL builds statements from the metadata; Keyspace.ServerCQL is
// the server's DESCRIBE output, when it gave one.
type Mode /* ModeFull (zero, default), ModeReplication, ModeNone */

// package metrics
// Fields may be added later; read them by name and do not compare snapshots whole.
// cqltrace's reads are counted nowhere.
type Snapshot struct {
    Requests, Pages, Attempts uint64 // never decrease
    Errors uint64 // ErrorsOf breaks it down by cqlerr.Kind
    Retries, Speculations uint64 // retries the driver sent (RetryEvent.Applied not Stop); UNPREPARED repairs stay within their attempt
    Orphans uint64
    InFlight int
    Connections int // of every host pool, the control connection not included
    LatencyP50, LatencyP95, LatencyP99 time.Duration // of successful pages, send to response
    // unexported per-kind error counts: an array, no allocation per read
}
func (Snapshot) ErrorsOf(cqlerr.Kind) uint64
func (Snapshot) All() iter.Seq2[Series, float64] // every counter but the percentiles; errors_by_kind once per cqlerr.Kinds()
type Host struct {
    cql.Node // the host and the address the session connects to
    Attempts, Errors uint64 // per-pool atomic counters, per attempt; ErrorsOf breaks Errors down by kind (KindCanceled: speculation losers, caller cancellations)
    Prepares, Reprepares, PrepareErrors uint64 // the host's PREPAREs, as Snapshot counts them
    Orphans uint64 // streams the host's connections orphaned
    OffShardAttempts uint64 // attempts with routing.AttemptStart.ShardMiss
    NonReplicaAttempts uint64 // attempts with a token and without routing.AttemptStart.Replica
    TabletHints uint64 // responses with a tablet routing hint
    Connections, InFlight int
    ShardAwarePort bool // the pool dials the shard-aware port; false during the NAT fallback
}
func (Host) ErrorsOf(cqlerr.Kind) uint64
func (Host) All() iter.Seq2[Series, float64] // every numeric and bool field but Node, then errors_by_kind once per cqlerr.Kinds()
type Series struct {
    Name, Help string // "requests", "off_shard_attempts": no prefix, no unit suffix
    Counter bool // else a gauge
    Label, LabelValue string // errors_by_kind: "kind", Kind.String(); "" for an unlabeled series. Exporters key by (Name, Label)
}

// package routing
type HostSnapshot struct {
    cql.Node // HostID, Address (host:port or Unix socket path), AddrPort, Datacenter, Rack; the address the driver connects to
    RPCAddress netip.AddrPort // as the server reports it, before translation
    BroadcastAddress netip.Addr
    Shards uint32
    ShardingIgnoreMSB uint8
    Enabled, Connected, Up bool
}
type TokenRange struct { Start, End int64; Replicas []Replica } // (Start, End], Start < End: never wraps
func (r TokenRange) Contains(token int64) bool
```

Builder.WithMetadata's Metadata.Mode selects how much schema a session
loads (ModeFull when unset); topology always loads. Metadata.Keyspaces limits
schema to the named keyspaces, and Build adds the WithKeyspace keyspace to a
non-empty list.

metadata.Snapshot exposes immutable snapshots, with full existing schema
features: keyspaces, replication, tables, columns, ordered keys, UDTs, views,
indexes, functions/aggregates, recreation CQL, node addresses/tokens and
tablets. Retained snapshots survive refresh. Accessors returning existing
mutable metadata structs or exported slice/map fields return defensive deep
metadata copies; private hot routing uses immutable internal snapshots directly.
HostSnapshot separates enabled/connected/up state. Events have explicit
topology/status/schema/control/client-route variants and carry a generation.
Publication events are emitted only after the corresponding snapshot is visible.
A subscription has a bounded queue (positive Capacity; zero selects 64, negative
is invalid). On overflow the dispatcher discards queued deltas and queues one
event.KindOverflow carrying the highest discarded generation; the subscription
stays open and keeps delivering, and the dispatcher never waits on control I/O.
Resynchronize by reading Metadata again (or completing an explicit refresh if
freshness is required), and ignoring queued publication events at or below the
snapshot generation. Dropped tablet routing hints are not reported to
subscribers. This subscribe-before-snapshot rule also applies
to initial subscription. event.Subscription.Close is idempotent, cancels delivery
without requiring the caller to drain, and cannot block control work. Schema
refresh validates duplicate identities, key order, UDT cycles and type syntax;
an incomplete topology read cannot replace a complete valid snapshot. Bad
individual peers may be skipped with evidence; invalid tokens are never replaced
by random tokens. Recoverable keyspace errors preserve that keyspace's previous
schema and schedule retry, with newer drops winning. Refresh returns a
structured partial-refresh error when it preserves stale data. Fetches capture
change epochs; per-object drop and route-deletion tombstones fence out
superseded full/partial reads and recoverable-error fallback. Recreation
advances identity/epoch rather than allowing old results to resurrect an object.
Tombstones remain until no older fetch/feedback can publish.

AwaitSchemaAgreement checks the enabled hosts in one snapshot per check,
including zero-token hosts; filtered hosts are excluded, and so are hosts the
snapshot marks down unless `SchemaChange.Hosts` is `SchemaAgreementAllHosts`
(a skipped host is reported in `SchemaAgreementError.Skipped`). It queries each host
with a usable pool directly at ONE with idempotent typed queries. Missing/broken
peers prevent agreement and are retried until the minimum of caller/configured
agreement deadline; zero successes is never agreement.
Authorization/protocol/validation failures are terminal. Each retry takes a
fresh snapshot. Automatic handling of a successful DDL result additionally
requires that exact coordinator host identity to report successfully, even if a
later topology excludes or temporarily loses it; absence cannot count as
agreement. Manual agreement does not refresh metadata.
`Builder.WithSchemaChange`'s `SchemaChange.Wait` chooses what a
successful DDL waits for: `SchemaChangeWaitRefresh` (the zero value and default),
agreement and then a metadata refresh, `SchemaChangeWaitAgreement`, or
`SchemaChangeWaitNone`. Automatic agreement/refresh runs within the original operation context; failure reports
that the DDL already succeeded and never retries the successful DDL.

Session.Close atomically rejects new session work, sets Closed()==true, cancels
active requests/pagers and background control/pool work, and closes connections
to interrupt blocked I/O. It waits for accepted writers and driver workers to
finish and releases only undelivered/prefetched pages. A delivered current page
keeps its independent output owner until the application's next NextInto or
Rows/Page Close, so Session.Close cannot recycle a still-valid current row.
Shutdown and query input drains do not wait for that output owner or
independently retained PageLease objects. A subsequent NextInto releases the current
page and reports cqlerr.ErrClosed unless an earlier terminal error already won;
Rows/Page Close remains idempotent. Concurrent/repeated Session.Close calls wait
for the same shutdown completion and return the same shutdown result. Shutdown
drains all admissions made by this session.

Package `config` holds the configuration API. A `config.Config` is an
opaque, immutable value made only by `Builder.Build`; users never write a
`Config` literal or assign its fields. Each builder method sets one setting
and is named `With*` (`WithPort`, `WithTLS`, `WithConnectTimeout`), except `Build`
and `Clone`. Settings that belong together, with rules that span them, are one
value per setter, as `WithPool(config.Pool)` and `WithLimits(config.Limits)`
are: `WithTLS(config.TLS)`, `WithSocket(config.Socket)`,
`WithHeartbeat(config.Heartbeat)`, `WithMetadata(config.Metadata)`, `WithSchemaChange(config.SchemaChange)` and
`WithStartup(config.Startup)`. Each call replaces the whole setting, the zero
value is the default, a zero field keeps its default, and a field whose zero
is a value of its own is a `cql.Option` (`Heartbeat.Interval`, `Metadata.Refresh`,
`Metadata.ServerTimeout`, `Metadata.Mode`, and the
`Socket` options, where an option set to another value than its default is
required of a custom dialer's connection, and an unset one, or one set to its
default, applied best-effort). A set zero duration,
`cql.Some[time.Duration](0)`, written with its type because a bare `cql.Some(0)`
is an `Option[int]`, turns off a heartbeat,
periodic refresh, server timeout, the log rate limit or an
`execopt.Options` timeout; `Socket.ResetOnClose` sets a zero linger, which
resets connections on close. Cross rules are checked
within the one value, and the error's `Field` names the setter and its
message the field. An on/off setting takes a bool (`WithDiscovery(false)`),
a size or interval of a feature that is off by default turns it off at
zero (`WithErrorStatementText(0)`), and one that is on by default takes a
`cql.Option` whose unset value keeps the default and whose set zero turns it
off (`WithPreparedCacheSize(cql.Some(0))`, `WithLogRateLimit(cql.Some[time.Duration](0))`),
so no setting has a separate `No*` twin. A
nil provider or policy restores the driver's default in every setter
(`WithReconnect(nil)`, `WithDialer(nil)`), and a nil `Retry` or `RoutingPolicy` of
`WithDefaults` keeps the default, as the zero `TLS` restores plaintext; "off" is an explicit
value (`retry.NeverRetry{}`, a reconnect policy that declines,
`WithTimestampGenerator(config.ServerTimestamps)`, which sends no client
timestamp). Settings not
chosen keep the driver's behavior, and when a setting is chosen again the last
call wins. Setters store the latest value without validation or call history.
`Build` validates only the final configuration and returns its first typed
error; a `cql.ValidationError`'s `Field` names the setter to fix and its
message the limit. Correcting a setting clears the error on the next Build.
Optional zero durations disable their budget. `Build` parses the contact
points, rejecting one that holds a comma or whitespace (a list passed as one
string; `Field` "New" or "WithContactPoints", whichever passed them), calls `Validate` on each plugged-in value that implements
`cql.Validator`, the auth provider, address translator, dialer, resolver,
reconnect and connect-retry policies, conviction policy and TLS source (a nil
`*endpoint.Backoff` fails there too, not a panic),
with the setter as `Field` (`auth.Password` rejects credentials with NUL and
a blank allowed class, `endpoint.MapTranslator` a value with a port), checks
`WithKeyspace` like `Metadata.Keyspaces`, and asks the reconnect and
connect-retry policies once for attempt 1, rejecting a negative delay. A setting the server
or the socket counts in whole units rounds up: `Socket.Linger` to seconds,
`Metadata.ServerTimeout` to milliseconds. `WithPort` is also the port of discovered nodes whose metadata reports
none. Without it, contact points that all name one port make that port the
default; with it, `Build` rejects contact points that all name one other port,
unless discovery is off or client routes are set. `WithDefaults(execopt.Options)` replaces the complete execution defaults, laid over the driver's, which `Build` validates, naming the field in the error's `Field` ("WithDefaults.PageSize");
`Config.Defaults()` reads a built configuration's defaults back with every
field set, to derive another.
Slice inputs are copied; Build snapshots
configuration values while callback/provider objects remain shared and concurrency-safe.
These functions are the entry points:

```go
// package config
func New(dialect Dialect, contactPoints ...string) *Builder
func (*Builder) Build() (Config, error)
func (*Builder) Clone() *Builder // an independent copy to specialize
func (*Builder) WithDefaults(execopt.Options) *Builder // zero: the driver's defaults
func (Config) Defaults() execopt.Options
func (Config) Dialect() Dialect // the one passed to New
func (*Builder) WithLocalDatacenter(dc string) *Builder // none: inferred from the contact points
func (*Builder) WithLocalRack(rack string) *Builder
func (*Builder) WithHostFilter(keep func(metadata.HostSnapshot) bool) *Builder // one node: keep host.HostID == id
func (*Builder) WithPool(Pool) *Builder // PerShard or PerHost; nil: PerShard{}
func (*Builder) WithConnectRetry(endpoint.ReconnectPolicy) *Builder // nil: Connect tries once
func (*Builder) WithTLS(TLS) *Builder               // zero: plaintext
func (*Builder) WithSocket(Socket) *Builder         // zero: the defaults
func (*Builder) WithHeartbeat(Heartbeat) *Builder   // zero: 30s interval and timeout; Interval cql.Some[time.Duration](0): off
func (*Builder) WithMetadata(Metadata) *Builder     // zero: the defaults
func (*Builder) WithSchemaChange(SchemaChange) *Builder // zero: the defaults
func (*Builder) WithStartup(Startup) *Builder       // zero: the defaults
func (*Builder) WithClientRoutes(routes ...ClientRoute) *Builder // replaces all; none removes
func (*Builder) WithAuth(auth.Provider) *Builder
func (*Builder) WithResolver(endpoint.Resolver) *Builder
func (*Builder) WithAddressTranslator(endpoint.Translator) *Builder
func (*Builder) WithDialer(endpoint.Dialer) *Builder
func (*Builder) WithPartitioner(name string, routing.TokenPartitioner) *Builder
func (*Builder) WithReadStallTimeout(time.Duration) *Builder  // a socket that delivers nothing; not a request timeout
func (*Builder) WithWriteStallTimeout(time.Duration) *Builder // a socket that accepts nothing; not a request timeout
func (*Builder) WithLimits(Limits) *Builder // a zero field keeps its default
func (*Builder) WithTimestampGenerator(next func() time.Time) *Builder // sent in microseconds; nil: default; a zero time: none
func ServerTimestamps() time.Time // always the zero time: WithTimestampGenerator(ServerTimestamps) sends none
func (*Builder) WithPreparedCacheSize(n cql.Option[int]) *Builder          // unset: 1000; cql.Some(0): off
func (*Builder) WithLogRateLimit(window cql.Option[time.Duration]) *Builder // unset: 10s; cql.Some[time.Duration](0): off
type Limits struct {
    MaxFrameBytes, MaxDecompressedBytes, MaxPagingStateBytes int64 // 256 MiB, 256 MiB, 16 MiB
    MaxMetadataDepth, MaxPagingStates int                         // 64, 65536
    MaxRequestsPerConnection, MaxOrphanedStreams int              // 32768, 1024
}
type TLS struct { // set exactly one of Config and Source, or nothing
    Config   *tls.Config
    Source   endpoint.TLSSource
    Identity func(endpoint.DialTarget) endpoint.TLSIdentity
    Port     uint16 // TLS on its own port (native_transport_port_ssl)
    Fallback bool   // one-way plaintext fallback while enabling TLS
}
type Socket struct { // an option set to a non-default value is required, others best-effort
    LocalAddress              netip.Addr
    Nagle                     bool                      // false: off (TCP_NODELAY)
    Keepalive                 time.Duration             // positive enables; 0: off
    Linger                    time.Duration             // 0: the OS's
    ResetOnClose              bool                      // SO_LINGER 0
    ReceiveBuffer, SendBuffer int                       // 0: the OS's
}
type Metadata struct {
    Mode                   metadata.Mode             // zero: ModeFull
    Keyspaces              []string                  // empty: all
    Refresh, ServerTimeout cql.Option[time.Duration] // unset: 60s, derived from Timeout on ScyllaDB
    Timeout                time.Duration             // 0: 31s
    IgnoreEvents           []event.Kind
}
type SchemaChange struct {
    Wait          SchemaChangeWait // zero: SchemaChangeWaitRefresh
    Poll, Timeout time.Duration    // 0: 200ms, 60s; Build rejects Poll > Timeout
}
type Startup struct{ ApplicationName, ApplicationVersion, ClientID, CQLVersion string } // CQLVersion "": 3.0.0
type Pool interface{ /* sealed: PerShard, PerHost */ }
type PerShard struct {
    Connections    int              // 0: 1
    MaxExcess      cql.Option[int]  // unset: 2
    SourcePorts    PortRange        // zero: 49152-65535
    ShardAwarePort cql.Option[bool] // unset: true, false under WithClientRoutes
}
type PerHost struct{ Connections int } // 0: 1; never the shard-aware port
type PortRange struct{ First, Last uint16 }
func NewTLSFileSource(base *tls.Config, files TLSFiles, interval time.Duration) (*TLSFileSource, error) // 0: one minute
type ClientRoute struct { ConnectionID, Hostname string }

// package gocql
func Connect(context.Context, config.Config) (*Session, error)
```

`Connect` rejects the zero `Config`.

Configuration covers autodiscovery, timeouts, pools/shards/source ports,
DNS/dial hooks, TLS, auth-provider exchanges, LZ4/Snappy, coalescing/socket
options, address translation/filtering/client routes, startup identity and
configuration reporting, metadata scope/events/agreement,
execution defaults (retry, speculation), observers/logger and timestamp generation. The
native protocol version is not a setting: it comes from the session's dialect. TLS uses Go crypto/tls,
validates host/CA by default, and never downgrades after a TLS failure unless
`TLS.Fallback` allows a one-way fallback for nodes that do not speak
TLS yet: never after a verification failure, never for a node that has
answered TLS, and not at all once every node has. `TLS.Identity` returns
each dial's `endpoint.TLSIdentity{ServerName, VerifyName, ChainOnly, Verify}`:
the SNI, the name the certificate must match, a chain-only check, and a check
of its own over the `tls.ConnectionState`; a contact point's target has a zero
host ID. Session tickets are keyed by node. Each
auth exchange is per connection; providers are concurrency-safe. One TLS
configuration serves every node; without an explicit ServerName each
connection verifies the name it dials by: a contact point's configured name,
a DNS name the address translator returns, and otherwise the node's IP
address. A contact point verified by name therefore says nothing of the
discovered nodes, which are verified by IP: when no pool opens, `Connect`
fails with a `cqlerr.ConnectError` (`StageConnectionPools`) carrying each
pool's error, and a certificate that does not name the IP says to set
`ServerName` or `TLS.Identity`. `Builder.WithTLS` copies a
fixed `TLS.Config`; `TLS.Source` takes a `TLSSource`
(`TLSConfig() *tls.Config`) that the dialer asks for the config of every new
connection; open connections keep theirs, and a nil result
fails the dial. Build validates the source's config at that time. `TLSFileSource` (`NewTLSFileSource(base, TLSFiles, interval)`) loads the client
certificate/key and CA from files over base, fails if they cannot be loaded,
and rechecks them during a dial once interval has passed, keeping the current
files when a check fails; a session logs a rate-limited warning on a dial whose source reports a new error from an `Err() error` method, an `endpoint.ReportingTLSSource` as `TLSFileSource` is. Context-taking hooks honor cancellation; synchronous callbacks are
prompt/nonblocking and cannot reenter blocking Close/Wait. Client
routes supply per-connection-ID endpoint overrides and disable advanced shard
awareness (shard selection by source port through the shard-aware port), which
their proxy breaks, unless `PerShard.ShardAwarePort` is set true.
`WithPool(config.PerShard{...})` (the default) or `WithPool(config.PerHost{...})`
sizes the pool, the later call replacing the whole setting; `PerHost` dials
the regular port only and keeps no per-shard excess, which its type, not a
cross-setter rule, expresses. `Build` rejects `PerShard.SourcePorts` where
no shard-aware port is dialed. `WithConnectRetry` retries `Connect`'s first
connection under an `endpoint.ReconnectPolicy`, resolving the contact points
again in each round, never after rejected
credentials, an invalid request or a `ServerMismatchError`. Keepalive, orphan-stream budget, connection repair and
graceful close remain separate from user-request timeout.

Errors live in package `cqlerr` and preserve `errors.Is`/`errors.As` and
server error codes/details. A failed request returns an `*ExecutionError`,
which unwraps only the error the request stopped with, lists every failed
attempt (`AttemptFailure`, whose `ExecutionStatus`, `Speculative` and
`Latency` are the attempt's, and whose `Err` reports that `ExecutionStatus`
through `ExecutionStatusOf`; `FinalAttempt()` returns the one whose error
ended the request, none for a cancellation or a request never sent, and
`FinalAttemptOf(err)` finds it through the `ExecutionError` in `err`) and
reports an `ExecutionStatus` (`NotExecuted`, `MaybeExecuted`,
`PartiallyExecuted`, and `Executed`, which `ExecutionStatusOf(nil)` returns;
`ExecutionStatusOf(err)`; compare with `==`, as the
numeric order is not the severity order). `NewExecutionError(err, status,
attempts...)` builds one for tests of code that handles a call's error, and
`WithServerMessage(err, message, warnings...)` gives a server error the
message and warnings a server sends; `ExecutionError.StatementKind` records
the request's resolved statement kind, `Batch` the kind of batch it sent
(unset for a single statement), and `Keyspace` and `Table` its table,
which `Error` names when it names no statement. `AttemptAs[T](err)` finds an error of
type `T` in `err`, then in the attempts, newest first, and `AttemptIs(err,
target)` is its `errors.Is` counterpart; `AttemptFailureAs[T](err)` also returns
the attempt that failed with it. An `ExecutionError` literal reports the most
severe status of its attempts, or `MaybeExecuted`, the zero status. `ConditionalUnknown(err)` reports a
possible conditional request (any `StatementKind` but `OrdinaryStatement`) that may have applied, whatever ended it; a SERIAL read
reports `OrdinaryStatement` and is not one. The driver's own timeout ends a request
with `ErrRequestTimeout`, which matches `context.DeadlineExceeded` and is
`KindTimeout`; the caller's own deadline, like its cancellation, is
`KindCanceled`. `KindOf(err)`
groups any error by `Kind` (`KindTimeout`, `KindUnavailable`, `KindOverloaded`,
...), including an error of another package that implements
`interface{ Kind() Kind }`, and a wrapper (`ConnectError`,
`PartialRefreshError`) reports its most important cause's kind, and `Kind.Transient` reports whether trying again can help;
`Retryable(err)` adds the execution status, the request's resolved
idempotence (`ExecutionError.Idempotent`) and statement kind
(`OrdinaryStatement` only, as `retry.Attempt.Retryable` requires), for the
error a call returns; a retry policy reads `retry.Attempt.Retryable()`.
An error without an `ExecutionError` that is a `ConnectError`,
`PartialRefreshError` or an explicit agreement's `SchemaAgreementError` is
retryable when its kind is transient; any other, such as an attempt's error,
only when its kind is transient and `ExecutionStatusOf` reports `NotExecuted`.
Neither retries a schema change the server applied whose agreement failed
(a `SchemaAgreementError` with `Applied`); the caller awaits agreement
instead. `SchemaAgreementError.Kind()` is its cause's kind.
Schema agreement, explicit or after a schema change statement, fails with
`SchemaAgreementError{Applied, Versions, Unreachable, Skipped, Err}`: `Applied` for a
schema change the server applied (the request is `PartiallyExecuted`), the
last check's version per host, unreachable hosts and skipped down hosts, and the cause, which is
`ErrRequestTimeout` when the agreement timeout ran out. Driver
conditions are sentinels tested with `errors.Is`: among them `ErrBusy`,
`ErrClosed`, `ErrStaleRows`, `ErrNoKeyspace`,
`ErrNoTable`, `ErrNoCurrentRow`, `ErrRequestTimeout`, `ErrNoConnections`,
`ErrPagingNoProgress` and
`ErrPagingStateLimit`; `ErrPlacementUnknown`, `KindUnavailable`, is a tablet
token whose placement the snapshot does not hold yet; `ErrNoKeyspace` and `ErrNoTable` are metadata lookup
errors that a server's CodeInvalid error for a missing keyspace or table also
matches, on a best-effort reading of its message; a released borrowed view reports `cql.ErrReleased`,
which package `cql` defines. Typed driver errors include `ValidationError`,
`UnsupportedSettingError`, `CodecError` (column/index/nested path and stage),
`ProtocolError` (offset/stage; one type for frame violations, which have stage
"frame" and offset -1, and for data that does not decode),
`SchemaChangedError` (whose `Reason` is a `SchemaChangedReason`:
parameters, routing, statement kind or a dependency; its `Statement` follows
`WithErrorStatementText` and its message never names it), `ServerMismatchError`, `ConnectError` (whose `Stage` is
a `ConnectStage`: `StageControlConnection` or `StageConnectionPools`), `HostFailure`,
`PartialRefreshError`, `SchemaAgreementError`, `StreamCapabilityError` and
`StreamCapacityError`. `cqlerr` exports only sentinels the driver returns.

Every server error implements the sealed `ServerError` (`Code() ErrorCode`,
`Message() string`, `Warnings() []string`, `Kind() Kind`) and is a concrete `XxxError` type
per code with its details (`WriteTimeoutError`, `UnavailableError`, ...);
codes without details are `OtherServerError`. `ErrorCode` is a typed `uint16`
with one `CodeXxx` constant per native protocol code; it implements `error`,
and each server error matches its own code, so
`errors.Is(err, cqlerr.CodeOverloaded)` works through any wrapper;
`ErrorCode.Kind()` is the kind `KindOf` reports for the code
(`KindRateLimited` for `CodeRateLimitReached`), and
`retry.Safe` classifies server errors by code. `CodeOf(err) (ErrorCode, bool)`
reads the first server error's code, since `errors.As` into an `ErrorCode`
never matches a server error; a bare `ErrorCode` used as an error is
classified by `KindOf`, `ExecutionStatusOf`, `Retryable` and `retry.Safe` as
the server error of that code. `NewOtherServerError`, for
tests, panics for a code the driver always decodes into its own type,
`CodeRateLimitReached` included: build a `RateLimitReachedError`. Unrecognized future server errors are `OtherServerError` and retain their code
and message. A read or write failure's `ErrorMap` maps each failed replica's
`netip.Addr` to a `FailureReason`, a typed `uint16` whose `String` prints the
server's name, or the number for a code the driver does not name. Invalid lengths and metadata never panic or allocate based on
unbounded advertised counts.

### Transport setup details

A Unix maintenance target is the single contact point `unix:/absolute/path`;
a bare absolute path is accepted as a convenience. `Build` turns host discovery
off unless `WithDiscovery` is set explicitly; explicit discovery, TLS, and an
explicit `Socket.LocalAddress` on this transport fail with a
cql.ValidationError wrapping a cqlerr.UnsupportedSettingError, whose `Field`
and `Setting` name the setter (`WithDiscovery`, `WithTLS`, `WithSocket`), and
mixing Unix and TCP contact points fails
validation. Default shard settings do not target a Unix socket. An
endpoint.Dialer receives an endpoint.DialTarget with Network `unix` and the
exact path as DialAddress; an unknown bootstrap host address is invalid rather
than a fabricated TCP endpoint. A
socket represents only its reconciled local host, so remote strict targets fail.
For example:

```go
cfg, err := config.New(config.ScyllaV4, "unix:/run/scylla/cql.m").Build()
session, err := gocql.Connect(ctx, cfg)
```

```go
// package endpoint
type DialTarget struct {
    Network, DialAddress string // the resolved address to dial
    LocalAddress netip.AddrPort
    Endpoint Address // the translated endpoint; its host may be a DNS name
    Host metadata.HostSnapshot
    ShardID cql.Option[uint32]
    Kind PortKind // zero for a Unix socket
}
type Dialer interface { DialContext(ctx context.Context, target DialTarget) (net.Conn, error) }
type DialerFunc func(ctx context.Context, target DialTarget) (net.Conn, error)
type DefaultDialer struct{} // dial bounded by its context; options set afterwards
type Resolver interface {
    LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error)
}
type Peer struct {
    RPCAddress                                   netip.AddrPort // rpc_address and Port, as metadata.HostSnapshot.RPCAddress
    BroadcastAddress, ListenAddress, PreferredIP netip.Addr
    Datacenter, Rack                             string
    HostID                                       cql.UUID
    Port, ShardAwarePort, ShardAwarePortTLS      uint16 // a PortTLS addr carries config.TLS.Port
}
type Translator interface {
    Translate(ctx context.Context, peer Peer, addr netip.AddrPort, kind PortKind) (Address, error)
}
type TranslatorFunc func(ctx context.Context, peer Peer, addr netip.AddrPort, kind PortKind) (Address, error)
func MapTranslator(addrs map[netip.Addr]string) Translator                  // by IP to an IP or DNS name, keeping the port
func MapAddrPortTranslator(addrs map[netip.AddrPort]Address) Translator   // by address and port, as for Docker Compose
type PortKind uint8 // PortCQL, PortTLS, PortShardAware, PortShardAwareTLS
type Address struct { Host string; Port uint16 } // Host: an IP address or a DNS name
func AddressOf(netip.AddrPort) Address
func (Address) String() string
type ReconnectPolicy interface { Delay(r Reconnect) (time.Duration, bool) }
type ReconnectFunc func(r Reconnect) (time.Duration, bool)
type Reconnect struct {
    Err     error                 // the failure before this attempt; nil for a node's first and for Build's probe
    Host    metadata.HostSnapshot // the node under ReconnectHost; zero under ReconnectConnect
    Attempt int                   // 1-based
    Source  ReconnectSource       // ReconnectHost (WithReconnect) or ReconnectConnect (WithConnectRetry)
}
type ReconnectSource uint8 // ReconnectHost, ReconnectConnect; String
type Backoff struct { // a ReconnectPolicy and a cql.Validator: negative Min or Max is rejected; the zero Backoff is the default
    Min, Max    time.Duration // 0: 1s, 32s; a zero Max is Min when that is larger; Max below Min waits Min
    MaxAttempts int           // 0: unlimited
    NoJitter    bool          // the computed delay, not one from half of it up to it
}

// package auth
const (
    PasswordAuthenticator           = "org.apache.cassandra.auth.PasswordAuthenticator"
    ScyllaTransitionalAuthenticator = "com.scylladb.auth.TransitionalAuthenticator"
    ScyllaSaslauthdAuthenticator    = "com.scylladb.auth.SaslauthdAuthenticator"
)
type Provider interface {
    Start(ctx context.Context, info StartInfo) (Exchange, cql.Nullable[[]byte], error)
}
type StartInfo struct { // what the driver tells a provider about one connection
    TLS           *tls.ConnectionState // nil on a plaintext connection
    Authenticator string               // the server's authenticator class
    Target        endpoint.DialTarget  // host, dialed endpoint (DNS name), port kind, shard
    Downgraded    bool                 // fell back to plaintext under config.TLS.Fallback
}
type Exchange interface {
    Challenge(ctx context.Context, challenge cql.Nullable[[]byte]) (cql.Nullable[[]byte], error)
    Success(ctx context.Context, message cql.Nullable[[]byte]) error
    Close()
}
var ErrNotAllowed error // KindUnauthorized: the server's class is not allowed, or the connection fell back from TLS
var ErrNoProvider error // KindUnauthorized: the server asks for authentication and WithAuth is not set
func Password(username, password string, allowed ...string) Provider // none allowed: any authenticator class
func PasswordFunc(get func(ctx context.Context) (user, password string, err error), allowed ...string) Provider // get per connection
```

A `Provider.Start` error that `cqlerr.KindOf` classifies as
`KindUnauthorized`, such as one wrapping `auth.ErrNotAllowed`, ends
`WithConnectRetry` at once, as does `auth.ErrNoProvider`; any other error is retried as a connection
failure.

The context-aware endpoint.Dialer contract applies to all new connections.
DefaultDialer implements the raw target contract; DialerFunc adapts a
function. A Translator returns `AddressOf(addr)` when no translation applies.
The driver asks it, on every dial, only for the endpoint that dial opens,
named by its `PortKind`: a shard-aware port when the connection picks its
shard by port, else the CQL or TLS port. An error fails the dial of a CQL or
TLS port like a dial error; for a shard-aware port the dial falls back to the
CQL or TLS port. A DNS host is resolved once per dial through the session
resolver within the DNS timeout, as client route names are, keeping the
address the node was dialed on while the name still resolves to it, and
becomes the default TLS name of a TLS connection dialed on that endpoint. Exchange
bytes are borrowed both ways: a server message is valid during the call, and
a returned response stays unchanged until the exchange is called again. TCP endpoints and source ranges are selected before hooks;
TLS containers,
trust-pool containers and certificate byte arrays are snapshotted. Private keys,
callbacks, parsed trust-certificate objects and session caches/providers retain
their immutable/shared concurrency obligations. A superseded endpoint, route or sharder opening is closed.

The per-connection setup deadline starts before its target resolution and is
not restarted for translation, raw dialing, TLS, authentication, initial USE,
REGISTER, or final target validation. DNS's local timeout only shortens lookup.
Each resolved contact/opening owns its deadline, even when aliases or ports
share an IP. A failed physical opening can be retried under a new attempt budget
and reconnect policy; it never extends the spent attempt or caller deadline.

## Struct mapping, documentation and stopping iteration

Public Statement, cql.StreamStatement, execopt.Options and execopt.StreamOptions
records expose their fields directly in package documentation.
execopt.CompiledOptions.Values returns public execopt.Options. The high-level codec and observer
interfaces expose their methods; lower-level plan contracts are documented in
docs/source/custom-codecs.md. Facade adapters copy settings only, never payloads
or codec plans, and introduce no serializer.

cmd/cqlgen generates a struct mapping as a `func (T) CQLFields()
cql.StructFields[T]` method, the `cql.FieldMapper[T]` that ParamsOf, RowOf and
StreamRowOf (through `StructFields.StreamColumns`) find in the method set of T
or *T, with a `var _ cql.FieldMapper[T] = T{}` assertion, so there is no
registry and no dependence on package initialization order. Generated struct mappings honor cql.WithCodec and
cql.WithStreamDecoder at construction. `cqlgen -udt=T` also generates a
`func (T) CQLCodec() cql.Codec[T]` method, the `cql.CodecProvider[T]`, returning
`cql.UDTCodec(cql.ParamsOf[T](), cql.RowOf[T]())`,
built once, so every mapping finds T's codec for fields of T and of types
derived from it, and emits nested codec expressions, such as
`cql.SliceCodec(cql.PointerCodec(cql.Int32Codec))`, for derived field types.
Recognized built-in tags take precedence over type overrides; overrides replace
untagged and custom-expression defaults of the matching Go type. Unaffected
custom-expression defaults retain their generated implementations. Each mapping
is independent and generated defaults are never mutated. Option scopes:
WithCodec applies to ParamsOf, RowOf and CodecOf, WithEncoder to ParamsOf and OneParamOf,
WithDecoder to RowOf and CodecOf,
ReuseBuffers to RowOf, IgnoreUnknownFields to RowOf, cql.StreamRowOf and the
UDT constructors, and cql.WithStreamDecoder to cql.StreamRowOf; the other
functions reject them with a
ValidationError. No per-row override resolution is permitted.

All Each callbacks may return gocql.StopIteration or a chain of single-error
wrappers to stop successfully. Joined errors remain failures. Only callback returns recognize this signal:
decoder/transport errors are never suppressed. Normalize successful stopping
before request metrics and observers. No later row callbacks or continuation
pages run. Ordinary callback errors remain failures. Result.FetchedRows continues
counting fetched response rows, rather than callback invocations.

execopt.Options are written, execopt.CompiledOptions are passed. Compile recurring settings once;
request-specific options may be compiled for one-shot calls. Worker settings remain
immutable and request context deadlines need no new options compilation.
