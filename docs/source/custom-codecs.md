# Custom codecs

Most applications compose `Params`, `Row`, `cql.StreamRowWithReset`, or their
struct-mapping counterparts, and need no codec of their own. When a type
does need one, pick the smallest tool that fits:

- A type that converts to and from one a built-in codec maps takes
  `cql.ConvertCodec(cql.Int32Codec, to, from)`, which maps it through
  `Int32Codec`; `to` and `from` return an error for a value that does not
  convert, which fails the encode or decode as a `CodecError`.
  `cql.ConvertEncoder` and `cql.ConvertDecoder` convert one direction.
- A type with `MarshalText` and `UnmarshalText` maps a text or ascii column
  with `cql.TextMarshalerCodec[T]()`, which validates the text for the
  column's kind, as well as a decimal, varint, uuid, timeuuid, inet, date,
  time, timestamp or duration column through the value's canonical text,
  and one with `MarshalBinary` and `UnmarshalBinary` a blob column with
  `cql.BinaryMarshalerCodec[T]()`. A struct mapping, `CodecOf` and
  `OneColumnOf` derive these for a field type with no other codec,
  choosing the text or the binary methods by the column's kind. A struct
  type with such methods, such as `civil.Date`, maps through them too,
  whether or not its fields are exported: it maps a UDT or a tuple column
  by its fields and any other column through its methods, whichever the
  column is when the plan compiles, and `cmd/cqlgen` follows the same
  rule.
- Any other scalar takes `cql.ScalarCodec(kinds, encode, decode)`: `encode`
  writes the cell's body with the `ValueWriter`, and `decode` gets the
  column's `DataType`, which tells which of `kinds` it is, and reads the
  body from a byte slice that borrows the response, as `UnmarshalText` and
  `UnmarshalBinary` get theirs, so it copies whatever part the value keeps.
  The codec checks the column kind, fails on NULL with an error matching
  `cql.ErrNull`, and clones values as they are.
- A collection, pointer or UDT of such a type composes its codec, or one
  direction of it: `cql.SliceCodec`, `cql.MapCodec`, `cql.PointerCodec` and
  `cql.UDTCodec`, with `SliceEncoder`/`SliceDecoder`,
  `MapEncoder`/`MapDecoder` and `PointerEncoder`/`PointerDecoder` for an
  encoder or a decoder alone, as `ListEncoder` and `ConvertEncoder` do.

<!-- snippet: skip -->
```go
// Fixed4 is a fixed-point number stored in a blob column as the 8-byte
// count of ten-thousandths.
type Fixed4 struct{ units int64 }

var fixed4Codec = cql.ScalarCodec([]cql.Kind{cql.KindBlob},
    func(w *cql.ValueWriter, v Fixed4) error { return w.Uint64(uint64(v.units)) },
    func(_ cql.DataType, b []byte) (Fixed4, error) {
        if len(b) != 8 {
            return Fixed4{}, fmt.Errorf("fixed4 needs 8 bytes, got %d", len(b))
        }
        return Fixed4{units: int64(binary.BigEndian.Uint64(b))}, nil
    })

// Struct mappings, CodecOf and OneColumnOf use it for Fixed4, *Fixed4,
// []Fixed4 and map values of Fixed4.
func (Fixed4) CQLCodec() cql.Codec[Fixed4] { return fixed4Codec }

type Level int // with MarshalText and UnmarshalText

var levelCodec = cql.TextMarshalerCodec[Level]()
```

`ExampleScalarCodec`, `ExampleTextMarshalerCodec` and
`ExampleBinaryMarshalerCodec` in the `cql` package run these. A type that is a field of struct mappings carries its codec in a
`CQLCodec() cql.Codec[T]` method, as above, which the mappings find for `T`,
`*T`, `[]T` and map values of `T`. Wrap a codec in `cql.NullableCodec` or
`cql.PointerCodec` for a column that may be NULL.

## NULL

A plan never passes a NULL cell to the `Decode` method of a decoder you
write. It fails with an error matching `cql.ErrNull` without calling the
decoder, unless the decoder implements `cql.NullDecoder[T]`:

<!-- snippet: skip -->
```go
type NullDecoder[T any] interface {
    DecodeNull(DataType) (T, error)
}
```

Then the plan calls `DecodeNull` with the column's type instead, and uses
the value it returns. The driver's null-aware codecs implement it:
`NullableCodec`, `PointerCodec`, the collection codecs (NULL is a nil
slice or map), `ValueCodec` (a NULL `Value`), `ByteSliceCodec` and
`IPCodec` (nil), and the wrappers that ask the codec they wrap. The rule
holds for struct fields, `OneColumn`, collection elements, `ValueAs`,
`RowReader.ReadColumn` and the codecs of `CQLCodec` methods. The check is
one branch on the cell's state and does not allocate.

## Contracts

To write a codec by hand, implement these public contracts from
`github.com/scylladb/gocql/v2/cql`; the streaming ones carry a `Stream`
prefix.

<!-- snippet: skip -->
```go
type Encoder[T any] interface {
    CheckType(DataType) error
    Encode(*ValueWriter, T) error
}
type Decoder[T any] interface {
    CheckType(DataType) error
    Decode(ValueReader) (T, error)
    Clone(T) T
}
type Codec[T any] interface {
    Encoder[T]
    Decoder[T]
}

type ParamEncoder[P any] interface {
    Compile(Columns) (CompiledParams[P], error)
}
type CompiledParams[P any] interface {
    Encode(*ParamWriter, P) error
}
type RowDecoder[R any] interface {
    Compile(Columns) (CompiledRow[R], error)
    Clone(R) R
}
type CompiledRow[R any] interface {
    DecodeInto(*RowReader, *R) error
}

type StreamDecoder[T any] interface {
    Compile(DataType) (CompiledStreamValue[T], error)
    Reset(*T)
}
type CompiledStreamValue[T any] interface {
    Reset(*T)
    DecodeInto(*StreamValueReader, *T) error
}
type StreamRowDecoder[R any] interface {
    Compile(Columns) (CompiledStreamRow[R], error)
    Reset(*R)
}
type CompiledStreamRow[R any] interface {
    Reset(*R)
    DecodeInto(*StreamRowReader, *R) error
}
```

`CheckType` and `Compile` validate complete metadata, including nested types
even when the eventual value is NULL or empty. Return an error for an
unsupported descriptor or mapping, and never return a nil plan on success.
Resolve column names, positions, child codecs and field mappings during
compilation. A plan is immutable and safe to share across independent
executions. It must not retain a reader, writer, destination, or mutable
per-execution state.

Use `ParamWriter.WriteParam` for each parameter in physical server order and
`RowReader.ReadColumn` for each buffered result column. `RowReader.SkipColumn` skips an ignored
column. Scalar encoders write a cell's body using `ValueWriter`; the driver
owns length framing and rolls back failed encodes. `ValueReader` is a value
snapshot; its cursors are independent, and a `ValueCursor` is an
`io.Reader`. Width, state and payload validation
still runs for each value after metadata compilation.

The driver clears a non-nil destination to the zero `R` before it calls a
custom `CompiledRow.DecodeInto`, which then writes the row's fields. Return a
validation error for a nil destination. It may partially update a destination
on error. Avoid retaining the destination or building field mappings
repeatedly inside the row loop.

`Decoder.Clone` and `RowDecoder.Clone` recursively detach borrowed storage,
including nested collection elements; the driver detaches a custom plan's rows
with the `RowDecoder.Clone` of the decoder that compiled it. `RowDecoder.Clone`
must work before any successful `Compile`; do not implement it by remembering
the last compiled plan. `One` detaches borrowed fields before returning.
`Each` callback fields expire when the callback returns; a cursor's borrowed
fields expire on advancement or Close unless a `PageLease` retains their page.
Clone retained values explicitly.

Streaming plans write into caller storage. `Reset` clears logical
values while preserving mapped buffers and nested capacity. It runs before
decoding each row or value. `StreamDecoder.Reset` and `StreamRowDecoder.Reset`
reset a field the result does not select, such as a struct field of a UDT
field the server lacks, without a compiled database type or columns. Use `cql.StreamRowReader.ReadColumn` with a checked child plan. Do not adapt a
buffered decoder by accumulating an entire streamed cell.

A streaming decoder that fills a slice makes room for its elements with
`cql.StreamValueReader.Reserve`. Within the slice's capacity it does
nothing. Beyond it, it grows the slice when the row's growth budget,
`execopt.StreamOptions.MaxGrowBytes` (1 MiB per row unless set), covers the
extra bytes, and otherwise
fails with `cql.StreamCapacityError`. The built-in decoders use it too, so
they share one budget per row. A decoder that does not use it must report
`cql.StreamCapacityError` when caller capacity is insufficient rather than
grow payload buffers. Only a true
`NextInto` publishes a complete row; a failure can leave earlier destination
fields changed.

A scalar stream decoder that keeps no compiled state and does not reuse the
destination's storage needs only its decode function:
`cql.StreamScalar` checks the column's kind at `Compile`, fails a NULL
cell with an error matching `cql.ErrNull` (a struct mapping reads it as the
zero value unless `NullAsError` or `notnull` applies), resets to the zero
value, and fails when the function leaves bytes unread:

<!-- snippet
type Cents int64
-->
```go
var streamCents = cql.StreamScalar([]cql.Kind{cql.KindBigInt},
    func(r *cql.StreamValueReader, dst *Cents) error {
        v, err := r.Uint64()
        *dst = Cents(int64(v))
        return err
    })
```

`cql.DecodeStreamRow` checks a `StreamRowDecoder` without a cluster: it
compiles the decoder against columns typed as the given `Value`s are, then
resets the destination and decodes the row into it, as `cql.DecodeRow` does
for a buffered `RowDecoder`. See [streaming](statements/streaming.md) for cursor ownership,
receive modes and complete caller-storage examples.

For request observations, set the `Request` or `Attempt` hook of
`observe.Hooks` (see
[Tracing](tracing.md)). The driver shares observer and policy objects across
executions; implementations must support concurrent calls. `Each` treats a
callback's `gocql.StopIteration` as success before notifying observers. Actual
callback errors remain failures.
