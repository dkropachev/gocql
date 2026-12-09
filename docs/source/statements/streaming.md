# Streaming into caller storage

`session.PrepareStream(ctx, cql.StreamSelect(text, params, decoder))`
prepares directly for caller-storage decoding. `StreamSelect` pairs with
`cql.Select`: its statement is idempotent, and `PrepareStream` rejects it with
a `cql.ValidationError`, before anything is sent, when its CQL is not a
`SELECT` or is conditional. Build any other streaming statement, such as a
conditional write returning rows, with `cql.NewStreamStatement`, which, as
`cql.NewStatement`, is not idempotent until `WithIdempotent(true)`. Its immutable
`PreparedStream` handle can be shared; `prepared.Worker(execopt.StreamOptions{})` creates
a `StreamWorker` for one goroutine. Streaming is always prepared; `Rows` supplies the
streaming decoder. The worker's `Run(ctx, parameters)` method returns a cursor; `NextInto(&row)` decodes
into caller storage, which it reuses from row to row. By default it buffers a complete response page on
normal multiplexed connections. `execopt.StreamOptions{Incremental: execopt.IncrementalLimits{Enabled: true}}` selects
bounded incremental receive through an exclusive connection reservation. The standalone
[`examples/streaming/main.go`](../../../examples/streaming/main.go) program
creates and drops its own keyspace, checks exact results and backing identity,
seeds nested blob buffers, exercises worker admission and transport drain, and
runs through the normal public package build. It accepts protocol, compression,
authentication and verified TLS options; see `go run ./examples/streaming -h`.

<!-- snippet
func consume(Download) {}
-->
```go
type Download struct {
    ID      int32
    Payload []byte
    Pieces  [][]byte
}
var row Download
prepared, err := session.PrepareStream(ctx, cql.StreamSelect(
    "SELECT id,payload,pieces FROM app.downloads", cql.NoParams, cql.StreamRowOf[Download]()))
if err != nil { return err }
worker, err := prepared.Worker(execopt.StreamOptions{})
if err != nil { return err }
defer worker.Close()
stream, err := worker.Run(ctx, cql.NoParams)
if err != nil { return err }
defer stream.Close()
for stream.NextInto(&row) {
    consume(row) // Finish synchronous access before reusing the destination.
}
return stream.Err()
```

`cql.StreamRowOf` maps a struct by column name, as `cql.RowOf` does, with
the streaming decoders: a `string` field decodes text, a `[]byte` field a
blob (`cql:"name,stream=TextBytes"` picks text into `[]byte`, and
`stream=VarintBytes` a varint), and lists, sets and vectors decode into
slices or arrays. A `stream=` tag names a decoder without its `Stream`
prefix: `stream=Decimal` is `cql.StreamDecimal` and `stream=DecimalParts`
`cql.StreamDecimalParts`. A field with no `stream=` tag reads its `codec=`
tag as the tag of the same decoder, `codec=SetCodec` as `stream=Set` and
`codec=StringCodec` as `stream=String`; any other `codec=` tag, such as a
Go expression for `cmd/cqlgen`, fails unless the field has a `stream=` tag
or `cql.WithStreamDecoder` maps its type. `cql.StreamRow` and
`cql.StreamRowWithReset` map columns by hand, for an accessor that is not a
plain field or for state to clear between rows.

`stream.All(&row)` is the range form of the same loop: it yields `&row` for
each row, yields any error once, and closes the stream when the loop ends,
so `break` releases the execution:

<!-- snippet
type Download struct{ ID int32 }
var stream *gocql.RowStream[Download]
var row Download
func consume(Download) {}
-->
```go
for r, err := range stream.All(&row) {
    if err != nil { return err }
    consume(*r) // r is &row.
}
```

Choose execution and receive behavior independently:

| Use case | API and behavior |
| --- | --- |
| Ordinary application reads | `One` for an owned result, `Each` for synchronous consumption, or `Run` for a borrowed cursor |
| Reusing caller output buffers with normal connection multiplexing | Page-buffered `StreamWorker`, the default |
| Large responses needing bounded receive scratch | `StreamWorker` with a set `Incremental`, reserving one connection |

Both stream modes decode into caller-owned output. Page buffering holds a full
page; incremental mode bounds receive scratch and has the protocol/compression
restrictions below. Caller-buffer capacity is a separate budget in both modes.

Decoders write a value into the destination's storage, at any
depth (a blob, a list or set and its elements, a map's entries, a
`StreamCell`, a `DecimalParts`' digits), and grow a `[]byte` or slice that
is too small while the row's growth stays within
`execopt.StreamOptions.MaxGrowBytes`, counted as elements times their size.
Unset, it allows 1 MiB per row, in either mode; a grown destination keeps its
capacity for later rows, so a stream of similar rows allocates on its first
rows only. A value that would exceed the budget fails the row with
`cql.StreamCapacityError`, inside a `cql.CodecError` naming the column, before
writing that value body. Its `Required` and `Available` count elements of
`ElementBytes` bytes each, `BudgetBytes` is the row's whole budget and
`UsedBytes` how much of it earlier values of the row had spent. Earlier fields may
already have changed. For rows larger than 1 MiB, raise the budget, or seed
the outer slice slots and each nested slice's capacity before the first
NextInto. `cql.Some(0)` disallows growth, for a stream whose seeded
capacities are exact: an oversized value then fails instead of allocating.
Provision capacity from the application's bounds, not from untrusted remote
lengths. A custom decoder grows its slices within the same budget with
`cql.StreamValueReader.Reserve`. Reset clears logical values recursively
while preserving mapped capacity. `cql.StreamRowWithReset`'s callback, which
may be nil, clears unmapped application state; it must preserve mapped
buffers. `cql.StreamRow(fields...)` is `cql.StreamRowWithReset(nil,
fields...)`. Custom decoders and plans have the same responsibility in their
`Reset`. Like `RowWithReset`, `cql.StreamRowWithReset` needs a field for
every result column and a column for every field; `cql.StreamSkipColumn`
skips a column.

Only a true NextInto return publishes a complete validated row. Truncation,
capacity errors, cancellation, malformed text or integrity failure are terminal
and can leave partial destination data. Rows already delivered are never
replayed. Close cancels and joins in-progress NextInto destination access;
caller storage stays valid after Close. Concurrent NextInto calls are rejected.

One worker permits one active execution; overlapping `Run` calls return
`cqlerr.ErrBusy`.
Parameters are copied on admission and retries/pages share that owned snapshot.
Close the cursor on early termination; the worker's next `Run` waits for the
previous execution's accepted writes to drain. `worker.Close()` permanently
stops admission and cancels the active execution; `worker.Wait(ctx)` waits for
its drain. Session close cancels and joins
workers and writers. Output already decoded remains caller-owned.

Page-buffered memory is proportional to concurrent response pages and remains
bounded by configured frame/decompression limits. Incremental mode reserves
one configured connection through idle time and all pages; independent workers
may wait for pool capacity. Both modes disable prefetch/speculation.

The following receive capability and scratch limits apply to explicit
**incremental** mode. Default page buffering supports all normal buffered
protocol/compression combinations.

| Streaming mode | Behavior |
| --- | --- |
| Protocol 4, raw or TLS, no compression | Incremental receive into caller storage |
| Protocol 5, raw or TLS, no compression | Checked segments with bounded staging |
| Protocol 5, raw or TLS, LZ4 | Bounded segment decompression |
| Protocol 4, LZ4 or Snappy frame compression | Explicit `StreamCapabilityError` before streaming submission |

Idle receive caching is bounded by 16 MiB in total, 9 MiB per object and 64
objects per session.

Protocol 4 uncompressed raw/TLS and protocol 5 uncompressed or LZ4 raw/TLS are
supported. Raw eligible payload reads target caller arrays directly; TLS,
segment integrity and LZ4 use bounded staging/transform units. Protocol 4 LZ4
or Snappy frame compression is explicitly rejected with cqlerr.StreamCapabilityError
before streaming submission. Incremental mode reports its capability error explicitly.
`execopt.StreamOptions` sets the discard (`DiscardBytes`) and growth
(`MaxGrowBytes`) budgets of either mode; the metadata, read-ahead and
transform budgets are the fields of the `execopt.IncrementalLimits` that
`Incremental` holds, so a buffered stream cannot be given them. A zero field
takes its default.
The `MaxFrameBytes`, `MaxDecompressedBytes` and `MaxMetadataDepth` fields of
`config.Limits`, which the configuration builder's `WithLimits` sets, bound
response sizes and nesting. A limit error is terminal. `stream.Result()` reports the attempts
and, in `FetchedRows`, the rows of every page received, which can exceed the
rows `NextInto` delivered when iteration stopped early;
`stream.OutputStarted()` reports whether a row reached caller
storage, so that a failed stream may have left a partial row there.
`stream.All(nil)` allocates one destination and decodes every row into it,
reusing its storage, so copy what must outlive the iteration.

Lists, sets, and maps decode NULL as empty, matching buffered decoding, while
preserving the destination's capacity. `cql.StreamNullable` preserves the
NULL/present distinction. Vectors remain strict about their dimension and need
`cql.StreamNullable` for NULL. This policy does not permit NULL collection elements.
`cql.StreamRowOf` resets a scalar field for NULL, to its zero value, as
`cql.RowOf` reads it; `cql.NullAsError()` or a `notnull` tag makes it fail
with an error matching `cql.ErrNull` instead. A map field decodes NULL as
nil, and a UDT's fields decode NULL, and a field the value predates, as zero.

The reusing decoders, such as `cql.StreamTextBytes`, grow the caller's
buffers only within `MaxGrowBytes`. `cql.StreamString`, `cql.StreamPointer`,
`cql.StreamTimestampTime`, `cql.StreamTimeDuration` and
`cql.StreamDecimal` allocate each value instead, as the buffered codecs
do, and never reuse a buffer between rows; `cql.StreamRowOf` maps `string`,
`time.Time`, `time.Duration`, `cql.Decimal` and pointer fields with them,
and `int` with `cql.StreamInt`. `cql.StreamMap` allocates a map only for a
nil destination: it clears and refills the destination's map, so copy a map
that must outlive its row. `cql.StreamRowOf` derives any other field type
from its parts, as `cql.RowOf` derives a codec: nested slices such as
`[][]string` reuse their elements' storage, an `[N]T` array decodes exactly
N elements, an array of bytes a blob of its length and any `[16]byte` a
uuid or a timeuuid too, `map[K]V` decodes a map and
`map[K]struct{}` a set, as `cql.StreamMap` does, and a struct inside a slice
or a map decodes a UDT or a tuple, so `map[string][]Address` needs no
option. A field type that has a buffered codec but no stream decoder,
such as `cql.Varint`, `*big.Int`, `cql.Text`, `cql.Bytes`, `cql.Pair`,
`cql.Value`, a type with `MarshalText`/`UnmarshalText` methods or a
`CQLCodec` method, including a UDT struct `cqlgen -udt` generates, decodes
whole with that codec through `cql.StreamDecoderOf`: the cell is read into a
scratch buffer, decoded and cloned, so each value allocates as `RowOf`'s
does. `cql.WithCodec`, `cql.WithNamedCodec` and `cql.WithDecoder`, alone or
in a `cql.Types` group, apply the same way, and `cql.WithStreamDecoder` for
the same type wins. `cql.StreamDecoderOf(codec)` also turns a custom
buffered codec into a stream decoder, so a custom scalar is written once.
For a hot scan, prefer a field type with a reusing decoder, such as a
`[]byte` tagged `stream=VarintBytes` for a varint, or for a UDT
`cql.WithStreamDecoder(cql.StreamUDT(cql.StreamRowOf[Address](),
cql.UDTName("", "address")))`. A type with no codec at any depth fails with
an error naming the `cql.StreamDecoder` to pass to `cql.WithStreamDecoder`.
The
integer and float decoders widen as the buffered codecs do: `cql.StreamInt64`
also decodes int, smallint and tinyint.
Preparation validates the streaming decoder against available result metadata;
conditional statements whose PREPARE response omits result metadata are checked
on execution. Actual changed metadata always triggers plan revalidation.
