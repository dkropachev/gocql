# Public API review for v2.0.0

The symbol-by-symbol review of the 14 public packages that
`testdata/api.txt` lists, done for the "walk every exported symbol" item of
scylladb/gocql#1188. Each group of symbols gets one decision: **keep**,
**rename**, **unexport**, **remove** or **move**. Reasons are given only where
they are not obvious.

Decisions made earlier in the same review are not repeated here; they apply to
every group below:

- no public name aliases an internal type (`TestPublicAPI`);
- the package split of `docs/package-layout.md`;
- the execution verbs, `Unprepared*`, `With*`/`No*` and `New*`/`Must*` names;
- the execution grid of `docs/api-surface.md` (`TestExecutionGrid`);
- the dialect is a run-time value, not a type parameter, and dialect-only
  settings fail at run time (`docs/server-differences.md`); decision 8 moved
  it from a `Connect` argument into the configuration;
- which interfaces users may implement, and which are sealed;
- enum zero values and `String` output;
- every struct documents its zero value (`TestStructZeroValueDocs`).

The rule for anything uncertain: leave it out of v2.0. A symbol can be added in
v2.1; it can only be removed in v3.

## Removed in this review

| Symbol | Why |
|---|---|
| `cqlerr.ErrNoHosts` | Never returned: `ConfigBuilder.Build` rejects an empty contact point list with a `*cql.ValidationError` before a session sees it. |
| `cqlerr.ErrSessionNotReady` | Never returned: `Connect` returns a session only once it is ready. |
| `cqlerr.ErrSessionClosed` | A second "closed" sentinel. A closed session reports `cqlerr.ErrClosed`. |
| `cqlerr.ErrKeyspaceDoesNotExist` | Never returned by a public call (`TestKeyspaceAbsenceStaysInternal`): the schema refresh treats a keyspace the server no longer lists as dropped. It is an internal sentinel now, which wraps `ErrNoKeyspace`. Decision 5. |
| `cql.UUID.Time`, `Timestamp`, `Clock`, `Node` | Mean something only for a version 1 UUID; `cql.TimeUUID` keeps them. Decision 6. |
| `cqlerr.ErrNotFound` | Never returned: only an internal schema lookup that no public call reaches produced it. A missing keyspace or table is `ErrNoKeyspace` or `ErrNoTable`; a missing row is `found == false`. |
| `cqlerr.ExecutionStatus.Worse` | Engine plumbing for merging attempt logs. Users read the merged status from `ExecutionStatusOf` or `ExecutionError.ExecutionStatus`. The severity order stays documented on `ExecutionStatus`. |
| `endpoint.IdentityTranslator` | The same as setting no translator. |
| `metadata.Column.Index`, `metadata.ColumnIndex` | Described the pre-3.0 `system.schema_columns` index columns. The driver reads only `system_schema`, so they were always empty. Indexes are in `metadata.Keyspace.Indexes`. |
| `metadata.View.ReadRepairChance`, `DcLocalReadRepairChance` | Duplicated `View.Options`. The driver fills `View.Options.ReadRepairChance` and `DCLocalReadRepairChance`, as for a table. |
| `metadata.Column.Order`, `metadata.ASC`, `metadata.DESC` | Duplicated `Column.ClusteringOrder`. Decision 4. |
| `Session.RunBatch` | Duplicated `Session.RunConditionalBatch`: only a conditional batch returns rows, and `CASBatchRows[X]` has every method of `Rows[cql.CASResult[X]]` plus `Applied`. It also sent a batch known to have no condition, which `RunConditionalBatch` rejects. |

## `gocql`

| Symbols | Decision |
|---|---|
| `Connect` | Keep. It takes only the `config.Config` (decision 8). |
| `Session` and its methods | Keep. `ID` correlates with `system.clients`; `Closed`, `Metadata`, `Metrics`, `Subscribe`, `RefreshMetadata` and `AwaitSchemaAgreement` are the session-level operations. |
| `Prepared`, `PreparedStream`, `Query`, `StreamQuery`, `PreparedInfo`, `StreamInfo` | Keep. `Query.Routing` lets a caller see the route a value takes without executing. |
| `Rows`, `Page`, `CASBatchRows`, `RowStream`, `PageLease` | Keep. |
| `Batch`, `MaxBatchStatements` | Keep. `Batch.Size` reports the encoded value bytes, which the server's `batch_size_fail_threshold` limits, while `MaxBatchStatements` is only the protocol's count limit. |
| `StopIteration` | Keep. Named like `filepath.SkipDir`: a signal, not a failure. |

## `auth`

| Symbols | Decision |
|---|---|
| `Provider`, `Exchange`, `Password` | Keep. |

## `config`

| Symbols | Decision |
|---|---|
| `New`, `ConfigBuilder` and its setters, `Config` | Keep. Every setter is documented and used by the docs or examples. `New` takes the dialect first (decision 8). |
| `Dialect`, `ScyllaV4`, `CassandraV4`, `CassandraV5` | Moved here from `gocql` (decision 8). |
| `NewProfile`, `ProfileBuilder`, `Profile` | Keep. `Profile` fields are read by `exec.Options.Profile`. |
| `NewClientRoutes`, `ClientRoutesBuilder`, `ClientRoutes`, `ClientRoute` | Keep. |
| `NewTLSFileSource`, `TLSFiles`, `TLSFileSource` | Keep. |

## `cql`

| Symbols | Decision |
|---|---|
| `Statement`, `StreamStatement`, `Command`, `StatementKind` and its values | Keep. |
| `Consistency` and its values, `ParseConsistency`, `MustParseConsistency`, `BatchKind` and its values, `Compression` and its values | Keep. |
| `Option`, `Some`, `Nullable`, `MaybeEmpty`, `Pair`, `Entry`, `CASResult`, `EmptyRow`, `EmptyParams`, `EmptyRowDecoder`, `EmptyParamsEncoder` | Keep. `EmptyParams` is an alias of `EmptyRow` inside the package, so it adds no surface. |
| Codec interfaces and plans (`Codec`, `Encoder`, `Decoder`, `ParamEncoder`, `RowDecoder`, `Stream*Decoder`, `StreamResetter`, `Compiled*`) | Keep (decided under extensibility). |
| Built-in codecs (`*Codec`, `Stream*` values) and combinators (`List*`, `Set*`, `Map*`, `GoMapCodec`, `Vector*`, `Nullable*`, `EmptyCodec`, `BindEncoder`, `Tuple*`, `UDT*`, `NamedScalar`, `Convert*`, `Pair*`, `OneColumn`, `OneParam`, `CASRows`) | Keep. |
| Struct mapping (`RowOf`, `ParamsOf`, `StreamRowOf`, their `Must*` twins, `Row`, `RowInto`, `Params`, `Column`, `ColumnAt`, `Param`, `ParamAt`, `IgnoreColumn`, `StreamColumn*`, `StreamRowInto`, `StructOption`, `WithCodec`, `WithStreamCodec`, `ReuseBuffers`, `StructFields`) | Keep. `InputField`, `OutputField`, `StreamOutputField` and `StructOption` are sealed. |
| Readers and writers (`ValueReader`, `ValueCursor`, `ValueWriter`, `RowReader`, `ParamWriter`, `StreamRowReader`, `StreamValueReader`, `StreamCell`) | Keep. A custom codec needs them. |
| `Bytes`, `Text`, `BorrowBytes`, `BorrowText`, `EncodeValueBorrowed`, `ErrReleased` | Keep. The zero-copy path is a v2 feature. |
| Dynamic values (`Value`, `*Value` constructors, `ValueEntry`, `ValueField`, `ValueIterator`, `DynamicRow`, `DynamicRows`, `DynamicCodec`, `DynamicParams`, `NamedDynamicParams`, `EncodedValue`, `NewEncodedValue`, `EncodeValue`, `DecodeValue`, `CellState` and its values) | Keep. |
| `DataType` and its methods, `Type` and `Type*` values, `*Type` variables and constructors, `ScalarType`, `ColumnSpec`, `Columns`, `NewColumns`, `UDTOptions`, `UDTOptionsFor` | Keep. `DataType.FrozenKnown` stays: result metadata carries no frozen flag, so a caller needs to tell "not frozen" from "unknown". |
| Scalar types (`UUID`, `TimeUUID`, `Date`, `Timestamp`, `TimeOfDay`, `Duration`, `Decimal`, `DecimalParts`, `Varint`, `Counter`) and their helpers, the `Variant*` constants that `Variant` returns | Keep, less `UUID`'s time methods (decision 6). `TypeAscii` is `TypeASCII` (decision 3). |
| `Result`, `CQLTraceRef`, `PayloadEntry`, `PageState`, `PageStateFromToken`, `StartPage`, `Unpaged` | Keep; `StartPage` is a function (fourth pass). |
| `ValidationError`, `CodecError`, `ProtocolError`, `StreamCapabilityError`, `StreamCapacityError` | Keep. |

## `cqlerr`

| Symbols | Decision |
|---|---|
| `ServerError` (sealed), the server error types, `NewOtherServerError`, `ErrorCode` and the `Code*` values, `ErrorMap`, `OpType` and `WriteType` with their values | Keep. `ErrorMap` and `WriteType` are typed (decision 7). `NewOtherServerError` exists because `OtherServerError` keeps its code unexported; a `retry.Policy` test needs it. |
| `ExecutionError`, `AttemptFailure`, `QueryError`, `ExecutionStatus` and its values, `ExecutionStatusOf`, `IsCASWriteUnknown` | Keep. `IsCASWriteUnknown` hides the protocol 4 / protocol 5 difference, which `errors.As` alone does not. |
| `Kind`, `KindOf` and the `Kind*` values | Keep. |
| `ConnectError`, `HostError`, `NoHostsError`, `PartialRefreshError`, `SchemaChangedError`, `ServerMismatchError`, `UnsupportedSettingError` | Keep. |
| Sentinels a request or handle can return: `ErrBusy`, `ErrClosed`, `ErrConditionalExec`, `ErrStaleRows`, `ErrNoRows`, `ErrUseStmt`, `ErrPagingComplete`, `ErrPagingNoProgress`, `ErrPagingStateLimit`, `ErrNoKeyspace`, `ErrNoTable`, `ErrNoConnections`, `ErrNoConnectionsStarted`, `ErrNoControl`, `ErrNoStreams`, `ErrConnectionClosed`, `ErrTimeoutNoResponse`, `ErrReadHeaderTimeout`, `ErrFrameTooBig` | Keep. Each can reach a caller, directly or inside an `ExecutionError` attempt, a `ConnectError` or a `PartialRefreshError`. |
| `ErrScyllaSourcePortAlreadyInUse` | Keep. The driver never returns it; a custom `endpoint.Dialer` returns it to ask for the next source port. `endpoint.DialTarget.LocalAddress` documents this. |

## `cqltrace`

| Symbols | Decision |
|---|---|
| `Fetch`, `Fetcher`, `Info`, `Event`, `ErrNotReady` | Keep. |

## `endpoint`

| Symbols | Decision |
|---|---|
| `Dialer`, `DialerFunc`, `DefaultDialer`, `DialTarget` | Keep. `DefaultDialer` lets a custom dialer wrap the default. |
| `Resolver`, `Translator`, `TranslatorFunc`, `Peer`, `TLSSource`, `ReconnectPolicy` | Keep. |
| `ConvictionPolicy`, `SimpleConvictionPolicy`, `ConvictionEvent`, `ConvictionSource` and its values | Keep. |

## `event`

| Symbols | Decision |
|---|---|
| `Event`, `Filter`, `Kind` and its values, `Subscription` | Keep. |

## `exec`

| Symbols | Decision |
|---|---|
| `Options`, `CompiledOptions`, `PrepareOptions`, `StreamOptions`, `StreamLimits`, `SerialOverride` and its values | Keep. |

## `metadata`

| Symbols | Decision |
|---|---|
| `Snapshot`, `HostSnapshot`, `Route`, `Target`, `TokenRange`, `Mode` and its values | Keep. |
| `Keyspace`, `Table`, `TableOptions`, `View`, `Column`, `Index`, `Type`, `Function`, `Aggregate`, and `ColumnKind`, `ColumnOrder` and `IndexKind` with their values | Keep, less the fields removed above and with decisions 1 to 4 and 7 applied. `Keyspace.ToCQL` and `Clone` stay. |

## `metrics`

| Symbols | Decision |
|---|---|
| `Snapshot` | Keep (decided under observability). |

## `observe`

| Symbols | Decision |
|---|---|
| `Observer`, `RequestObserver`, `AttemptObserver`, `RequestStart`, `RequestEvent`, `LifecycleObserver`, `LifecycleEvent` | Keep (decided under extensibility). |

## `retry`

| Symbols | Decision |
|---|---|
| `Policy`, `PolicyFunc`, `Safe`, `Never`, `Attempt`, `Decision`, `Action` and its values, `SpeculationPolicy` | Keep. |

## `routing`

| Symbols | Decision |
|---|---|
| `Policy`, `Plan`, `PlanOf`, `NewPolicy`, `Options`, `LatencyOptions`, `SingleTarget` | Keep. |
| `Info`, `AttemptStart`, `AttemptEvent` | Keep. |
| `HostRoutes`, `ReplicaRoutes` | Keep. A custom policy builds on them (`docs/source/load-balancing.md`). |
| `TokenPartitioner`, `PartitionKey`, `Murmur3TokenPartitioner`, `CDCTokenPartitioner` | Keep. `config.WithPartitioner` takes them. |

## Second review pass (2026-11-22)

A later pass over the whole surface found these. Each is resolved without
changing a public symbol.

| Finding | Outcome |
|---|---|
| `cqlerr.ErrNoRows` was documented as "a query expected to return a row returned none", but `Clone` and `Retain` on `Rows`, `Page` and `CASBatchRows` return it when there is no current row, and `One` reports a missing row as `found == false` | Documented as "no current row", on the sentinel and on each `Clone` and `Retain`. |
| `metadata.HostSnapshot.Tokens`, `Snapshot.Token` and `routing.TokenPartitioner` are `int64` | Kept: ScyllaDB only uses Murmur3, and it is Cassandra's default. A `RandomPartitioner` or `ByteOrderedPartitioner` cluster fails to connect, naming the invalid token (`TestRandomPartitionerClusterIsRejected`); `docs/source/server-differences.md` says so. |
| Unclear which connection settings apply to a custom `endpoint.Dialer` | All of them: the connect timeout through the dial context, the source address through `DialTarget.LocalAddress` (checked), and the socket options set on the returned connection. Documented on `ConfigBuilder.WithDialer`. |
| `metadata.Column.Type` is a schema string, not a `cql.DataType` | Deferred to a compatible addition; see `docs/post-release-improvements.md`. |
| A `config.Profile` written as a literal is rejected only at run time | Kept. Its fields are exported for `exec.Options.Profile` readers, and the rejection is loud: `WithDefaultProfile`, the query constructors and `CompileOptions` return a validation error, and the type's doc says to use `NewProfile`. |

## Third review pass (2026-11-22)

A third pass found these. Each changes a public symbol, so it lands before
`v2.0.0-rc.1`.

| Finding | Outcome |
|---|---|
| `event.Event.ArgumentTypes` held a ClientRoute event's connection IDs followed by its host IDs, with no boundary between them | `event.Event.ConnectionIDs` and `HostIDs` (`[]cql.UUID`); `ArgumentTypes` is for functions and aggregates only. A host ID the server sends that does not parse is logged and dropped. |
| `event.Event.Change` and `Target`, and `observe.LifecycleEvent.Kind` and `Stage`, were plain strings documented by example | Typed strings with constants: `event.Change` (`ChangeNewNode` ... `ChangeTabletResync`, including the driver's `ChangeResync` and `ChangeRefreshed`), `event.Target`, `observe.LifecycleKind` and `observe.LifecycleStage`. A server's text the driver does not name still arrives unchanged. |
| `observe.LifecycleEvent.Err` and `Stream` were never set, and `LifecycleObserver` promised connecting, startup and authentication events the driver does not send | Both fields removed; the doc lists the events sent. They can come back in v2.1 when the driver fills them. |
| `cqlerr.AttemptFailure.Shard` and `endpoint.ConvictionEvent.Shard` beside `ShardID` everywhere else | Renamed `ShardID`. |
| `cqlerr.ExecutionError.BatchStatements` was a count, while `observe.RequestStart.BatchStatements` and `RequestEvent.BatchStatements` are the statement texts | The count is `ExecutionError.BatchSize`. |
| `cql.Text.String` panicked on an expired view, so formatting or logging one did | Returns `"<released>"`; `Copy` stays the checked form. |
| `metadata.ColumnKind` was the only `int` enum | `uint8`, like the others. |
| `metadata.Keyspace.Clone` named an unexported field; `cqlerr.AttemptFailure.Address` and `HostError.Address` did not say why they are text | Docs fixed: an unresolved contact point has no IP and a Unix socket has a path. |

## Fourth review pass (2026-11-23)

A fourth pass found these. Each changes a public symbol, so it lands before
`v2.0.0-rc.1`.

| Finding | Outcome |
|---|---|
| `metrics.Snapshot.Cancelled` and `routing.AttemptEvent.Cancelled` beside `cqlerr.KindCanceled` and Go's `context.Canceled` | Renamed `Canceled`. |
| `cqlerr.FunctionFailureError.ArgTypes`, while `metadata.Function`, `metadata.Aggregate` and `event.Event` say `ArgumentTypes` | Renamed `ArgumentTypes`. |
| `metadata.Route.Shard` and `WithShard`, missed by the third pass's `ShardID` rename; `metadata.Target.ShardID` is in the same package | Renamed `ShardID` and `WithShardID`. `ShardOf` stays: it computes a shard, not the route's. |
| `endpoint.DefaultDialer.SocketKeepalive`, which the `WithDialer` doc tells users to set to the value of `config.ConfigBuilder.WithTCPKeepalive` | Renamed `TCPKeepalive`. |
| `cql.TimeUUID.Clock` returned a `uint32` and `Node` a `[]byte`, while `cql.TimeUUIDWith` takes a `uint16` clock and a `[6]byte` node | `Clock` returns `uint16` and `Node` `[6]byte`, the zero array for a UUID that is not version 1, so the values round-trip. |
| `ConfigBuilder.WithHeartbeat(interval, timeout)` and `WithSchemaAgreement(timeout, poll)` order their two durations oppositely, and swapping them compiles | `WithSchemaAgreement(poll, timeout)`, the period first in both. |
| `ProfileBuilder.NoTimeout` and `NoPrefetch` were `WithTimeout(0)` and `WithPrefetch(0)`, and `ConfigBuilder.WithServerTimestamps` was `WithTimestampGenerator(nil)`, against the builder rule that zero or nil turns a setting off with no `No*` twin | Removed; the remaining setters document their zero or nil. `NoSerialConsistency` and `NoAdvancedShardAwareness` stay, since zero cannot express them. |
| `cql.Type` was an `int` | `uint16`, the width of the protocol's type ID, so a type ID the driver does not name cannot alias a known one. |
| `cql.StartPage` was a variable the driver itself reads, so assigning it broke paging | `cql.StartPage()`, a function returning the zero `PageState`. |
| `cql.CodecError.Stage` was a string with five documented values | `cql.CodecStage` with constants `CodecStageCompile` ... `CodecStageStreamDecode`; the values and messages are unchanged. `ProtocolError.Stage`, `ConnectError.Stage` and `NoHostsError.Operation` stay strings: they are open-ended diagnostics. |
| `observe` named its kinds `LifecycleSession` and `LifecycleHost` but its stages `StageReady` ... | `KindSession` and `KindHost`. |
| `docs/server-differences.md` and `docs/source/connecting/index.md` still named `AttemptFailure.Shard` and `ConvictionEvent.Shard` | Docs updated to `ShardID`. |

Built-in `retry.SpeculationPolicy` and `endpoint.ReconnectPolicy`
implementations are additions, left for v2.1.

## Fifth review pass (2026-11-24)

A fifth pass found these. Each changes a public symbol or a documented
contract, so it lands before `v2.0.0-rc.1`.

| Finding | Outcome |
|---|---|
| `gocql.PreparedInfo.Conditional` was documented as the server's lightweight transaction flag but was `Kind == ConditionalStatement`, true for a statement only declared conditional; `routing.Info.Conditional` was `Kind != OrdinaryStatement`; `retry.Attempt.Conditional` copied the routing value but was documented as "a lightweight transaction". One name, two meanings, both derived from `Kind` | `PreparedInfo.Conditional` and `routing.Info.Conditional` removed; `PreparedInfo.Kind` documents how the server's flag folds into it. `retry.Attempt.Conditional` is `retry.Attempt.Kind`, a `cql.StatementKind`, so a policy can tell an unclassified statement from a conditional one. |
| `endpoint.ReconnectPolicy.Delay(attempt)` did not say where `attempt` starts; the driver counted from 0 while every other attempt number in the API counts from 1. The session also called `Delay(0)` while connecting only to reject a negative delay, so a stateful or jittered policy saw an extra call | `attempt` counts from 1, from the node's last successful connection; the default backoff is unchanged. The sixth pass replaced this probe with one `Delay(1)` call in `Build`. The doc lists every call the driver makes. |
| `cqlerr.HostError`'s doc called its zero value "an error", but the type has no `Error` method | Doc fixed. |
| `metadata.Mode`'s values were `SchemaNone`, `SchemaKeyspaces` and `SchemaFull` | `ModeNone`, `ModeKeyspaces` and `ModeFull`, like the fourth pass's `observe.KindSession`. |
| `config.NewTLSFiles` returned a `*config.TLSFileSource` | Renamed `NewTLSFileSource`. |
| `cql.ValueWriter.BorrowString` beside `cql.BorrowText` | Renamed `BorrowText`. |
| `cql.BatchKind` was declared `byte`; every other enum is `uint8` | `uint8`; the same type to the compiler. |
| `cql.UUID.UnmarshalText(text []byte) (err error)` beside `cql.TimeUUID.UnmarshalText(data []byte) error` | Spelled as on `TimeUUID`; behaviour unchanged. |

## Sixth review pass (2026-11-24)

A sixth pass, with one reviewer per package group, found these. Each changes
a public symbol or a documented contract, so it lands before `v2.0.0-rc.1`.
Two findings were not taken: `gocql.Rows` and `CASBatchRows` stay values,
since a pointer would cost an allocation per `Run` or lose stale-handle
detection, and `cql.StreamStatement` keeps its field order, which the
field-alignment lint requires.

### routing / config locality

| Finding | Outcome |
|---|---|
| The zero `routing.Options` turned off token awareness, replica shuffling and leader-aware routing, so `NewPolicy(Options{Datacenter: "dc1"})` silently lost token and shard awareness, and the migration guide's snippet lost shuffling and leader awareness | `TokenAware`, `ShuffleReplicas` and `LeaderAware` are `NoTokenAware`, `FixedReplicaOrder` and `NoLeaderAware`: the zero `Options` is the session's default policy. `NoLeaderAware == false` with `NoTokenAware` is accepted as is. |
| The default policy had no local datacenter while the default consistency is LOCAL_QUORUM, and a profile from `NewProfile()` did not inherit the session's routing | `ConfigBuilder.WithLocalDatacenter(dc, rack)` sets the session's locality, which every built-in policy without a `Datacenter` of its own takes, in every profile. `Build` rejects a rack without a datacenter; Connect fails through the policy's validation when the datacenter or rack has no eligible host, and logs a warning for a multi-datacenter cluster with no locality set. The driver configuration report shows the effective locality. |
| `exec.Options.HostID`/`ShardID` were ignored under a custom routing policy | A pinned request follows the built-in pinned plan before any policy is consulted or validated, `SingleTarget` included. |
| `Policy.Validate` ran per page, not once per snapshot as documented | An application policy's `Validate` runs once per snapshot until it passes; the built-in policy already cached by host index. |
| `routing.Policy` required `Validate` and `Observe` of every policy | `Policy` is `Pick` and `Fallback`; the optional `routing.Validator` and `routing.AttemptObserver` are found by type assertion. |
| `routing.AttemptStart` lived in `routing` though only observers use it | Moved to `observe.AttemptStart`. |
| No `*Func` adapter for `TokenPartitioner` | Added `routing.TokenPartitionerFunc`. |
| A custom policy could not be tested without a session: the built-in policies found no route and no public snapshot constructor existed | New package `routing/routingtest` with `NewSnapshot(Cluster)`, from hosts, schema, token ranges, tablets and a session locality; it is layer 3 because it links the engine, so the built-in policies route over its snapshots. |

### Execution semantics

| Finding | Outcome |
|---|---|
| A statement left `UnknownStatement`, `cql.Command` included, sent no client timestamp, kept a fixed replica order and a strict shard pin, and never speculated on Cassandra and for every Unprepared call, while the `WithTimestampGenerator` doc said every request is stamped | A statement left `UnknownStatement` whose `R` is `cql.EmptyRow` executes as `OrdinaryStatement`, prepared or not; as a batch member it stays unknown, so a conditional batch of `EmptyRow` members still reaches `RunConditionalBatch`. `UnknownStatement` and `WithTimestampGenerator` document the effects. |
| Idempotence was per call only, so speculation and `retry.Safe` needed options at every call site | Added `cql.Statement.Idempotent` (and `StreamStatement.Idempotent`), carried into prepared statements, their queries and batch members; a batch is idempotent when every member is. `exec.Options.Idempotent` is a `cql.Option[bool]` that overrides it. `retry.Safe` and the speculation gate read the effective value. |
| `exec.Options.Timeout` could only shorten the profile's 30s limit, which covers every page, so a long `All` scan died at 30s | A set `Timeout` or `PageTimeout` replaces the profile's, longer or shorter; `cql.Some(time.Duration(0))` removes it. |
| `exec.Options.PageSize` was a `cql.Option[int32]` although zero was never valid | `PageSize` is an `int32`; zero inherits the profile's, a negative value is rejected. |
| Unprepared calls with parameters and no `BindMarkers` silently bound nothing (`ParamsOf`) or failed late (`DynamicParams`) | They fail with a `cql.ValidationError` before anything is sent. `cql.DynamicParams` without markers takes their types from the values. `NamedDynamicParams` still needs `BindMarkers`: deriving them from the fields' order would defeat its name-to-marker mapping. |
| `All`/`Each`/`One` required `dst` and yielded the same pointer, so `append(out, row)` aliased every element | A nil `dst` decodes each row into a new `R` the caller may keep (`One` then only reports whether a row exists); the docs spell out that a non-nil `dst` is the reused pointer. |
| `Rows`, `Page` and `CASBatchRows` had no range form | Added `All(dst) iter.Seq2[*R, error]` on each; the loop closes the handle, and a page's `State` stays readable. |
| `Rows`/`CASBatchRows` are values while `Page`/`RowStream` are pointers | Kept as values. A `Rows` handle is a generation-checked value so that a stale copy reports `ErrStaleRows` while the query reuses its storage allocation-free; a pointer would cost an allocation per `Run`/`RunConditionalBatch` (breaking the documented allocation-free resend) or lose stale detection. `Page` is a pointer because each `RunPage` allocates one anyway. |
| `Prepared.Query(exec.Options)` was the only method with required options | `Prepared.Query` and `PreparedStream.Query` take at most one options value, variadic. |
| `PageState` had no full-state serialization, and `PageStateFromToken(nil)` is a continuation, not the start | `PageState` implements `encoding.BinaryMarshaler`/`TextMarshaler` and their unmarshalers: a kind byte then a continuation's token, and unpadded URL-safe base64 of it as text, so start and completion round-trip. |
| `example_paging_test.go` used a worker query and `NextInto` | Rewritten around `Prepared.RunPage(ctx, v, state, 2)`, `page.All(nil)` and a text cursor. |

### Errors and retry

| Finding | Outcome |
|---|---|
| `ExecutionError.Unwrap` returned every attempt's error, so `errors.Is(err, CodeOverloaded)` could hold while `KindOf` said timeout, and `errors.As` could return an unrelated earlier attempt's error | `Unwrap() error` returns `Err` only; earlier attempts are read from `Attempts`. `IsCASWriteUnknown` checks every attempt, so an LWT timeout the caller's cancellation ended is still reported. |
| `retry.IgnoreWrite` turned any failure into an empty success, reads included, so a read timeout became `One` reporting "no row" | Removed. Its old value fails the request as an unknown action, on every execution path. |
| The caller's expired context was `KindTimeout` and Transient, indistinguishable from the driver's own budget, so a `for KindOf(err).Transient()` loop spun forever | The execution and page budgets use `context.WithTimeoutCause(…, cqlerr.ErrRequestTimeout)` and errors report the context's cause. `ErrRequestTimeout` matches `context.DeadlineExceeded` and is `KindTimeout`; the caller's own deadline does not match it. `Kind.Transient`'s doc says to check `ctx.Err()` in a retry loop. |
| `ExecutionStatus`'s numeric order (Maybe=0, Not=1, Partial=2) differed from the documented severity order, so `s >= MaybeExecuted` was always true | The doc says to compare with `==` or a switch and that the numeric order is not the severity; the values keep MaybeExecuted as the safe zero. |
| `ErrNoRows` reads as database/sql's "query found nothing" | Renamed `ErrNoCurrentRow` ("gocql: no current row"); integration helpers that used it for "no row found" have their own sentinel. |
| `QueryError` had no exported fields | Unexported; the engine builds it through a `link` constructor slot. Its error and status stay reachable through `errors.Is`/`As` and `ExecutionStatusOf`. |
| `CDCWriteFailureError` had no fields | Removed; the code decodes as `OtherServerError` with `CodeCDCWriteFailure`. |
| `AttemptFailure.Status` | Renamed `ExecutionStatus`, as on `retry.Attempt`. |
| No way to build an `ExecutionError` in a test | Added `NewExecutionError(err, status, attempts...)`. |
| `retry.Safe` stopped on an idempotent logged batch's BATCH_LOG write timeout | It retries it in place (`Same`); a non-idempotent one still stops. |
| Sentinel messages: `ErrNoKeyspace` "no keyspace provided" also meant not found; "from cassandra"; missing `gocql:` prefixes | `ErrNoKeyspace`/`ErrNoTable` say "… not found or not set"; `ErrTimeoutNoResponse` says "no response from server within timeout"; `ErrReadHeaderTimeout`, `ErrFrameTooBig`, `ErrScyllaSourcePortAlreadyInUse` and `ConnectError` start with `gocql:`. `Snapshot.Token`/`Replicas`/`TokenRanges` on a keyspace or table the snapshot does not hold return a `cql.ValidationError` saying it is not loaded, wrapping `ErrNoKeyspace`/`ErrNoTable`. |
| `SpeculationPolicy.Delay(attempt)` named its argument as if it were an attempt number, and the eligibility rule was stated only in the guide | The parameter is `started`; `SpeculationPolicy` and `WithSpeculation` state that only idempotent executions of ordinary statements speculate. |

### config / endpoint / auth

| Finding | Outcome |
|---|---|
| nil meant "default" for some setters and "off" for others: `WithReconnect(nil)` disabled reconnection, `WithRetry(nil)` retries, `WithRouting(nil)` switched to plan-less pool selection | A nil provider or policy restores the driver's default in every setter: `WithReconnect(nil)` the jittered backoff, `ProfileBuilder.WithRetry(nil)` `retry.Safe{MaxAttempts: 3}`, `WithRouting(nil)` the default policy; a nil `Profile.Retry`/`Routing` converts to the same defaults. "Off" is explicit: `retry.Never{}`, or a reconnect policy whose `Delay` returns false (doc example). `WithTimestampGenerator(nil)` stays "server timestamps", documented as the one exception. |
| `WithPort` also applies to discovered peers, so a contact point on :19042 made the driver dial peers on :9042, and `Build` accepted `"h:abc"` | `WithPort` documents that it is the port of discovered nodes whose metadata reports none. `Build` parses the contact points (host or host:port, port 1-65535) and rejects contact points that all name one port other than `WithPort`, unless discovery is off or client routes are set. The legacy `learnPortFromHosts` is deleted: the session always sets the port. |
| Build errors named an internal group ("invalid pool limits") rather than the setter to fix | `cql.ValidationError.Field` names the `ConfigBuilder`/`ProfileBuilder` setter (`WithMaxRequestsPerConnection`, `WithPageSize`, ...) and the message gives the limit and the value (`must be 1 to 32768, got 0`). Build-time `UnsupportedSettingError.Setting` names the setter too. An unbuilt `Profile` literal is reported as `Profile`. |
| `WithSocketBuffers(r, 0)` shrank the send buffer to the kernel minimum | Split into `WithReceiveBuffer(bytes)` and `WithSendBuffer(bytes)`; zero keeps the OS's size. |
| Advanced shard awareness had three methods | `WithAdvancedShardAwareness(on bool)` and `WithShardAwareSourcePorts(first, last)`; the ports setter does not turn awareness on, and Build rejects a range that is empty or starts below 1024. |
| Client routes needed their own builder with its own Build and error | `WithClientRoutes(routes ...ClientRoute)`; none removes them. `ClientRoutes`, `ClientRoutesBuilder` and `NewClientRoutes` are removed; `Build` rejects an empty or repeated connection ID. |
| `DefaultDialer.ConnectTimeout`/`TCPKeepalive` had no effect, but `WithDialer`'s doc told users to set them | `endpoint.DefaultDialer` is `struct{}`: its dial is bounded by the context, which carries the connect timeout, and the session sets keepalive and the socket options afterwards. The `WithDialer` doc says so. |
| The reconnect `Delay(1)` probe came back in fce465b7 and was called twice (Connect's validation and the reconnection loop), contradicting the fifth-pass row that said the probe was gone | `Build` calls `Delay(1)` once, rejects a negative delay with a `WithReconnect` validation error, and the session's reconnection loop uses that answer. The fifth-pass row is superseded: the probe stays, once, at Build. |
| `SimpleConvictionPolicy` had pointer receivers | Value receivers, so `endpoint.SimpleConvictionPolicy{}` is a policy. |
| `auth.Provider.Start` had unnamed parameters | Named `ctx`, `host`, `authenticator`. |

### cql struct mapping and codecs

| Finding | Outcome |
|---|---|
| The default column name was `strings.ToLower` (`CreatedAt` → `createdat`), unlike gocqlx | An untagged field maps its name in snake_case, as gocqlx's `CamelToSnakeASCII` does (`CreatedAt` → `created_at`, `UserID` → `user_id`, `HTTPServer` → `http_server`; `UserIDs` → `user_i_ds`, so tag it). cqlgen and reflection share `structmap.SnakeCase`; the migration guide says so. |
| `time.Time` fields had no codec | Added `cql.TimestampTimeCodec` (UTC on decode, the millisecond instant on encode, an error outside the int64 range), the default for `time.Time`, `Nullable[time.Time]`, `[]time.Time` (list, set, vector) and `map[K]time.Time` values. Not a map key (`==` compares location and monotonic reading), and `StreamRowOf` has no `time.Time` decoder: streaming keeps `cql.Timestamp`. |
| `BindValue[T]` fields failed in `ParamsOf`, and the suggested `WithCodec(BindEncoder(...))` did not compile | `BindValue[V]` is a built-in parameter field for every built-in V and for a V `WithCodec` or new `WithEncoder[V](Encoder[V])` maps. It binds parameters only: `RowOf` rejects it, and cqlgen generates `Params` with nil `Columns` for such a struct. |
| UDT and tuple fields needed a hand-written five-method Codec, and `UDTOptions` required `Keyspace` | Added `UDTCodecOf[T](UDTOptions, ...StructOption)`/`MustUDTCodecOf`, which maps the UDT's fields to T as `RowOf` maps columns (generated `CQLFields` included), and `TupleCodec(enc ParamEncoder[T], dec RowDecoder[T]) Codec[T]`. An empty `UDTOptions.Keyspace` matches the UDT in any keyspace; `Name` stays required. |
| `WithCodec[P, V]`, `ReuseBuffers[P]` and `WithStreamCodec[P, V]` could not infer P, and an option passed to the wrong constructor was silently ignored | `StructOption` is not generic: `WithCodec[V]`, `WithEncoder[V]`, `WithStreamCodec[V]`, `ReuseBuffers()`, `IgnoreExtraColumns()`. Options build their field accessors for a stand-in struct and are bound to P by the constructor; a parameter field of an option reads P through a pooled copy, so binding stays allocation-free. A constructor rejects an option it does not apply with a `ValidationError` whose `Field` is the option's name. |
| `SELECT *` broke after `ALTER TABLE ADD` because RowOf is strict, while `StreamRowInto` silently skipped unmapped columns | Added `IgnoreExtraColumns()` for `RowOf` and `StreamRowOf`. `StreamRowInto` is exact, like `RowInto`: every column needs a field and every field a column; the new `StreamIgnoreColumn[R](name)` skips one, as `IgnoreColumn` does for `RowInto`. |
| A nil `StreamRowInto` reset was rejected, and an absent field needed the optional `StreamResetter` | A nil reset is valid. `StreamResetter` is folded into `StreamDecoder` as a required `Reset(*T)`; the "needs StreamResetter" compile error is gone. A custom `StreamRowDecoder` used in `StreamTuple`/`StreamUDT` resets through its `Reset(*R)` method when it has one, or is zeroed. |
| `CompiledRow` required `Decode` and `Clone` beside `DecodeInto` and `RowDecoder.Clone`, and custom-codecs.md said a plan clears the destination while `DecodeInto`'s doc said the driver does | `CompiledRow` is `DecodeInto` only. The driver detaches a custom plan's rows with the `Clone` of the `RowDecoder` that compiled it (`Page.Clone`, `Each`/`One`, pairs and records keep the decoder). custom-codecs.md says the driver clears the destination before a custom plan's `DecodeInto`. |
| Docs named `valueCodec` and `convert`, which are not the parameters; `StreamStatement` fields were ordered unlike `Statement` | `Param`/`Column` docs say "with codec", `ConvertParams`/`ConvertRows` name `mapValue`. `StreamStatement` keeps its order (`Params`, `Rows`, `CQL`), which fieldalignment requires; its doc says the order is for memory layout, and the spec lists the fields in that order, with `Idempotent`. |

### cql value types

| Finding | Outcome |
|---|---|
| NULL into a non-nullable destination gave an error nothing could match (v1 gave the zero value) | Added `cql.ErrNull`. Buffered and row decoders keep their message and match it; a streaming decoder and a `Value` accessor on a NULL wrap it too. The migration guide and errors.md say to use `Nullable[T]`. |
| `Date.Time()`/`Timestamp.Time()` returned an always-nil error | They return `time.Time`. |
| `int64` could not map a counter column, which forced `cql.Counter` | `Int64Codec` and `StreamInt64` accept counter, and `BigIntValue` binds a counter parameter (a decoded counter `Value` keeps its type). `Counter`, `CounterCodec`, `StreamCounter` and `CounterValue` are removed. |
| `TextValue` and the other checked scalar constructors returned errors, so a parameter list could not be written inline | `TextValue`, `ASCIIValue`, `InetValue`, `TimeUUIDValue`, `TimeValue` and `DurationValue` return `Value`; an invalid payload fails when it is bound (the codecs already checked it), and a text one also when `Text` reads it. |
| No `String()` on `Value`, `Varint`, `Decimal`, `Timestamp` or `Date` | Added on those and on `TimeOfDay` and `Duration`: `Value` prints a CQL literal (`'a'`, `[1, 2]`, `{k: 1}`, `null`), `Decimal` as Java's `BigDecimal.toString`, `Duration` in CQL units (`1y2mo3d4h`), `Timestamp` in RFC 3339 with milliseconds. A released view prints `<released>` instead of panicking. |
| `ValueIterator` was Next/Value/Err only, with no `Field(name)`/`At(i)` | Added `ValueIterator.All() iter.Seq2[T, error]` and `Value.Len`, `At(i)` (list, set, vector, tuple or UDT member) and `Field(name)` (UDT). |
| An empty cell had two shapes for a decoder (Present with no body, or `EmptyCell`) | `DecodeValue` passes an `EmptyCell` value as Present with an empty body, as a response holds it; `ValueReader.State` is Present or Null. A dynamic `Value` still reports `EmptyCell`. |
| No time accessors on `Value` | Added `Value.Time` (timestamp, or a date at midnight UTC), `TimeOfDay` and `TimeUUID`. |
| A vector's `Kind()` was `TypeCustom`, the kind of the invalid zero `DataType` | Added the driver-defined `TypeVector` (0x0100, not a protocol ID), which a vector's `Kind()` returns. |
| `UUID.IsEmpty`; no constructor for a present `Nullable` | Renamed `IsZero` on `UUID` and `TimeUUID`; added `cql.NonNull(v)`. |
| The `Text` doc said `String` panics on a released view; the `Option` doc covered only inherited settings | `Text` says `String` returns `"<released>"`; `Option` covers both settings and result values that may be unknown, and points at `Nullable` for NULL. |

### metadata / event

| Finding | Outcome |
|---|---|
| `HostID` was missing from REMOVED_NODE events, and the `Event.HostID` doc named Control events only | A node event takes the ID from the snapshot before the ring refresh when the current one has dropped the node; the doc covers Topology, Status and Control events. |
| No `Snapshot.Keyspaces()`; `Keyspace()` deep-copies a whole keyspace to read one table; no host lookup while `Hosts()` copies every token | Added `Snapshot.Keyspaces` (sorted), `Table(ks, name)` and `Host(id)`; the `Snapshot` doc says every returned value is a private copy. |
| `Functions`/`Aggregates` keys changed from `name` to `name(types)` once an overload existed | Always keyed by signature (`"add(int,int)"`, `"now()"`); added `Keyspace.Function(name, args...)`, `FunctionsNamed`, `Aggregate` and `AggregatesNamed`. |
| `Keyspace.Clone` was redundant: snapshot results are already private copies | Removed. |
| `ColumnKind` and `event.Kind` constants lacked the type prefix | `ColumnKindPartitionKey` ... `ColumnKindStatic`; `event.KindUnknown` ... `event.KindOverflow`. |
| `HostSnapshot.ID`; `event.Target` clashed with `metadata.Target` | `HostSnapshot.HostID`; `event.ObjectKind` with `ObjectKeyspace` ... `ObjectAggregate`, in the field `Event.ObjectKind`. |
| `RefreshMetadata` doc said topology only; no `Subscribe` example; stale `WithShard` in the `Route` doc | `RefreshMetadata` documents that it reloads topology, client routes and schema, and its error shapes; added `ExampleSession_Subscribe` (Generation/Overflow loop, run by `TestClusterExamples`); the doc names `WithShardID`. |

### observe / metrics

| Finding | Outcome |
|---|---|
| `LifecycleObserver` overlapped `Subscribe`; its Ready and Closed events carried no information | Removed `LifecycleObserver`, `LifecycleEvent`, `LifecycleKind`, `LifecycleStage` and `ConfigBuilder.WithLifecycleObserver`. A pool connecting or a host marked down is an `event.KindPool` event with `ChangeConnected` or `ChangeDown`, delivered after the metadata publication that shows it. |
| No `observe.Join`; `exec.Options.Observer` replaced the session observer with no way to add to it | Added `observe.Join`: it implements the union of its observers' hooks, chains `StartRequest` contexts, and keeps one observer's panic from skipping the others. The `exec.Options.Observer` doc shows `observe.Join(sessionObserver, extra)`. |
| No function adapters for the observer hooks | Added `observe.RequestObserverFunc` and `AttemptObserverFunc`, with `ExampleJoin`. |
| `metrics.Snapshot.Requests` could decrease while an admission was refused; `Attempts` was described as requests | `Requests` is counted once the execution is registered, so it never counts a refused admission and never decreases; the doc says attempts. |
| `observe` doc named `config.Build` and a per-host lifecycle; `Routing` did not say what an unknown field holds | Names `ConfigBuilder.Build`, points at `Subscribe` for pool and cluster changes, and says an unknown `Routing` field is empty or unset. |
| `go vet -tags gocql_perf` failed after the row plan change | The perf tests decode through `DecodeInto` (separate commit). |

## Seventh review pass (2026-11-25)

A seventh pass, with one reviewer per area, made about 80 proposals; all
are taken and land in six changes before `v2.0.0-rc.1`. This first part
fixes silent run-time failures, with little or no API change; the second
reworks the `cql` types and codecs; the third the `cql` statements, results
and paging; the fourth the root execution API and `exec`; the fifth `config`,
`auth` and `endpoint`; the sixth errors, observability, metadata and routing
extras, and a sweep of the docs. Rows marked
**reverses** undo a decision of an earlier pass.

### transport / config

| Finding | Outcome |
|---|---|
| A dialer's connection whose `LocalAddr` is a `*net.TCPAddr` but that lacks `SetNoDelay` or `SetKeepAlive` failed to open, though the user chose neither option | The defaults (TCP_NODELAY on, keepalive off) are applied best-effort; only an option a setter chose (`WithNagle`, `WithTCPKeepalive`, buffers, linger) fails with an `UnsupportedSettingError`. Controls are also found through an `Unwrap() net.Conn` chain. |
| `WithShardAwareSourcePorts` was accepted where advanced shard awareness is off and on Cassandra | `Build` rejects it under `WithConnectionsPerHost`, `WithAdvancedShardAwareness(false)` and `WithClientRoutes`, and with a Cassandra dialect as an `UnsupportedSettingError`. |
| `WithMetadataKeyspaces` under `metadata.ModeNone` did nothing | `Build` rejects it. |
| Zero for `WithConnectTimeout`, `WithDNSTimeout` or `WithMetadataTimeout` removed the bound | `Build` rejects zero. **Reverses** zero meaning "no limit" for these three; zero still turns `WithMetadataRefresh` and `WithMetadataServerTimeout` off. |
| `WithMetadataServerTimeout` could be at or above the client timeout, and its 30s default ignored a shorter `WithMetadataTimeout` | `Build` rejects a chosen server timeout at or above `WithMetadataTimeout`; the default is one second below it (half of it at 2s or less). |
| A session keyspace left out of `WithMetadataKeyspaces` lost replica routing silently | Connect logs a warning. |

### routing / metadata

| Finding | Outcome |
|---|---|
| `NewPolicy` and `SingleTarget` returned a `routing.Policy`, so a policy embedding the result lost `Validate` and `Observe` unless it forwarded them | Both return `*routing.Builtin`, which has `Pick`, `Fallback`, `Validate` and `Observe`; the zero `Builtin` is the default policy. The routingtest example and load-balancing.md embed it without forwarding. |
| `ReplicaRoutes` routed vnode replicas to any shard, and `Route.ShardOf` was unset until the host's pool connected | Vnode replica routes carry the token's shard from `HostSnapshot.Shards`/`ShardingIgnoreMSB`, as the built-in plan does; `ShardOf` falls back to the snapshot's sharding. |
| Under `metadata.ModeKeyspaces` no table is loaded, so routing found no replicas | A vnode keyspace's tables route by the keyspace's ring when the table is not loaded; tablet keyspaces still need the table. `metadata.Mode` documents what each mode costs routing. **Reverses** the routing cache test's "a table missing from the snapshot has no replicas". |

### event

| Finding | Outcome |
|---|---|
| An overflow closed the subscription, so every subscriber had to resubscribe | The overflow discards the queue and queues one `KindOverflow` event with the highest discarded generation; the subscription stays open. `ExampleSession_Subscribe` drops its resubscribe branch. **Reverses** the API spec's terminal Overflow, which closed the subscription after the marker. |
| A dropped tablet routing hint was delivered as an Overflow event (`TABLET_RESYNC`) though no metadata changed | Not delivered; `event.ChangeTabletResync` is removed. |
| Whether the snapshot at `Event.Generation` holds the change was not stated | `Event.Generation`, `Subscription` and `Session.Subscribe` say an event is delivered after the publication that reflects it. |

### metrics / errors

| Finding | Outcome |
|---|---|
| `Snapshot.Canceled` and `AttemptEvent.Canceled` counted the driver's own timeouts, which match `context.DeadlineExceeded` | `Canceled` counts `KindCanceled` only; added `Snapshot.Timeouts` (`KindTimeout`), `Snapshot.ErrorsByKind` and `AttemptEvent.TimedOut`. |
| `ExecutionStatusOf(nil)` returned `NotExecuted` | Added `cqlerr.Executed`, which it returns. |
| A logged batch that failed after its batch log was written was `PartiallyExecuted`, though the server replays it whole | `MaybeExecuted`. `PartiallyExecuted` says to treat it as executed for work that is not idempotent. |

### exec

| Finding | Outcome |
|---|---|
| `exec.Options.Timestamp` was microseconds in an `int64`, and a worker query stamped all its writes with it | `Timestamp` is a `cql.Option[time.Time]`; `Prepared.Query` and `PreparedStream.Query` reject it with a `ValidationError`. |
| `exec.Options.Keyspace` and `PrepareOptions.Keyspace` on protocol 4 failed only per attempt, or did nothing for a qualified statement | `CompileOptions`, admission and `Prepare` reject a keyspace other than the session's on ScyllaV4 and CassandraV4 with an `UnsupportedSettingError`; both fields document it. |

### cql types and codecs

| Finding | Outcome |
|---|---|
| Text and varchar were two kinds, so `DataType.Equal` told a text column from a varchar one and every text path checked both | One kind, `KindText`, with varchar's ID 0x000D; the protocol's text ID 0x000A and the schema names `text` and `varchar` decode to it, and `String` prints `text`. `TypeVarchar` and `VarcharType` are removed. |
| `ASCIIStringCodec`, `ASCIICodec` and `StreamASCII` differed from the text codecs only in the kind they accepted | `StringCodec`, `TextCodec` and `StreamText` take text and ascii and validate UTF-8 or ASCII for the column, both ways; the three are removed, and the `codec=ASCIIStringCodec` and `stream=ASCII` tags stay as aliases. |
| `UUIDCodec` rejected a timeuuid column, so a `cql.UUID` field could not map one | `UUIDCodec` and `StreamUUID` read timeuuid; encoding into one checks for version 1. **Reverses** the codec-per-kind split between `UUID` and `TimeUUID` columns; the two Go types stay distinct. |
| A `[]V` field mapped only a list unless tagged | It maps whichever of list, set or vector the column is, through the new `SliceCodec` and `StreamSlice`; `codec=ListCodec`, `SetCodec` or `VectorCodec` requires one. |
| A named type such as `type Status string` needed its own codec, and `int`, `*V`, `cql.Text` and `*big.Int` fields had none | A named type maps like its underlying type when that has a built-in codec, reading the field as that type, and so do slices, pointers, `Nullable`, `BindValue` and map keys and values of it (`[]Status` like `[]string`); cqlgen converts in the accessors, through `unsafe.Pointer` where Go has no conversion, as for `[]Status` to `[]string`. Added `IntCodec` (bigint; decode checks the range), `PointerCodec` (nil is NULL) and `VarintBigIntCodec`; `cql.Text` maps with `TextCodec`. `int` maps bigint on every platform, not `int` on 32-bit ones, so a struct maps one column type everywhere; it maps as a list, set or vector element and as a map key or value like the other integer types. **Reverses** "a field maps by its exact Go type". |
| `WithCodec` of a UDT codec did not reach `[]V` or map values of it | `WithCodec[V]` also maps `[]V`, `*V` and `map[K]V` for the built-in key types; `WithEncoder` maps `[]V`. |
| `UDTOptions.Name` was required though metadata carries it, and `UDTCodecOf` rejected `IgnoreExtraColumns` | An empty `Name` matches any UDT, so the zero options match by fields; `UDTCodecOf` takes `IgnoreExtraColumns` as `AllowExtraDatabaseFields`. **Reverses** the required UDT name. |
| A tuple mapped to a struct only through `TupleCodec` with hand-written fields | Added `TupleCodecOf[T]`/`MustTupleCodecOf`, which map members to fields by position, and `PairCodec` for a two-member tuple. |
| `BlobCodec`, `TimeCodec`, `NamedScalar` and `WithStreamCodec` named something other than what they map | `BytesCodec`, `TimeOfDayCodec`, `ConvertCodec` and `WithStreamDecoder`. The custom codec example converts through `ConvertCodec`. |
| `ListValue`, `SetValue` and `VectorValue` needed the collection type first; `Elements`, `Entries` and `Fields` returned an iterator and an error; `At(i)` rescanned a decoded value per call | The constructors take the element type and variadic values, a vector's dimension being their count. The three return `iter.Seq2[..., error]`; `ValueIterator` and `Value.At` are removed. Added `Value.Str`, an owned string; the examples copy text with `Copy` or `Str` instead of `Text.String`. |
| Reading a small varint or a decimal from text took `big.Int` arithmetic | Added `VarintFromInt64`, `Varint.Int64`, `ParseDecimal` and `Decimal.Rat`. |
| `EncodeValueBorrowed` exposed a zero-copy mode only routing needs; `NewEncodedValue` took a `Bytes`; `Bytes.OwnedBytes` was `Copy` with a panic | `EncodeValueBorrowed` is internal, through `internal/link`; `NewEncodedValue` takes a `[]byte`, which it borrows; `OwnedBytes` is removed. |
| A nested type took one constructor and error check per level | Added `ParseDataType` and `MustParseDataType` for scalars, collections, tuples, vectors and `frozen`; a UDT needs its fields, so they reject one. |
| `cql.Type` named a kind next to `DataType`, so `DataType.Kind` returned a `Type` | `cql.Kind` with `KindText`, `KindInt`, ...; the last change of this part, being mechanical. |

### cql statements, results and paging

| Finding | Outcome |
|---|---|
| A statement left `UnknownStatement` ran as possibly conditional unless its `R` was `EmptyRow`, so every ported SELECT, and on Cassandra every unclassified statement that returned rows, lost client timestamps, replica shuffling and speculation; one declared ordinary but written with `IF` ran with all three | The driver resolves `UnknownStatement` when a statement is prepared or, unprepared, bound: a `CASRows` decoder, or an INSERT, UPDATE, DELETE or BATCH whose CQL has an `IF` outside string literals, quoted identifiers and comments, is conditional; anything else, a SELECT included, is ordinary. A statement declared `OrdinaryStatement` that this finds conditional is rejected with a `ValidationError` before anything is sent, and so is a statement that can never be conditional, one whose first word is not INSERT, UPDATE, DELETE or BEGIN (a SELECT, DDL), declared `ConditionalStatement` or decoded with `CASRows`. Prepare still fails on PREPARE metadata that lacks the leading boolean `[applied]` column a `CASRows` decoder needs, or on a ScyllaDB that reports the statement is not a lightweight transaction; only the existing row's columns, and metadata Cassandra omits, wait for EXECUTE. A batch member resolves the same way, so an `IF` member makes the batch conditional. **Reverses** "the driver never parses CQL to infer the kind" (`StatementKind`) and the sixth pass's "as a batch member it stays unknown": a lexical scan for `IF` in a DML statement is exact, since `IF` is a reserved word, and costs one pass over the text per preparation, or per unprepared call, while leaving reads unclassified cost them their routing and speculation on Cassandra. |
| `PageState.UnmarshalText` and `UnmarshalBinary` rejected empty input, so a request without a cursor needed its own branch | Empty input decodes to the start state, and the start state encodes as empty; `"AA"` and the zero byte, its earlier encodings, still decode to it. The paging example decodes every cursor. |
| `ParseConsistency` ignored case but `Consistency.UnmarshalText` did not, so the same text worked in one and failed through JSON or a flag | `UnmarshalText` ignores case; `ParseConsistency` reads through it and moves to `consistency.go`. |
| `Result.Rows` read like the rows themselves and `Result.Latency` like the request's wall time | `Result.FetchedRows`, also on `StreamInfo.Result`; `Result.AttemptLatency`, documented as the sum over completed attempts, speculative ones overlapping. |
| A `Statement` literal repeated `P` and `R` that the codecs fix; the driver filled a nil `Params` or `Rows` from the exported, reassignable `EmptyParamsEncoder` and `EmptyRowDecoder` | Added `NewStatement`, `Select` (ordinary and idempotent) and `Write` (`R` is `EmptyRow`), which infer their type arguments, and `NoParams` for a statement without markers. The driver fills nil codecs with its own values; `EmptyParamsEncoder` and `EmptyRowDecoder` are removed. |
| `CASRows(nil)` failed to compile whenever the server returned the existing row, so reading only `[applied]` took `CASRows(Row[EmptyRow]())` | A nil decoder skips the existing row's columns; `CASApplied` is `CASRows[EmptyRow](nil)`. |
| `Columns` had only `Len` and `At`, so finding a column by name took an index loop | Added `Columns.All`, an `iter.Seq2` of index and column, and `Columns.Index`. |

### gocql

| Finding | Outcome |
|---|---|
| `Prepared.Parameters` and `PreparedStream.Parameters` named what `Statement.BindMarkers` supplies for an unprepared call | Renamed `BindMarkers`. |

### gocql execution API

| Finding | Outcome |
|---|---|
| `Prepared.Query` returned a `*Query`, a name that reads like CQL text or v1's mutable query builder rather than the reusable execution one goroutine owns | `Prepared.Worker` returns a `*Worker`, `PreparedStream.Worker` a `*StreamWorker`; the grid's worker-owned row, the docs and the examples follow, and `ErrBusy` names the worker. **Reverses** the first pass's "keep `Query`, `StreamQuery`": the type was named for the request, while what a caller manages is a per-goroutine execution with buffers to close. The rename is the first change of this part, so the later ones use the new names. |
| Reading a value's route took a `Worker` to create and close, and `Routing` left out the consistency and host and shard pins its doc promised | `Prepared.Routing(value, options...)`, with the shared form's options, encodes into pooled scratch and fills in the consistency, the pins, the session keyspace for a statement that names none and conditional routing for a SERIAL read. `Worker.Routing` is removed. |
| A conditional batch's applied flag took `RunConditionalBatch`, `Applied` and `Close` | `Session.ApplyBatch(ctx, batch, options...) (applied bool, cql.Result, error)` runs it with `cql.CASApplied` and closes the rows before returning, so it keeps no pooled query. The grid gains a Batch row (`ExecBatch`, `ApplyBatch`, `RunConditionalBatch`, pages empty by design), whose verbs `TestExecutionGrid` checks with the `Batch` suffix; `ErrConditionalExec` names `ApplyBatch`. |
| `RowStream` had no range form, though `Rows`, `Page` and `CASBatchRows` do | `RowStream.All(dst)` decodes into the seeded `dst` and closes the stream when the loop ends, so `break` releases the execution and any reserved connection. |
| A statement always read at one consistency passed the same compiled options on every call | `Prepared.With(defaults)` returns a view that shares the preparation and its pool; its calls without options use `defaults`, options passed to a call replace them whole, as they replace the session's, and its `Worker` takes their values, a `Timestamp` among them rejected. |
| Most throwaway calls were `UnpreparedExec(ctx, cql.Command(text), cql.EmptyParams{})` | `Session.UnpreparedCommand(ctx, text, options...)`, the grid's first documented exception: a new Exceptions section of `docs/api-surface.md` lists it, and `TestExecutionGrid` checks each exception is documented there and ends in its row's options form. The examples use it. |
| `Rows`, `Page` and `CASBatchRows` returned their `cql.Result` from `Info`, the name `Prepared.Info` uses for preparation data; `RowStream.Info` returned a `StreamInfo` whose `DeliveredRows` repeated `Result.FetchedRows` | `Result()` on all four. What was left of `StreamInfo`, `Pages` and `OutputStarted`, is a `StreamProgress` from `RowStream.Progress()`: progress counters, not the information about the stream that `Info` named, and no longer holding the result `Result()` returns. |
| `Session.ID` returned the UUID as a string, and a zero `Session`'s as `""` | Returns a `cql.UUID`, as `HostID` and the trace IDs are, and the zero UUID for a zero `Session`. |
| `One`'s `(found bool, cql.Result, error)` was proposed to change with the other accessors | Kept: `found` is the one-row answer, as `ApplyBatch`'s `applied` is, and the `Result` is returned beside it on every one-shot call. |

### exec observers

| Finding | Outcome |
|---|---|
| `exec.Options.Observer` replaced the session's observer, so adding a span or counter to one execution dropped the session's tracer and metrics unless the caller joined them by hand | The per-call observer is joined after the session's, as `observe.Join` orders them: each hook calls the session's first, and the added one's `StartRequest` gets the session's context. `Options.NoSessionObserver` leaves the session's out, and `Session.Observer` returns it. **Reverses** the sixth pass's "replace, and show `observe.Join(sessionObserver, extra)`": joining was what every caller wanted, and replacing needed the session's observer at each call site; `NoSessionObserver` keeps replacement for the rare caller that wants it. |

### config

| Finding | Outcome |
|---|---|
| Contact points that all named one port, such as `"10.0.0.1:19042"`, failed `Build` unless `WithPort` repeated the port, and the streaming example parsed its own flag to call `WithPort` | Without `WithPort`, contact points that all name one TCP port make it the default, which is also the port of discovered nodes, and `Config.String` shows it. A chosen `WithPort` is still checked against them, and mixed or partly named ports keep 9042. **Reverses** the sixth pass, which deleted v1's `learnPortFromHosts` and had `Build` reject such contact points without `WithPort`: rejecting was safe but made every caller say the port twice, while inferring it from a list that agrees cannot dial the wrong port, which was the reason for rejecting, and is what v1 did. |
| `WithLocalDatacenter(dc, rack)` made the common datacenter-only call pass an empty rack, and a rack read like a second datacenter | `WithLocalDatacenter(dc)` and `WithLocalRack(rack)`; `Build` rejects a rack without a datacenter, naming `WithLocalRack`. `Config.String` prints both. **Reverses** the sixth pass's one setter for the locality: the pair kept the rack next to its datacenter, but most callers have no rack, and two one-argument setters read unambiguously at the call site. |
| A built `Config` could not say which default profile or observer it held, and `ConfigureDefaultProfile` was a second, callback-based way to set the profile whose nil meant reset | Added `Config.DefaultProfile`, `Config.Observer`, which agrees with `Session.Observer`, and `Profile.Builder`, which starts a builder from a profile's values. `ConfigureDefaultProfile` is removed: `WithDefaultProfile(cfg.DefaultProfile().Builder()....MustBuild())` derives a profile, as the integration fixtures now do. |
| A dialect or compression read from a flag or a file took a hand-written switch | Added `config.ParseDialect` and `cql.ParseCompression`, which read the `String` names in any case, and `MarshalText`/`UnmarshalText` on both types, so they work with `flag.TextVar` and JSON; the streaming example uses them. Marshaling a value `String` does not name fails. |
| A one-line reconnect backoff needed a named type; a profile from constants needed an error check; a base builder could not be specialized twice | Added `endpoint.ReconnectFunc`, `ProfileBuilder.MustBuild` and `ConfigBuilder.Clone`, which copies the builder's slices, maps and profile. |
| Idempotence was per statement or per call, with nothing for v1's `DefaultIdempotence` | `ProfileBuilder.WithIdempotent` and `Profile.Idempotent`: an execution is idempotent when its statement or its profile is; `exec.Options.Idempotent` overrides both. The driver configuration report shows it, and the migration guide maps `DefaultIdempotence` to it. |
| `WithAutomaticSchemaAgreement` and `WithRefreshAfterAgreement` were two bools for three behaviours: the refresh did nothing without automatic agreement | `WithSchemaChangeWait(SchemaChangeWait)` with `SchemaChangeWaitNone`, `SchemaChangeWaitAgreement` and `SchemaChangeWaitRefresh`, the default as before; `Build` rejects another value. |
| Loading a CA, certificate and key took a dozen lines of `x509` and `tls` calls, though `NewTLSFileSource` had the loader | Added `config.LoadTLSFiles(base, TLSFiles)` for `WithTLS`, with `NewTLSFileSource`'s checks. The streaming example uses it; the migration guide maps v1's `SslOptions` paths and says that v1 skipped verification by default while v2 verifies the node's IP address unless the config names a server. |
| `UnsupportedSettingError.Setting` named the setter at `Build` but an internal notion ("Unix TLS", "dial source", "TCP_NODELAY", "compression", "schema metadata", "prefetch") once connected | It names the `ConfigBuilder` setter everywhere (`WithTLS`, `WithDialer`, `WithNagle`, `WithCompression`, `WithMetadataMode`, `New` for the dialect) or the `exec.Options` field (`Prefetch`, `Keyspace`); the field documents it. The one left is an internal guard on the transport's `Conn.Read`, which no public API reaches. |

### auth

| Finding | Outcome |
|---|---|
| `auth.Password` sent the credentials to any server that asked, and v1's `AllowedAuthenticators` had no counterpart | `auth.Password(user, password, allowed ...string)`: a server naming a class not in `allowed` fails the connection before the credentials are sent; none allowed accepts any class, as in v1. |

### endpoint

| Finding | Outcome |
|---|---|
| `ConvictionSource`, `ConvictionPolicy` and `Reset` docs said "with Shard set" for the `ShardID` field | They say `ShardID`. |

### errors and retry

| Finding | Outcome |
|---|---|
| A retry loop combined `KindOf(err).Transient()`, `ExecutionStatusOf` and `ctx.Err()`, the last because `KindTimeout` also covers the caller's own deadline | Added `cqlerr.Retryable(err, idempotent)`, which needs no context: an error matching `context.Canceled`, or `context.DeadlineExceeded` without `ErrRequestTimeout`, is the caller's own end and never retryable; otherwise a transient error is retryable when not executed, or when idempotent. The errors guide and `Example_errors` loop on it. |
| The attempt number was `Attempt` on the observer events and `Number` on `AttemptFailure` and `retry.Attempt`; `AttemptFailure` named its host with `HostID` and `ShardID` where the events had a `Target`; `retry.Attempt.Kind` did not say what it classified | `Attempt` everywhere; `AttemptFailure.Target` (a `metadata.Target`) replaces `HostID` and `ShardID`; `retry.Attempt.StatementKind`. |
| `ErrNoConnections` read "no hosts available in the pool" though hosts may be available | "gocql: no connections available". |
| `ServerError` had no `Kind`, though every server error type did | `ServerError.Kind()`. |
| `ErrorMap` mapped replicas to a bare `uint16` | `cqlerr.FailureReason`, with the codes Cassandra and ScyllaDB share and a `String` that prints the server's name, or the number for a code it does not name, such as ScyllaDB's own. |
| A speculation policy needed a named type | Added `retry.SpeculationPolicyFunc`; the speculation guide uses it. |

### observe

| Finding | Outcome |
|---|---|
| `observe.Observer` was `any`: a value implementing neither hook, or a hook method with a typo or the wrong receiver, compiled and was rejected or ignored at run time, and a one-function observer needed `RequestObserverFunc` or `AttemptObserverFunc` | `observe.Hooks{Request, Attempt}`, a struct of hook functions whose zero value observes nothing; a nil field is skipped with its event, and a new hook is a new field. `Join` merges `Hooks` field by field, keeping a single function unwrapped. `WithObserver`, `exec.Options.Observer`, `Config.Observer` and `Session.Observer` take or return `Hooks`. `Observer`, `RequestObserver`, `AttemptObserver` and the two adapters are removed. **Reverses** the first pass's "keep `Observer`, `RequestObserver`, `AttemptObserver` (decided under extensibility)": a struct of function fields is as extensible, since a later hook is a field the zero value leaves unset, and the compiler checks it, where `any` deferred every mistake to `Build` or to silence. |
| An observer saw neither the address an attempt went to nor its consistency, which `AttemptFailure` carried, nor what a failed attempt may have executed | `AttemptStart` and `AttemptEvent` gain `Address` and `Consistency`; `AttemptEvent` gains `ExecutionStatus`, `Executed` for a success. |
| Package `observe` imported `routing` as `routing2` | Imports it as `routing`. |
| No example of exporting request metrics | `Example_prometheus` records latency by outcome and attempts by host through hooks shaped like the Prometheus client's, which the driver does not import. |

### routing

| Finding | Outcome |
|---|---|
| `routing.AttemptObserver` and its `Observe` shared the observer vocabulary of package `observe`, though a policy learns from attempts rather than instruments them | `routing.Learner` with `Learn(AttemptEvent)`; `Builtin.Learn`. |
| A policy's `Pick` allocated through `ReplicaRoutes`, routing to one host meant searching `HostRoutes`, dropping hosts from a built-in plan meant draining it, and a route's datacenter took a snapshot lookup | Added `AppendReplicaRoutes`, `RouteTo(snapshot, target)`, `FilterPlan`, which filters lazily, `Routes`, an `iter.Seq` over a plan, and `metadata.Route.Datacenter` and `Rack`, from the host's handle. The routingtest example uses `FilterPlan` and `Routes`. |

### routing/routingtest

| Finding | Outcome |
|---|---|
| A test host needed `Enabled`, `Up` and `Connected` spelled out, and routing by token needed a keyspace and table literal | Added `routingtest.Host(id, datacenter, rack)` and `Cluster.Tables`, which adds tables without schema and leaves `Keyspaces` unmodified. |

### metadata / exec

| Finding | Outcome |
|---|---|
| A shard named by `exec.Options.ShardID` was strict while one named by a `SingleTarget`'s `metadata.Target` was a hint unless `StrictShard` was set, and a pinned request could not allow the fallback | `metadata.Target.AnyShardFallback` replaces `StrictShard`, so the zero value is strict in both places, and `exec.Options` and `routing.Info` gain `AnyShardFallback`; it requires a shard ID. `exec.Options.HostID`, `SingleTarget` and the load-balancing guide state that an `exec.Options` pin takes precedence over a `SingleTarget` policy, its own `AnyShardFallback` deciding. **Reverses** `SingleTarget`'s shard as a hint by default: a pin's zero value meaning strict in one place and loose in the other invited the wrong one, and strict is the safe default, as a request that names a shard usually needs it. |
| `RefreshMetadata` returned only an error, so the caller read the result with a second call that could see a later snapshot | Returns `(*metadata.Snapshot, error)`: the snapshot once the refresh ended, also beside a `PartialRefreshError`. |
| A view or type took `Keyspace`, which copies the whole keyspace; `OrderedColumns` listed names, so walking columns in order took a map lookup per name | Added `Snapshot.View` and `Snapshot.Type`; `OrderedColumns` on `Table`, `View` and `Index` is a `[]*Column`. |

### cqltrace

| Finding | Outcome |
|---|---|
| Reading the trace sessions of a failed request took a loop over `ExecutionError.Result.CQLTraces` that stopped at the first one not yet written | `FetchAll` and `Fetcher.FetchAll` read every session, return one `Info` per reference and join the failures; `ExampleFetchAll` and the tracing guide trace a failed request. |

### gocql / config logging

| Finding | Outcome |
|---|---|
| Request-path log records, such as a panicking hook or a rejected tablet hint, carried no context, so a handler could not correlate them with the caller's trace | They are logged with the request's context, or the one its `Request` hook returned. |
| Which log attributes a handler may rely on was not stated | The package doc lists `logger`, `host`, `host_id`, `dc`, `shard`, `keyspace`, `table`, `stream`, `err` and `suppressed` as stable; messages and other attributes may change. |
| The 10-second collapse of repeated log records could not be changed | `ConfigBuilder.WithLogRateLimit(window)`: zero turns it off, a negative window fails `Build`, the default stays 10s. |

### metrics

| Finding | Outcome |
|---|---|
| A session's open connections could not be read | `Snapshot.Connections`, the connections of every host pool, the control connection not included. |
| The latency percentiles invited charting though they are a sample of ten seconds of successes | Their doc says they serve decisions that follow the current latency, such as a speculation delay, and that charts want a histogram fed from a `Request` hook, as `Example_prometheus` does; the tracing guide gains a Metrics section. |

### docs

| Finding | Outcome |
|---|---|
| The guides' Go snippets were checked only by reading, and some called renamed or removed symbols | `TestDocSnippets` builds every Go block of `docs/source` as a package, fragments in a function body and type and function declarations at package level, with the names a block assumes declared in an HTML comment above its fence, which the rendered page hides, and v1 code marked to be skipped. The batch guide's `Idempotent: true` is now `cql.Some(true)`. |
| The retry and speculation guides described attempt fields and statement classification as they were before this pass; `HostSnapshot.HostID` read "the host's host HostID"; the streaming example passed zero options explicitly | Corrected. |

### Follow-ups

Issues the phase reviews found outside their phase's items, fixed after the six parts merged.

| Finding | Outcome |
|---|---|
| `Rows.All`, `Page.All` and `CASBatchRows.All` closed the rows when the loop broke or ended, but not when its body panicked, so a recovered panic held the execution and any reserved connection until garbage collection | The close is deferred, as `RowStream.All` already did. |
| A TLS file that could not be read or parsed failed with a `cql.ValidationError` whose `Field` was "TLS files" | The field is the call that loaded the files: `LoadTLSFiles`, `NewTLSFileSource` for its first load, `TLSFileSource` for a reload. |
| `feature-specs/gocql-v2-api.md` still used names from before this pass (`Route.Shard`, `WithShard`, `routing.Route`, `routing.Target`, `routing.HostSnapshot`, `Snapshot.HostRoutes` and `ReplicaRoutes`, a `dynamic` package) | It uses the names of `testdata/api.txt`. |

## Decisions

These changed names or removed symbols that users of the earlier v2 code may
rely on, so they waited for a maintainer's call before `v2.0.0-rc.1`. All
seven were decided as recommended and are applied; the migration guide maps
the v1 names. Decision 8 came from a later review pass.

1. **Schema name fields. Decided: renamed.** `metadata.Table` uses `Keyspace`
   and `Name`; `View` used `KeyspaceName`, `ViewName` and `BaseTableName`,
   and `Index` used `KeyspaceName` and `TableName`. They are now
   `View.Keyspace`, `View.Name`, `View.BaseTable`, `Index.Keyspace` and
   `Index.Table`, so the three types read alike.
2. **`Equals` versus `Equal`. Decided: renamed to `Equal`.** `cql.Columns`
   and `cql.DataType` already had `Equal`, the usual Go spelling;
   `metadata.Table`, `TableOptions` and `Column` now match.
3. **Go initialisms. Decided: renamed.** `metadata.TableOptions` has
   `GCGraceSeconds`, `MemtableFlushPeriodInMS`, `DCLocalReadRepairChance`,
   `BloomFilterFPChance` and `CRCCheckChance`. A scan of `testdata/api.txt`
   for other initialisms found one more, `cql.TypeAscii`, now `TypeASCII`
   like `cql.ASCIICodec`.
4. **Clustering order was stored twice. Decided: one typed field.**
   `metadata.Column.ClusteringOrder` is a `metadata.ColumnOrder`
   (`ColumnOrderNone`, `ColumnOrderAsc`, `ColumnOrderDesc`), whose zero value
   is the order of a column that is not a clustering column. The string field
   and the `bool` `Column.Order` with `ASC` and `DESC` are gone.
5. **Two "no such keyspace" sentinels. Decided: unexported.**
   `TestKeyspaceAbsenceStaysInternal` shows that the refreshes a public call
   runs turn a keyspace the server no longer lists into a dropped keyspace,
   and the single-keyspace refresh returns it only to internal callers: the
   post-DDL refresh, which ignores it, the schema event handler, which
   schedules a retry, and the schema describer lookups, which no public call
   reaches.
   `cqlerr.ErrKeyspaceDoesNotExist` is now an internal sentinel that wraps
   `cqlerr.ErrNoKeyspace`, so it classifies as that should it ever escape.
6. **Time methods on `cql.UUID`. Decided: removed.** `Time`, `Timestamp`,
   `Clock` and `Node` remain on `cql.TimeUUID`; convert a `UUID` with
   `TimeUUIDFromUUID`, which checks the version.
7. **String-typed fields. Decided: typed.** `metadata.Table.ID`, `View.ID`,
   `View.BaseTableID` and, for the same reason, `TableOptions.Version` are
   `cql.UUID`. `cqlerr.WriteTimeoutError.WriteType` and
   `WriteFailureError.WriteType` are a `cqlerr.WriteType`, an integer enum
   with the protocol's write types, `WriteTypeUnknown` as its zero value for a
   type the driver does not name (its text is not kept), and a `String`
   method that returns the server's name. `cqlerr.ErrorMap` is keyed by
   `netip.Addr`, an IPv4 replica by its 4-byte address.
8. **Where the dialect lives. Decided: in the configuration.** The dialect
   was the third argument of `gocql.Connect`. It is now the first argument of
   `config.New(dialect, contactPoints...)`, the type and values moved to
   `config.Dialect`, `config.ScyllaV4`, `config.CassandraV4` and
   `config.CassandraV5`, and `Connect` takes only the `config.Config`. The
   dialect is deployment data like the contact points, so it belongs with
   them; `Config.String` reports it; and `Build` now rejects a setting the
   dialect does not support (client routes or a metadata server timeout on
   Cassandra, Snappy on protocol 5) where it was written, instead of at
   `Connect`. `Session.Dialect` returns a `config.Dialect`. The zero
   `Dialect` fails `Build` with a `cql.ValidationError`.

## Eighth review pass (2026-11-26)

| Finding | Change |
|---|---|
| `PageState.Token` returned nil for both the start and completion, and `PageStateFromToken(nil)` made a continuation, so a cursor built from the obvious pair turned a finished query into an empty continuation. Since the sixth pass the `Marshal*` methods carry the whole state, so the pair was only a lossy duplicate. **Reverses** the first pass's keep of `PageStateFromToken`. | `PageState.Token` and `PageStateFromToken` are removed. `cql.ParsePageState(text string) (PageState, error)` decodes a `MarshalText` cursor in one call. |
| `event.ChangeDown` and `ChangeUpdated` meant different things under different kinds: a server DOWN or a pool marked down, a schema ALTER or changed client routes, so a switch on `Change` alone mixed them. `ObjectTable` covered views, so `Snapshot.Table` missed a view's event. **Reverses** the sixth pass's `ChangeConnected`. | Each `Change` belongs to one `Kind`: Pool events are `ChangePoolUp` and `ChangePoolDown`, ClientRoute events `ChangeRoutesUpdated` and `ChangeRoutesRefreshed`. `ObjectView` names a view's Schema event, from the event's snapshot or, for a drop, the one before. |
| `cqlerr.Retryable(err, idempotent)` made the caller restate an idempotence the driver had already resolved from `exec.Options`, the statement and the profile; a wrong bool silently allowed or blocked a replay. | `Retryable(err)` reads `ExecutionError.Idempotent`, which the driver sets on every request's failure. An error outside an `ExecutionError` that may have executed is not retryable. |
| `SpeculationPolicy.Delay(started int)` could not read the latency, deadline or table it is meant to decide on, and nothing let an application pass its own data to a policy. | `Delay(retry.Speculation)`: a struct the driver fills, with the attempts started, the time since the first, the deadline, keyspace, table, consistency and the session's latency percentiles, which later releases can extend. Its `Context` is the execution's context, carrying the caller's values; `retry.Attempt.Context` does the same for retry policies. `routing.Info` does not get one: plans are stored with the request and reused, so a context there would outlive its execution. |
| Overrides came in three shapes chosen by entry point: `exec.CompiledOptions` for prepared calls, plain `exec.Options` for `Prepared.Worker` and the `Unprepared*` calls, and `exec.StreamOptions` nesting a whole `Options` for streams. | `Session.CompileOptions` stays the only constructor, so the session chooses the compiled form, which a later protocol (CQL v5, v6) may change; a session-free `exec.Compile` would freeze one format for every session. Every execution entry point takes `...exec.CompiledOptions`: `Prepared.Worker`, `UnpreparedExec`, `UnpreparedOne`, `UnpreparedEach`, `UnpreparedAll` and `UnpreparedCommand` included. `PreparedStream.With` sets a stream's overrides, as `Prepared.With` does, and `exec.StreamOptions` keeps only `Limits` and `Incremental`. |
| Speculation could be chosen per statement or per call only by swapping the whole profile through `exec.Options.Profile`, which then had to repeat the default's consistency, timeouts and retry; `exec.Options` overrode `Retry` but not speculation. | `exec.Options.Speculation` replaces the profile's policy, nil keeps it, and `retry.NoSpeculation{}` disables it, as `Retry` and `retry.Never{}` do. `Prepared.With` speculates one statement; a policy can still decide per call from `Speculation.Context`. |
| One `tls.Config` named one `ServerName` for every node, which crypto/tls uses as both the SNI and the verified name, so SNI proxies, nodes dialed by IP with DNS-named certificates, and identity checks beyond a name each needed `InsecureSkipVerify` with hand-written verification. A cluster could not be reached while TLS was being enabled on it, and session tickets were shared by nodes with one SNI. | `WithTLSIdentity(func(endpoint.DialTarget) endpoint.TLSIdentity)` chooses each dial's `ServerName` (SNI), `VerifyName`, `ChainOnly` and `Verify func(tls.ConnectionState) error`, over the one shared configuration; a contact point's target has a zero host ID. `WithTLSPort` dials TLS on `native_transport_port_ssl`, and `WithTLSFallback(true)` falls back to plaintext for a node that does not speak TLS: never after a verification failure, never again for a node that has answered TLS, and not at all once every node has. The session cache is keyed by node. |

## Ninth review pass (2026-11-27): execution

| Finding | Change |
|---|---|
| Options passed to a call on a `Prepared.With` view replaced the view's defaults whole, so a view that speculated lost its speculation as soon as a call added `CQLTrace` or a timeout, and the call had to repeat every field of the view. **Reverses** the seventh pass's "options passed to a call replace them whole" for `Prepared.With`: the argument was symmetry with the session defaults, but the session's defaults are themselves overridden field by field, so whole replacement was the odd one out. | A call's options are laid over the view's defaults field by field, by the rule that lays options over a profile; the order, lowest first, is the session's default profile, `exec.Options.Profile` (the call's, else the view's), the view's other fields, then the call's. Observers join, the view's first, flags add up, and a `HostID` brings its `ShardID` and `AnyShardFallback`. The combination is compiled once and cached in a one-entry atomic pointer on the call's compiled options, keyed by the view's, so a warm call allocates nothing; a combination that does not compile (an unpaged view and a call's `Prefetch`) fails the call before sending. `With` on a view still replaces its defaults. |
| `Prepared.Worker(options...)` and `Prepared.With(o).Worker()` were two ways to give a worker options, with a rule for which won. **Reverses** the eighth pass's `...exec.CompiledOptions` on `Prepared.Worker`. | `Prepared.Worker()` takes no arguments and uses the view's defaults, or the session's: `p.With(o).Worker()`, as `PreparedStream.With(o).Worker()` already was. |
| A per-call profile could only start from `config.NewProfile()`, the driver's defaults, so a profile that changed only routing silently reset the session's consistency, timeouts and retry; `Config.DefaultProfile` needed the `Config` kept around. | `Session.DefaultProfile() config.Profile`; examples derive per-call profiles with `DefaultProfile().Builder()`, and the `NewProfile` doc says it starts from the driver's defaults. |
| `Profile.Idempotent`, meant as v1's `DefaultIdempotence`, also marked conditional statements, SERIAL reads and counter writes idempotent, so retries and speculation could apply an LWT or a counter increment twice. **Narrows** the seventh pass's profile idempotence. | The profile's flag no longer marks a conditional request (a SERIAL read included) or a counter write; the statement's own `Idempotent` and `exec.Options.Idempotent` still do. |
| Whether a conditional statement applied took a `cql.CASRows` decoder on the statement and `One`, while a batch had `ApplyBatch`; `One` with a nil `dst` reported a row that every conditional write returns, which reads like "applied". | `Prepared.Apply` and `Worker.Apply` return `(applied bool, cql.Result, error)`, reading `[applied]` through `cql.CASApplied` whatever `R` is, and reject a statement known not to be conditional before sending. They are exceptions to the grid in `docs/api-surface.md`. `One` with a nil `dst` on a conditional statement fails with a `cql.ValidationError` before sending. |
| `Exec` on a SELECT sent it, paid the read, then failed on the result columns. | `Exec` of a prepared statement whose PREPARE metadata has result columns fails with a `cql.ValidationError` before sending. A SERIAL or LOCAL_SERIAL read is still sent, since it completes in-progress Paxos rounds, and fails on its columns as before. Unprepared statements have no metadata to check. |
| A copied `Batch` or `Worker` was reported by `go vet` only through incidental fields (an `atomic.Bool`, a mutex deep in iterator storage), which a refactor could remove. | `Batch`, `Query` (behind `Worker`) and `StreamQuery` (behind `StreamWorker`) hold a zero-size `noCopy` as their first field; `TestNoCopyVet` runs `go vet` on `testdata/vetcopy` and requires each copy reported through it. |
| `RunConditionalBatch` required a decoder even to read `[applied]` alone. | A nil decoder reads `[applied]` alone, as `cql.CASRows[X](nil)` does. The decoder stays a parameter rather than a variadic, which would collide with the options. |
| `Worker.Close`, `StreamWorker.Close` and `PageLease.Close` returned nothing, unlike every other handle, so none was an `io.Closer`. | They return `error`, always nil. |
| Page sizes were `int32`, so callers converted from `int`, and an out-of-range conversion wrapped silently. | `exec.Options.PageSize` and the `RunPage` page size are `int`, rejected below zero or above `cql.Unpaged` with a `cql.ValidationError`. `cql.Unpaged` is an untyped constant, so it fits both `int` and `config.Profile.PageSize`, which stays `int32` (a config change, left to the config pass). |
| Tests compiled options through three hand-written must-helpers. | `Session.MustCompileOptions`; the root package's `mustCompileOptions` and `bindOptions` helpers and `TestPreparedWith`'s `compile` closure are gone. The integration `bindOptions`, which also compiles internal options, stays. |
| Doc nits: no `ApplyBatch` example, while the `RunConditionalBatch` example only read `Applied`; `migrating-from-v1.md` shadowed `row` in `for row, err := range prepared.All(ctx, params, &row)`; `Session.Close` said "Queries need no Close"; `doc.go` said "Each takes", ambiguous with `Each`; `CASBatchRows.Applied` after `Close` was undocumented; the timestamp guidance led with `exec.Options.Timestamp`. | `ExampleSession_ApplyBatch` replaces the `RunConditionalBatch` example (`ExampleCASBatchRows` reads rows); the migration row uses `&dst`; `Session.Close` says workers stop with the session; `doc.go` says "Every call takes"; `Applied` keeps reporting after `Close` once the end was reached, until the batch is sent again; the statements guide and migration table point to a `USING TIMESTAMP ?` marker first. |

## Ninth review pass (2026-11-27): config, auth, endpoint

| Finding | Change |
|---|---|
| `WithReadTimeout` and `WithWriteTimeout` read as request timeouts, as v1's `Timeout` was, but they drop a connection whose socket stalls; a request's limit is the profile's `WithTimeout`. **Reverses** the first pass's keep of the setter names: the argument was v1's field names, but v1's `ReadTimeout` meant something else too, so the names misled both ways. | `WithReadStallTimeout` and `WithWriteStallTimeout`. Their docs and the `ConfigBuilder` type doc point to `ProfileBuilder.WithTimeout`; the migration table maps v1's `ReadTimeout` and `WriteTimeout` to them and v1's `Timeout` to the profile. |
| `endpoint.Translator` returned a `netip.AddrPort`, so a translator that sends nodes to a load balancer's or a per-node DNS name had to resolve it itself, outside `WithResolver` and `WithDNSTimeout`, and TLS then verified the node's untranslated IP. **Reverses** the first pass's keep of `Translator`: the argument for a `netip.AddrPort` was a typed address the dialer could use as is, but the driver already resolves client route names, and a name is what TLS needs. | `Translate` returns an `endpoint.Address{Host string; Port uint16}`; `endpoint.AddressOf(addr)` leaves an address unchanged and `Address.String` prints `host:port`. A DNS `Host` is resolved on every dial through the session's resolver within its DNS timeout, as client route names are, keeping the address the node's connections were dialed on while the name still resolves to it, so a rotating DNS answer does not supersede connections being opened. The name becomes the default TLS name of the node (of its TLS port's translation when `WithTLSPort` is set); a `ServerName` or a `WithTLSIdentity` identity still takes precedence. `ExampleAddress` shows per-node names. |
| A contact point dialed by a name its certificate carries passed TLS, while every discovered node, the contact node's own pool included, was verified by IP and failed; `Connect` returned the bare `ErrNoConnectionsStarted` and the cause was only in the log. | When no pool opens, `Connect` fails with a `cqlerr.ConnectError` for the "connection pools" stage carrying each pool's last error, which still matches `ErrNoConnectionsStarted`. A handshake whose certificate does not name the IP address it was verified by wraps the `x509.HostnameError` with a message naming `tls.Config.ServerName` and `WithTLSIdentity`. `tls.md` covers the case in its first section, with the three fixes: `ServerName`, a `VerifyName` or `ChainOnly` from `WithTLSIdentity`, or a translator that returns names. |
| `WithTimestampGenerator(func() int64)` made every caller convert to microseconds, and a generator returning nanoseconds or milliseconds wrote timestamps far in the future or past. **Reverses** the first pass's keep of every `ConfigBuilder` setter for this one: the argument was the protocol's unit, but the unit is the driver's concern. | `WithTimestampGenerator(func() time.Time)`; the driver sends `UnixMicro`. nil still sends no client timestamp. |
| `WithDefaultProfile(Profile)` needed `.MustBuild()` or a separate `Build` and error check before the configuration's own `Build`, which validates the profile again. **Reverses** the seventh pass's `WithDefaultProfile(cfg.DefaultProfile().Builder()....MustBuild())`. | `WithDefaultProfile(*ProfileBuilder)` copies the builder, so later calls on it do not reach the configuration, and `ConfigBuilder.Build` validates it, its `cql.ValidationError` naming the profile setter (`WithPageSize`, ...) in `Field`; a zero `ProfileBuilder` fails with `Field` "WithDefaultProfile", and nil restores the default profile. |
| Allowing an authenticator class meant spelling `"org.apache.cassandra.auth.PasswordAuthenticator"`; a typo silently never matched. | `auth.PasswordAuthenticator`, `auth.ScyllaTransitionalAuthenticator` and `auth.ScyllaSaslauthdAuthenticator`, used by the `Password` doc, its tests and `authentication.md`. |
| `examples/streaming` verified a URI identity by turning `InsecureSkipVerify` on and re-verifying the chain in `VerifyConnection`, and set `WithAdvancedShardAwareness(false)`, which `WithConnectionsPerHost` already implies. | It returns `endpoint.TLSIdentity{ChainOnly: true, Verify: ...}` from `WithTLSIdentity`, so the driver verifies the chain, and drops the redundant setter. |
| Five setters (`WithMaxFrameSize`, `WithMaxDecompressedSize`, `WithMaxMetadataDepth`, `WithMaxPagingStates`, `WithMaxPagingStateSize`) set one group of protocol limits that are rarely changed. **Reverses** the first pass's keep of every setter. | `WithLimits(config.Limits{MaxFrameBytes, MaxDecompressedBytes, MaxPagingStateBytes, MaxMetadataDepth, MaxPagingStates})`. A zero field keeps that limit's default, and each call replaces the whole setting. `Build` rejects a negative or too large field with `Field` "WithLimits" and a message naming the field. |
| `TLSFiles.Interval` was a field of the file names, which `LoadTLSFiles` took but ignored (only rejecting a negative one). **Reverses** the first pass's keep of `TLSFiles`: an interval is a property of the reloading source, not of the files. | `NewTLSFileSource(base, files, interval)`; zero means one minute, a negative one is rejected. `TLSFiles` names files only. |
| `Profile.Prefetch` and `exec.Options.Prefetch` were an `int` that only took zero or one, and `WithPrefetch(pages int)` rejected anything else at `Build`. **Reverses** the fourth pass's `WithPrefetch(0)` as the off switch: its argument, no `No*` twin, holds for a bool too, which also says that only two values exist. | `Profile.Prefetch bool`, `ProfileBuilder.WithPrefetch(on bool)` and `exec.Options.Prefetch cql.Option[bool]`. |
| `config.Profile.PageSize` and `WithPageSize` stayed `int32` after the execution pass made the other page sizes `int`. Completes that pass's page size change. | `Profile.PageSize int` and `WithPageSize(rows int)`; a size above `cql.Unpaged` fails validation with `Field` "WithPageSize" instead of wrapping. |
| `WithTLSFallback(fallback bool)` named its parameter after the setter, unlike the other on/off setters. | `WithTLSFallback(on bool)`. |
| `auth.Exchange` said only that a challenge borrows the frame. | The type doc gives the borrowing both ways: a server message passed to `Challenge` or `Success` is valid during the call; a response returned by `Start` or `Challenge` is sent before the exchange is called again and not kept, so an exchange may reuse its buffer but must not change a response before its next call. `Provider.Start` must be safe for concurrent use. |
| `Config.String` left out the connection timeouts, the TLS port and fallback, and whether a translator or client routes were set, the settings asked for first when a session cannot connect. | It prints the connect, DNS, read stall, write stall, heartbeat and metadata timeouts, `tls port`, `tls fallback`, `address translator` (set or not) and the number of client routes; still no credentials, names or TLS material. |
| The 31s default of `WithMetadataTimeout` looked arbitrary. | Its doc says why: one second above the 30s `USING TIMEOUT` that `WithMetadataServerTimeout` derives from it, so on ScyllaDB the server's error, which names the cause, arrives first. |

## Ninth review pass (2026-11-27): errors, retry

| Finding | Change |
|---|---|
| The caller's own context deadline was `KindTimeout` and Transient, as the driver's budget was, so `Kind.Transient` needed a `ctx.Err()` check, `Retryable` special-cased `context.DeadlineExceeded` without `ErrRequestTimeout`, and `metrics.Snapshot.Timeouts` and `AttemptEvent.TimedOut` counted client-side deadlines as server or driver timeouts. **Reverses** the sixth pass's "`ErrRequestTimeout` ... is `KindTimeout`; the caller's own deadline does not match it" (which kept both `KindTimeout`) and the seventh pass's `Timeouts` definition: telling the two apart by sentinel was a second classification beside `Kind`, and an alert on `Timeouts` fired on every client deadline. | `KindOf` reports the caller's deadline (`context.DeadlineExceeded` without `ErrRequestTimeout`) as `KindCanceled`, which is not transient; `KindTimeout` is the server's or the driver's timeout. In a tree holding both, the driver's timeout wins. `Retryable` reads only `Kind` for it. A worker's own `Timeout` now ends its reusable execution context with `ErrRequestTimeout` (it reported a bare `context.DeadlineExceeded`, which the new rule would have called a cancellation), and connection selection reports the context's cause. `metrics.Snapshot.Timeouts` and `AttemptEvent.TimedOut` count only server and driver timeouts; a release note covers the alerting change. |
| An `ExecutionError` unwraps only `Err`, so a request that failed Unavailable and then ran out of its `Timeout` hid the Unavailable from `errors.As`, and an invalid retry decision replaced the attempt's error with a bare `ValidationError`. **Keeps** the sixth pass's `Unwrap` returning `Err` only. | `cqlerr.AttemptAs[T error](err) (T, bool)` searches `err`, then `Attempts` newest first. An unknown `Action`, an invalid `Consistency` or a negative `Delay` fails the request with a `cql.ValidationError` that wraps the attempt's error with `%w`, on the direct, general and stream paths. `KindOf` of such an error is the attempt's, by the existing precedence of server errors over driver errors. |
| `IsCASWriteUnknown` reported only the server's CAS timeout, so an LWT that the driver's timeout, a lost connection or the caller's cancellation ended looked safe to resend. **Keeps** the first pass's `IsCASWriteUnknown`, now documented as the server-reported case with false negatives. | `ExecutionError.StatementKind` records the resolved kind; `cqlerr.ConditionalUnknown(err)` is true for a conditional request whose status is not `NotExecuted`. The errors guide's `MaybeExecuted` row and the server-differences page point to it. |
| A request that could not speculate, being conditional or not idempotent, silently ran without speculation, and a negative speculation delay silently meant "no more", while a negative retry delay fails. **Narrows** the sixth pass's silent speculation gate. | `cql.Result.SpeculationSkipped` (`cql.SpeculationSkip`: `SpeculationSkippedConditional`, `SpeculationSkippedNotIdempotent`) reports the reason on success and in `ExecutionError.Result`. A negative delay fails the execution with a `cql.ValidationError`: before anything is sent when it is the page's first answer, else abandoning the attempts in flight as a context's end does. `Prepared.With` keeps its one-result shape, which chained calls (`p.With(o).Worker()`) and every example use: a view whose own `exec.Options.Speculation` names a policy for a statement that cannot speculate, by the view's `Idempotent`, the statement's and the profile's, records the `cql.ValidationError` once, and every call of the view, `Routing` and `Worker` included, fails with it before sending. A `(view, error)` or `MustWith` form was rejected: it changes every `With` call site for a mistake found on the first call anyway. Speculation from a profile is not checked, since a profile serves statements that cannot speculate by design; those report per call. |
| A retry policy could not tell where the attempt went, which table it touched, or how long the page had taken, and v1's `SimpleSpeculativeExecution` had no counterpart. **Extends** the first pass's keep of `Attempt` and `SpeculationPolicy`. | `retry.Attempt` gains `Target` (`metadata.Target`), `Keyspace`, `Table` and `Elapsed` (since the page's first attempt). `retry.FixedSpeculation{After, Max}` speculates every `After` until `Max` attempts started; the plan's `Delay` field name collides with the `Delay` method, so it is `After`. |
| `cqlerr.Retryable` accepts a rate-limited request and an idempotent write timeout, which `retry.Safe` stops on. | Kept, and documented on both sides (errors and retry-policy guides): `Safe` retries at once on every request, where more work for a rate-limited partition or an overloaded replica only adds load; an application loop can back off first. |
| `Example_errors` and the errors guide retried in a tight loop. | Both sleep before each retry and say why. |
| `exec.SerialOmit` duplicated a profile without `SerialConsistency`, and sent nothing where a conditional request needs a serial level. **Reverses** the first pass's keep of `SerialOverride` and its values for this one value. | Removed; `SerialInherit`, `SerialSerial` and `SerialLocal` remain. |
| `FunctionFailureError` was `KindInvalid`, though the function failed while the server ran the request, not because of the request's form. | `KindServer`, for the type and `CodeFunctionFailure`; its execution status stays `NotExecuted`. |
| `Kind`'s doc did not say which timeout errors reach a caller. | `KindTimeout`'s doc and the errors guide list them: `ErrRequestTimeout`, `ErrTimeoutNoResponse`, the server's read, write and CAS timeouts, and network timeouts. |
| `retry.Speculation.Deadline` duplicated `Speculation.Context.Deadline()`. **Reverses** the eighth pass's `Deadline` field. | Removed; the doc and the speculation guide read the context's deadline. |
| `ExecutionError.Result.Warnings` and `ServerError.Warnings()` both held warnings, with no word on which to read. | The errors guide says `Result.Warnings` is the authoritative copy: it gathers every attempt's and page's warnings, while `ServerError.Warnings()` holds only those of its one response. |

## Ninth review pass (2026-11-27): observability

| Finding | Change |
|---|---|
| An attempt's number restarted on every page, so a multi-page request reported several attempt 1s that nothing told apart, and `routing/attempt.go` called it "within its request". The latency percentiles were recorded as an execution finished, which for `Rows` is when the caller closed them, so they held the application's row processing, and a speculation policy waiting `LatencyP95` waited for the application, not the cluster. **Keeps** the per-page `Attempt` of `CQLTraceRef` and the retry policy, and **reverses** the seventh pass's "latency of the executions that succeeded" for the percentiles. | `Page int` on `observe.AttemptStart`, `routing.AttemptEvent` and `cql.CQLTraceRef`; `Attempt` stays 1-based within the page, and the docs say so. `observe.RequestEvent.Pages` and `metrics.Snapshot.Pages` count pages. The percentiles record each successful page from sending its first attempt to the response that served it, retries and speculation included, on the direct, general and stream paths; `InternalFinish` records nothing. `ExampleJoin` logs the page, `Example_prometheus` and the tracing guide time a request to `RequestEvent.Finished` and say its rows' reading is included. |
| A hook could not see what a request bound, as v1's `ObservedQuery.Values` showed, and copying the values for every request would cost each one an allocation that most hooks never read. | `observe.BoundValues`, a borrowed view over the request's encoded values with `Len`, `At` (the marker's `cql.ColumnSpec` and a `cql.ValueReader`) and `Format(w, redact)`, which prints CQL literals and writes `<redacted>` for the columns `redact` picks. It is `RequestStart.Values`, and each batch statement's `Values`: `RequestStart.BatchStatements` is a `[]observe.BatchStatement` of `Statement` and `Values`. It is valid until the request's end function returns, since the driver releases or reuses the input after it. |
| `cqltrace` reads were ordinary executions: the session's hooks saw them and its metrics counted them, so reading a trace looked like application traffic; and `Fetch` took a bare session ID, dropping the coordinator the `CQLTraceRef` named, which has the session first. **Reverses** the first pass's keep of `Fetch(ctx, s, id)`. | `Fetch(ctx, s, ref cql.CQLTraceRef)` and `Fetcher.Fetch` read from `ref.HostID`, and from any replica once a read there fails; `FetchAll` passes each ref through. The reads run with `NoSessionObserver` and options the session's metrics leave out (`Snapshot`, the percentiles and `HostMetrics`), compiled through an internal link from the root package. |
| `RequestEvent` repeated `ID`, `Statement`, `BatchStatements`, `Parameters` and `Routing` from `RequestStart`, and built a second `[]string` of batch statements for every observed batch. | `RequestEvent` is `{Err, Result, Finished time.Time, Pages}`; what ran is in the `RequestStart` the hook received, so a hook that needs both keeps what it needs in the end function's closure. |
| Only session-wide counters existed, so a slow or failing node showed only in `observe` hooks the application had to aggregate itself. | `Session.HostMetrics(dst []metrics.Host) []metrics.Host` appends one `metrics.Host` per host pool (`HostID`, `Address`, `Attempts`, `Errors`, `Timeouts`, `Connections`, `InFlight`); the counters are atomics on each pool, which an attempt finds through its connection, so counting takes no lock and polling with `hosts[:0]` allocates nothing. |
| An OpenTelemetry span needs `server.address` and `server.port` apart and the session to group by, and a span's page size attribute; hooks had to parse `Address` and had no session or page size. | `AddrPort netip.AddrPort` beside `Address` on `AttemptStart` and `AttemptEvent` (zero for a Unix socket), computed once per connection; `RequestStart.SessionID` (`Session.ID`) and `RequestStart.PageSize` (`cql.Unpaged` for an unpaged request). |
| Tracing a sample of production traffic took setting `exec.Options.CQLTrace` on chosen calls. | `config.Profile.CQLTraceSampler func(routing.Info) bool` and `ProfileBuilder.WithCQLTraceSampler`: asked once per request not already traced, as it is admitted, with a panic logged and the request left untraced. `RequestStart.CQLTrace` reports either source. A func field makes `config.Profile` not comparable with `==`; nothing compared profiles but a test. |
| `exec.PrepareOptions.CQLTrace` traced a PREPARE whose session ID the driver never reported. | Removed; trace a statement's executions instead. |
| `Snapshot.Canceled` and `Timeouts` looked like extra counters beside `ErrorsByKind`, though they repeat two of its entries, and reading one kind from the map took a nil check. **Keeps** the seventh pass's map. | Their doc says they repeat `ErrorsOf(cqlerr.KindCanceled)` and `ErrorsOf(cqlerr.KindTimeout)` and must not be added to it; `Snapshot.ErrorsOf(kind)` reads one kind. An array indexed by kind was rejected: its length would change, breaking the API, whenever a kind is added. |
| Several sessions in one process logged indistinguishable records. | Every record a session logs carries `session`, its ID, which the package doc adds to the stable keys. |
| `Hooks` said only that hooks must be safe for concurrent use, not which goroutine runs them. | The doc says `Request` runs on the caller's goroutine and its end function on the one that ends the request, an attempt's hooks on the goroutine that sends it, and a page's speculative attempts' hooks concurrently, ending possibly after the request. |
| `cql.Result` named the coordinator by host ID only, so logging where a request ran needed the metadata. | `Result.Address`, the host:port of the last completed attempt's connection, beside `HostID`. |

## Ninth review pass (2026-11-27): cql

The ninth pass reviewed the public v2 API with six reviewers and lands in one
change per area. This part covers package `cql`'s types, values and struct
mappings, and `cmd/cqlgen`. Rows marked **reverses** undo a decision of an
earlier pass and give the new argument.

| Finding | Change |
|---|---|
| A UDT value written before `ALTER TYPE ADD` has no cell for the added field, and every UDT field the application leaves unset is NULL, so `UDTCodecOf` failed with `ErrNull` on most real UDT data after a schema change; `AllowMissingFields` did not help, as it concerns metadata. **Reverses** the sixth pass's `ErrNull` for UDT members: a UDT field's NULL is how CQL stores "never set", not a missing column value. | A UDT field decoded by the built-in `Row`/`RowOf` mappings (`UDTCodecOf`, `UDTDecoder`, `StreamUDT`) leaves a NULL or missing field at its zero value; a `Nullable` or pointer field still tells NULL apart. Top-level columns keep `ErrNull`, unless the mapping has `cql.NullAsZero()` (`RowOf`, `StreamRowOf`, `TupleCodecOf`, accepted by `UDTCodecOf`) or the field the `cql:"name,nullzero"` tag. The plan carries the choice per compiled field and skips the cell before the decoder runs, so no decoder changes and the direct ops stay. `TestUDTAddedField` and the integration `TestUDTAlterTypeAdd` cover it. |
| `ParamsOf` bound one field to both markers of `WHERE ck > ? AND ck < ?`, which the server names `ck` after the column, so a range query silently ran with equal bounds. | `Prepare` of a statement whose CQL uses `?` markers rejects a struct mapping that would bind one named field to two markers of one name, with a `CodecError` that suggests `:from` and `:to`. The CQL is scanned once at prepare with the lexer that finds `IF`; a statement with `:name` markers repeats a name on purpose and binds the field each time. `cql.Columns` is unchanged: the check runs beside the compile, which keeps the layout of every type holding `Columns`. Beyond the plan, explicit `Params` with a named `Param` is checked the same way, since it has the same failure; `ParamAt` is not affected. |
| Integer codecs used exact widths, so an `int64` field could not read an `int` column and a schema that widened a column broke every reader. **Reverses** the spec's "Integers use exact widths". | `Int64Codec`/`IntCodec` also decode int, smallint and tinyint, `Int32Codec` smallint and tinyint, and `Int16Codec` tinyint, losslessly; encoding into the narrower column checks the range and fails with a `CodecError`. `Float64Codec` decodes float, and encodes into it rounding to the nearest float32 and rejecting a finite value beyond its range. The streaming integer and float decoders widen alike, and the direct ops read the column's width and store the field's. A narrower codec still rejects a wider column. |
| A UDT struct needed `WithCodec(MustUDTCodecOf[T](...))` in every mapping that used it, and `UDTOptions` was a struct beside the `StructOption`s every other mapping takes. **Reverses** the first pass's keep of `UDTOptions` and `UDTOptionsFor`, the sixth pass's `IgnoreExtraColumns`, and the seventh pass's `IgnoreExtraColumns` setting `AllowExtraDatabaseFields`. | A type with a `CQLCodec() cql.Codec[T]` method, on T or *T, maps with its codec in every struct mapping, as T, *T, []T, map values and every other derived form; reflection uses the codec directly when the package built it and through `reflect` for an application's own codec type, and a `codec=` Go expression on such a field resolves to it under reflection too. `cqlgen -udt=T` generates the method, returning `MustUDTCodecOf[T]()` built once. `UDTOptions` is replaced by options: `UDTName(keyspace, name)`, `UDTNameOf(DataType)` (for `UDTOptionsFor`), `AllowMissingFields()`, and `IgnoreExtraFields()`, which replaces both `IgnoreExtraColumns` and `AllowExtraDatabaseFields`. `UDTCodecOf`, `UDTEncoder`, `UDTDecoder` and `StreamUDT` take `...StructOption` and reject options that do not apply to them. |
| The field table was flat: every V, `Nullable[V]`, `*V`, `[]V`, `BindValue[V]` and a 16×18 product of `map[K]V` were listed, so `[][]int32`, `map[string][]string`, `*Nullable[[]T]`, `Pair` and arrays needed a hand-written codec, and the product cost compile time. **Reverses** the seventh pass's table of built-in map key and value pairs, which `WithCodec` reached only for built-in keys, and its "a type defined from a named type needs a codec" for 16-byte arrays. | A field's codec is derived recursively from leaf codecs over slices, arrays (`[N]T`, exactly N elements; any `[16]byte` maps a uuid or timeuuid like `UUID`), pointers, maps, `Nullable`, `Pair` (a two-member tuple) and, as a field's own type only, `BindValue`. Reflection codes the composite forms with an internal codec over the field's address; leaf fields keep their generic codecs and direct ops. cqlgen applies the same rules and emits nested constructors, such as `cql.GoMapCodec(cql.StringCodec, cql.SliceCodec(cql.Int32Codec))`; its builtins test now covers every leaf and a sample of nested forms against reflection. A `codec=` tag naming a leaf codec applies to the leaves it maps. `WithCodec(c)` maps V wherever a field's type derives from it. |
| `ConvertCodec`'s conversions could not fail, so a type with an invariant had to panic or encode garbage. **Reverses** the seventh pass's `ConvertCodec(base, to, from)` signature, kept from `NamedScalar`. | `ConvertCodec(base, to func(A) (B, error), from func(B) (A, error))`; a conversion error fails the encode or decode as a `CodecError`. Added `ConvertEncoder` and `ConvertDecoder` for one direction. |
| UNSET could be bound only through a `BindValue` literal, so leaving a column unchanged meant a wrapper field per column. | Added `cql.Bind(v)`, `cql.BindNull[T]()` and `cql.BindUnset[T]()`; the `cql:"name,nilunset"` tag and the `cql.NilAsUnset()` `ParamsOf` option bind UNSET for a nil pointer, slice or map instead of NULL or an empty collection. A `nilunset` tag on a field that cannot be nil is an error. |
| `TextCodec` and `BytesCodec` read like the owned `StringCodec` and `ByteSliceCodec`, and `Text.String` hid an expired view's `ErrReleased` behind `"<released>"` in code that meant to extract. **Reverses** the third pass's `Text.String` returning `"<released>"`, and the seventh pass's `BytesCodec` name. | `TextViewCodec` and `BytesViewCodec` name the borrowed views. `Text` has `Format(fmt.State, rune)`, so printing and logging still show the text or `<released>`, and no `String`: `Copy` is the one way to extract it, and it reports the error. |
| `StreamRowOf` had no decoder for `string`, `*T`, maps, `time.Time` or `Decimal`, because every streaming decoder writes into seeded caller storage. **Reverses** the sixth pass's "streaming keeps `cql.Timestamp`". | Added `StreamString`, `StreamPointer`, `StreamGoMap`, `StreamTimestampTime`, `StreamTimeDuration` and `StreamDecimalValue`, which allocate each value and never reuse a buffer between rows, as documented on each; `StreamRowOf` maps `string`, `time.Time`, `time.Duration`, `cql.Decimal` and pointer fields with them. A map field takes `WithStreamDecoder(StreamGoMap(...))`. |
| A `time.Duration` field mapped as an `int64`, a bigint, since `time.Duration` is defined from `int64`. **Reverses** the seventh pass's named-type rule for `time.Duration`. | `TimeDurationCodec` maps a CQL duration to `time.Duration` and is the default for such fields, buffered and streamed (`StreamTimeDuration`); a bigint column is rejected when the plan compiles, and decoding a duration with months or days fails. |
| The zero `time.Time` encoded as the year 1, almost always a field the application forgot to set. | `TimestampTimeCodec` rejects it; a `Nullable[time.Time]` or nil `*time.Time` binds NULL. Rejecting was chosen over encoding an empty value, which CQL tools display inconsistently and which would make the zero value a second NULL. |
| `DateFromTime` did not say which location's date it takes, and the migration guide did not mention millisecond truncation. | `DateFromTime` takes the date in the time's own location; the migration guide says `time.Time` truncates to the millisecond and that a zero time is rejected. |
| `Result.Warnings`, `CQLTraces` and `CustomPayload` returned the result's own slices, so a caller could change another copy's diagnostics. | They return copies. The stream code that marked its own trace refs failed through the returned slice writes them back explicitly. |
| `Value.Signed`, `Float` and `Str` did not say which Go type they return, and `Text` returned a borrowed view where `Str` returned the owned string. **Reverses** the seventh pass's `Value.Str`. | `Int64`, `Float64` and `Text` (an owned string); `TextView` returns the borrowed `Text`. |
| `NullValue(t)` and `UnsetValue(t)` required a type that NULL and UNSET do not encode. | `NullValue()` and `UnsetValue()` have no type and bind to any marker, collection element or member; a decoded NULL keeps its column's type. An unprepared `DynamicParams` statement derives a blob marker for an untyped one, which writes NULL as any type does. |
| CQL date, time, timestamp and duration literals had no parsers, so tests and tools wrote their own. | Added `ParseDate`, `ParseTimeOfDay`, `ParseTimestamp` (date with optional time and zone; a fraction finer than a millisecond is rejected, not truncated) and `ParseDuration` (unit, ISO 8601 and ISO 8601 alternative forms), each the inverse of the type's `String`. |
| `DataType.Fields()` for a tuple returns columns whose names are empty, which a caller could match by name. | Its doc says a tuple member is found by position. |
| The examples spelled statements as `cql.Statement[P, R]{...}` literals, and the spec still used the removed `stream.*` names. | The examples use `cql.Write` and `cql.Select`; the spec names the streaming API as package `cql` exports it (`cql.StreamStatement`, `cql.StreamRowOf`, `cql.WithStreamDecoder`, ...). |

## Ninth review pass (2026-11-27): metadata, routing, event

| Finding | Change |
|---|---|
| A snapshot whose placement epoch the session had moved past, as it does when more than 1024 tablet hints are pending, answered `Replicas`, `ReplicaRoutes`, `AppendReplicaRoutes` and `TokenRanges` with no replicas, for every snapshot an application held, until the next publication, although the snapshot still held its tablets. The stale check belongs to the built-in plan, which must not route by tablets that may have moved. | The public lookups answer from the snapshot's own placement, stale or not; only the built-in plan (`Pick`, `Fallback`, and the plan of an execution) skips a stale snapshot's tablets. `TestStalePlacementPublicLookups` reproduces the bug. |
| `Replicas` returned an empty list, without an error, for a tablet token no known tablet covers, the same answer as a keyspace with no replicas, and `TokenRanges` gave no way to tell a tablet table's partial ranges from a whole ring. | `metadata.ErrPlacementUnknown`, which `Replicas` and `PartitionReplicas` wrap for such a token. `TokenRanges` returns `(ranges, complete bool, err)`: a ring is complete once it has a range, a tablet table once its tablets cover `(MinInt64, MaxInt64]`. |
| `Replicas` and `ReplicaRoutes` disagreed: `Replicas` failed for a table not loaded, where routing falls back to its vnode keyspace's ring, and left a vnode replica's shard unset where `ReplicaRoutes` fills in the shard that owns the token. | `Replicas` uses the lookup `ReplicaRoutes` uses: the ring places a table not loaded, except in a tablet keyspace, and a vnode replica's `ShardID` is set when the host's sharding is known. `Snapshot.PartitionReplicas(ks, table, key...)` runs `Token` and `Replicas` and returns the hosts. |
| With `AllowRemote`, a `LOCAL_QUORUM` or `LOCAL_ONE` request could go to a remote coordinator, which counts its own datacenter's replicas, so the consistency the caller asked for was silently not the one applied; a plan could also try every host of every remote datacenter. | `LOCAL_*` requests stay in the local datacenter unless `routing.Options.RemoteForLocalConsistency` is set. `MaxRemoteHostsPerDC`, when positive, caps the hosts of each remote datacenter a plan tries; a negative value is rejected. |
| Wrapping a policy meant embedding `*routing.Builtin` and overriding `Fallback` with `FilterPlan`, which left `Pick` unfiltered: the load-balancing guide's `notDC2` could still pick a dc2 host. A policy that wrapped another without embedding lost its `Validate` and `Learn`. | `routing.Filter(p, keep)`, `routing.Prefer(p, prefer)` and `routing.Concat(policies...)` wrap whole policies, `Pick` included, and forward `Validate` and `Learn` to the policies they wrap. `notDC2` and the routingtest example use `Filter`. |
| A Schema event was delivered after its keyspace's refresh failed, so its `Generation` snapshot did not hold the change it reported, and nothing told the subscriber when the retry published it. Of several status changes of one node handled together, the session applied the latest but delivered all of them, an UP it ignored included. | `event.Event.Incomplete` marks a Schema event whose refresh failed; the schema retry that next publishes the whole schema delivers an Overflow event with `ChangePublicationResync`. Status events are delivered only for the change applied. `KindStatus` and `KindPool` say that a host's reachability is watched through `KindPool`. |
| A snapshot's `Table`, `View` and `Keyspace` copied each column once per list it was in, so `Columns["id"]` and `PartitionKey[0]` of the copy were different values, unlike the schema the loader built, and every copy allocated up to four times per column. Listing a keyspace's tables copied the whole keyspace. | Each column is copied once and the copies are shared by the map and the lists. `Snapshot.Tables(keyspace)` returns the sorted table names without copying schema. |
| Lookups take the server's internal names, so a table created as `"MyTable"` is `MyTable` and one created as `MyTable` is `mytable`, which nothing documented or converted. | `metadata.Name(cqlIdent)` converts a CQL identifier to its internal name; `Snapshot` and `Event.Object` document that they use internal names. |
| `Keyspace.ToCQL` returned the server's `DESCRIBE` output when the session had loaded it, and ignored the metadata, so a `Keyspace` the caller changed or built produced statements for the server's schema instead. Narrows the first pass's keep of `ToCQL`. | `Keyspace.ServerCQL()` returns the cached `DESCRIBE` text, empty without one; `ToCQL()` always builds from the metadata. |
| A `routing.Info`'s zero `Kind`, `UnknownStatement`, routes as possibly conditional, which a policy test that leaves it unset does not expect. | The routingtest package doc and example say so. |
| `routing.Options{Rack: "r1"}` was rejected without a `Datacenter`, although the session's local datacenter would serve. `config.ConfigBuilder.WithLocalRack` still requires `WithLocalDatacenter`, as the seventh pass decided. | A `Rack` alone is a rack of the session's local datacenter; `Validate` fails when the session has none. |
| A route did not say whether the host filter accepts its host, and nothing said that `HostRoutes` and `ReplicaRoutes` include filtered-out and down hosts. | `metadata.Route.Enabled()`; the docs of `HostRoutes`, `ReplicaRoutes` and `Route.Enabled` say both kinds of host are included and that a request skips a filtered-out one. |
| `RouteTo` dropped `Target.AnyShardFallback`, so a target with a shard the host does not have routed to a shard that cannot be reached. | `RouteTo` routes such a target, or one of a host whose sharding is not known, to any shard of the host, as `SingleTarget` does. A route names one shard, so it cannot itself fall back from a shard without a connection; its doc says to follow it with the route without the shard, as `SingleTarget`'s plan does. |
| `Route.Datacenter` and `Usable` read the host's latest handle, `HostSnapshot.Up` and `Datacenter` the snapshot at hand, without saying they can differ. | Both docs say so. |
| `Event.Object` did not mention views, and nothing named the key that correlates an event with the metadata. | `Object` covers views, by internal name; `HostID` is the correlation key, since an address can change and a Pool event's is the translated one. |
| `ExampleSession_Subscribe` compared generations to decide when to reread metadata, more than a subscriber that waits for one change needs. | It reads `session.Metadata()` on each event. |
| `Aggregate.FinalFunc` and `StateFunc` were a zero `Function` both for an aggregate without a final function and for one the snapshot did not find. | Both are `cql.Option[Function]`, unset in either case, and `ToCQL` writes `FINALFUNC` only when set. |
| `Table`, `Column` and `TableOptions` had `Equal`; `Keyspace`, `View`, `Index`, `Type` and `Function` did not. | Added, with the nil rules of `Table.Equal`; `Keyspace.Equal` compares every schema object in it, `ServerCQL` not included. |
| `routingtest.NewSnapshot` accepted a replica of no host, duplicate hosts, overlapping tablets and tablets of a table that is not there, then routed by them silently. | `NewSnapshot(Cluster) (*metadata.Snapshot, error)` rejects each with a `cql.ValidationError`. |
| `Snapshot.Host` copied a host's 256 vnode tokens for a caller that wanted its address or state. | `Snapshot.HostInfo(id)` returns the host without `Tokens`; `PartitionReplicas` returns hosts as it does. |

## Tenth review pass (2026-11-27): execution

| Finding | Change |
|---|---|
| Package `exec` shared its name with `os/exec`, so a program that ran commands and set options imported one of them under another name, and a reader of `exec.Options` had to check which. **Reverses** the first pass's package name. | Renamed to `execopt`: the directory, every import, the docs, the API listing, the apidiff baseline file and the layer tables of `docs/package-layout.md`. |
| `Options.SerialConsistency` was a `SerialOverride` whose zero value, `SerialInherit`, meant "unset", against the layout rule that a setting that may be left unset is a `cql.Option`, never a zero enum; with `SerialOmit` gone in the ninth pass, the enum's only values were the two serial levels `config.Profile.SerialConsistency` already holds as a `cql.Option[cql.Consistency]`. **Reverses** the first pass's keep of `SerialOverride` and its values. | `SerialConsistency cql.Option[cql.Consistency]`, laid over a view's defaults like the other options; `CompileOptions` rejects a level other than `cql.Serial` or `cql.LocalSerial` with a `cql.ValidationError` whose `Field` is `SerialConsistency`. `SerialOverride`, `SerialInherit`, `SerialSerial` and `SerialLocal` are removed. |
| `Prepared.With` accepted defaults with a `Timestamp`, so every call of the view stamped its writes alike, while `Prepared.With(o).Worker()` rejected the same defaults. **Narrows** the ninth pass's field-by-field view defaults: `Timestamp` is a per-call field. | A view whose defaults set `Timestamp` fails every call, `Routing` and `Worker` included, with a `cql.ValidationError` before sending, as a view that cannot speculate does; a `Timestamp` passed per call to a view is still laid over its defaults. |
| `StreamOptions.Limits` without `Incremental` was ignored except `DiscardBytes`, so a buffered stream given a read-ahead or metadata budget ran without it, silently. | `PreparedStream.Worker` rejects a non-zero `MaxMetadataBytes`, `ReadAheadBytes` or `MaxTransformBytes` without `Incremental` with a `cql.ValidationError`; `StreamLimits` and `StreamOptions.Limits` document that `DiscardBytes` applies to a buffered stream too. |
| `Options` listed its fields in memory-layout order, `Retry` first and `Profile` fourth, unlike the spec, which reads from the profile down to the observer. | The fields follow the spec's order: `Profile`, `Consistency`, `SerialConsistency`, the timeouts, paging, `Idempotent`, `Timestamp`, ..., `Retry`, `Speculation`, `Observer`, `NoSessionObserver`. `Timeout` and `PageTimeout` are documented apart. |
| Docs contradicted the code: `Options` said worker constructors validate and snapshot it, though they take none; `CompiledOptions` said every execution entry point takes it, though worker methods do not; the README's "Each takes at most one" read as the method `Each`; the README and the quick start implied `Prepared` lacks `Run` and `RunPage`; `RunConditionalBatch` pointed to a nil decoder, from which Go cannot infer `X`; `ErrConditionalExec` did not name `Apply`. | Each corrected: `Options` and `CompiledOptions` name `Session.CompileOptions` and `Prepared.With`; a worker has the statement's verbs without per-call options; `RunConditionalBatch` points to `cql.CASApplied`; `ErrConditionalExec` says "use Apply, or One, Each, All or Run to read them; for a batch, ApplyBatch or RunConditionalBatch". |

## Tenth review pass (2026-11-27): config, auth, endpoint

| Finding | Change |
|---|---|
| Every dial translated all of a node's endpoints, the CQL port, the TLS port and both shard-aware ports, so a translator was asked for a shard-aware port while advanced shard awareness was off and for a TLS port without TLS, any of those errors failed the dial, and a DNS name was resolved up to four times per dial; a translator told endpoints apart only by comparing ports with `Peer`, which lacked the TLS port. **Narrows** the ninth pass's `Translate` returning an `endpoint.Address`: the result stays, the call is per endpoint. | `Translate(ctx, peer, addr, kind endpoint.PortKind)`, with `PortCQL`, `PortTLS`, `PortShardAware` and `PortShardAwareTLS`; `TranslatorFunc` and the client routes translator follow. Each dial translates only the endpoint it opens: a shard-aware port first when the connection picks its shard by port, else, or when that fails, the CQL or TLS port. An error for a shard-aware port falls back to the CQL or TLS port as a refused shard-aware port does; one for the CQL or TLS port fails the dial. A DNS name is resolved once per dial whatever endpoints name it. The TLS name is the name returned for the endpoint dialed. `Peer.TLSPort` is the `WithTLSPort` port. Filling a translation a node had not had yet no longer moves its transport generation, so connections opened on other endpoints are not taken as superseded. |
| Pool size took five setters, `WithConnectionsPerShard`, `WithConnectionsPerHost`, `WithMaxExcessPerShard`, `WithAdvancedShardAwareness` and `WithShardAwareSourcePorts`, held together by four `*Chosen` flags and six cross-setter rejections, and `WithConnectionsPerHost(0)` failed naming `WithConnectionsPerShard`. **Reverses** the sixth pass's split into `WithAdvancedShardAwareness` and `WithShardAwareSourcePorts` and the seventh pass's rejection rules: the split was for clarity, but the rules show it modelled a sum type with setters. | `WithPool(config.Pool)`, a sealed interface of `config.PerShard{Connections int, MaxExcess cql.Option[int], SourcePorts config.PortRange, ShardAwarePort cql.Option[bool]}` and `config.PerHost{Connections int}`. Zero `Connections` and `SourcePorts` keep the defaults (1, 49152-65535), unset `MaxExcess` is 2, unset `ShardAwarePort` is on except under `WithClientRoutes`; `PerHost` dials no shard-aware port and keeps no excess by its type. Each call replaces the whole setting and nil restores `PerShard{}`. Every error names `WithPool` in `Field` and the struct field in its message; the remaining cross rule, `SourcePorts` where no shard-aware port is dialed (`ShardAwarePort` false, client routes without it, Cassandra), is checked within the one value. |
| `Connect` tried the contact points once: the internal `InitialReconnectionPolicy` was fixed to no retries, and nothing public set it, so a client started beside its cluster failed. | `WithConnectRetry(endpoint.ReconnectPolicy)`: after the nth failed round, `Connect` waits `Delay(n)` and tries again until the policy declines (or returns a negative delay) or `Connect`'s context ends. Rejected credentials (`KindUnauthorized`), `KindInvalid`, `KindProtocol` and a `cqlerr.ServerMismatchError` end it at once. nil, the default, tries once. |
| Mistakes `Build` could see surfaced only on dial: `"h1,h2"` passed as one contact point parsed as a host name, `auth.Password` rejected NUL in `Start` with `Field` "password authentication", and `DefaultDialer` named "local address". | `Build` rejects a contact point holding a comma or whitespace, saying to pass each as its own argument. An `auth.Provider` may have `Validate() error`, which `Build` calls once, wrapping a non-`ValidationError` in one for "WithAuth"; `auth.Password` implements it for NUL. `DefaultDialer`'s error names `WithLocalAddress`. |
| `auth.Exchange.Challenge` and `Success` took a `cql.Nullable[cql.Bytes]`, whose ownership API was noise for a value that is valid during the call only, while `Start` and `Challenge` return `cql.Nullable[[]byte]`. | Both take `cql.Nullable[[]byte]`, valid during the call, as the borrowing rule in the `Exchange` doc already says. |
| `WithLinger` rejected a duration that was not whole seconds and `WithMetadataServerTimeout` one that was not whole milliseconds, though the unit is the socket's and the server's concern. | Both round a fraction up (`WithLinger(1500*time.Millisecond)` lingers 2s); a negative value is still rejected. |
| The v1 migration table left out about twenty `ClusterConfig` fields. | Rows for `MaxPreparedStmts`, `MaxWaitSchemaAgreement`, `ApplicationInfo`, `Events.Disable*`, `DisableDriverConfigReporting`, `MetadataSchemaRequestTimeout`, `MaxRequestsPerConn`, `MaxExcessShardConnectionsRate`, `DNSResolver`, `CQLVersion` and `InitialReconnectionPolicy`, and "no equivalent" rows saying what to use instead for `ReconnectInterval`, `WriteCoalesceWaitTime`, `IgnorePeerAddr`, `MaxRoutingKeyInfo`, `DisableSkipMetadata`, `HostDialer`, `AuthProvider`, `WarningsHandlerBuilder` and the frame, stream and connect observers. |

## Tenth review pass (2026-11-27): errors, retry

| Finding | Change |
|---|---|
| `cqlerr.Retryable` reads the idempotence from an `ExecutionError`, which `retry.Attempt.Err` never holds, so a policy calling `Retryable(a.Err)` was told an idempotent request's timed-out attempt was not retryable. | `retry.Attempt.Retryable()` applies the same rule to the attempt: `Err` is transient, and the attempt did not execute or the request is idempotent and `OrdinaryStatement`. `cqlerr.Retryable`'s doc says it is for the error a call returns and points policies to `Attempt.Retryable`. |
| A SERIAL or LOCAL_SERIAL read was reported as `ConditionalStatement` in `ExecutionError.StatementKind` and `retry.Attempt.StatementKind`, because the driver routes it as one, so `ConditionalUnknown` called a timed-out read an LWT that may have applied. An idempotent LWT that may have applied was `Retryable`. **Narrows** the ninth pass's `StatementKind` ("the resolved kind"): the routing kind stays internal. | Both report the statement's own kind; routing, speculation and timestamps still treat the read as conditional. `cqlerr.Retryable` and `Attempt.Retryable` are false for a conditional request whose status is not `NotExecuted`, idempotent or not. |
| `IsCASWriteUnknown` was a subset of `ConditionalUnknown` with false negatives, kept only for the server-reported case, which `AttemptAs` already finds. **Reverses** the first pass's keep and the ninth pass's narrowed keep of `IsCASWriteUnknown`. | Removed. The errors guide and the server-differences pages use `ConditionalUnknown`, and `AttemptAs[*cqlerr.CASWriteUnknownError]` or `AttemptAs[*cqlerr.WriteTimeoutError]` with `WriteTypeCAS` to see whether the server reported it. |
| `AttemptAs` had no `errors.Is` counterpart, so finding an earlier attempt's sentinel or server code meant a loop over `Attempts`. | `cqlerr.AttemptIs(err, target)`: `errors.Is` on `err`, then on each attempt's error, newest first. |
| `FixedSpeculation{After: d}` never speculated, its `Max` being zero, where `Safe{}` means three attempts; the field name did not say it counts the first attempt. **Narrows** the ninth pass's `FixedSpeculation{After, Max}`. | `Max` → `MaxAttempts`, the first attempt included; zero or less means two, one speculative attempt, as `Safe.MaxAttempts` defaults. |
| `retry.Never` read as an adverb beside `NoSpeculation`, and did not say what it never does. | Renamed `retry.NeverRetry`. |
| A schema change whose automatic agreement or refresh failed returned `fmt.Errorf("gocql: DDL succeeded; automatic agreement/refresh failed: %w", ...)`, matched by text; the agreement's own timeout returned a bare `context.DeadlineExceeded`, which `KindOf` reports as the caller's deadline (`KindCanceled`); and nothing said which hosts disagreed, or that a down host the filter accepts holds agreement until the timeout. | `*cqlerr.SchemaAgreementError{Applied, Versions, Unreachable, Err}` from `Session.AwaitSchemaAgreement` and from a schema change statement (`Applied` set, status `PartiallyExecuted` as before): the last check's version per host, the hosts it could not read, and the cause, `ErrRequestTimeout` (`KindTimeout`) when the agreement timeout runs out. `AwaitSchemaAgreement`'s doc and the errors guide describe the down-host wait. |
| `PartialRefreshError` had no `Kind`, so a refresh that failed for a reason the driver does not classify was `KindUnknown`. | `Kind()` returns `KindConnection`, transient, as `NoHostsError`'s; a cause of a more specific kind decides `KindOf`. |
| `NoHostsError`'s doc ("distinguishes an empty eligible peer scope from agreement") did not say when it is returned; `ErrReadHeaderTimeout`'s message, "unable to read frame header", did not say it timed out; the spec named `cqlerr.ErrReleased`, which is `cql.ErrReleased`. | Each corrected: `NoHostsError` is the operation finding no host, inside a `SchemaAgreementError` for agreement; the message is "gocql: timeout reading frame header"; the spec names `cql.ErrReleased`. |

## Tenth review pass (2026-11-27): observability, routing

| Finding | Change |
|---|---|
| The `Attempt` hook took an `observe.AttemptStart` and ended with a `routing.AttemptEvent`, so the two halves of one attempt lived in two packages. `AttemptEvent` cannot move to `observe`, since `routing.Learner` takes it and `observe` imports `routing`. **Reverses** the sixth pass's move of `AttemptStart` to `observe`: the import cycle, not who uses it, decides where the pair lives. | `routing.AttemptStart`, beside `AttemptEvent`; `observe.Hooks.Attempt` is `func(context.Context, routing.AttemptStart) func(routing.AttemptEvent)`. |
| `routing.NewPolicy` returned `(*Builtin, error)` for two checks, a negative `MaxRemoteHostsPerDC` and a bad `LatencyOptions`, so every caller, the load-balancing guide's `notDC2` included, handled an error that a profile could report where it reports every other setting; the errors named `routing remote hosts` and `latency routing: invalid configuration`, not the option. | `NewPolicy(Options) *Builtin`. `ProfileBuilder.Build`, `ConfigBuilder.Build` (through the profile's validation) and the policy's `Validate` fail with a `cql.ValidationError` whose `Field` is `Options.MaxRemoteHostsPerDC` or `Options.Latency.<field>`, with a message naming the bound and the value. `notDC2` returns a `routing.Policy`. |
| `cqltrace.Fetch` polled until `ctx` ended, so a trace session the cluster never wrote, as when tracing failed on the server, held a hook's goroutine forever under a context without a deadline. | `Fetcher.MaxWait`: zero is 10s, negative leaves only `ctx`; past it `Fetch` fails with `ErrNotReady`, which also matches `context.DeadlineExceeded`, and `FetchAll` bounds each session apart. |
| `AttemptEvent.CQLTraceID` and `cqlerr.AttemptFailure.CQLTraceID` were bare IDs, so a hook had to build the `cql.CQLTraceRef` `cqltrace.Fetch` takes, coordinator included, by hand. | `AttemptEvent.CQLTrace()` and `AttemptFailure.CQLTrace()` return `(cql.CQLTraceRef, bool)`: ID, the target as `HostID`, `Page`, `Attempt`, `Failed`, `Speculative`; an `AttemptFailure` records no page or speculation, so those stay zero, as its doc says. |
| Nothing showed how a hook reads traces, though hooks receive no session and the configuration that holds them is built before the session exists. | `cqltrace`'s `Example_slowQueries` and the tracing guide bind the session after `Connect` through an `atomic.Pointer[gocql.Session]` and fetch slow attempts' traces on a goroutine of their own. |
| `routing.Info.HostID`, `ShardID` and `AnyShardFallback` looked like inputs of a `Policy`, but the session routes a pinned request without consulting the policy. | `Info`'s doc, the spec and the load-balancing guide say `Pick` and `Fallback` never see them set; observers and the CQL trace sampler do. |
| `metrics.Snapshot.InFlight` was an `int64`, beside `Connections` and `metrics.Host.InFlight`, which are `int`. | `int`. |
| `observe.RequestStart.Parameters` repeated the bind markers `Values.At(i)` returns with each value, and cost a lookup of the prepared state per observed request. | Removed. |
| A `TokenPartitioner` that hashes with a `hash.Hash` wrote `ForEach`'s pieces itself. | `PartitionKey.WriteTo(io.Writer) (int64, error)`, an `io.WriterTo`. |
| Every routingtest user wrote out a `routing.Info` with `Kind: cql.OrdinaryStatement`, the one field that, left zero, changes the plan. | `routingtest.Request(keyspace, table, token) routing.Info`; the example and tests use it. |
| `ExampleBoundValues_Format` said the hook formats values "before it returns, not in the end function", though `BoundValues` are valid until the end function returns. | It says they may be formatted in either and copied to keep longer. |

## Tenth review pass (2026-11-27): metadata, event

| Finding | Change |
|---|---|
| `HostSnapshot.Tokens` made every host value carry its 256 vnode tokens, so `Hosts`, `Host`, `Route` lookups and every `DialTarget` and conviction event copied them, and `HostInfo` and `PartitionReplicas` returned the host with `Tokens` nil, which reads as a zero-token node. **Reverses** the ninth pass's `Snapshot.HostInfo`: the copy is avoided by moving the tokens, not by a second lookup that blanks them. | `HostSnapshot.Tokens` and `Snapshot.HostInfo` are removed. `Snapshot.HostTokens(id) ([]int64, bool)` returns a host's sorted tokens, and reports whether the snapshot holds the host, so a zero-token node is `(nil, true)`. `Hosts` documents its order: by the text of `HostID`. |
| `Snapshot.Replicas` and `TokenRange.Replicas` returned `[]Target`, whose `AnyShardFallback` was always false, and `PartitionReplicas` returned `[]HostSnapshot`, which dropped the shard: three shapes for one answer, and a caller with a `Target` looked the host up again. **Narrows** the ninth pass's `PartitionReplicas`, which returned hosts. | `metadata.Replica{Host HostSnapshot; ShardID cql.Option[uint32]}` is what `Replicas`, `PartitionReplicas` and `TokenRange.Replicas` list, the host as the snapshot holds it; `Replica.Target()` pins a request to it. `Target` is for pinning only. `routingtest.Cluster` takes `TokenRange`s with replicas too and reads their `Host.HostID` and `ShardID`. |
| A keyspace's replication factor took parsing `StrategyClass` and `StrategyOptions`, which the driver already did for its own placement, and reading it copied the whole keyspace, tables included. `ConsistencyMode` was a bare string compared with `"global"`. | `Keyspace.ReplicationFactor(dc) (int, bool)` and `Snapshot.Replication(ks) (Replication, bool)`, which copies only the class and options; `Replication.Factor(dc)` handles NetworkTopologyStrategy, SimpleStrategy (any dc) and LocalStrategy, and reports false for EverywhereStrategy, whose factor is the host count. The vnode placement uses `ReplicationFactor`. `ConsistencyMode` is a typed string with `ConsistencyGlobal`. |
| `Index` held only the server's `Options["target"]` for what it indexes, quoted and wrapped in `keys(...)` or ScyllaDB's local-index JSON, and its `Columns`, `OrderedColumns`, `PartitionKey` and `ClusteringColumns` described ScyllaDB's backing view, empty on Cassandra, which read as the indexed columns. There was no lookup of one index. A view named `<index>_index` of another table, or one named like an index, was taken for a backing view and dropped. | `Index.Target`, the indexed column's internal name, and `TargetKind` (`IndexTargetColumn`, `Keys`, `Values`, `Entries`, `Full`, or `Unknown`); `Options` keeps the server's text. The backing-view fields moved to `Index.BackingView *View`, nil on Cassandra; a view is a backing view only when its name is the index's with `_index` and its base table is the index's table. `Snapshot.Index(ks, name)`. |
| `Snapshot.Keyspaces()` and `Tables(ks)` returned names, while `Keyspace`, `Table` and `Keyspace.Tables` return schema. | Renamed `KeyspaceNames()` and `TableNames(ks)`. |
| `KindStatus` said the session may not act on a server's status event, and `KindPool` that a Status event is only the server's report; a DOWN status event makes the session mark the host down and drop its pool, which it reports as a `ChangePoolDown` event before the Status event. An `Event` printed as a Go struct. | Both docs say what the session does, and that `KindPool` also covers hosts the session marks down from their connections. `ExampleSession_Subscribe_nodeDown` watches `KindPool` and looks hosts up by `HostID`. `Event.String()` prints one line, such as `schema UPDATED TABLE app.events gen=42`. |

## Tenth review pass (2026-11-27): cql

| Finding | Change |
|---|---|
| `VarintCodec` and `DecimalCodec`, the defaults of `Varint` and `Decimal` struct fields, borrowed the response page, so a kept row's numbers changed or `BigInt`/`Rat` panicked with `ErrReleased` after release, while `Int64` returned an error; `Value.Varint`, `Value.Decimal` and `Value.Bytes` borrowed although `Value.Text` copies; `VarintFromBytes` said to "clone the result", which had no `Clone`. **Reverses** the first pass's keep of `Varint` and `Decimal` as borrowed views. | `Varint` owns its shortest two's-complement bytes (a string), so a decoded one outlives the response and two of one integer are `==`; `VarintFromBytes` copies, `BigInt`, `Rat` and `String` cannot fail. `VarintViewCodec` (varint to a borrowed `Bytes`) reads the body without copying. `Value.Varint` and `Value.Decimal` copy; `Value.Bytes` returns an owned `[]byte` and `Value.BytesView` the borrowed `Bytes`. The scalar codec block no longer says each codec "accepts only the CQL types it names". |
| `encoding/json` wrote a `Decimal` as `{"Unscaled":{},"Scale":2}`, a `Varint` as `{}`, dates and times as numbers and a `Duration` as a struct, though each has a `String` and a `Parse` inverse; `Varint` and `Decimal` could not be ordered. | `MarshalText`/`UnmarshalText` on `Decimal`, `Varint`, `Date`, `Timestamp`, `TimeOfDay` and `Duration`, in the `String` form (a `TimeOfDay` outside one day and a mixed-sign `Duration` fail to marshal). `Varint.Cmp`, `Varint.Sign` and `Decimal.Cmp`, which compares values across scales. |
| A dynamic value bound only a cell of an `Equal` type (bigint and counter excepted), so `IntValue` failed for a bigint marker, `TextValue` for ascii, and a UDT value after `ALTER TYPE ADD` with "dynamic type ks.addr does not match ks.addr"; `UDTValue` needed every field. | A `Value` binds by the typed codecs' rules: any integer kind binds any integer type and a float either float type, range-checked as the codecs do; text and ascii bind each other, validated for the cell; uuid and timeuuid bind each other, version-checked; collections, tuples and vectors bind when their members do; a UDT binds the same keyspace and name with a field superset, the missing fields sent as NULL. The error names the member and field that do not bind. `UDTValue` takes any subset of the fields, in any order; the others are NULL. |
| `MapValue(t, []ValueEntry)`, `TupleValue(t, []Value)` and `UDTValue(t, []ValueField)` took slices where `ListValue`, `SetValue` and `VectorValue` take the element type and variadic values. | `MapValue(key, value DataType, entries ...ValueEntry)`, `TupleValue(t, values ...Value)`, `UDTValue(t, fields ...ValueField)`. `ListType`'s doc says the collection type constructors fail only for a zero `DataType` and points to `MustParseDataType` for package variables. |
| `Stream*` decoder names mixed the CQL type (`StreamText`, `StreamBlob`, `StreamVarint`, `StreamTime`) with the Go type, and `StreamDecimal` produced `DecimalParts` while `StreamDecimalValue` produced `Decimal`. | `StreamTimeOfDay`, `StreamDecimalParts`, `StreamDecimal` (to `Decimal`), `StreamByteSlice`, `StreamTextBytes` and `StreamVarintBytes`. The `stream=` tags keep their names (`Text`, `Varint`, `Decimal`, `Time`, `DecimalValue`, `ASCII`) and accept the new suffixes too. The stream decoder block documents the naming rule: `Kind*`, `*Type` and `*Value` use CQL names, codecs and decoders the Go type (`IntCodec` is Go `int`, a bigint). |
| `CellState`'s values `Present`, `Null`, `Unset` and `EmptyCell` read as anything in `cql.`, and `EmptyCell` alone had a suffix. | `CellPresent`, `CellNull`, `CellUnset` and `CellEmpty`. |
| `MapCodec` returned `[]Entry[K, V]` while the derived default for a `map[K]V` field was `GoMapCodec`, so the plain name was the rare form; `EmptyCodec` named the state it adds, not the type it maps. **Reverses** the first pass's keep of `GoMapCodec` and `EmptyCodec`. | `MapCodec` maps `map[K]V`; the entries form is `MapEntriesCodec`, `MapEntriesEncoder` and `MapEntriesDecoder`; `StreamMap` decodes a Go map and `StreamMapEntries` the entries; `MaybeEmptyCodec` and `StreamMaybeEmpty`. |
| `IgnoreExtraFields` read as ignoring extra struct fields; it ignores database columns and UDT fields the struct does not map. | `IgnoreUnknownFields`. |
| A value of a derived type, such as `[]int32` or `map[string]Address`, had no codec outside a struct: `OneParam`/`OneColumn` needed a hand-built `SliceCodec(...)`, and `ParamsOf`/`RowOf` rejected a non-struct without saying what to use. | `CodecOf[T](opts...)` / `MustCodecOf` return the codec a field of type T derives (`WithCodec` applies); `ParamOf[T]()` and `ColumnOf[T]()` bind or decode one value with it, failing at `Compile` for a type it cannot map. `CodecOf` rejects an encode-only `BindValue`, which `ParamOf` accepts. The non-struct error names them. |
| `BindValue{Value, State}`'s zero value bound the zero `T`, so a struct of `BindValue` fields wrote every column the application did not set, and any `State` could be set, `CellEmpty` included, failing only at bind. **Reverses** the sixth pass's `BindValue` with exported fields whose zero value binds the zero `T`. | Its fields are unexported: `Bind`, `BindNull` and `BindUnset` build one, `Get() (T, CellState)` reads it, and the zero value binds UNSET, so such a struct writes only the fields set. |
| `Statement.Kind` and `StreamStatement.Kind` were inputs the driver could always infer, from `CASRows` or a lexical `IF`, on every server; declaring one only added ways to be rejected, and the migration guide told Cassandra users to declare `ConditionalStatement`, which inference already covered. **Reverses** the first pass's keep of `Kind` as a field and the seventh pass's rejection of a declared kind the CQL contradicts. | Both fields are removed; `StatementKind` stays as an output (`PreparedInfo.Kind`, `retry.Attempt.StatementKind`, `routing.Info.Kind`). `Select` no longer marks a statement ordinary; it documents building a conditional statement with `NewStatement`. The migration guide and statement docs are corrected. |
| Examples and the README built statements as struct literals to set `Idempotent` or `BindMarkers`, and a streaming statement had no constructor. | `Statement.WithIdempotent(bool)`, `Statement.WithBindMarkers(...ColumnSpec)`, `StreamStatement.WithIdempotent(bool)` and `NewStreamStatement(text, params, rows)`. The batch and LWT batch examples use `cql.Write`/`cql.NewStatement` with `MustParamsOf`/`MustRowOf`; the README uses `cql.Select` with `ParamOf`/`ColumnOf`; `examples/streaming`, the streaming and tracing guides use the constructors. |
| `ConvertParams(codec, func(A) B)` and `ConvertRows(codec, func(A) B, clone)` could not fail, unlike `ConvertCodec`, and `ConvertRows` required a clone function even for a mapping that copies. **Narrows** the ninth pass's `ConvertCodec` change to the row mappers too. | Both mappers return `(B, error)`; an error fails the encode or decode with a `CodecError` whose `Index` is -1 ("encode parameters" / "decode row"). A nil `cloneValue` makes `ConvertRows` detach each row's A with `codec.Clone` before mapping it, so `Clone` returns a B as it is. |
| `cql.Command(text)` was `Write(text, NoParams)` under a third name, and `Session.UnpreparedCommand` covers running DDL. **Reverses** the first pass's keep of `Command`. | Removed; the docs use `cql.Write(text, cql.NoParams)`. |
| `Example_set` decoded through `TextViewCodec` and `Copy`, `Example_userDefinedTypes` hand-built `UDTEncoder`/`UDTDecoder` mappings, and `Example_nulls` decoded a `Nullable[Text]`. | `Example_set` uses `SetCodec(StringCodec)`; `Example_userDefinedTypes` gives `address` a `CQLCodec` method from `MustUDTCodecOf` and derives `[]address` with `MustCodecOf`; `Example_nulls` decodes a `Nullable[string]`. |
| `Bytes` printed its internals with `%v`; a `ValueWriter` could only borrow, so an encoder formatting with an `io.Writer` API had to build its own buffer; `Duration` had no conversion to `time.Duration`, and a timeuuid from bytes took two calls. | `Bytes.Format` (`%v` as hex, `<released>` once expired); `ValueWriter.Write`, which copies and makes the writer an `io.Writer`; `Duration.TimeDuration()` and `DurationFromTime`; `TimeUUIDFromBytes`. The `Decoder` doc says why `Clone` is required, `Int32Codec`'s says it widens. |
| `DynamicRow.Clone` panics with `ErrReleased` on a released page. | Already documented; no change. |

## Eleventh review pass (2026-11-28): execution

| Finding | Change |
|---|---|
| `Rows.All(nil)`, `Page.All(nil)` and `CASBatchRows.All(nil)` decoded each row into a new `R` but did not detach it, so `cql.Text`, `cql.Bytes` and `cql.DynamicRow` fields of the rows the docs said "may be kept" expired once the rows closed. `Prepared.Each`/`All`, `Worker.Each`/`All` and the `Unprepared*` calls had the same gap with a nil `dst`. `RowStream.All(nil)` passed nil to `NextInto`. | With a nil `dst`, `Rows`, `Page` and `CASBatchRows` decode into scratch and yield the decoder's `Clone` of each row; the one-shot and worker calls detach each new `R` before handing it over. `RowStream.All(nil)` yields a `cql.ValidationError` (`Field` `dst`) once and closes the stream, since a stream decodes only into seeded storage. Each doc says which. |
| The layering of a call's options over a view's defaults was cached in one slot on the call's `CompiledOptions`, keyed by the last view, so one options value shared by many views recompiled on every switch. | The cache lives on the view, a few atomic slots keyed by the call's options and replaced in turn, so it stays bounded. A warm call allocates nothing, alternating one options value between two views included (`TestLayeredOptionsCache`). |
| `view.With(o)` replaced the view's defaults, while a call's options were laid over them, so the two ways of adding options to a view disagreed. **Reverses** the ninth pass's "With on a view still replaces". | `Prepared.With` and `PreparedStream.With` on a view lay `o` over the view's defaults field by field; a combination that is not valid fails the new view's calls and `Worker` with its error. With on the `Prepared` that `Session.Prepare` returned replaces them cleanly. |
| `Options.CQLTrace`, `NoSessionObserver` and `AnyShardFallback` were bools, so a call could not clear what a view set. | All three are `cql.Option[bool]`, laid over a view like `Prefetch` and `Idempotent`. `CQLTrace: cql.Some(false)` also skips the profile's trace sampler; `AnyShardFallback: cql.Some(true)` still requires `ShardID`, and a `HostID` brings its own. |
| `Options.Timestamp` duplicated `USING TIMESTAMP ?` and needed special rules for views and workers; `IncludeMetadata` was a protocol knob with no user-facing use; `NowInSeconds int32` made callers convert times. **Reverses** the tenth pass's view rule for `Timestamp`. | `Timestamp` and `IncludeMetadata` are removed, from the engine too, with the view and worker timestamp errors. `NowInSeconds` is `Now cql.Option[time.Time]`, sent in Unix seconds; a time outside int32 seconds fails `CompileOptions` with a `cql.ValidationError` (`Field` `Now`), and the dialect error names `Now`. Docs and the v1 migration guide point to `USING TIMESTAMP ?`. |
| `Options.Profile` took a built `*config.Profile`, so a per-call profile needed `Build` or `MustBuild` first and was validated differently from `WithDefaultProfile`'s builder. | `Profile *config.ProfileBuilder`, copied and validated by `CompileOptions` as `WithDefaultProfile` validates it: the `cql.ValidationError` names the setter (`WithPageSize`), a zero builder fails with `Field` `Profile`. The field says it replaces the session profile whole; `Values` returns a builder. |
| There was no unprepared form of `Apply`, so an occasional conditional write needed a `cql.CASRows` decoder and `UnpreparedOne`, or a preparation. **Reverses** the exception in `docs/api-surface.md` that said "There is no `UnpreparedApply`". | `Session.UnpreparedApply[P, R](ctx, statement, value, options...) (bool, cql.Result, error)`, a generic method like the other `Unprepared*` calls, with `Prepared.Apply`'s semantics; listed with the grid exceptions. |
| Throwaway calls turned their `CompiledOptions` back into raw values with `Values()` and resolved them again; `Prepared.Worker` did the same. | The `Unprepared*` calls and `Worker` use the compiled options as they are. |
| `gocql.StreamProgress` was a struct for one useful bit beside a page count. | Replaced by `RowStream.OutputStarted() bool`. |
| `doc.go` and the README said "none uses the session's default profile"; `doc.go` did not list the verbs and ended a paragraph with a stray sentence about `cql.ByteSliceCodec`; `ExecBatch` silently ignored paging options. | "passing none uses ..."; the first paragraph names Exec, One, Each, All, Run and Apply; the stray sentence is gone. `ExecBatch`, `ApplyBatch` and `RunConditionalBatch` reject `PageSize` and `Prefetch` with a `cql.ValidationError` naming the field before sending, and say so. |

## Eleventh review pass (2026-11-28): config, auth, endpoint

| Finding | Change |
|---|---|
| `auth.Password`'s allowlist rejection was a plain `fmt` error, which `cqlerr.KindOf` read as the `ConnectError`'s `KindConnection`, so `WithConnectRetry` retried a server that will never ask for an allowed class until `Connect`'s context ended. **Narrows** the tenth pass's `WithConnectRetry`: a provider's refusal ends it, as rejected credentials do. | `auth.ErrNotAllowed`, whose `Kind()` is `KindUnauthorized`, is wrapped by the allowlist error of `Password` and `PasswordFunc`; `KindOf` ranks a `KindUnauthorized` error as a server error, so it decides inside a `ConnectError`. `Provider.Start` documents that an error classified `KindUnauthorized` ends `WithConnectRetry`. |
| `Build` called a provider's `Validate() error` found by duck typing, described only in `Provider`'s prose. **Narrows** the tenth pass's optional `Validate`. | `auth.Validator interface{ Validate() error }`, which `Build` asserts; `Password` and `PasswordFunc` implement it. |
| Credentials that rotate (Vault, IAM tokens) needed a hand-written `Provider` and a copy of the PLAIN encoding. | `auth.PasswordFunc(get, allowed...)`: `get` is called once per connection, after the allowlist check, and its credentials are sent as `Password` sends them; its error fails the connection, wrapped. `Build` rejects a nil `get`. |
| TLS took five setters (`WithTLS`, `WithTLSSource`, `WithTLSIdentity`, `WithTLSPort`, `WithTLSFallback`) held together by "requires WithTLS or WithTLSSource" cross rules, and `WithTLS(nil)` was the way to turn TLS off. **Reverses** the earlier passes' split TLS setters, following the tenth pass's `WithPool`. | `WithTLS(config.TLS{Config, Source, Identity, Port, Fallback})`. Exactly one of `Config` (copied when set) and `Source` turns TLS on; the zero `TLS` is plaintext; `Build` rejects both, or another field without either. Errors name `WithTLS` in `Field` and the field (`TLS.Port`) in the message. |
| Six socket setters, `WithLocalAddress`, `WithNagle`, `WithTCPKeepalive`, `WithLinger`, `WithReceiveBuffer` and `WithSendBuffer`, and a hidden rule: calling `WithNagle` or `WithTCPKeepalive` turned a best-effort default into a requirement of a custom dialer's connection. | `WithSocket(config.Socket{LocalAddress, Nagle cql.Option[bool], Keepalive, Linger cql.Option[time.Duration], ReceiveBuffer, SendBuffer})`: a set option is required, an unset one is the default applied best-effort; buffers are required when positive. An `UnsupportedSettingError` names `WithSocket` and the field in its reason. |
| Six metadata setters (`WithMetadataMode`, `WithMetadataKeyspaces`, `WithMetadataRefresh`, `WithMetadataTimeout`, `WithMetadataServerTimeout`, `WithIgnoreEvents`) with cross rules between them (keyspaces under `ModeNone`, the server timeout below the client's). | `WithMetadata(config.Metadata{Mode, Keyspaces, Refresh, Timeout, ServerTimeout, IgnoreEvents})`. Where zero was a value (`ModeNone`, no periodic refresh, no `USING TIMEOUT`) the field is a `cql.Option`, unset keeping the default; a zero `Timeout` is the default 31s. The cross rules are checked within the value, naming `WithMetadata` and the field. `WithDiscovery` stays apart. |
| `WithSchemaAgreement(poll, timeout)` and `WithSchemaChangeWait` configured one behaviour from two setters. | `WithSchemaChange(config.SchemaChange{Wait cql.Option[SchemaChangeWait], Poll, Timeout})`; unset `Wait` is `SchemaChangeWaitRefresh`, zero `Poll` and `Timeout` are 200ms and 60s. `SchemaChangeWait` is unchanged. |
| `WithApplication`, `WithClientID` and `WithCQLVersion` set one STARTUP message, with a rule across two of them. | `WithStartup(config.Startup{ApplicationName, ApplicationVersion, ClientID, CQLVersion})`; empty `CQLVersion` is "3.0.0", and a version without a name fails with `Field` `WithStartup`. |
| `WithMaxRequestsPerConnection` and `WithMaxOrphanedStreams` were per-connection limits outside `WithLimits`. | `Limits.MaxRequestsPerConnection` and `Limits.MaxOrphanedStreams`, zero meaning the default (32768, 1024); the setters are removed. Recycling a connection on its first orphaned stream, `WithMaxOrphanedStreams(0)`, is no longer expressible; 1 is the lowest. |
| `WithOnlyHost(id)` was `WithHostFilter` with one comparison, under its own validation and composition rules. | Removed; `WithHostFilter`'s doc and the guides show `host.HostID == id`. |
| `ProfileBuilder.NoSerialConsistency` sent no serial consistency, a v1 state with no use: statements that are not conditional ignore it, and a conditional one needs one. **Reverses** the third pass's keep of `NoSerialConsistency`. | Removed. `Profile.SerialConsistency` stays a `cql.Option`; unset is the default, LOCAL_SERIAL, so every request carries one. |
| A bounded or differently-paced reconnect policy meant writing a `ReconnectFunc` with backoff and jitter by hand, and the default policy was an unexported type. | `endpoint.Backoff{Min, Max, MaxAttempts, Jitter}`, a `ReconnectPolicy` (zero `Min` 1s, zero `Max` 32s). The default reconnect policy is `Backoff{Min: time.Second, Max: 32 * time.Second, Jitter: true}`, with the same delays as before; the driver configuration report describes any `Backoff` as an exponential policy. |
| `DialTarget` held the resolved network address only, so a dialer or a `TLS.Identity` could not tell which endpoint it opened or which DNS name the translator returned. | `DialTarget.Kind` (`endpoint.PortKind`) and `DialTarget.Endpoint` (the translator's `Address`, its host possibly a DNS name), filled on every TCP dial; zero for a Unix socket. |
| `Config.String` printed `connections per shard=... per host=... advanced shard awareness=...`, the vocabulary `WithPool` replaced. | It prints `pool=PerShard{Connections:1 MaxExcess:2 SourcePorts:49152-65535 ShardAwarePort:true}` or `pool=PerHost{Connections:n}`. |

## Eleventh review pass (2026-11-28): errors, retry, routing

| Finding | Change |
|---|---|
| `retry.Safe` did not follow the replay rule `Attempt.Retryable` applies: its last check moved on for any idempotent request, so it replayed an LWT marked idempotent after a lost connection, `ErrTimeoutNoResponse` or a `CodeServer` error, when it may have applied, and replayed an idempotent request after a non-transient failure such as a codec error (`KindInvalid`) or `KindClosed`. **Narrows** the tenth pass's `Attempt.Retryable` by making `Safe` apply it. | The last check is `a.Retryable()`, and the `CodeServer` branch also requires `StatementKind == cql.OrdinaryStatement`. An error of `KindUnknown` no longer retries, even for an idempotent request or one not executed. Table tests pin an idempotent conditional (and unknown-kind) request that may have executed stopping, and a codec error, `ErrClosed` and an unknown error stopping. |
| The retry guide's custom-policy example sent every `KindOverloaded` attempt to `Next` on its own, skipping `Safe`'s batch and attempt rules. | The example wraps `retry.Safe{MaxAttempts: 5}.Decide(a)` and only adds a delay when it retries an overloaded attempt; the guide says a policy that decides on its own should gate on `a.Retryable()`. `retry.ExamplePolicyFunc` runs the same code. |
| A retry policy could not tell a failed speculative attempt from the first, or whether other attempts of the page could still answer. | `retry.Attempt.Speculative` and `retry.Attempt.InFlight` (the page's other attempts whose outcome is still pending). `Attempt.Attempt` and `Safe.MaxAttempts` document that speculative attempts are counted. |
| With speculation, `Safe.MaxAttempts` compared only the failed attempt's own number, so an attempt failing while another was still pending, or attempts failing out of order, started more attempts than the limit. | `retry.Attempt.Started`: the attempts of the page started so far plus retries already scheduled with a delay. `Safe` stops once `Started` reaches `MaxAttempts`. |
| Gating `Safe` on `Retryable` exposed that a connection the driver closed itself (the abandoned-stream budget, a failed heartbeat, an incomplete streaming response, a broken frame) handed its in-flight calls a plain error, `KindUnknown`, and a heartbeat's own timeout or a write cut short by a deadline handed them `context.DeadlineExceeded`, read as the caller's deadline, so idempotent reads on that connection were not moved to another host. | The calls on a closed connection get an error matching `cqlerr.ErrConnectionClosed` (`KindConnection`) and the cause; errors with a more specific kind (server, protocol, read timeout, `ErrClosed`) keep it. A close caused by another context's deadline names the deadline in the message only, so `errors.Is(err, context.DeadlineExceeded)` stays the caller's own deadline. |
| `routing.Info.Kind` was the one statement kind field not named `StatementKind` after the seventh pass renamed `retry.Attempt.Kind`. | Renamed `routing.Info.StatementKind`, which `observe.RequestStart.Routing` carries; the spec, routingtest and load-balancing guide follow. |
| A policy that builds a whole plan from a function had to write a type with a `Pick` that returns false. | `routing.PlanFunc func(Info, *metadata.Snapshot) Plan` implements `Policy`: `Pick` returns false, `Fallback` calls the function. `ExamplePlanFunc` and the load-balancing guide show it. |
| `routing.AttemptEvent` repeated every field of `AttemptStart`. | `AttemptEvent` embeds `AttemptStart` and keeps `Err`, `Latency`, `CQLTraceID`, `ExecutionStatus`, `Canceled` and `TimedOut`; field reads are unchanged, composite literals name `AttemptStart`. |
| `cqlerr.NewExecutionError`'s doc offered it for testing a `retry.Policy`, which never sees an `ExecutionError`; and tests could not give a typed server error a message or warnings. | The doc says it is for code that handles a call's error (`Retryable`, `ConditionalUnknown`). `cqlerr.WithServerMessage[T ServerError](e T, message string, warnings ...string) T` sets them in place, through the same `setBase` the decoder uses, and returns `e` with its type. |

## Eleventh review pass (2026-11-28): observability, metadata, event

| Finding | Change |
|---|---|
| A Request hook had no latency that left out the application: `Example_prometheus` charted `Finished - Started`, which for a paged request includes the time spent reading rows between pages. | `observe.RequestEvent.Waited`: the sum over the request's pages of the time from sending the page's first attempt to the response that served it, the measure the latency percentiles take of each page; a page that failed counts until the request ended. The example and the tracing guide chart it. |
| `metrics.Host` named a host by `Address` text alone, while `routing.AttemptStart` and `metadata.HostSnapshot` give an `AddrPort`, datacenter and rack. | `metrics.Host.AddrPort`, `Datacenter` and `Rack`, read from the pool's host. |
| `metrics.Snapshot.Pages` is a `uint64` and `observe.RequestEvent.Pages` an `int`. | Kept, and documented as the rule: cumulative counters are `uint64`, per-request counts `int`. |
| ScyllaDB's `tombstone_gc`, `paxos_grace_seconds`, `per_partition_rate_limit` and `scylla_encryption_options` were reachable only as raw bytes in `Table.Extensions`, a view's `synchronous_updates` not at all, and `ToCQL` wrote only the encryption options, from the raw bytes. | ScyllaDB stores them as schema extensions, not columns. The loader decodes them into `TableOptions.TombstoneGC`, `PaxosGrace` (a `cql.Option[time.Duration]`), `PerPartitionRateLimit`, `Other` (options the driver does not name, as CQL literal text; the encryption options go there) and `View.SynchronousUpdates` (the `system:synchronous_view_updates` tag of `scylla_tags`). An extension that does not decode stays only in `Extensions`. `ToCQL` writes the options and no longer reads `Extensions`. |
| `Keyspace` held `StrategyClass`, `StrategyOptions`, `InitialTablets` and `TabletBased` beside the `Replication` that `Snapshot.Replication` returns, and `ReplicationFactor(dc)` repeated `Replication.Factor`. **Narrows** the tenth pass's `Keyspace.ReplicationFactor`. | `Keyspace.Replication Replication`; `InitialTablets` moved into `Replication`; `Keyspace.ReplicationFactor` is removed for `ks.Replication.Factor(dc)`. |
| Finding a table's views or indexes took copying the keyspace. | `Snapshot.ViewNames(ks)`, `TableViews(ks, table)` and `TableIndexes(ks, table)`, sorted by name, copying only what they return. |
| A lookup that reported false could not tell an absent object from one the snapshot does not load. | `Snapshot.Mode()` and `SchemaLoaded(ks)` (ModeFull and the keyspace held); the `Keyspace`, `Table`, `View`, `Type` and `Index` docs say which to check. |
| `GCGraceSeconds`, `MemtableFlushPeriodInMS` and `DefaultTimeToLive` were ints with units in their names. | `GCGrace`, `MemtableFlushPeriod` and `DefaultTTL`, `time.Duration`; `ToCQL` writes whole seconds and milliseconds. |
| `Table.Equal` compared the ID and schema version without saying so, so a table created again with the same columns was not Equal and there was no way to compare structure. | The `Equal` docs of `Table`, `View`, `Index` and `Keyspace` say they compare identity; `SameSchema` on `Table`, `View` and `Keyspace` ignores `ID`, `BaseTableID` and `Options.Version`. |
| `Filter{Keyspace: "app", Kinds: {KindSchema, KindPool}}` delivered no Pool event, since `Keyspace` dropped every event without one. | `Filter.Keyspace` narrows Schema events only. |
| The `ChangePublicationResync` that follows Incomplete Schema events went to every subscription. | It goes only to subscriptions that take `KindSchema`; a queue overflow's `ChangeResync` and a publication failure's resync still go to all. |
| A subscription's channel closed on session shutdown without a way to tell that from its own `Close`, and reading it took a select loop. | `Subscription.Err()` (`cqlerr.ErrClosed` after shutdown, nil after `Close`) and `Subscription.All(ctx) iter.Seq[Event]`; `Session.Subscribe` and `Session.Close` document the close; `ExampleSession_Subscribe_nodeDown` ranges over `All`. |

## Eleventh review pass (2026-11-28): cql values and codecs

| Finding | Change |
|---|---|
| A hand-written `Decoder` was passed NULL cells, and one written the obvious way (`Decode` reading the body) decoded NULL into a zero value without error, while the built-ins fail with `ErrNull` through the unexported `requirePresent`. | A plan never passes a NULL cell to the `Decode` of a decoder outside package `cql`: it fails with an error matching `ErrNull`, or calls `DecodeNull(DataType)` when the decoder implements the new `NullDecoder[T]`. The rule covers struct fields, `OneColumn`, collection elements, `DecodeValue`, `RowReader.ReadColumn`, the wrappers' uncompiled paths and `CQLCodec` codecs called by reflection. `NullableCodec`, `PointerCodec`, the collection codecs, `DynamicCodec`, `ByteSliceCodec`, `InetIPCodec`, `VarintBigIntCodec` and the wrappers (`ConvertCodec`, `MaybeEmptyCodec`, `CodecOf`'s codecs) implement `NullDecoder`, unchanged. The check is one branch on the cell state and allocates nothing. The `Decoder` doc and custom-codecs.md state the rule. |
| `ByteSliceCodec` encoded a nil `[]byte` as an empty blob and failed on a NULL blob, so a `[]byte` field could not round-trip NULL, unlike v1 and every other nil-able field. **Reverses** the first pass's "nil `[]byte` is a present empty blob". | A nil `[]byte` encodes NULL and `[]byte{}` an empty blob; NULL decodes to nil and an empty blob to a non-nil empty slice, on the struct fast paths, `DecodeInto` with a seeded slice, and `Clone`. |
| A `net.IP` field mapped a blob by the named-type rule; `time.Time` could not map a date column nor `time.Duration` a time column, which v1 read. | `InetIPCodec` (inet to `net.IP`, nil for NULL, an IPv4 address written as 4 bytes) is the `net.IP` field default, with `StreamInetIP` for streaming rows. `TimestampTimeCodec` also maps date (midnight UTC; encoding rejects a time that is not midnight UTC) and `TimeDurationCodec` time (0 to 24h), as do `StreamTimestampTime` and `StreamTimeDuration`. No unsigned codecs. |
| A custom scalar took a type with four methods, each repeating the kind check, NULL handling and an identity `Clone`. | `ScalarCodec(kinds, encode, decode)` builds one from two functions; `decode` gets bytes it owns. `TextMarshalerCodec[T]()` maps a text or ascii column through `MarshalText`/`UnmarshalText`, validating the text. Both work as `CQLCodec` results without reflection. custom-codecs.md leads with them, with `ExampleScalarCodec` and `ExampleTextMarshalerCodec`. |
| Moving between a typed value and a dynamic `Value` took `EncodeValue`/`DecodeValue` through `DynamicCodec`, and a NULL test was `State() == CellNull`. | `ValueAs(v, dec)`, `ValueOf(t, enc, v)` and `Value.IsNull()`. `Example_dynamicColumns` uses `IsNull` and `Columns.All`. |
| `UUID` and `TimeUUID` had `MarshalJSON`/`UnmarshalJSON` beside `MarshalText`/`UnmarshalText`; `UUID.UnmarshalJSON` failed on JSON null, and a zero `TimeUUID`, an unset struct field, failed to marshal. `TimeUUID.Timestamp()` returned 100-ns ticks since 1582, not a `Timestamp`. | The JSON methods are removed: `encoding/json` uses the text methods, so null leaves a value unchanged and a `*UUID` nil. A zero `TimeUUID` text-marshals as the nil UUID and parses back to zero; other non-v1 UUIDs still fail. `Timestamp()` is renamed `Ticks()`; the migration guide has a row. |
| The protocol parser failed a result with any custom column ("unsupported custom protocol type"), and the zero `DataType` reported `KindCustom`. | `CustomType(class)` and `DataType.CustomClass()`; `String` quotes the class and `ParseDataType` parses it. The parser maps native-type classes and vectors as before and any other class to `CustomType`. `ByteSliceCodec`, `BytesViewCodec` and `DynamicCodec` (`Value.Bytes`/`BytesView`) read and write a custom type's opaque bytes. The zero `DataType` has the new driver-defined `KindInvalid`, as `KindVector` is driver-defined. |
| `ParamOf[T]()` and `ColumnOf[T]()` took no options, unlike `CodecOf[T](opts...)`. | Both take `...StructOption`, as `CodecOf` does. `StreamColumnOf` is not added: the streaming mappings derive erased struct-field plans from a table of field shapes, not a `StreamDecoder[T]` for an arbitrary T, so it needs a second deriver. |
| `ValueCursor` could not feed an `io.Reader` API, such as `binary.Read`. | `ValueCursor.Read`, returning `io.EOF` at the end. |
| `cql.Option` read as a candidate column type for a nullable field. | `Option` and `Some` document that it is a settings and result type; a struct mapping rejects an `Option` field with an error naming `*T` and `Nullable[T]`, and data-types.md says so. It is not moved. |

## Eleventh review pass (2026-11-28): cql statements, results, paging

| Finding | Change |
|---|---|
| An unprepared call with typed parameters (`ParamOf`, `OneParam`) failed unless `WithBindMarkers` restated types the Go types already gave. **Narrows** the first pass's rule that unprepared execution needs `BindMarkers` for anything but `DynamicParams`. | Without `BindMarkers`, a positional mapping (`OneParam`, `ParamOf`, `Params` of `ParamAt` fields, and `ConvertParams` over one) takes each marker's type from its Go type's default CQL type, the one its built-in codec maps first: text for `string`, int for `int32`, bigint for `int64` and `int`, uuid, timeuuid, timestamp for `time.Time`, blob for `[]byte`, a list (or set, or vector, whichever the encoder accepts) for a slice, a map, a tuple for `Pair`, through pointers, `Nullable` and `BindValue`. The encoder's `CheckType` must accept it. A mapping by name (`Param`, `ParamsOf`) still needs `WithBindMarkers`, since only the CQL gives its markers' order, as does a Go type without a default (a struct with a `CQLCodec` method, `Value`); both fail with a `ValidationError` whose `Field` is `bind markers`. The default types stay internal. `ExampleSession_UnpreparedOne` selects without `WithBindMarkers`, and the tracing examples drop theirs. |
| `cql.Any`, `One`, `Two`, `Three`, `Quorum`, `All`, `LocalQuorum`, `EachQuorum`, `Serial`, `LocalSerial` and `LocalOne` read like the `.All()`/`.One()` methods and like `any`. | `ConsistencyAny` … `ConsistencyLocalOne`, as the tenth pass's `Cell*` rename; the migration guide maps each v1 constant. |
| A cursor took `MarshalText` and a `string` conversion, and `RunPage` with the complete state a client sent back returned `cqlerr.ErrPagingComplete`, so a paginated endpoint special-cased its last page. **Reverses** the first pass's rejection of a complete state by `RunPage`. | `PageState.Cursor() string` is the `MarshalText` form, which `ParsePageState` reads back, completion included. `RunPage` (on `Prepared` and `Worker`) with a complete state returns an empty page whose `State` is complete, without encoding the value or sending a request; `ErrPagingComplete`, then unused, is removed. |
| `NewStreamStatement` was not idempotent while `Select` was, though a stream only reads. | `NewStreamStatement` marks it `Idempotent`; `WithIdempotent(false)` clears it. A literal still leaves it false. |
| `Example()` built its statements as `cql.Statement[...]{...}` literals, which the tenth pass removed from the other examples. | It uses `cql.Write` and `cql.Select`, as do the `cqltrace` examples; `TestExamplesUseStatementConstructors` fails on a `cql.Statement[...]{` in any `example_test.go` or `example_*_test.go`, `examples/`, `docs/source` or the README. |
| `Consistency.MarshalText` wrote an undefined level that `UnmarshalText` rejects, while `Compression.MarshalText` failed; `ParseConsistency` and `ParseCompression` returned plain errors where `ParsePageState` returns a `ValidationError`. | `Consistency.MarshalText` fails for an undefined level; the four text methods and both parsers return a `ValidationError` whose `Field` is `consistency` or `compression`. |
| `StreamRowInto(nil, ...)` was the only spelling of a streaming row without a reset, and a stream field whose value outgrew its seeded capacity always failed, so nested list lengths had to be known in advance. | `cql.StreamRow(fields...)`, the twin of `Row`. `execopt.StreamLimits.MaxGrowBytes`, zero by default, lets a row grow `[]byte` and slice destinations at any depth (blobs, lists and sets and their elements, map entries, `StreamCell`, `DecimalParts` digits) past their capacity, within that many bytes per row counted as elements times their size, buffered or incremental; a grown destination keeps its capacity. The `StreamRowOf` doc says capacities must otherwise be seeded in advance. |
| Statements took `cql.NoParams`, an encoder, and calls `cql.EmptyParams{}`, a value, for the same "no parameters". | `cql.NoParams` is the `EmptyParams` value, and `EmptyParams` (`EmptyRow`) has a `Compile` method that makes it its own `ParamEncoder`, so Go infers `P` from it at a constructor and it is the value at a call. Examples and docs use `cql.NoParams` at both sites; `cql.EmptyParams{}` still works. |

## Twelfth review pass (2026-11-29): execution

| Finding | Change |
|---|---|
| The default profile's 30s `Timeout` bounded the whole execution, so the time a loop body over `All`, an `Each` callback or a `RowStream` consumer spent between pages counted, and a long scan with defaults failed with `ErrRequestTimeout` at 30s even when every page came back at once. A retry then restarted the scan. v1's `Timeout`, and the other drivers', bound one page. **Narrows** the sixth pass's fix, which only let `Options.Timeout` lengthen or remove the limit. | The default profile has `Timeout` 0 and `PageTimeout` 30s, so `Exec`, `One`, `Apply` and batches, which are one page, keep a 30s bound and a scan has 30s per page. `Session.Prepare` and `PrepareStream` are bounded as a one-page execution: by the shorter of the default profile's positive `PageTimeout` and `Timeout`. The `WithTimeout`/`WithPageTimeout`, `execopt`, `config` package, `RowStream` and `StreamOptions` docs say what each bound covers; an incremental stream's page lasts until it moves on, so its consumer's time counts toward `PageTimeout`. The migration guide maps v1's `Timeout` to `WithPageTimeout` (`TestDefaultTimeouts`). |
| `Session.Close` waited for running `Each`/`All` callbacks and loop bodies with no bound, and calling it from one deadlocked, unlike `Worker.Close` plus `Wait(ctx)`. | `Session.Close` stops admission, cancels in-flight requests and returns at once, also from a callback. Closing connections and joining callbacks, writers and goroutines go on in the background; the new `Session.Wait(ctx) error` joins them and returns `ctx.Err()` if ctx ends first. Code that relied on "no callback runs after Close" calls `Wait`. The guides and the migration guide say so (`TestHandleLifetimes/CloseWaitsForCallback`, `CloseFromCallback`). |
| `PreparedInfo.Kind` was the one statement-kind field not named `StatementKind`, unlike `cqlerr.ExecutionError`, `retry.Attempt` and `routing.Info`. | Renamed to `PreparedInfo.StatementKind`. |
| `Columns.Index` returned the first of several columns with the same name, while `DynamicRow.Get` rejected such a name as ambiguous. | `Columns.Index(name) (int, error)`: -1 and a `cql.ValidationError` for an unknown or a duplicated name, as `DynamicRow.Get` reports them. |
| `quick-start.md` still opened with "Declare a `cql.Statement[P,R]` with `CQL`, `Params` and `Rows`"; `Connect` did not say whether its ctx bounds the session. | The quick start leads with `cql.Select`, `cql.Write` and `cql.NewStatement`. `Connect` says ctx bounds only connecting and the session outlives it. |

## Twelfth review pass (2026-11-29): config, auth, endpoint

| Finding | Change |
|---|---|
| Nothing took a built `config.Profile` after the eleventh pass made `execopt.Options.Profile` a `*ProfileBuilder`, yet `ProfileBuilder.Build`/`MustBuild` still returned one, `ExampleConfigBuilder_WithLocalDatacenter` told users to write `execopt.Options{Profile: &profile}`, which does not compile, the `Profile` doc listed APIs that no longer take it, and a profile could be edited two ways (setters, or editing a built copy's fields). **Reverses** the seventh pass's `ProfileBuilder.MustBuild`. | `Profile` is a read-only snapshot that `Config.DefaultProfile` and `Session.DefaultProfile` return; `Profile.Builder` derives a builder from it. `Build` and `MustBuild` are replaced by `ProfileBuilder.Validate() error`, which checks a builder as `WithDefaultProfile` and `CompileOptions` do (a nil or zero builder, or one derived from a literal, fails with `Field` `Profile`). The example, the `Profile` and `Builder` docs and the connecting guide pass the builder: `execopt.Options{Profile: session.DefaultProfile().Builder()...}`. The internal `ProfileToEngine` link slot, now unused, is removed. |
| A zero duration meant three things: `WithConnectTimeout(0)`, `WithDNSTimeout(0)` and `WithHeartbeat(d, 0)` failed `Build`, `Metadata.Timeout` and `SchemaChange`'s zero meant the default, and the stall timeouts and profile timeout meant off. A value left unset in a flag, env var or file failed `Build` for a setting the user never chose. The `ConfigBuilder` doc said "Zero durations disable optional timeouts", which described none of the first two. **Narrows** the seventh pass's rejection of zero for the connect and DNS timeouts. | One rule, written on `ConfigBuilder` and in the connecting guide: a bound the driver always applies treats zero as its default (`WithConnectTimeout(0)` and `WithDNSTimeout(0)` are 5s, a zero heartbeat timeout is 30s, `Metadata.Timeout` and `SchemaChange`'s `Timeout`/`Poll` as before); an optional feature treats zero as off (stall timeouts, heartbeat interval, log rate limit, prepared cache, error statement text, profile timeouts); a `cql.Option` field keeps its default while unset. Negative values still fail `Build`. |
| `auth.Password` with an empty username passed `Build`, so `Password(os.Getenv("DB_USER"), ...)` with the variables unset connected as anonymous on `ScyllaTransitionalAuthenticator` and failed late elsewhere. | `Password`'s `Validate` rejects an empty username with a `WithAuth` `cql.ValidationError`; `PasswordFunc` fails the connection with the same error when `get` returns one, which is `KindInvalid` and ends `WithConnectRetry`. |
| `PasswordFunc` calls `get` once per connection, about nodes × shards at once at `Connect` and in reconnect storms, which nothing warned a user pointing it at Vault or STS about. | The `PasswordFunc` doc says so and shows a cache with a mutex and an expiry; the migration guide says `get` should serve cached credentials. A built-in cache is left for later. |
| `WithPool(&p)` kept the pointer, so a later `p.Connections = 8` changed the configuration and `Clone` shared `p`, unlike every other setter. | `WithPool` copies a `*PerShard` or `*PerHost` when called; a nil pointer restores the default. |
| `DialTarget.Address` was a `string` while `DialTarget.Endpoint` had type `endpoint.Address`, so "Address" meant two things in one struct. | Renamed to `DialTarget.DialAddress`, documented as the resolved address to dial (an IP host:port or a Unix socket path); every dialer, test and guide is updated. |
| A translator that built per-node names from `Peer.HostID` had to know, from `ExampleAddress` alone, that contact points arrive with the zero host ID. | The `Translator.Translate` doc and the connecting guide state it: contact points are translated before they are discovered, with a zero `HostID`, so such a translator returns `AddressOf(addr)` for them. |
| `WithResolver` and `ExampleResolver` said they resolve contact point and client route host names, leaving out the translator's DNS names; `WithPort`'s doc led with the rejection rule before the port inference it qualifies. | `WithResolver` resolves every host name the driver dials, translator names included; `WithPort` leads with the default port inference, then the rule that applies once `WithPort` is set. |
| No declarative configuration: nothing reads JSON or YAML, `contrib/configfile` does not exist, and the value groups cannot be decoded (`cql.Option` has no JSON methods, `SchemaChangeWait`, `metadata.Mode` and `event.Kind` no text methods). | Kept for after the release, in `docs/post-release-improvements.md`: every addition is compatible, and the zero-duration rule already lets a loader pass fields a file leaves out. |

## Twelfth review pass (2026-11-29): errors, retry, routing

| Finding | Change |
|---|---|
| `cqlerr.Retryable` and `retry.Attempt.Retryable` claimed one rule but disagreed on `cql.UnknownStatement`, the zero kind: `cqlerr.Retryable` rejected only `ConditionalStatement`, so an `ExecutionError` from `NewExecutionError` with `Idempotent` set and the kind left zero was called safe to replay after `MaybeExecuted`, though the request may be an LWT. **Narrows** the tenth pass's `cqlerr.Retryable` rule. | `cqlerr.Retryable` replays a request that may have executed only when it is idempotent and `StatementKind == cql.OrdinaryStatement`, as `Attempt.Retryable` does. A table test runs both over every statement kind, execution status and idempotence; the errors guide states the shared rule. |
| In a routingtest snapshot `Route.Usable()` was false for every route, since the routes had no pool, so a custom policy filtering on `Usable`, as the load-balancing guide suggests for down hosts, routed nowhere in tests and worked only in a session. `routingtest.Host`'s "up and connected, as a host a session routes to is" held for the snapshot fields only. | A routingtest route's `Usable` reports its host's `Up && Connected`. `routingtest.SetUsable(m, hostID, usable)` changes it after the snapshot is built, to test a pool state that differs from the snapshot. The `Host`, `Route.Usable` and package docs say so. |
| A custom policy could not read the session's local datacenter or rack, which the snapshot already records for the built-in policy, so a locality-aware policy had to be given them again and could drift from the config. | `metadata.Snapshot.Locality() (datacenter, rack string)`, empty when unset; routingtest snapshots report `Cluster.LocalDatacenter` and `LocalRack`. The load-balancing guide shows a `PlanFunc` that keeps to the local datacenter. |
| A test could call only `Fallback`, so it missed whether `Pick` and `Fallback` agree, the de-duplication of the picked route, and whether `Validate` fails; the session's combination was internal (`PlanFor`). | `routingtest.Plan(p, info, m) ([]metadata.Route, error)`: `Validate` (unless `info` pins a host), then `Pick`, then `Fallback` without the picked route, or the pinned host alone. `ExampleNewSnapshot` and the guide use it. |
| `retry.FixedSpeculation{MaxAttempts: 3}`, with `After` left out, sent three concurrent copies of every eligible request, silently. **Narrows** the tenth pass's `FixedSpeculation`, whose zero value started one speculative attempt at once. | A profile or `execopt.Options.Speculation` holding a `FixedSpeculation` (or a pointer to one) whose `After` is not positive fails validation with a `cql.ValidationError` of `Field` `"FixedSpeculation.After"`. `time.Nanosecond` hedges at once on purpose. |
| `cqlerr.ExecutionError` had no keyspace or table, though `retry.Attempt`, `retry.Speculation` and `routing.Info` carry them; counting failures per table needed `WithErrorStatementText` and parsing CQL. | `ExecutionError.Keyspace` and `Table`, set on every failure whatever `WithErrorStatementText` says, since schema names hold no values. `Error()` adds `; table ks.t` (or `; keyspace ks`) when it names no statement. |
| A custom `routing.TokenPartitioner` could not be unit-tested: `routing.PartitionKey` had no constructor and routingtest hardcoded the partitioner map, so a snapshot could not compute tokens for a table of a registered partitioner. | `routingtest.PartitionKey(components ...[]byte)`, with the composite encoding a session uses, and `routingtest.Cluster.Partitioners`, added to the built-in ones as `config.ConfigBuilder.WithPartitioner` adds them. |

## Twelfth review pass (2026-11-29): observability, metadata, event

| Finding | Change |
|---|---|
| Schema agreement waited for every host the filter accepts, so one down node made every `CREATE`/`ALTER` under the default `SchemaChangeWaitRefresh` stall for the 60s agreement timeout and then fail with `SchemaAgreementError{Applied: true}`, for example during a rolling restart. The Java and Python drivers skip down peers. **Reverses** the tenth pass's documentation-only decision. | `config.SchemaChange.Hosts`, a `config.SchemaAgreementHosts`: `SchemaAgreementUpHosts`, the zero value and default, skips hosts the metadata marks down, and `SchemaAgreementAllHosts` keeps the strict wait. The coordinator of a schema change is always waited for, and an up host without a connection still blocks. `cqlerr.SchemaAgreementError.Skipped` lists the down hosts the last check left out. `Session.AwaitSchemaAgreement`, the errors and connecting guides and the v1 migration guide describe it. |
| `Session.HostMetrics` read its counters from the host's pool, so a host vanished from it the moment it went down, a host that never connected had no entry, and every down/up flap reset its counters. The `metrics.Host` doc said they restart only when the host leaves the cluster. | The session keeps each host's counters by host ID, shared by the host's successive pools, and drops them only when the host leaves the cluster (a `REMOVED_NODE` event or a topology refresh). `HostMetrics` lists every host of the metadata, down or filtered ones with no connections, then pools of hosts not yet identified. `metrics.Host.Up` and `Enabled` carry the host's state. The `metrics.Host`, `Session.HostMetrics` and package docs and the tracing guide say so. |
| Connection failures (dial, TLS, authentication, setup) left only log records, and nothing showed a pool running short of connections. | `metrics.Host.ConnectAttempts` and `ConnectErrors`, counted per dial and per failed dial or setup, and `Shards`, the host's shard count as its pool sees it. A `Hooks.Connect` is left for later. |
| `Session.Prepare` and the per-host PREPARE after `UNPREPARED` bypassed admission: no hook fired and no counter moved, so prepared-cache thrash on a node was visible only in logs. | `observe.Hooks.Prepare`, with `observe.PrepareStart` (statement, keyspace, host, `Reprepare`) and `PrepareEvent` (`Err`, `Latency`), called for the session's hooks; `Join` joins it. `metrics.Snapshot.Prepares`, `Reprepares` and `PrepareErrors`, kept apart from `Requests` and `Attempts`. The tracing guide lists the hook. |
| `metadata.HostSnapshot` hid the `release_version` and `schema_version` the topology queries read, and the snapshot hid `cluster_name`, so an application had to query `system.local`/`system.peers` itself. v1 had `HostInfo.Version()`, `SchemaVersion()` and `ClusterName()`. | `HostSnapshot.ReleaseVersion` (the server's text) and `SchemaVersion` (as of the last topology read, zero when unknown), and `Snapshot.ClusterName()`. The v1 migration guide maps the v1 methods. |
| `observe.RequestStart` said neither whether the request was prepared nor whether it was idempotent, so a hook could not tell why a timeout was not retried. | `RequestStart.Prepared` (false for CQL text and batches) and `Idempotent`, as the retry policy sees it. An `Operation` verb is not added: `Statement` holds the text. |
| The tracing guide said `RequestEvent` carries the error, `Result`, `Finished` and `Pages`, leaving out `Waited`, which the same guide recommends charting. | The guide names `Waited`, and the new `Prepared` and `Idempotent`. |
| `ExampleSession_Subscribe` ran its `CREATE` statements under the default `SchemaChangeWaitRefresh`, so the table was already in the metadata and the event wait it shows never ran. | The example sets `SchemaChangeWaitNone`, and its doc says why. |
