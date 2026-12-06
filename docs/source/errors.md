# Errors

The driver's errors live in `github.com/scylladb/gocql/v2/cqlerr`. Inspect them
with `errors.Is` and `errors.As`; every error the driver wraps stays reachable.

## Did the request change data?

`cqlerr.ExecutionStatusOf(err)` answers whether replaying a failed request is
safe:

| Status | Meaning |
| --- | --- |
| `NotExecuted` | Nothing was applied: the request never left the driver, or the server rejected it first (Unavailable, Overloaded, Syntax, Invalid, Unauthorized, ...). Retrying cannot duplicate it. An unlogged or counter batch rejected as Unavailable or Overloaded is the exception: the server may have written some of its partitions, so its attempt reports `MaybeExecuted`. |
| `MaybeExecuted` | Unknown: a timeout, a lost connection, or a response that failed to decode. Retry only idempotent requests. An LWT whose outcome is unknown reports this on both Cassandra and ScyllaDB, and `cqlerr.ConditionalUnknown(err)` identifies it, whatever ended it. A SERIAL read is not an LWT and is not reported. See [server differences](server-differences.md). |
| `PartiallyExecuted` | Some replicas applied a write without reaching the requested consistency, an unlogged or counter batch applied some of its statements, or a schema change succeeded but its follow-up failed (a `*cqlerr.SchemaAgreementError` whose `Applied` is set; see below). Treat it as executed for work that is not idempotent: read back what it changed before sending it again. A logged batch that failed after its batch log was written reports `MaybeExecuted` instead: the server replays the batch log until every statement is applied. |
| `Executed` | The request succeeded: `ExecutionStatusOf(nil)` returns it. |

A request that ran several attempts reports the most severe status of all of
them, including attempts still in flight when the context ended. A bare
context error from the driver means the request was never sent. Compare a
status with `==` or a `switch`: the constants' numeric order is not their
severity.

## Can trying again help?

`cqlerr.KindOf(err)` groups errors as timeout, unavailable, overloaded, rate
limited, invalid, unauthorized, connection, canceled, closed, protocol or
server. `Kind.Transient` reports whether a later attempt can succeed. It does
not say whether a retry is safe; combine it with the execution status.

`KindTimeout` means the server or the driver gave up waiting. The errors of
that kind a caller sees are:

- `cqlerr.ErrRequestTimeout`: the session default's or the call's
  `ExecutionTimeout` or `PageTimeout` ran out. It also matches
  `context.DeadlineExceeded`.
- `cqlerr.ErrTimeoutNoResponse`: an attempt got no response from its
  connection within the call's or the session default's `AttemptTimeout`
  (off by default), or a query the driver sends by itself, such as a
  metadata query, got none within its own timeout. The retry policy decides
  whether the attempt is retried.
- `cqlerr.ErrReadHeaderTimeout`: a frame header did not arrive in time.
- The server's `*cqlerr.ReadTimeoutError`, `*cqlerr.WriteTimeoutError` and
  `*cqlerr.CASWriteUnknownError`.
- A network error that reports `Timeout()`, such as a dial timeout.

The caller's own context ending, by cancellation or by its deadline, is
`KindCanceled`, which is not transient: no retry under that context can
succeed. Its error matches `context.Canceled` or `context.DeadlineExceeded`
and never `cqlerr.ErrRequestTimeout`. `metrics.Snapshot.ErrorsOf` counts `KindTimeout`
and `KindCanceled` apart, as `routing.AttemptEvent.Kind` and
`observe.RequestEvent.Kind` tell the two apart.

`cqlerr.Retryable(err)` puts the two questions together: the error is
transient, which rules out the caller's own cancellation or deadline, and the
request was not executed, or is idempotent and an ordinary statement
(`ExecutionError.StatementKind` is `cql.OrdinaryStatement`), so not an LWT
that may have applied. A schema change the server applied whose schema
agreement then failed is not retryable (see Schema agreement below).
This is the rule `retry.Attempt.Retryable()` applies.
The idempotence is the one the driver
resolved for the request (`execopt.Options.Idempotent`, else the
statement's or the session's default), kept in `ExecutionError.Idempotent`, so the
caller does not restate it. It reads the error a call returns; a retry
policy's `retry.Attempt.Err` holds no `ExecutionError`, so a policy calls
`Attempt.Retryable()` instead. A retry loop needs nothing else, but note
that the retry policy has already retried each request:

<!-- snippet
var insert *gocql.Prepared[int32, cql.EmptyRow]
var row int32
-->
```go
for attempt := 0; cqlerr.Retryable(err) && attempt < 3; attempt++ {
	time.Sleep(time.Duration(attempt+1) * 100 * time.Millisecond)
	_, err = insert.Exec(ctx, row, execopt.CompiledOptions{})
}
```

`Retryable` and the default `retry.Safe` each accept errors the other
rejects. `Safe` retries a read timeout that had enough replicas but no data,
even for a statement not marked idempotent, and moves an idempotent ordinary
statement to the next host after a coordinator server error
(`cqlerr.CodeServer`); `Retryable` rejects both. `Retryable` accepts a
rate-limited request and an idempotent write timeout; `Safe` stops on these,
unless `retry.Safe.RetryRateLimited` is set for the first, and an
application loop, as above, or a `retry.Backoff`-wrapped policy can retry
them (see [retry policy](retry-policy.md)).

An error that holds no `cqlerr.ExecutionError`, which a call that runs no
statement of yours returns, such as `Connect`'s `*cqlerr.ConnectError`, a
metadata refresh's `*cqlerr.PartialRefreshError` or
`AwaitSchemaAgreement`'s `*cqlerr.SchemaAgreementError`, is retryable when
its kind is transient, unless it reports a schema change the server applied.
Any other error without one, such as an attempt's error from
`ExecutionError.Attempts` or a retry policy's `Attempt.Err`, is retryable only
when its kind is transient and `cqlerr.ExecutionStatusOf` reports
`NotExecuted`: `Retryable` cannot see its request's idempotence, so it
rejects an attempt that may have executed, such as a write timeout.

When an error wraps several others, a cancellation decides first, then the
driver's timeout, then the caller's deadline, then a server error, then the
driver's own errors. A `Connect` that
failed because a host rejected the credentials therefore reports
`KindUnauthorized`, not `KindConnection`. Server errors and the driver's error
types also report their own kind with a `Kind` method; a wrapper of other
errors, `*cqlerr.ConnectError` or `*cqlerr.PartialRefreshError`, reports the kind of its most important cause,
and `KindConnection` when none is classified, so its `Kind()` and `KindOf`
always agree.

An error of your own package joins the classification by implementing
`interface{ Kind() cqlerr.Kind }`: `KindOf` reports its kind wherever it sits
in the tree, ranked as the driver's errors of that kind, so an authentication
provider's refusal reports `KindUnauthorized` and a custom limiter's
rejection `KindRateLimited` even when the driver also closed a connection.
A bare `cql.ErrNull` is `KindInvalid`.

## Server errors

Every server error implements `cqlerr.ServerError`, which is sealed: only
the driver's error types, and types that embed one, implement it. Its `Code`, `Message`
and `Warnings` report the error code, the server's message and the warnings
sent with it. Each is a pointer to a type named after its code:
`*WriteTimeoutError`, `*UnavailableError`, `*RateLimitReachedError`, ..., and
`*OtherServerError` for codes without fields of their own (Overloaded, Syntax,
Invalid, ...). Match a code with `errors.Is(err, cqlerr.CodeOverloaded)`, or
read the fields with `errors.As`:

```go
if timeout, ok := errors.AsType[*cqlerr.WriteTimeoutError](err); ok {
	log.Printf("%d of %d replicas acknowledged", timeout.Received, timeout.BlockFor)
}
```

A `cqlerr.ErrorCode` is a target to match, not a type to extract:
`errors.As(err, &code)` finds only a bare `ErrorCode`, never the code of a
server error. Read the code with `cqlerr.CodeOf`, which returns the first
server error's code in the error's tree:

```go
if code, ok := cqlerr.CodeOf(err); ok && code == cqlerr.CodeInvalid {
	// ...
}
```

A bare `ErrorCode` used as an error, as a retry policy's test may build
`retry.Attempt{Err: cqlerr.CodeOverloaded}`, is classified as the server
error of that code whose fields are zero: `KindOf`, `ExecutionStatusOf`,
`Retryable` and `retry.Safe` treat it as they treat such an error.

Every server error also reports its `Kind`, the one `cqlerr.KindOf` gives it.
A read or write failure on protocol 5 maps each failed replica to a
`cqlerr.FailureReason` in its `ErrorMap`, such as
`FailureReasonReadTooManyTombstones`; a code the driver does not name, such
as one of ScyllaDB's own, prints as a number.

Messages start with the code's name, e.g.
`write timeout: Operation timed out ...`. When the server sent no message,
the code's name is followed by the error's own fields, such as
`unavailable (QUORUM: 1 of 3 alive)` or
`read timeout (QUORUM: 1 of 2 responses, data not present)`.

`cqlerr.ErrNoKeyspace` and `cqlerr.ErrNoTable` are metadata lookup errors:
the driver returns them when its own metadata snapshot has no such keyspace
or table, such as from `metadata.Snapshot.Token`. A query on a keyspace or
table that does not exist is rejected by the server instead, with
`CodeInvalid` (`CodeConfig` for some DDL on older servers) and a message that
names it. As a best effort, such an `*OtherServerError` also matches
`ErrNoKeyspace` or `ErrNoTable` through `errors.Is` when its message is one
ScyllaDB or Cassandra are known to send: `Keyspace ks does not exist`,
`unconfigured table t`, ScyllaDB's `Can't find a keyspace ks` and
`Can't find a column family t in keyspace ks`, `Cannot drop non existing
table ...` and Cassandra 4's `Table 'ks.t' doesn't exist`. A server that
words it otherwise matches only its code.

`cqlerr.ErrPlacementUnknown` is the third lookup error: `metadata.Snapshot`'s
`Replicas` and `PartitionReplicas` wrap it for a token of a tablet table whose
tablet the snapshot does not hold yet. The table exists and a later snapshot,
or `Session.RefreshPlacement`, can answer, so `KindOf` reports the transient
`KindUnavailable`, where `ErrNoKeyspace` and `ErrNoTable` are `KindInvalid`.

## Attempts

A failed request returns `*cqlerr.ExecutionError`. `Err` is why it stopped: the
last attempt's error, the caller's cancellation, or a failure before any
attempt. `FinalAttempt()` returns the attempt whose error is `Err`, and
reports false when the caller's context or the driver's timeout ended the
request, or nothing was sent; `cqlerr.FinalAttemptOf(err)` does the same
from any error that holds an `ExecutionError`. `Attempts` lists every failed attempt with its
host address (`Address`, and `AddrPort` as an IP address and port), host
(`HostID`) and, on a shard-aware host, shard (`ShardID`), the host's `Datacenter` and `Rack`, the `RequestID`,
`SessionID` and `Page` the observer's `routing.AttemptStart` reported for it,
consistency, execution status, whether it was
speculative, how long it ran (`Latency`), error and, when the request ran with
`execopt.Options.CQLTrace`, the `CQLTraceID` of the server's trace session,
which `AttemptFailure.CQLTrace()` returns as the reference `cqltrace.Fetch`
reads. The error wraps `Err` only, so `errors.Is` and `errors.As` see why the request
stopped, the error `KindOf` classifies; read an earlier attempt's error from
`Attempts`, or find one by type with `cqlerr.AttemptAs`, which searches `err`
and then the attempts, newest first: a request that failed Unavailable and
then ran out of its `PageTimeout` stops with `ErrRequestTimeout`, and
`cqlerr.AttemptAs[*cqlerr.UnavailableError](err)` still finds the
Unavailable. `cqlerr.AttemptIs(err, target)` is its `errors.Is` counterpart:
`cqlerr.AttemptIs(err, cqlerr.CodeUnavailable)` holds too.
`cqlerr.AttemptFailureAs[*cqlerr.UnavailableError](err)` also returns the attempt
that failed with it, so you can tell which host answered Unavailable. A retry decision the driver cannot carry out fails the request
with a `*cql.ValidationError` that does not wrap the attempt's error: the
policy's mistake, not the attempt's failure, ended the request, so `KindOf`
reports `KindInvalid` and `Retryable` false; `cqlerr.AttemptIs` and
`cqlerr.AttemptAs` still find the attempt's error.

`failure.StatementKind` is the request's statement kind as the driver
resolved it; a SERIAL or LOCAL_SERIAL read is `OrdinaryStatement`, though
the driver routes it as it routes an LWT. `cqlerr.ConditionalUnknown(err)`
reports a possible conditional request (its `StatementKind` is not
`OrdinaryStatement`, as `cqlerr.Retryable` treats the zero
`UnknownStatement`) whose status is not `NotExecuted`: an LWT
that may have applied, whatever ended it, the server's CAS timeout, the
driver's timeout, a lost connection or the caller's cancellation. To tell
which, look for the server's report in every attempt with
`cqlerr.AttemptAs[*cqlerr.CASWriteUnknownError](err)` (Cassandra, protocol
5) or `cqlerr.AttemptAs[*cqlerr.WriteTimeoutError](err)` with `WriteType`
`cqlerr.WriteTypeCAS` (protocol 4 and ScyllaDB).

<!-- snippet
var insert *gocql.Prepared[int32, cql.EmptyRow]
var row int32
-->
```go
_, err := insert.Exec(ctx, row, execopt.CompiledOptions{})
if failure, ok := errors.AsType[*cqlerr.ExecutionError](err); ok {
	log.Printf("stopped: %v (%s)", failure.Err, failure.ExecutionStatus())
	for _, a := range failure.Attempts {
		// The target prints as "<host ID>/shard3", or the host ID alone:
		// ShardID is set only on a shard-aware host.
		target := metadata.Target{HostID: a.HostID, ShardID: a.ShardID}
		log.Printf("attempt %d: %s (%s) in %s/%s at %s: %s: %v",
			a.Attempt, target, a.Address, a.Datacenter, a.Rack, a.Consistency, a.ExecutionStatus, a.Err)
	}
}
```

The message names the final attempt's address (its host ID when the address is
unknown) and shard, its error, the execution status and up to three earlier
attempts. A request the context or the driver's timeout ended blames no
attempt: the message starts with the context's error and lists the attempts
it stopped waiting for. Nested errors drop their own `gocql: ` prefix. It never holds a bound value. By default it does not name the
statement either: CQL text can carry literals the application wrote into it,
and error messages often reach logs that are not cleared for application data.
Opt in per session with `config.New(...).WithErrorStatementText(maxBytes)`:
`failure.Statement` then holds the statement's CQL text, and the message adds
it. Text longer than `maxBytes` is cut at a character boundary to at most
`maxBytes` bytes and `...` is appended:

```text
gocql: request: #1 10.0.0.1:9042/shard3: invalid query: unconfigured table t; statement "SELECT v FROM ks.t WHERE k = ?"
```

A prepared statement reports the CQL text it was prepared from. A batch
reports its kind in `failure.Batch`, unset for a single statement, and its
statement count in `failure.BatchSize`, whatever the statement setting; with
the setting it also reports its first statement in `failure.Statement`, and
the message renders both as `batch of 3 statements, first "INSERT ..."`. Bound values are left out in
every mode; only literals written into the CQL text itself appear.

`failure.Keyspace` and `failure.Table` name the statement's table when the
driver knows it, from a prepared statement's metadata; unprepared CQL text
may report only the keyspace it was sent with. Schema names hold no values, so they are set in
every mode, and the message names them, as `; table ks.t`, when it names no
statement. Count or log failures per table from them rather than from the
statement text.

`failure.Result` holds what the execution gathered before it failed, such as
its attempt count and latency. Its `Warnings` are the authoritative copy of
the server's warnings: they gather every attempt's and page's, while
`ServerError.Warnings()` holds only those sent with that one error response.

## Schema agreement

`Session.AwaitSchemaAgreement`, and a schema change statement that waits for
agreement (the default; see `config.SchemaChange.Wait`),
fail with a `*cqlerr.SchemaAgreementError`. `Versions` holds the schema
version each host reported in the last check, `Unreachable` the hosts it
could not read, and `Skipped` the down hosts it left out; `Err` is why:
`cqlerr.ErrRequestTimeout` (`KindTimeout`) when the agreement timeout,
`config.SchemaChange.Timeout`, ran out, the caller's context error, an
error wrapping `cqlerr.ErrNoConnections` when no host is left to wait for, or a check's or the metadata refresh's error. By
default agreement skips hosts that are down, so a node outage does not stall
schema changes. With `config.SchemaChange{Hosts: config.SchemaAgreementAllHosts}`
a down host the host filter accepts counts, and one that does not come back
holds agreement until the timeout. For a schema
change statement `Applied` is set and the request reports
`PartiallyExecuted`: the server applied the change, so do not send it again
as if it had not. `cqlerr.Retryable` and `retry.Attempt.Retryable()` report
false for it even when it is idempotent, such as `CREATE TABLE IF NOT
EXISTS`: sending it again does not make the nodes agree. Call
`Session.AwaitSchemaAgreement` instead, until it succeeds.

To test code that handles a call's error, such as a retry loop over
`cqlerr.Retryable` or a check of `cqlerr.ConditionalUnknown`, build one with
`cqlerr.NewExecutionError(err, status, attempts...)`; an `ExecutionError`
literal, which sets no status, reports the most severe status of its
`Attempts`, or `MaybeExecuted`, the zero status, without any. A `retry.Policy` never
sees an `ExecutionError`; test it with a `retry.Attempt` whose `Err` is the
attempt's own error. Build a server error with its type, such as
`&cqlerr.RateLimitReachedError{RejectedByCoordinator: true}`, or, for a code
without a type, `cqlerr.NewOtherServerError(code, message)`, and give it the message and
warnings a server would send with `cqlerr.WithServerMessage(err, message,
warnings...)`, which keeps its type. A successful call names its coordinator host
in `Result.HostID`; an `observe.Hooks` attempt hook sees the host and, on a
shard-aware host, the shard of every attempt in `AttemptEvent.HostID` and
`ShardID`.

## Connecting

When no host can be reached, `Connect` returns a `*cqlerr.ConnectError`.
Its `Stage` is `cqlerr.StageControlConnection` when no contact point accepted
the control connection, and `cqlerr.StageConnectionPools` when the control
connection opened but no host's pool did; `Hosts` lists each host tried and
its cause, such as a `*net.OpError`, and `Kind()` the kind of the most
important cause:

```go
if connect, ok := errors.AsType[*cqlerr.ConnectError](err); ok {
	for _, h := range connect.Hosts {
		log.Printf("%s: %s: %v", connect.Stage, h.Address, h.Err)
	}
}
```

An invalid configuration fails `config.Builder.Build`,
`Session.CompileOptions` or `Prepare` with a `*cql.ValidationError` whose
`Field` names the setter or option: `errors.As` for `*cql.ValidationError`
covers the argument mistakes those calls catch. A setting the
session's dialect cannot honor, such as `WithClientRoutes` on Cassandra,
wraps a `*cqlerr.UnsupportedSettingError` that says why, which also
matches `errors.ErrUnsupported`:

```go
if _, err := config.New(config.CassandraV4, "10.0.0.1").WithClientRoutes(config.ClientRoute{ConnectionID: "c1"}).Build(); err != nil {
	if invalid, ok := errors.AsType[*cql.ValidationError](err); ok {
		log.Printf("fix %s: %v (dialect: %t)", invalid.Field, err, errors.Is(err, errors.ErrUnsupported))
	}
}
```

A setting the server or the network cannot honor is found only once
`Connect` reaches a host: compression the server does not advertise
(`WithCompression`), `Metadata.ServerTimeout` or a schema `Metadata.Mode` the
server cannot serve (`WithMetadata`), a socket control or source address the
dialer cannot apply (`WithSocket`, `WithDialer`), or a Unix socket contact
point asked to reach another node. That host's cause in `ConnectError.Hosts`
is then a bare `*cqlerr.UnsupportedSettingError`, with no
`*cql.ValidationError` around it. `errors.Is(err, errors.ErrUnsupported)`,
or `errors.As` for `*cqlerr.UnsupportedSettingError`, whose `Setting` names
the setter to change, covers an unsupported setting wherever it is found:
`Build`, an execution's options and `Connect`.

```go
if unsupported, ok := errors.AsType[*cqlerr.UnsupportedSettingError](err); ok {
	log.Printf("change %s: %s", unsupported.Setting, unsupported.Reason)
}
```

A verb that does not fit the statement fails the same way before anything is
sent, with `Field` naming the verb: `"Exec"` for a statement with result
columns or a statement or batch known to be conditional, `"Apply"` for a
statement known not to be conditional. `cqlerr.ExecutionStatusOf` reports
`cqlerr.NotExecuted` for both.

## Decoding

A row that does not decode fails with a `*cql.CodecError` naming the column;
for a struct mapping its `GoField` also names the Go field, such as
`main.User.Name`, and so does a column whose type the field cannot take,
when the statement is prepared. A struct field the mapping cannot map
whatever the columns, such as one with a bad tag, a type without a codec or
an embedded pointer, fails `Prepare`, and `cql.CheckMapping`, with a
`*cql.CodecError` of `Stage` `cql.CodecStageCompile` and `Index` -1 whose
`GoField` names the field and whose `Err` is a `*cql.ValidationError` with
`Field` `"tag"` or `"type"`: `gocql: compile field main.User.Extra:
invalid type: no codec for type chan int; ...`. A result column no field maps fails with
`result column "x" has no field in main.User; add one, or pass
cql.IgnoreColumns("x") or cql.IgnoreUnknownFields()`, and a bind marker no field maps with
`bind marker "x" has no field in main.User`. A mapping with several such
problems reports them all at once: a `*cql.MappingError` whose `Problems`
holds each `*cql.CodecError`, which `errors.As` with a `*cql.CodecError`
finds the first of; a single problem is the `*cql.CodecError` itself.
NULL in a column whose destination cannot hold it, such as `OneColumn(cql.Int64Codec)`,
`OneColumnOf[int64](cql.NullAsError())`
or an `int64` struct field under `cql.NullAsError()` or a `notnull` tag,
matches `cql.ErrNull`; map that column to a `cql.Nullable[T]` field instead.
`OneColumnOf[int64]()` reads it as 0, as an `int64` struct field does.
