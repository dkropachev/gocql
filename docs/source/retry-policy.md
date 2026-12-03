# Retry policy

A retry policy, the `RetryPolicy` of `execopt.Options`, is a `retry.Policy`: `Decide(retry.Attempt) retry.Decision`.
The driver's default is `retry.Safe{MaxAttempts: 3}`; set another for the
session with `config.Builder.WithDefaults`, and read it back with
`Session.Defaults`. `retry.Attempt` carries the failed attempt's error
(`Err`), its 1-based number (`Attempt`), idempotence (`Idempotent`: the
statement's or the session's default, `config.Builder.WithDefaultIdempotence`,
or `execopt.Options.Idempotent` when set), its
`Consistency`, the request's `Routing`: its `Keyspace` and `Table`, when
known, its token and its `StatementKind` (`cql.ConditionalStatement` when it
or a batch member is conditional), read as `a.Routing.Keyspace`,
`a.Routing.Table` and `a.Routing.StatementKind`, the kind of batch it sends
(`Batch`, unset for a single statement), the `HostID` and,
on a shard-aware host, the `ShardID` it went to, the connection's `Address` and `AddrPort`, the host's
`Datacenter` and `Rack`, its `Started` time, and the `RequestID`, `SessionID`
and `Page`: these are the fields of the observer's `routing.AttemptStart`,
which `retry.Attempt` embeds. It also carries `Elapsed`, the time
since the page's first attempt started, `Speculative`, which reports that the
failed attempt was a speculative one, `InFlight`, the page's other
attempts still pending, and `AttemptsStarted`, the page's attempts started so far plus
retries scheduled with a `Delay`, which the driver always sets; `StartedCount()`
reads it, or `Attempt`+`InFlight` in an `Attempt` a test builds without it.
`LastRoute` reports that the query plan has no route left, so `retry.Next`
would stop (below).
Its methods classify `Err`: `ExecutionStatus()` is
`cqlerr.ExecutionStatusOf(a.Err)`, which reports whether the attempt may
have changed data (see [Errors](errors.md)), and `Kind()` is
`cqlerr.KindOf(a.Err)`. They read the error, so an `Attempt` a test builds
is classified as the driver's is.
`Attempt`, `AttemptsStarted` and `Safe.MaxAttempts`
count speculative attempts with the others. A `retry.Decision` selects
`retry.Stop` (the zero value), `retry.Same` (the same host) or `retry.Next`
(the next host of the plan), with an optional `Consistency` for the next attempt and a
`Delay` before it; `Result.AchievedConsistency` reports the consistency the last
completed attempt ran at, unset when none completed. `Decide` runs on the request goroutine and must not block. A
decision the driver cannot carry out, an unknown `Action`, an invalid
`Consistency` or a negative `Delay`, fails the request with a
`cql.ValidationError` that names the attempt's error in its message but does
not wrap it: the policy's mistake ended the request, so `cqlerr.KindOf`
reports `KindInvalid` and `cqlerr.Retryable` false whatever the attempt
failed with. The attempt stays in `ExecutionError.Attempts`, where
`cqlerr.AttemptIs` and `cqlerr.AttemptAs` find its error.

The driver itself enforces the replay rule. After an attempt that may have
executed (its `ExecutionStatus()` is not `cqlerr.NotExecuted`), it carries out
`Same` or `Next` only for a request that is idempotent and an ordinary
statement (`Attempt.Idempotent`, and `StatementKind` is
`cql.OrdinaryStatement`); for any other request it treats the decision as
`Stop` and returns the attempt's error, so a custom policy cannot replay a
write that may have applied by mistake. `Attempt.ReplaySafe()` reports
whether the driver carries out `Same` or `Next` without `Replay`, so a
policy's tests can assert the rule, and an `observe.Hooks.Retry` hook
receives an `observe.RetryEvent` with both the decision the policy requested,
`Requested`, and the one the driver
applied, `Applied`, which is `Stop` where it refused the replay. A policy that knows a
replay is safe anyway, such as a read that timed out, sets `Decision.Replay`:

```go
policy := retry.PolicyFunc(func(a retry.Attempt) retry.Decision {
	if a.StartedCount() < 3 && a.Routing.StatementKind == cql.OrdinaryStatement && errors.Is(a.Err, cqlerr.CodeReadTimeout) {
		// These options run only reads, which change nothing. A possible
		// lightweight transaction is left to Safe: its read may be the
		// Paxos round of a write.
		return retry.Decision{Action: retry.Next, Replay: true}
	}
	return retry.Safe{}.Decide(a)
})
```

It replays a read timeout only, which the server reports for a read, not
every `KindTimeout`: a write timeout or a `cqlerr.CASWriteUnknownError`
reports a write, and an attempt that got no response
(`cqlerr.ErrTimeoutNoResponse`, after `execopt.Options.AttemptTimeout`) or
lost its connection proves nothing about
the statement, so a write that reached these options by mistake would be
applied twice.

`execopt.Options.RetryPolicy == nil` inherits the session's default retry policy. Use
`execopt.Options{RetryPolicy: retry.NeverRetry{}}` to stop after the first failed attempt without
replacing other settings. In the session's defaults a nil `RetryPolicy` keeps
`retry.Safe{MaxAttempts: 3}`, and `retry.NeverRetry{}` disables retries.

`retry.Safe` bounds the page's attempts (`MaxAttempts`, the first included;
zero means three; it stops once `AttemptsStarted` reaches the bound, so attempts still
in flight count) and retries only when replay is safe. Among server errors, it moves to
the next host on Unavailable, Overloaded and Bootstrapping, which it treats as
not executed, except for a non-idempotent unlogged or counter batch (below);
retries in place a read timeout that had enough replicas but no data, with
`Replay` set for an ordinary statement since a read changed nothing, and an
idempotent logged batch whose batch log write timed out
(`cqlerr.WriteTypeBatchLog`); and moves an idempotent ordinary request
(`StatementKind` is `cql.OrdinaryStatement`) on after a coordinator server
error (`cqlerr.CodeServer`). Every other server error stops, idempotent or
not: write timeouts, read timeouts with data or too few replicas, read and
write failures, and deterministic errors. A failure that is not a server
error is replayed on the next host only when `Attempt.Retryable()` holds: the
error is transient, such as a lost connection or `cqlerr.ErrTimeoutNoResponse`,
and the attempt's status is `cqlerr.NotExecuted` or the request is idempotent
and not a possible lightweight transaction. So a codec error or a closed
session stops even for an idempotent request, and a conditional request
marked idempotent stops after a failure it may have executed through. The
caller's cancellation or deadline never retries.

A `retry.Next` on the last host of the query plan stops: the request fails
with the attempt's own error, such as the last host's Overloaded, and
`observe.Hooks.Retry` reports the `Next` the policy requested and the `Stop`
the driver applied. `Attempt.LastRoute` tells a policy so before it decides.
It holds for a request pinned to one host (`execopt.Options.Target`,
`routing.SingleTarget`) after its first attempt, and for one whose plan has
no other host, as on a one-node cluster or a one-node local datacenter
without remote fallback. There `retry.Safe` answers `retry.Same` instead of
`Next` for the failures that time, not another host, can clear: Unavailable,
Overloaded, a rate-limited attempt (with `RetryRateLimited`), the errors
`cqlerr.ShouldDelayRetry` reports, and an attempt that got no response
within its `AttemptTimeout` (`cqlerr.ErrTimeoutNoResponse`), within
`MaxAttempts`. Wrap it in `retry.Backoff`, which delays the first three, so
that the one host is not asked again at once:

```go
policy := retry.Backoff{Policy: retry.Safe{MaxAttempts: 5}}
```

For the rest `Safe` keeps `Next`, which stops: a bootstrapping node stays
one for longer than a request waits, a coordinator server error would
likely repeat, and a lost connection would be retried on the connection
that failed. `LastRoute` is false while the plan has a route left, even one
whose host turns out to have no connection, in which case `Next` still
stops.

By default an attempt waits for its response as long as the page may take
(`PageTimeout`, 30s), so a node that stops answering holds the page until it
ends with `cqlerr.ErrRequestTimeout`, and the retry policy never runs. Set
`execopt.Options.AttemptTimeout`, per call or in `WithDefaults`, to bound each
attempt: one that gets no response in time fails with
`cqlerr.ErrTimeoutNoResponse` (`KindTimeout`, `MaybeExecuted`), and the policy
decides, so `retry.Safe` moves an idempotent ordinary statement to the next
host. Keep it below `PageTimeout`, so that a retry fits in the page's time:

```go
opts := execopt.Options{AttemptTimeout: cql.Some(2 * time.Second)}
```

`retry.Safe` and `cqlerr.Retryable`, which an application's own retry loop
uses, each accept errors the other rejects. `Retryable` accepts any
transient error that was not executed, or was but is idempotent and an
ordinary statement, so it allows a rate-limited request and an idempotent
write timeout, which `Safe` stops on. `Safe` retries in place a read timeout
that had enough replicas but no data, replaying even a statement not marked
idempotent, since a read changed nothing, and moves an idempotent ordinary
statement to the next host after a coordinator server error
(`cqlerr.CodeServer`, `KindServer`); `Retryable` rejects both. To retry a
rate-limited attempt in the driver, set `retry.Safe.RetryRateLimited`: `Safe`
then moves a `cqlerr.KindRateLimited` attempt to the next host when
`Attempt.Retryable()` holds, within `MaxAttempts`. Wrap it in `retry.Backoff`
(below), which delays a rate-limited retry, so that the rate-limited
partition is not sent more work at once:

```go
policy := retry.Backoff{Policy: retry.Safe{MaxAttempts: 5, RetryRateLimited: true}}
```

A custom policy is easiest to build by wrapping `retry.Safe` and adjusting
its decision, so the replay rules above still apply. `retry.Backoff` wraps a
policy and delays exponentially the retries that a wait helps, those it
decides without a delay of its own after an error `cqlerr.ShouldDelayRetry`
reports: a `cqlerr.KindOverloaded`,
`KindUnavailable` or `KindRateLimited` error, the cluster refusing the
request for its load or for too few replicas (a bootstrapping node's
`cqlerr.CodeBootstrapping` aside, which reports the node's state and is
worth sending elsewhere at once). Every other retry, such as one after a lost connection or a read
timeout, goes at once. The delay is `Min` before the first retry (zero is
100ms), doubling up to `Max` (zero is 2s), drawn at random from half the
delay up to it unless `NoJitter` is set. The exponent is the failed attempt's `Attempt`, which
counts speculative attempts, so each speculative attempt lengthens the next
delay as a retry would. A nil `Policy` is `retry.Safe{}`:

```go
policy := retry.Backoff{Policy: retry.Safe{MaxAttempts: 5}, Min: 50 * time.Millisecond, Max: time.Second}
```

The delay counts against the execution's deadline. `retry.PolicyFunc`
adapts a function; this one backs off only before a retry that a wait
helps, as `cqlerr.ShouldDelayRetry` reports, which leaves out a
bootstrapping node's refusal: another host can serve that at once.

```go
policy := retry.PolicyFunc(func(a retry.Attempt) retry.Decision {
	d := retry.Safe{MaxAttempts: 5}.Decide(a)
	if d.Action != retry.Stop && cqlerr.ShouldDelayRetry(a.Err) {
		d.Delay = 100 * time.Millisecond
	}
	return d
})
```

A policy that decides on its own, without `Safe`, should gate every retry on
`Attempt.Retryable()`, which applies `cqlerr.Retryable`'s rule to the attempt:
a transient error, and an attempt that did not execute or an idempotent
request that is not a possible lightweight transaction.
`cqlerr.Retryable(a.Err)` cannot, since `Attempt.Err` holds no
`ExecutionError` and so no idempotence: it reports any attempt that may have
executed as not retryable, an idempotent write timeout included. The
attempt's `Kind()` and `ExecutionStatus()` refine the choice. `Attempt.Routing`, from the embedded
`routing.AttemptStart`, describes the request: its keyspace, table, token
and statement kind. `Routing.StatementKind` of a SERIAL or LOCAL_SERIAL
read is `OrdinaryStatement`.

A non-idempotent unlogged or counter batch is not retried after Unavailable or
Overloaded. Cassandra checks such a batch one partition at a time and can
reject it after it sent the earlier partitions' writes, so a replay could
apply them twice; the attempt reports `cqlerr.MaybeExecuted`, and so does
`cqlerr.ExecutionStatusOf` of its error. The rule applies
to ScyllaDB as well: the driver does not rely on the order in which a server
checks a batch's partitions, and it covers conditional batches too. A
logged batch is checked whole before its batch log is written, so it is
retried as other requests are. A batch is idempotent when every member's
statement is (`Statement.Idempotent`) or the session's defaults mark it; `execopt.Options.Idempotent` overrides
that for one execution when replaying all of it is safe.

Retries reuse encoded binding inputs and compiled result plans. They do not
invoke application encoders again. Streaming may retry only before any
application output begins and never replays a delivered row. Each retry runs
within the execution's deadline (see
[deadlines](statements/request-timeouts.md)).

Request observers see one terminal request event and one per started attempt.
Callbacks are synchronous and must be prompt; disabled observation avoids event
construction.
