# Tracing

The driver supports two unrelated kinds of tracing. CQL tracing asks the
cluster to record what it did for a request. Client-side tracing, such as
OpenTelemetry, records what the driver did, in your own tracing system.

## CQL tracing

Set `execopt.Options.CQLTrace` and the cluster records a trace session of every
attempt in `system_traces`. To trace a sample of the traffic instead, give
the session's defaults a sampler, the `CQLTraceSampler` of `execopt.Options`
passed to `config.Builder.WithDefaults`, or set it on some executions: the
driver asks it once per request, with the caller's context and the request's
`routing.Info`, and
traces the request when it returns true. `Result.CQLTraces` lists the
sessions in the order the attempts finished, page after page. Each
`cql.CQLTraceRef` carries the session ID and the attempt it records: its
coordinator `HostID`, the `Page` it fetched, its `Attempt` number within
that page, and whether it `Failed` or was `Speculative`. An execution returns
its `Result` alongside its error, and the `Result` of a failed request lists
its failed attempts' sessions too, so tracing a timeout needs no error
unwrapping. The IDs also
come back on each `cqlerr.AttemptFailure.CQLTraceID` and each
`routing.AttemptEvent.CQLTraceID`, whose `CQLTrace()` methods return them as
the `cql.CQLTraceRef` `cqltrace.Fetch` takes. Package `cqltrace` reads a
session:

```go
insert := cql.Write("INSERT INTO app.items (id) VALUES (?)", cql.OneParamOf[int32]()) // the marker is an int
traced, err := session.CompileOptions(execopt.Options{CQLTrace: cql.Some(true)})
if err != nil {
	return err
}
result, err := session.UnpreparedExec(ctx, insert, 42, traced)
if err != nil {
	return err
}
for _, trace := range result.CQLTraces() {
	info, err := cqltrace.Fetch(ctx, session, trace)
	if err != nil {
		return err
	}
	fmt.Print(info) // prints the session the way cqlsh does
}
```

The cluster writes a trace session after it answers, so `Fetch` polls until
the session's duration and at least one event are visible, within `ctx` and
at most 10s. Events can still arrive after that, so `Fetch` then waits until
the event count stays the same for 200ms; `Info.Settled` reports whether it
did, and is false when `ctx` or the 10s ended first. A `cqltrace.Fetcher`,
made by `cqltrace.NewFetcher(cqltrace.FetcherOptions{...})`, changes that wait with `Settle` (`cql.Some[time.Duration](0)` skips it), `MaxWait`
(`cql.Some[time.Duration](0)` leaves only `ctx` to bound it), `Poll`, the poll interval,
and the read consistency, `Consistency`, ONE when unset. `MaxWait` and
`Settle` are `cql.Option`s, as the config package's are: unset is the default.
`Poll` is a `cql.Option` too: unset is 100ms, and a set value must be positive. A negative `MaxWait` or `Settle`, or a `Poll` of zero or less, fails `NewFetcher`, not a later `Fetch`, with a
`*cql.ValidationError` naming the field; the zero `Fetcher` takes the
defaults. A reference with a zero ID fails `Fetch` at once the same way, with
`Field` `"ref"`. Its reads are never CQL traced
themselves, so no sampler is asked about them, and they never
speculate.
When `ctx` ends or `MaxWait` passes before the session is ready, the error
matches `cqltrace.ErrNotReady`, since a session the cluster never wrote, as
when tracing failed on the server, would otherwise be polled for as long as
`ctx` lasts. `Fetch` reads from the reference's `HostID`, the
coordinator, which has the session's row and its own events first; once a
read there fails, as when the host is down, it reads from any replica. Its
reads run without the session's hooks and stay out of `Session.Metrics` and
`Session.HostMetrics`.

`cqltrace.FetchAll` reads every session a list of references names, which is
how to trace a request that failed: the `Result` returned with the error
lists the failed attempts' sessions. It returns one `Info` per reference,
and the errors of the sessions it could not read joined:

<!-- snippet
var insert cql.Statement[int32, cql.EmptyRow]
var traced execopt.CompiledOptions
-->
```go
result, err := session.UnpreparedExec(ctx, insert, 42, traced)
if err != nil {
	infos, ferr := cqltrace.FetchAll(ctx, session, result.CQLTraces())
	if ferr != nil {
		log.Print(ferr)
	}
	for _, info := range infos {
		fmt.Print(info)
	}
}
```

## Client-side tracing

`observe.Hooks` is the hook for client-side tracing. Each of its fields is
one hook, a function the driver calls. They come in pairs, a start hook and
an end hook: the start hook returns a context, and the driver passes that
context to the end hook with the outcome, so a span the start hook puts in
the context is the one the end hook ends. The events carry their start, so
the hooks are functions built once that keep no state per request, and add
no allocation to a request.

- `Request` receives the caller's context as a request is admitted and
  returns the context for its attempts and its `RequestEnd`, so a span
  started for the request can parent one span per attempt. Its
  `RequestStart` names the statement, the session (`SessionID`), the page
  size and the bound values, and says whether the statement is `Prepared`
  and `Idempotent`; the `RequestEvent` that `RequestEnd` receives embeds
  that `RequestStart` and adds the outcome: the error and its `Kind`, the
  `Result`, when it `Finished`, how long it `Waited` for the cluster and how
  many `Pages` it fetched.
- `Attempt` and `AttemptEnd` are called for each attempt, retry or
  speculative attempt. A
  statement that returns rows over several pages sends each page's attempts
  in turn: `Page` numbers the page within the request, and `Attempt` the
  attempt within the page, so every page's first attempt is 1. `Address`
  and `AddrPort` name the connection, the latter as an OpenTelemetry span's
  `server.address` and `server.port` take it, and `Datacenter` and `Rack`
  the host's location. These four and `HostID` are the fields of the
  embedded `cql.Node`, which `observe.PrepareStart`,
  `cqlerr.AttemptFailure`, `metrics.Host` and `cql.Result` embed too, so
  code that labels a span or a metric by host can take a `cql.Node` from
  any of them. `ShardMiss` reports an attempt sent to another shard of its
  host than the one it was routed to, because the host's connection to that
  shard was missing or busy, `Replica` an attempt whose host is a replica
  of the request's token (false without a token), and the `AttemptEvent`'s `TabletHint` an
  attempt whose response carried a tablet routing hint, so the host was
  not a replica of the request's tablet as far as the driver knew.
- `Prepare` and `PrepareEnd` are called for each PREPARE the session sends: for
  `Session.Prepare`, and again when a request needs the statement prepared
  on a host that has not seen it or no longer knows it
  (`PrepareStart.Reprepare`). A steady stream of re-prepares points at a
  host that keeps losing its prepared statements. `PrepareStart` names the
  host's `Datacenter` and `Rack` and, on a shard-aware host, the
  connection's `ShardID`. A request's PREPARE gets the context the request's
  `Request` hook returned, as its attempts do, so its span can be a child of
  the request's, and the hooks that observe the request's execution see
  it, as they see its attempts; `Session.Prepare`'s PREPARE reaches the
  session's hooks. The `PrepareEvent`
  embeds the `PrepareStart` and adds `Finished`, as `routing.AttemptEvent`
  and `RequestEvent` do.
- `Retry` is called after each failed attempt with an `observe.RetryEvent`:
  the `retry.Attempt` the retry policy saw, embedded, the decision the
  policy `Requested` and the decision the driver `Applied`. They differ
  where the driver refused to replay an attempt that may have executed
  (`Attempt.ReplaySafe()` is false and the decision did not set `Replay`):
  `Applied` is then `Stop`. Without a retry policy both are `Stop`. Its
  `ctx` is the context `Request` returned, the one to read the request's
  span from; the event's `Context` is the execution's context, which
  carries the request's deadline and cancellation, as the retry policy
  sees it.

The driver calls an end hook once for each request, attempt or PREPARE,
whether or not its start hook is set, so hooks that only record outcomes
need only the end hook. The driver skips a nil hook and the work of filling
its event, so hooks that only need attempts build no request events. Later
releases add hooks as new fields, so existing `Hooks` keep compiling.

A start hook that returns nil skips its request, attempt or PREPARE: the
driver does not call the matching end hook for it. A tracer that samples
returns nil for what it leaves out, so its end hook only ever receives a
context its own start hook returned, and `trace.SpanFromContext` there
finds the span it started, never the caller's own, such as its HTTP
request's. Skipping a request skips only its `RequestEnd`; its `Attempt`
hook decides for itself, as `observe.Example_openTelemetry` does by
sampling on the request ID that both starts carry.

```go
hooks := observe.Hooks{
	AttemptEnd: func(ctx context.Context, e routing.AttemptEvent) {
		log.Printf("attempt %d on %s at %v: %v (%v)", e.Attempt, e.Address, e.Consistency, e.Err, e.ExecutionStatus)
	},
}
cfg, err := config.New(config.ScyllaV4, "localhost:9042").WithHooks(hooks).Build()
```

Set the hooks for the session with `config.Builder.WithHooks`.
To run several, such as a tracer and a metrics exporter, combine them with
`observe.Join`: each start hook of the result calls the same hook of every
argument in order and each end hook in reverse order, so a span the first
starts ends after the spans of later ones. Each argument's hooks see the
contexts they would see alone: its end hooks the context its own start
hook returned, and its `Attempt`, `Prepare` and `Retry` the context its own
`Request` returned. Two OpenTelemetry tracers, which keep their spans under
the same context key, therefore each end their own span, and each one's
attempt spans are children of its own request span. A later argument's
`Request` gets the context the one before returned, so its request span is
a child of the earlier one's. `observe.Join` keeps a panic in one hook from
skipping the others. It builds the joined functions once; when two or more
arguments set the same start hook, the joined start hook allocates one
context per request, attempt or PREPARE to keep each argument's.

`execopt.Options.Hooks` adds hooks to one execution: they are joined after
the session's, as `observe.Join(session, extra)` would join them, so each
hook calls the session's first, and the added `Request` gets the context
the session's `Request` returned. Set `execopt.Options.SessionHooks` to
`cql.Some(false)` to leave the session's hooks out of the execution, so that only
`execopt.Options.Hooks`, or nothing, observes it.

Attempt hooks usually run on the goroutine that called the execution,
`Attempt` before each attempt and `AttemptEnd` after it, so a hook
that blocks delays that call. Keep them short and hand slow work to a
goroutine of your own. A page that `Rows`, `Each` or `All` prefetch runs on a
goroutine of its own, and the speculative attempts of a page each run on one, concurrently
with the page's first attempt, so their hooks can run at the same time; a
speculative attempt that lost can end after its request did.

`RequestStart.Values`, and each `RequestStart.BatchStatements` entry's
`Values`, view the values bound to the statement. They are borrowed from
the request, which reuses or releases them once it ends, so read them, or
`Format` them, before the request's `RequestEnd` returns. Bound values often
hold personal data: `Format` takes a function that redacts the columns it
chooses.

<!-- snippet
var hooks observe.Hooks
-->
```go
hooks.Request = func(ctx context.Context, start observe.RequestStart) context.Context {
	var values strings.Builder
	_ = start.Values.Format(&values, func(c cql.ColumnSpec) bool { return c.Name == "password" })
	log.Printf("%s [%s]", start.Statement, values.String())
	return ctx
}
```

The driver itself depends on no tracing library: `observe.Example_openTelemetry`
shows OpenTelemetry spans per request and per attempt through a tracer
interface shaped like OpenTelemetry's. To link the two kinds, an
`AttemptEnd` hook can record `AttemptEvent.CQLTraceID` on its attempt span
when the request runs with `CQLTrace`.

Hooks receive no session: the configuration that holds them is built before
`gocql.Connect` returns the session. A hook that reads CQL traces, such as one
that prints the trace of every slow attempt, binds the session once Connect
returns it, through an `atomic.Pointer`, and fetches on a goroutine of its
own so that it does not delay the request (`cqltrace`'s `Example_slowQueries`
has the whole program):

```go
var current atomic.Pointer[gocql.Session]
hooks := observe.Hooks{AttemptEnd: func(_ context.Context, e routing.AttemptEvent) {
	ref, traced := e.CQLTrace()
	if s := current.Load(); traced && s != nil && e.Latency > 100*time.Millisecond {
		go func() {
			if info, err := cqltrace.Fetch(context.Background(), s, ref); err == nil {
				log.Printf("slow attempt:\n%s", info)
			}
		}()
	}
}}
cfg, err := config.New(config.ScyllaV4, "localhost:9042").WithHooks(hooks).Build()
if err != nil {
	return err
}
session, err := gocql.Connect(ctx, cfg)
if err != nil {
	return err
}
current.Store(session)
```

`cqltrace.FetcherOptions.MaxWait`, 10s by default, bounds how long `Fetch` waits for
a session the cluster has not written, so a hook's goroutine ends even when
its context has no deadline. `MaxWait: cql.Some[time.Duration](0)` leaves only the
context to bound the wait, and `Settle: cql.Some[time.Duration](0)` returns as soon as
the session is ready; `Poll` cannot be turned off.

## Metrics

`Session.Metrics` returns a `metrics.Snapshot` of the session's counters:
requests, pages, attempts, errors by kind, retries, speculations, orphaned
streams, PREPAREs, re-prepares and failed PREPAREs, executions in flight and
the connections the pools hold.
`ErrorsOf` breaks `Errors` down by kind, such as
`ErrorsOf(cqlerr.KindTimeout)` and `ErrorsOf(cqlerr.KindCanceled)`.
`cqlerr.Kinds()` yields every kind, to export a series per kind from the
first scrape. `Retries` counts the retries the driver sent: a retry
decision it could not carry out is not counted, and neither is re-preparing
a statement a node no longer knows, which stays within its attempt.
Each request's own counts are in its `cql.Result`: `Attempts`, `Retries`
and `Speculations`, which `RequestEnd` hooks read from
`RequestEvent.Result`, such as to label a latency histogram by whether the
request was retried.
`Session.HostMetrics`
appends a `metrics.Host` per host in the session's metadata, up or down:
its address, datacenter and rack, whether it is `Up` and `Enabled`, its
attempts and failed attempts, by kind through `Host.ErrorsOf`, so an
overloaded, rate-limited or unavailable host shows by name, the connections it tried to open and
those that failed, its PREPAREs, re-prepares and failed PREPAREs, the
streams its connections orphaned, its shard count, connections and requests
in flight, so a rise of re-prepares or orphans points at the hosts behind
it. Four of them tell whether token-, shard- and tablet-aware routing work:
`NonReplicaAttempts` counts the attempts with a token sent to a host that
was not a replica of it, `OffShardAttempts` the attempts that went to another shard than
the one they were routed to, `TabletHints` the responses that corrected
the driver's tablet map, and `ShardAwarePort` reports whether the pool
opens its connections through the shard-aware port; it turns false for
five minutes when a connection lands on the wrong shard, as behind a NAT
that rewrites source ports. A
host keeps its counters while it is down, so an error panel built on them
does not go blank when a host fails. Pass it
the slice of the previous call, `hosts = session.HostMetrics(hosts[:0])`, to
poll without allocating; that slice belongs to one goroutine at a time, so a
collector a registry calls concurrently guards it with a lock.

`Snapshot.All` and `Host.All` yield every counter with a `metrics.Series`
that names it, says whether it is a counter or a gauge, and, for a labeled
series such as `errors_by_kind`, gives the label's name (`Label`, "kind")
and value (`LabelValue`, such as "timeout"). An exporter that keys each
series by `Name` and `Label` and adds `LabelValue` to its labels exports
the counters and labeled series a later release adds without a change.
Both `All` methods yield `errors_by_kind`, per execution for a `Snapshot`
and per attempt for a `Host`.
`metrics.Example_prometheusCollector` exports them through a collector
shaped like Prometheus's.

The latency percentiles cover the pages that succeeded in the last ten
seconds, each from sending its first attempt to its response, so the time
the application spends reading rows stays out of them. They are meant for
decisions that follow the cluster's current latency, such as a speculation
delay, not for charts. To export latency, count it per request from a
`RequestEnd` hook into a histogram of your metrics library, as
`observe.Example_prometheus` does with a Prometheus `HistogramVec`. A
request that returns rows ends when its rows are closed, so `Finished`
minus `Started` includes the time spent reading them; `RequestEvent.Waited`
sums each page's latency as the percentiles measure it, and leaves the
reading out. `RequestEvent.Outcome` labels it: `"ok"` for a success,
otherwise the error's `Kind`, so that a success and an error the driver
does not classify, both `KindUnknown`, stay apart; `routing.AttemptEvent`
and `observe.PrepareEvent` have the same method. The hook is built once
and shared by every request:

<!-- snippet
// latency is a Prometheus HistogramVec.
var latency interface {
	WithLabelValues(...string) interface{ Observe(float64) }
}
-->
```go
hooks := observe.Hooks{
	RequestEnd: func(_ context.Context, e observe.RequestEvent) {
		latency.WithLabelValues(e.Outcome()).Observe(e.Waited.Seconds())
	},
}
```
