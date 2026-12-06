# Speculative execution

Speculation starts another attempt of a request on the next host of its plan
when the first one is slow, and returns whichever answers first. It is off by
default. Set the `SpeculationPolicy` of the session's execution defaults
(`config.Builder.WithDefaults`) to a `retry.SpeculationPolicy`;
`retry.NoSpeculation{}` turns it off. `Delay` receives a
`retry.Speculation` and returns how long to wait before starting another
attempt and whether to start one at all. The `Speculation` holds the attempts of
the page started so far (`AttemptsStarted`: every page of a request that
returns rows over several pages starts its count again), the time since the
page's first, the request's `routing.Info` as
`Routing` (its keyspace, table, token, statement kind and consistency), and
the session's latency percentiles. Its `Context` is the
execution's context, so a value the application attached with
`context.WithValue`, such as a request's priority, reaches the policy, and
`Context.Deadline` reports when the page's context ends;
`retry.Attempt.Context` does the same for a retry policy. A negative delay
fails the execution with a `cql.ValidationError`, as a negative retry delay
does.

`retry.FixedSpeculation{After: d, MaxAttempts: n}` starts another attempt
every `d` until `n` attempts of the page have started, as v1's
`SimpleSpeculativeExecution` did; a `MaxAttempts` of zero means two, one
speculative attempt. `After` must be positive: execution defaults or
`execopt.Options` whose `FixedSpeculation` leaves it zero fails with a
`cql.ValidationError` (`Field` `"SpeculationPolicy"`, or
`"WithDefaults.SpeculationPolicy"` in the defaults), since it would
start every attempt at once. Any `SpeculationPolicy` that implements
`cql.Validator` is checked the same way. One that validation does not see, such as a
`FixedSpeculation` a `SpeculationPolicyFunc` calls, starts no attempt when
its `After` is zero or negative. Use `time.Nanosecond` to hedge at once.
`retry.SpeculationPolicyFunc` makes a policy from a function:

```go
// Start a second attempt of each page once the first has taken the
// session's p95 latency, and only when it can still finish before the deadline.
speculation := retry.SpeculationPolicyFunc(func(s retry.Speculation) (time.Duration, bool) {
	delay := max(s.LatencyP95, 10*time.Millisecond)
	if s.AttemptsStarted >= 2 {
		return 0, false
	}
	// The driver always sets Context; a Speculation a test builds may not.
	if s.Context != nil {
		if deadline, bounded := s.Context.Deadline(); bounded && time.Until(deadline) < delay {
			return 0, false
		}
	}
	return delay, true
})
cfg, err := config.New(config.ScyllaV4, "10.0.0.1").
	WithDefaults(execopt.Options{SpeculationPolicy: speculation}).
	Build()
```

`execopt.Options.SpeculationPolicy` replaces the default policy for the executions
that carry it, nil keeps the default, and `retry.NoSpeculation{}` turns
speculation off. To speculate only some statements, leave the defaults without
a policy and set one on those statements; to exempt a few, do the opposite:

<!-- snippet
var speculation retry.SpeculationPolicy
var lookups, reports *gocql.Prepared[int32, string]
-->
```go
lookups = lookups.With(execopt.Options{SpeculationPolicy: speculation}) // every execution of lookups speculates
if err := lookups.Err(); err != nil {
	return err // the statement cannot speculate, or the options are invalid
}

reports = reports.With(execopt.Options{SpeculationPolicy: retry.NoSpeculation{}}) // executions of reports never speculate
if err := reports.Err(); err != nil {
	return err
}
```

To decide per call without extra options, have the policy read a value the
caller put on the context, from `Speculation.Context`, and return false when
it is absent.

A request speculates only when it is idempotent and known to be ordinary.
Mark a statement idempotent with `Statement.WithIdempotent(true)`, which its prepared
statement, workers and batch members carry, or every ordinary statement with
`config.Builder.WithDefaultIdempotence(true)`; `execopt.Options.Idempotent`, when
set, overrides both for one execution. A statement is classified when it is
prepared or bound: one read
with `cql.CASRows`, or an INSERT, UPDATE, DELETE or BATCH with `IF` in its
CQL, is conditional, and anything else, a SELECT included, is ordinary (see
`cql.StatementKind`); ScyllaDB also marks conditional statements in
prepared metadata. A statement that declares its kind, with
`Statement.WithKind` or through a `Session.Query()` verb builder, is not
scanned.
Conditional statements, requests with SERIAL or LOCAL_SERIAL
consistency, and batches that hold a conditional member never
speculate; an idempotent batch of ordinary members can. Streams never
speculate or prefetch, whatever their options say.

A request whose policy is set but that cannot speculate says why in
`cql.Result.SpeculationSkipped`, on success and in `ExecutionError.Result`:
`cql.SpeculationSkippedConditional` or `cql.SpeculationSkippedNotIdempotent`.
A `Prepared.With` view whose `execopt.Options.SpeculationPolicy` names a policy for a
statement that cannot speculate, by the view's own options, the statement and
the session's defaults, is a mistake found once: every call of the view, and its
`Worker`, fails with a `cql.ValidationError` before sending. Speculation that
comes from the session's defaults serves many statements, so it is only
reported per call.

Concurrent branches share serialized plan advancement and the same encoded
input owner. Losing attempts are cancelled and drain before borrowed input can
be reused. Request results and observers account for every started attempt:
`routing.AttemptEvent.Speculative` marks the extra ones, and
`metrics.Snapshot.Speculations` counts them. When an attempt fails, the
retry policy's `retry.Attempt` reports whether it was speculative
(`Speculative`) and how many of the page's other attempts are still pending
(`InFlight`); `Attempt.Attempt`, `Attempt.AttemptsStarted` and
`retry.Safe.MaxAttempts` count speculative attempts with the others, so
`retry.Safe` starts no retry once the attempts started reach `MaxAttempts`,
even while one of them is still running. Disabled speculation allocates no scheduler or
timer.
