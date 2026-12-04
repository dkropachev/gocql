# Deadlines and cancellation

Pass a bounded context to Connect, Prepare and every execution. The
`ExecutionTimeout` and `PageTimeout` of the session's execution defaults, and
of the per-call options, bound request execution
separately from connect, read, write, keepalive and schema-agreement budgets.
`PageTimeout` bounds each page fetch, retries included; `ExecutionTimeout` bounds the
whole execution, every page and the time the caller spends between pages
included. The driver's defaults set `PageTimeout` to 30s and no `ExecutionTimeout`, so a
statement with one page, such as an `Exec`, `One` or batch, has 30s, and a
long scan is never cut off while its loop body works: each page has 30s. Use
the context, or `ExecutionTimeout`, for a wall-clock bound on a whole scan. A set
`execopt.Options.ExecutionTimeout` or `PageTimeout` replaces the default for that
execution, longer or shorter, and `cql.Some[time.Duration](0)`, a set zero, removes it.
The context still bounds the execution either way. When the driver's limit runs
out, the error matches `cqlerr.ErrRequestTimeout` and reports
`cqlerr.KindTimeout`; when the caller's context deadline passes, it does not,
and reports `cqlerr.KindCanceled`, as the caller's cancellation does. Both
match `context.DeadlineExceeded`. `metrics.Snapshot.ErrorsOf(cqlerr.KindTimeout)` counts, and
`routing.AttemptEvent.Kind` reports as `KindTimeout`, only the server's and
the driver's timeouts. Custom providers and hooks honor the caller's cancellation.

`AttemptTimeout`, off by default, bounds each attempt within its page: an
attempt that gets no response in time fails with
`cqlerr.ErrTimeoutNoResponse` (`KindTimeout`, `MaybeExecuted`) and goes to
the retry policy, which can send it to the next host, where an expired
`PageTimeout` ends the page with no retry. Set it below `PageTimeout`, so a
node that stops answering costs one attempt rather than the whole page.
An incremental stream (`execopt.StreamOptions.Incremental` enabled) ignores it.

Cancellation keeps transmitted stream IDs reserved until their late response
or connection close. Accepted writers finish or fail before borrowed input is
released. Configure orphan budgets independently of request timeouts.

`worker.Close()` stops admission and cancels the active execution, which
returns an error matching `context.Canceled`, and returns at once. `worker.Wait(ctx)` waits until the
logical execution, page fetches, speculative losers, callbacks and accepted
writers have finished; if ctx ends first, Wait returns its error and the worker
keeps draining in the background. Session.Wait, after Session.Close, waits
for it. After a
cancelled or timed-out execution, the worker's next call waits for that drain
within its own context. All parameter
input is already owned; caller input can be reused after capture. Session.Close
cancels requests and stops workers, and Session.Wait joins them; retained output page leases remain valid.

RowStream.Close interrupts and joins in-progress destination access. Cancellation
can leave partially written application storage; only a true NextInto return
publishes a complete validated row. Never reuse the destination until Close has
returned when another goroutine may still be decoding.
