// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package observe

import "github.com/scylladb/gocql/v2/retry"

// RetryEvent describes the driver's decision after a failed attempt, as the
// Hooks.Retry hook receives it: the attempt as the retry policy saw it, the
// decision the policy requested, and the decision the driver carries out.
//
// Requested and Applied differ where the driver refused to replay an
// attempt that may have executed (Attempt.ReplaySafe is false and
// Requested.Replay unset): Applied is then Stop while Requested is Same or
// Next. They also differ where Requested is Next and the query plan has no
// host left: Applied is then Stop, and the request fails with the attempt's
// error. Without a policy both are Stop. A decision the driver cannot carry
// out, which fails the request with a cql.ValidationError, is in both as
// the policy returned it.
//
// RetryEvent embeds retry.Attempt, so its Kind and ExecutionStatus are
// methods, called e.Kind() and e.ExecutionStatus(), where RequestEvent,
// AttemptEvent and PrepareEvent hold them as fields, read e.Kind. Err, and
// the attempt's other fields, are promoted as fields.
//
// The driver fills it; its zero value is empty.
type RetryEvent struct {
	// Attempt is the failed attempt, as the retry policy saw it. Its fields
	// are promoted: e.Err is the attempt's error, and e.Attempt.Attempt its
	// number within its page.
	retry.Attempt
	// Requested is the decision the retry policy returned.
	Requested retry.Decision
	// Applied is the decision the driver carries out.
	Applied retry.Decision
}

// Outcome names how the failed attempt ended, for a metrics label, as
// routing.AttemptEvent.Outcome does: Kind().String(), the attempt's error's
// kind, or "ok" for the zero RetryEvent, whose Err is nil. The decision is
// in Applied, such as Applied.Action.String() for another label.
func (e RetryEvent) Outcome() string { return outcome(e.Err, e.Kind()) }
