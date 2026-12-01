// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cqlerr

import (
	"errors"

	"github.com/scylladb/gocql/v2/cql"
)

// Retryable reports whether sending the request that failed with err again
// can succeed and is safe. It is meant for the error a call returns. For an
// execution's error, which holds an ExecutionError, it combines KindOf,
// ExecutionStatusOf, the idempotence the driver resolved for the request
// (ExecutionError.Idempotent) and the statement kind
// (ExecutionError.StatementKind), so the caller does not restate them. It
// applies the same rule as retry.Attempt.Retryable:
//
//   - nil and errors whose Kind is not Transient are not retryable, the
//     caller's own cancellation or expired deadline (KindCanceled) among
//     them: it ends under a context no retry can outlive, so Retryable
//     needs no context;
//   - a request that NotExecuted reports is retryable;
//   - one that MaybeExecuted or PartiallyExecuted reports is retryable only
//     when the ExecutionError's Idempotent is set and its StatementKind is
//     cql.OrdinaryStatement: an LWT that may have applied is not retryable
//     even when marked idempotent, since its condition may no longer hold,
//     and neither is a request of cql.UnknownStatement, the zero value,
//     which may be one;
//   - a schema change the server applied, whose automatic schema agreement
//     or metadata refresh then failed (err holds a SchemaAgreementError
//     whose Applied is set), is not retryable, whatever its idempotence:
//     sending it again does not make the nodes agree. Call
//     Session.AwaitSchemaAgreement instead.
//
// An error that holds no ExecutionError comes from a call that sends no
// statement of the caller's, such as Connect's ConnectError, a metadata
// refresh's PartialRefreshError or Session.AwaitSchemaAgreement's
// SchemaAgreementError, which can be called again: it is retryable when its
// Kind is Transient, a schema change the server applied excepted. A retry
// policy's retry.Attempt.Err holds no ExecutionError either, so a policy
// reads retry.Attempt.Retryable, which knows the request's idempotence,
// instead of calling Retryable.
//
// The driver's own Timeout and PageTimeout, which match ErrRequestTimeout,
// are retryable under the rules above.
//
// Retryable is neither stricter nor looser than the default retry.Safe, which
// applies its own rule to each attempt: Safe retries a read timeout that had
// enough replicas but no data, replaying even a statement not marked
// idempotent, and moves an idempotent ordinary statement on after a
// coordinator server error (CodeServer), both of which Retryable rejects;
// Safe stops after a rate-limited attempt and after an idempotent write
// timeout other than a batch log's, both of which Retryable accepts. An
// application loop, or a policy wrapped in retry.Backoff, can retry those.
func Retryable(err error) bool {
	if err == nil || !KindOf(err).Transient() || schemaChangeApplied(err) {
		return false
	}
	failure, ok := errors.AsType[*ExecutionError](err)
	if !ok {
		return true
	}
	switch ExecutionStatusOf(err) {
	case NotExecuted:
		return true
	case MaybeExecuted, PartiallyExecuted:
		return failure.Idempotent && failure.StatementKind == cql.OrdinaryStatement
	default:
		return false
	}
}

// schemaChangeApplied reports whether err holds a SchemaAgreementError whose
// Applied is set.
func schemaChangeApplied(err error) bool {
	agreement, ok := errors.AsType[*SchemaAgreementError](err)
	return ok && agreement.Applied
}
