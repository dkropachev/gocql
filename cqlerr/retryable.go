// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cqlerr

import (
	"errors"

	"github.com/scylladb/gocql/v2/cql"
)

// Retryable reports whether sending the request that failed with err again
// can succeed and is safe. It is meant for the error a call returns, which
// holds an ExecutionError; a retry policy, whose retry.Attempt.Err holds
// none, reads retry.Attempt.Retryable instead. It combines KindOf,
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
//     when err holds an ExecutionError whose Idempotent is set and whose
//     StatementKind is cql.OrdinaryStatement: an LWT that may have applied
//     is not retryable even when marked idempotent, since its condition may
//     no longer hold, and neither is a request of cql.UnknownStatement, the
//     zero value, which may be one;
//   - a schema change the server applied, whose automatic schema agreement
//     or metadata refresh then failed (err holds a SchemaAgreementError
//     whose Applied is set), is not retryable, whatever its idempotence:
//     sending it again does not make the nodes agree. Call
//     Session.AwaitSchemaAgreement instead.
//
// The driver's own Timeout and PageTimeout, which match ErrRequestTimeout,
// are retryable under the rules above.
func Retryable(err error) bool {
	if err == nil || !KindOf(err).Transient() || schemaChangeApplied(err) {
		return false
	}
	switch ExecutionStatusOf(err) {
	case NotExecuted:
		return true
	case MaybeExecuted, PartiallyExecuted:
		failure, ok := errors.AsType[*ExecutionError](err)
		return ok && failure.Idempotent && failure.StatementKind == cql.OrdinaryStatement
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
