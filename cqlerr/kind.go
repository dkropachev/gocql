// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cqlerr

import (
	"fmt"
	"iter"
)

// Kind groups errors by what a caller can do about them. Server errors and the
// driver's error types report theirs with a Kind method; KindOf classifies any
// error. The zero Kind is KindUnknown. Later releases may add values, so a
// switch over them needs a default case.
//
// An error of another package joins the classification by implementing
//
//	interface{ Kind() cqlerr.Kind }
//
// which is the supported extension point: KindOf reports the kind of such an
// error, wherever it sits in the tree, ranked as the driver's errors of that
// kind are. An authentication provider can report KindUnauthorized, a
// dialer KindConnection or a custom rate limiter KindRateLimited.
// KindUnknown is ignored, as if the method were missing.
type Kind uint8

const (
	// KindUnknown is an error the driver does not classify.
	KindUnknown Kind = iota
	// KindTimeout: the server or the driver gave up waiting. The driver's
	// errors of this kind that reach a caller are ErrRequestTimeout (the
	// session's or execopt.Options' ExecutionTimeout or PageTimeout ran out),
	// ErrTimeoutNoResponse (an attempt got no response from its connection
	// within execopt.Options.AttemptTimeout, off by default, or a query the
	// driver sends by itself, such as a metadata query, within its own
	// timeout) and ErrReadHeaderTimeout (a frame header did not arrive in
	// time); the server's are ReadTimeoutError, WriteTimeoutError and
	// CASWriteUnknownError; a network error that reports Timeout, such as a
	// dial timeout, is one too. The caller's own deadline is KindCanceled.
	KindTimeout
	// KindUnavailable: too few replicas were alive to try the request, or,
	// for ErrPlacementUnknown, the driver does not know a token's replicas
	// yet.
	KindUnavailable
	// KindOverloaded: the coordinator was overloaded or still bootstrapping.
	KindOverloaded
	// KindRateLimited: the request exceeded a per-partition rate limit.
	KindRateLimited
	// KindInvalid: the request or its values are wrong; retrying cannot help.
	// A bare cql.ErrNull, a NULL read into a destination that cannot hold
	// one, is one too.
	KindInvalid
	// KindUnauthorized: authentication failed or permission was denied.
	KindUnauthorized
	// KindConnection: no connection could carry the request, or it broke.
	KindConnection
	// KindCanceled: the caller's context ended the request, canceled or
	// past its deadline. No retry under that context can succeed.
	KindCanceled
	// KindClosed: the session or worker was closed.
	KindClosed
	// KindProtocol: a peer violated the CQL protocol.
	KindProtocol
	// KindServer: the server failed while executing the request.
	KindServer
)

// lastKind is the last Kind this release defines.
const lastKind = KindServer

// Kinds returns every Kind this release defines, KindUnknown first, in
// value order, such as for exporting a counter per kind of
// metrics.Snapshot.ErrorsByKind, a zero one included. Later releases may
// add kinds, which Kinds then yields too.
func Kinds() iter.Seq[Kind] {
	return func(yield func(Kind) bool) {
		for k := KindUnknown; k <= lastKind; k++ {
			if !yield(k) {
				return
			}
		}
	}
}

// String returns the kind name, or Kind(n) for a value it does not define.
func (k Kind) String() string {
	switch k {
	case KindUnknown:
		return "unknown"
	case KindTimeout:
		return "timeout"
	case KindUnavailable:
		return "unavailable"
	case KindOverloaded:
		return "overloaded"
	case KindRateLimited:
		return "rate limited"
	case KindInvalid:
		return "invalid"
	case KindUnauthorized:
		return "unauthorized"
	case KindConnection:
		return "connection"
	case KindCanceled:
		return "canceled"
	case KindClosed:
		return "closed"
	case KindProtocol:
		return "protocol"
	case KindServer:
		return "server"
	default:
		return fmt.Sprintf("Kind(%d)", uint8(k))
	}
}

// Transient reports whether the same request can succeed later, possibly on
// another host. Whether replaying it is safe is a separate question; see
// ExecutionStatusOf.
//
// KindTimeout is transient: the server's or the driver's timeout. The
// caller's own deadline is KindCanceled, which is not. Retryable also checks
// the execution status and the request's idempotence, so a retry loop needs
// only it:
//
//	for cqlerr.Retryable(err) { ... }
func (k Kind) Transient() bool {
	switch k {
	case KindTimeout, KindUnavailable, KindOverloaded, KindRateLimited, KindConnection:
		return true
	default:
		return false
	}
}
