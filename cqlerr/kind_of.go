// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cqlerr

import (
	"context"
	"errors"
	"io"
	"net"

	"github.com/scylladb/gocql/v2/cql"
)

// kinded is an error that knows its Kind: every server error and every
// error type the driver defines.
type kinded interface {
	error
	Kind() Kind
}

// rank orders the errors of one tree: when it holds several, KindOf reports
// the one of lowest rank. A cancellation explains the failure better than
// the server error of an earlier attempt, and a server error better than the
// connection the driver closed because of it. The driver's own budget
// (ErrRequestTimeout) outranks the context.DeadlineExceeded it matches, so a
// tree that holds both reports the driver's timeout.
type rank uint8

const (
	rankCanceled rank = iota
	rankRequestTimeout
	rankDeadline
	rankServer
	rankClosed
	rankInvalid
	rankProtocol
	rankTimeout
	// rankPlacement is ErrPlacementUnknown's: a metadata lookup, not an
	// answer, so a server's or a driver's own error explains more, except
	// a connection error, of which a ConnectError reports its causes'.
	rankPlacement
	rankConnection
	rankNone
)

// rankOf ranks a kind an error reports through its Kind method: every kind
// but KindUnknown. KindCanceled ranks as the caller's cancellation, and the
// kinds of the server's answers (KindUnauthorized, KindUnavailable,
// KindOverloaded, KindRateLimited and KindServer) as a server error, so an
// error of another package that reports one is not dropped for a driver
// error of lower rank, such as the connection it closed.
func rankOf(k Kind) rank {
	switch k {
	case KindCanceled:
		return rankCanceled
	case KindUnauthorized, KindUnavailable, KindOverloaded, KindRateLimited, KindServer:
		// A provider's refusal to authenticate, such as auth.ErrNotAllowed,
		// ranks as the server's rejection of the credentials would.
		return rankServer
	case KindClosed:
		return rankClosed
	case KindInvalid:
		return rankInvalid
	case KindProtocol:
		return rankProtocol
	case KindTimeout:
		return rankTimeout
	case KindConnection:
		return rankConnection
	default:
		return rankNone
	}
}

// serverKind classifies a server error. ServerError is sealed and each of
// the driver's error types has a Kind method; a type that lacked one would
// be classified by its code.
func serverKind(err ServerError) Kind {
	if k, ok := err.(kinded); ok {
		return k.Kind()
	}
	return codeKind(err.Code())
}

// sentinelKind classifies an error by identity: the driver's sentinels and
// the standard library errors a broken connection reports. Every sentinel is
// a comparable value, so the comparison cannot panic.
func sentinelKind(err error) Kind {
	switch err {
	case ErrClosed, ErrStaleRows, cql.ErrReleased: //nolint:errorlint // one node of a tree walkErrors walks
		return KindClosed
	case ErrUseStmt, ErrNoKeyspace, ErrNoTable, ErrBusy,
		ErrPagingStateLimit, ErrNoCurrentRow, cql.ErrNull:
		return KindInvalid
	case ErrFrameTooBig, ErrPagingNoProgress:
		return KindProtocol
	case ErrPlacementUnknown:
		return KindUnavailable
	case ErrTimeoutNoResponse, ErrReadHeaderTimeout:
		return KindTimeout
	case ErrNoConnections, ErrConnectionClosed, ErrNoStreams,
		ErrNoControl, ErrScyllaSourcePortAlreadyInUse, io.EOF, io.ErrUnexpectedEOF, net.ErrClosed:
		return KindConnection
	}
	return KindUnknown
}

// kindWalk is the state of one KindOf walk over an error tree.
type kindWalk struct {
	// network is the first net.Error of the tree.
	network net.Error
	kind    Kind
	rank    rank
	// wrapper is set once the walk met a causeWrapper.
	wrapper bool
}

// causeWrapper is an error that reports the kind of its causes:
// ConnectError and PartialRefreshError. KindOf does not rank
// the wrapper itself, only what it wraps, and reports KindConnection when
// nothing it wraps is classified, so that the wrapper's Kind and KindOf
// agree.
type causeWrapper interface {
	error
	wrapsCauses()
}

// causesKind classifies causes as KindOf classifies a tree that holds them
// all, in order, and returns KindConnection when none is classified: the Kind
// of a causeWrapper.
func causesKind(causes ...error) Kind {
	w := kindWalk{kind: KindUnknown, rank: rankNone, wrapper: true}
	for _, cause := range causes {
		if !walkErrors(cause, &w, nil) {
			break
		}
	}
	return w.result()
}

// result is the kind the walk found.
func (w *kindWalk) result() Kind {
	if w.network != nil && w.rank > rankTimeout {
		if w.network.Timeout() {
			return KindTimeout
		}
		if w.rank > rankPlacement {
			return KindConnection
		}
	}
	if w.kind == KindUnknown && w.wrapper {
		return KindConnection
	}
	return w.kind
}

// visit classifies one error of the tree, not what it wraps, and reports
// whether the walk must go on.
func (w *kindWalk) visit(err error) bool {
	if err == context.Canceled { //nolint:errorlint // one node of a tree walkErrors walks
		w.kind, w.rank = KindCanceled, rankCanceled
		return false
	}
	if w.rank <= rankRequestTimeout {
		return true // only a cancellation outranks the driver's timeout
	}
	if err == ErrRequestTimeout { //nolint:errorlint // one node of a tree walkErrors walks
		w.kind, w.rank = KindTimeout, rankRequestTimeout
		return true
	}
	if w.rank <= rankDeadline {
		return true
	}
	if err == context.DeadlineExceeded { //nolint:errorlint // one node of a tree walkErrors walks
		// The caller's own deadline: the driver's budget reports
		// ErrRequestTimeout instead.
		w.kind, w.rank = KindCanceled, rankDeadline
		return true
	}
	if w.rank <= rankServer {
		return true
	}
	if server, ok := err.(ServerError); ok { //nolint:errorlint // one node of a tree walkErrors walks
		// The first server error of the tree decides, as errors.As finds it.
		w.kind, w.rank = serverKind(server), rankServer
		return true
	}
	if code, ok := err.(ErrorCode); ok { //nolint:errorlint // one node of a tree walkErrors walks
		// A bare code ranks as the server error of that code.
		w.kind, w.rank = code.Kind(), rankServer
		return true
	}
	k := sentinelKind(err)
	if k == KindUnknown {
		switch typed := err.(type) { //nolint:errorlint // one node of a tree walkErrors walks
		case *cql.ValidationError:
			// Package cql defines it and cannot name Kind.
			k = KindInvalid
		case *cql.CodecError:
			// A codec failure is invalid input, or a protocol violation
			// when the cell itself is malformed. Either outranks the
			// io.ErrUnexpectedEOF of a cell shorter than its length.
			k = KindInvalid
			if _, ok := errors.AsType[*cql.ProtocolError](typed.Err); ok {
				k = KindProtocol
			}
		case *cql.ProtocolError:
			k = KindProtocol
		case causeWrapper:
			// What it wraps decides; see causesKind.
			w.wrapper = true
		case kinded:
			k = typed.Kind()
		}
	}
	r := rankOf(k)
	if err == ErrPlacementUnknown { //nolint:errorlint // one node of a tree walkErrors walks
		r = rankPlacement
	}
	if r < w.rank {
		w.kind, w.rank = k, r
	}
	if w.network == nil {
		w.network, _ = err.(net.Error) //nolint:errorlint // one node of a tree walkErrors walks
	}
	return true
}

// KindOf classifies err. For a request that failed after several attempts it
// classifies the reason the request stopped. Kind.Transient reports whether
// trying again can help; ExecutionStatusOf reports whether it is safe.
//
// The caller's own context ending, by cancellation (context.Canceled) or by
// its deadline (context.DeadlineExceeded), is KindCanceled. The driver's own
// ExecutionTimeout or PageTimeout running out (ErrRequestTimeout) is
// KindTimeout, and so is an attempt's AttemptTimeout (ErrTimeoutNoResponse).
//
// When err wraps several errors, a cancellation wins over the driver's
// timeout, that over the caller's deadline, a deadline over a server error,
// and a server error, or a bare ErrorCode, over the driver's own errors, so a ConnectError whose
// host rejected the credentials reports KindUnauthorized. Among the
// driver's own errors ErrPlacementUnknown, a metadata lookup rather than an
// answer, ranks last but for connection errors. An error of
// another package that has a Kind method ranks as the driver's errors of
// that kind; see Kind. A cql.CodecError reports KindProtocol when it wraps a
// cql.ProtocolError, as for a malformed cell, and KindInvalid otherwise; an
// error it wraps that ranks higher, such as cql.ErrReleased (KindClosed) or a
// cql.ValidationError (KindInvalid), decides instead.
func KindOf(err error) Kind {
	if err == nil {
		return KindUnknown
	}
	if request, ok := errors.AsType[*ExecutionError](err); ok {
		err = request.Err
	}
	w := kindWalk{kind: KindUnknown, rank: rankNone}
	walkErrors(err, &w, nil)
	return w.result()
}

// ShouldDelayRetry reports whether a retry after err should wait before it
// goes: the cluster turned the request away for a condition that time, not
// another host, clears. That is err's Kind being KindOverloaded or
// KindRateLimited, a refusal for load, which an immediate retry adds to, or
// KindUnavailable, too few replicas alive, which a wait gives the failure
// detector time to settle; KindUnavailable includes ErrPlacementUnknown, for
// which a wait helps too: the driver is still learning the token's
// replicas. A bootstrapping node's refusal (CodeBootstrapping,
// KindOverloaded) is the exception: it reports the node's state, and is
// worth sending elsewhere at once. retry.Backoff delays a retry by this
// rule, and a retry policy of one's own can use it to choose when to set
// Decision.Delay.
func ShouldDelayRetry(err error) bool {
	switch KindOf(err) {
	case KindOverloaded, KindUnavailable, KindRateLimited:
		return !errors.Is(err, CodeBootstrapping)
	}
	return false
}

// walkErrors calls kinds.visit, or statuses.visit when kinds is nil, for err
// and every error it wraps, depth first in the order errors.Is and errors.As
// use, until visit returns false. It reports whether the walk ran to the
// end. It takes concrete walkers, not an interface or a function, so that
// they stay on the caller's stack.
func walkErrors(err error, kinds *kindWalk, statuses *statusWalk) bool {
	for err != nil {
		var more bool
		if kinds != nil {
			more = kinds.visit(err)
		} else {
			more = statuses.visit(err)
		}
		if !more {
			return false
		}
		switch wrapper := err.(type) { //nolint:errorlint // unwraps one level, as errors.Is does
		case interface{ Unwrap() error }:
			err = wrapper.Unwrap()
		case interface{ Unwrap() []error }:
			for _, inner := range wrapper.Unwrap() {
				if !walkErrors(inner, kinds, statuses) {
					return false
				}
			}
			return true
		default:
			return true
		}
	}
	return true
}
