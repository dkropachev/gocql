// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cqlerr

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/cqltype"
)

func TestKindOf(t *testing.T) {
	t.Parallel()
	server := func(code ErrorCode) error { return &OtherServerError{code: code} }
	overloaded := newQueryError(queryErrorState{InternalErr: server(CodeOverloaded), InternalPotentiallyExecuted: true})
	dial := &net.OpError{Op: "dial", Err: errors.New("connection refused")}
	for _, test := range []struct {
		name string
		err  error
		want Kind
	}{
		{"nil", nil, KindUnknown},
		{"unknown", errors.New("x"), KindUnknown},
		{"canceled", fmt.Errorf("wrap: %w", context.Canceled), KindCanceled},
		{"caller deadline", context.DeadlineExceeded, KindCanceled},
		{"driver timeout", fmt.Errorf("wrap: %w", ErrRequestTimeout), KindTimeout},
		{"driver timeout over caller deadline", errors.Join(context.DeadlineExceeded, ErrRequestTimeout), KindTimeout},
		{"caller deadline over server error", errors.Join(server(CodeOverloaded), context.DeadlineExceeded), KindCanceled},
		{"write timeout", &WriteTimeoutError{}, KindTimeout},
		{"read timeout", &ReadTimeoutError{}, KindTimeout},
		{"no response", ErrTimeoutNoResponse, KindTimeout},
		{"unavailable", &UnavailableError{}, KindUnavailable},
		{"placement unknown", fmt.Errorf("ks.t token 1: %w", ErrPlacementUnknown), KindUnavailable},
		{"overloaded", overloaded, KindOverloaded},
		{"bootstrapping", server(CodeBootstrapping), KindOverloaded},
		{"rate limited", &RateLimitReachedError{}, KindRateLimited},
		{"syntax", server(CodeSyntax), KindInvalid},
		{"validation", &cql.ValidationError{Field: "f", Err: errors.New("bad")}, KindInvalid},
		{"typed row decoder", typedRowError(), KindInvalid},
		{"struct row decoder", structRowError(), KindInvalid},
		{"malformed cell", &cql.CodecError{Stage: "decode", Err: &cql.ProtocolError{Stage: "cell", Err: io.ErrUnexpectedEOF}}, KindProtocol},
		{"released cell", &cql.CodecError{Stage: "decode", Err: cql.ErrReleased}, KindClosed},
		{"short cell", &cql.CodecError{Stage: "decode", Err: io.ErrUnexpectedEOF}, KindInvalid},
		{"malformed and invalid", &cql.CodecError{Stage: "decode", Err: errors.Join(&cql.ProtocolError{Stage: "cell", Err: io.ErrUnexpectedEOF}, &cql.ValidationError{Field: "f", Err: errors.New("bad")})}, KindInvalid},
		{"short value", &cql.CodecError{Stage: "decode", Err: fmt.Errorf("wrap: %w", io.EOF)}, KindInvalid},
		{"unauthorized", server(CodeUnauthorized), KindUnauthorized},
		{"credentials", server(CodeBadCredentials), KindUnauthorized},
		{"server protocol", server(CodeProtocol), KindProtocol},
		{"client protocol", &cql.ProtocolError{Stage: "s", Err: errors.New("bad")}, KindProtocol},
		{"frame violation", cqltype.NewFrameError("unknown opcode %d", 0x42), KindProtocol},
		{"server failure", server(CodeServer), KindServer},
		{"write failure", &WriteFailureError{}, KindServer},
		{"function failure", &FunctionFailureError{}, KindServer},
		{"function failure code", server(CodeFunctionFailure), KindServer},
		{"closed", ErrClosed, KindClosed},
		{"no connections", ErrNoConnections, KindConnection},
		{"connect", &ConnectError{Stage: "s", Hosts: []HostFailure{{Address: "h", Err: dial}}}, KindConnection},
		{"connect rejected credentials", &ConnectError{Stage: "s", Hosts: []HostFailure{{Address: "h", Err: server(CodeBadCredentials)}}}, KindUnauthorized},
		{"canceled after server error", errors.Join(server(CodeOverloaded), context.Canceled), KindCanceled},
		{"closed over timeout", errors.Join(ErrTimeoutNoResponse, ErrClosed), KindClosed},
		{"eof", io.ErrUnexpectedEOF, KindConnection},
		{"dial", dial, KindConnection},
		{"request stops on cancel", NewExecutionError(context.Canceled, MaybeExecuted, AttemptFailure{Err: overloaded}), KindCanceled},
		{"request last attempt", NewExecutionError(overloaded, NotExecuted, AttemptFailure{Err: overloaded}), KindOverloaded},
		{"cas write unknown", &CASWriteUnknownError{}, KindTimeout},
		{"cas write unknown code", server(CodeCASWriteUnknown), KindTimeout},
		{"no control connection", ErrNoControl, KindConnection},
		{"source port in use", ErrScyllaSourcePortAlreadyInUse, KindConnection},
		{"partial refresh", &PartialRefreshError{Keyspaces: map[string]error{"ks": errors.New("changed")}}, KindConnection},
		{"partial refresh, timeout cause", &PartialRefreshError{Topology: ErrTimeoutNoResponse}, KindTimeout},
		{"schema agreement timeout", &SchemaAgreementError{Err: ErrRequestTimeout}, KindTimeout},
		{"paging state limit", ErrPagingStateLimit, KindInvalid},
		{"no rows", ErrNoCurrentRow, KindInvalid},
		{"paging no progress", ErrPagingNoProgress, KindProtocol},
	} {
		if got := KindOf(test.err); got != test.want {
			t.Errorf("%s: KindOf = %v, want %v", test.name, got, test.want)
		}
	}
	for _, k := range []Kind{KindTimeout, KindUnavailable, KindOverloaded, KindRateLimited, KindConnection} {
		if !k.Transient() {
			t.Errorf("%v not transient", k)
		}
	}
	for _, k := range []Kind{KindInvalid, KindUnauthorized, KindCanceled, KindClosed, KindProtocol, KindServer, KindUnknown} {
		if k.Transient() {
			t.Errorf("%v transient", k)
		}
	}
}

// typedRowError is the error of a typed row decoder compiled for a column of
// another type.
func typedRowError() error {
	_, err := cql.OneColumn(cql.Int32Codec).Compile(cql.NewColumns(cql.ColumnSpec{Name: "v", Type: cql.TextType}))
	return err
}

// structRowError is typedRowError for a struct mapping.
func structRowError() error {
	_, err := cql.RowOf[struct{ V int32 }]().Compile(cql.NewColumns(cql.ColumnSpec{Name: "v", Type: cql.TextType}))
	return err
}

// TestErrorCodeKind checks that a code's Kind is the one KindOf reports for
// the error the driver decodes for it, and that NewOtherServerError refuses
// the codes that have a type of their own.
func TestErrorCodeKind(t *testing.T) {
	t.Parallel()
	typed := map[ErrorCode]error{
		CodeUnavailable: &UnavailableError{}, CodeWriteTimeout: &WriteTimeoutError{},
		CodeReadTimeout: &ReadTimeoutError{}, CodeAlreadyExists: &AlreadyExistsError{},
		CodeUnprepared: &UnpreparedError{}, CodeReadFailure: &ReadFailureError{},
		CodeWriteFailure: &WriteFailureError{}, CodeFunctionFailure: &FunctionFailureError{},
		CodeCASWriteUnknown: &CASWriteUnknownError{}, CodeRateLimitReached: &RateLimitReachedError{},
	}
	for _, code := range []ErrorCode{
		CodeServer, CodeProtocol, CodeBadCredentials, CodeUnavailable,
		CodeOverloaded, CodeBootstrapping, CodeTruncate, CodeWriteTimeout,
		CodeReadTimeout, CodeReadFailure, CodeFunctionFailure, CodeWriteFailure,
		CodeCDCWriteFailure, CodeCASWriteUnknown, CodeSyntax, CodeUnauthorized,
		CodeInvalid, CodeConfig, CodeAlreadyExists, CodeUnprepared, CodeRateLimitReached, 0x7777,
	} {
		if err, ok := typed[code]; ok {
			if got := KindOf(err); code.Kind() != got {
				t.Errorf("%v: Kind() = %v, KindOf(%T) = %v", code, code.Kind(), err, got)
			}
			if !errors.Is(err, code) {
				t.Errorf("%T does not match %v", err, code)
			}
			func() {
				defer func() {
					if recover() == nil {
						t.Errorf("NewOtherServerError(%v) did not panic", code)
					}
				}()
				NewOtherServerError(code, "")
			}()
			continue
		}
		if got := KindOf(NewOtherServerError(code, "")); code.Kind() != got {
			t.Errorf("%v: Kind() = %v, KindOf = %v", code, code.Kind(), got)
		}
	}
	// A 0xF000 the server did not negotiate as its rate limit code is an
	// OtherServerError of unknown meaning.
	if got := KindOf(&OtherServerError{code: CodeRateLimitReached}); got != KindServer {
		t.Errorf("un-negotiated CodeRateLimitReached: KindOf = %v, want KindServer", got)
	}
}

// TestKinds checks that Kinds yields every defined Kind once, in value
// order, each with a name of its own, and stops when the loop breaks.
func TestKinds(t *testing.T) {
	var kinds []Kind
	for k := range Kinds() {
		kinds = append(kinds, k)
	}
	if len(kinds) != int(KindServer)+1 || kinds[0] != KindUnknown || kinds[len(kinds)-1] != KindServer {
		t.Fatalf("Kinds() = %v", kinds)
	}
	names := map[string]bool{}
	for i, k := range kinds {
		if k != Kind(i) || strings.HasPrefix(k.String(), "Kind(") || names[k.String()] {
			t.Fatalf("Kinds()[%d] = %v", i, k)
		}
		names[k.String()] = true
	}
	if !strings.HasPrefix((lastKind + 1).String(), "Kind(") {
		t.Fatalf("Kind %d after lastKind has a name: lastKind is stale", lastKind+1)
	}
	n := 0
	for range Kinds() {
		n++
		break
	}
	if n != 1 {
		t.Fatalf("break after %d kinds", n)
	}
}
