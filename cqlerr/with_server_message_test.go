// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cqlerr_test

import (
	"errors"
	"slices"
	"testing"

	"github.com/scylladb/gocql/v2/cqlerr"
)

func TestWithServerMessage(t *testing.T) {
	warnings := []string{"slow replica", "large partition"}
	typed := cqlerr.WithServerMessage(&cqlerr.WriteTimeoutError{WriteType: cqlerr.WriteTypeSimple, Received: 1}, "timed out", warnings...)
	// The result keeps its type and fields.
	if typed.WriteType != cqlerr.WriteTypeSimple || typed.Received != 1 {
		t.Errorf("fields changed: %+v", typed)
	}
	if typed.Message() != "timed out" || !slices.Equal(typed.Warnings(), warnings) {
		t.Errorf("Message %q Warnings %q", typed.Message(), typed.Warnings())
	}
	if got, want := typed.Error(), "write timeout: timed out"; got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
	warnings[0] = "changed"
	if typed.Warnings()[0] != "slow replica" {
		t.Error("Warnings aliases the caller's slice")
	}

	other := cqlerr.WithServerMessage(cqlerr.NewOtherServerError(cqlerr.CodeOverloaded, "old"), "busy")
	if other.Message() != "busy" || other.Warnings() != nil || other.Code() != cqlerr.CodeOverloaded {
		t.Errorf("Message %q Warnings %q Code %v", other.Message(), other.Warnings(), other.Code())
	}

	// Through the interface, as code that handles any server error sees it.
	var err error = cqlerr.WithServerMessage[cqlerr.ServerError](&cqlerr.UnavailableError{}, "too few", "w")
	server, ok := errors.AsType[cqlerr.ServerError](err)
	if !ok || server.Message() != "too few" || !slices.Equal(server.Warnings(), []string{"w"}) {
		t.Errorf("as ServerError: %v %v", server, ok)
	}
}
