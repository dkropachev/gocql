// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package endpoint

import (
	"context"
	"errors"
	"net/netip"
	"testing"

	"github.com/scylladb/gocql/v2/cqlerr"
)

// TestDefaultDialerSourceRequiresTCP checks that DefaultDialer fails a
// source address on a non-TCP network with an UnsupportedSettingError for
// WithSocket, before it dials.
func TestDefaultDialerSourceRequiresTCP(t *testing.T) {
	_, err := DefaultDialer{}.DialContext(context.Background(), DialTarget{
		LocalAddress: netip.MustParseAddrPort("127.0.0.1:0"),
		Network:      "unix",
		DialAddress:  "/nonexistent/gocql.sock",
	})
	unsupported, ok := errors.AsType[*cqlerr.UnsupportedSettingError](err)
	if !ok || unsupported.Setting != "WithSocket" || !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("DialContext = %v; want an UnsupportedSettingError for WithSocket", err)
	}
}
