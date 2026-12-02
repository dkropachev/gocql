// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cqlerr

import (
	"errors"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
)

// TestUnsupportedSettingText checks that a ValidationError wrapping an
// UnsupportedSettingError for the same setting prints the setting once, and
// that another setting, or a wrapped one, keeps the ValidationError's text.
func TestUnsupportedSettingText(t *testing.T) {
	unsupported := &UnsupportedSettingError{Setting: "WithPool", Reason: "only the ScyllaV4 dialect supports it"}
	for _, tc := range []struct {
		err  error
		want string
	}{
		{&cql.ValidationError{Field: "WithPool", Err: unsupported}, "gocql: unsupported WithPool: only the ScyllaV4 dialect supports it"},
		{&cql.ValidationError{Field: "WithMetadata", Err: unsupported}, "gocql: invalid WithMetadata: gocql: unsupported WithPool: only the ScyllaV4 dialect supports it"},
		{&cql.ValidationError{Field: "WithPool", Err: errors.New("bad")}, "gocql: invalid WithPool: bad"},
		{&cql.ValidationError{Field: "WithPool", Err: (*UnsupportedSettingError)(nil)}, "gocql: invalid WithPool: <nil>"},
	} {
		if got := tc.err.Error(); got != tc.want {
			t.Errorf("Error() = %q, want %q", got, tc.want)
		}
	}
}

// TestUnsupportedSettingFound checks that errors.Is with
// errors.ErrUnsupported and errors.As for *UnsupportedSettingError find an
// unsupported setting both where a ValidationError wraps it, as Build
// reports it, and bare in a ConnectError's host failure, as Connect reports
// a setting the server refused, where errors.As for *cql.ValidationError
// does not.
func TestUnsupportedSettingFound(t *testing.T) {
	unsupported := &UnsupportedSettingError{Setting: "WithCompression", Reason: "server does not advertise requested lz4"}
	built := error(&cql.ValidationError{Field: "WithCompression", Err: unsupported})
	connected := error(&ConnectError{Stage: StageControlConnection, Hosts: []HostFailure{{Err: errors.New("refused")}, {Err: unsupported}}})
	for name, err := range map[string]error{"Build": built, "Connect": connected} {
		if !errors.Is(err, errors.ErrUnsupported) {
			t.Errorf("%s: errors.Is(err, errors.ErrUnsupported) = false", name)
		}
		if got, ok := errors.AsType[*UnsupportedSettingError](err); !ok || got.Setting != "WithCompression" {
			t.Errorf("%s: errors.As = %v, %t", name, got, ok)
		}
	}
	if _, ok := errors.AsType[*cql.ValidationError](connected); ok {
		t.Error("Connect's unsupported setting holds a ValidationError")
	}
}
