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
