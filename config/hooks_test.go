// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package config

import (
	"context"
	"testing"

	"github.com/scylladb/gocql/v2/observe"
)

// TestWithHooks checks that WithHooks installs the session's hooks and that
// a later call replaces them whole.
func TestWithHooks(t *testing.T) {
	var ended int
	hooks := observe.Hooks{RequestEnd: func(context.Context, observe.RequestEvent) { ended++ }}
	b := New(ScyllaV4, "h").WithHooks(hooks)
	c := mustBuildConfig(t, b)
	if c.settings.Hooks.RequestEnd == nil || c.settings.Hooks.Request != nil {
		t.Fatalf("WithHooks installed %+v", c.settings.Hooks)
	}
	c.settings.Hooks.RequestEnd(context.Background(), observe.RequestEvent{})
	if ended != 1 {
		t.Fatal("the installed RequestEnd is not the one given")
	}
	if c := mustBuildConfig(t, b.WithHooks(observe.Hooks{})); !c.settings.Hooks.IsZero() {
		t.Fatalf("WithHooks of the zero Hooks kept %+v", c.settings.Hooks)
	}
}
