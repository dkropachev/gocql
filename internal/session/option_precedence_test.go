// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/settings"
	routing2 "github.com/scylladb/gocql/v2/routing"
)

// TestOptionPrecedence pins the order the config and execopt package docs
// describe: the session's default profile, then each set Options field, while
// a field left unset keeps the session's value.
func TestOptionPrecedence(t *testing.T) {
	session := settings.InternalDefaultProfile()
	session.Consistency = cql.ConsistencyOne
	session.PageTimeout = 5 * time.Second
	session.ExecutionTimeout = time.Second
	sessionRouting := goroutineRouting{settings.DefaultConfig("localhost").DefaultProfile.Routing}
	session.Routing = sessionRouting
	sessionSampled := false
	session.CQLTraceSampler = func(context.Context, routing2.Info) bool { sessionSampled = true; return false }

	r, err := resolveOptionValues(&session, Options{})
	if err != nil || r.InternalProfile.Consistency != cql.ConsistencyOne || r.InternalProfile.PageTimeout != 5*time.Second {
		t.Fatalf("session profile not applied: %+v, %v", r.InternalProfile, err)
	}

	r, err = resolveOptionValues(&session, Options{
		Consistency:      cql.Some(cql.ConsistencyThree),
		ExecutionTimeout: cql.Some(2 * time.Second),
	})
	if err != nil {
		t.Fatal(err)
	}
	if r.InternalProfile.Consistency != cql.ConsistencyThree || r.InternalProfile.ExecutionTimeout != 2*time.Second {
		t.Errorf("Options fields did not override the profile: %+v", r.InternalProfile)
	}
	if r.InternalProfile.PageTimeout != 5*time.Second || r.InternalProfile.Routing != sessionRouting || r.InternalProfile.CQLTraceSampler == nil {
		t.Errorf("unset Options fields did not keep the session's: %+v", r.InternalProfile)
	}

	// Routing and CQLTraceSampler replace the session's when set.
	ownRouting := goroutineRouting{settings.DefaultConfig("localhost").DefaultProfile.Routing}
	ownSampled := false
	r, err = resolveOptionValues(&session, Options{
		Routing:         &ownRouting,
		CQLTraceSampler: func(context.Context, routing2.Info) bool { ownSampled = true; return true },
	})
	if err != nil {
		t.Fatal(err)
	}
	if r.InternalProfile.Routing != &ownRouting {
		t.Errorf("Options.Routing did not replace the session's: %v", r.InternalProfile.Routing)
	}
	if !r.InternalProfile.CQLTraceSampler(context.Background(), routing2.Info{}) || !ownSampled || sessionSampled {
		t.Error("Options.CQLTraceSampler did not replace the session's")
	}
	if r.InternalProfile.Consistency != cql.ConsistencyOne {
		t.Errorf("Options.Routing reset the session's consistency: %v", r.InternalProfile.Consistency)
	}

	// A zero PageSize keeps the profile's; any other replaces it.
	session.PageSize = 7
	if r, err = resolveOptionValues(&session, Options{}); err != nil || r.InternalProfile.PageSize != 7 {
		t.Errorf("zero PageSize: page size %d, %v, want the profile's 7", r.InternalProfile.PageSize, err)
	}
	if r, err = resolveOptionValues(&session, Options{PageSize: cql.Some(3)}); err != nil || r.InternalProfile.PageSize != 3 {
		t.Errorf("PageSize 3: page size %d, %v, want 3", r.InternalProfile.PageSize, err)
	}
	if _, err = resolveOptionValues(&session, Options{PageSize: cql.Some(-2)}); err == nil {
		t.Error("negative PageSize accepted")
	}
}

// TestOptionTimeoutsReplace checks that a set Options.ExecutionTimeout or
// Options.PageTimeout replaces the profile's limit, longer or shorter, and
// that a set zero removes it.
func TestOptionTimeoutsReplace(t *testing.T) {
	for _, tc := range []struct {
		name            string
		profile, option time.Duration
		want            time.Duration
	}{
		{name: "OptionShorter", profile: time.Minute, option: time.Second, want: time.Second},
		{name: "OptionLonger", profile: time.Second, option: 10 * time.Minute, want: 10 * time.Minute},
		{name: "ZeroOptionRemovesLimit", profile: time.Second, option: 0, want: 0},
		{name: "ZeroProfileTakesOption", profile: 0, option: time.Second, want: time.Second},
		{name: "BothZero", profile: 0, option: 0, want: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			profile := settings.InternalDefaultProfile()
			profile.ExecutionTimeout, profile.PageTimeout = tc.profile, tc.profile
			for _, base := range []struct {
				name    string
				session *settings.Profile
				options Options
			}{
				{name: "SessionProfile", session: &profile},
				{name: "OptionsOverProfile", session: &profile, options: Options{Consistency: cql.Some(cql.ConsistencyOne)}},
			} {
				options := base.options
				options.ExecutionTimeout, options.PageTimeout = cql.Some(tc.option), cql.Some(tc.option)
				r, err := resolveOptionValues(base.session, options)
				if err != nil {
					t.Fatalf("%s: %v", base.name, err)
				}
				if r.InternalProfile.ExecutionTimeout != tc.want || r.InternalProfile.PageTimeout != tc.want {
					t.Errorf("%s: timeout %v, page timeout %v, want %v", base.name, r.InternalProfile.ExecutionTimeout, r.InternalProfile.PageTimeout, tc.want)
				}
			}
		})
	}
	// An unset option keeps the profile's limit.
	profile := settings.InternalDefaultProfile()
	profile.ExecutionTimeout, profile.PageTimeout = time.Second, 2*time.Second
	if r, err := resolveOptionValues(&profile, Options{Consistency: cql.Some(cql.ConsistencyOne)}); err != nil || r.InternalProfile.ExecutionTimeout != time.Second || r.InternalProfile.PageTimeout != 2*time.Second {
		t.Errorf("unset options changed the profile's limits: %+v, %v", r.InternalProfile, err)
	}
	for _, options := range []Options{{ExecutionTimeout: cql.Some(-time.Second)}, {PageTimeout: cql.Some(-time.Second)}} {
		if _, err := resolveOptionValues(nil, options); err == nil {
			t.Errorf("negative option %+v accepted", options)
		}
	}
}

// TestExecutionDeadline checks that the call's context deadline and the
// resolved timeout both bound an execution, and the earlier one wins.
func TestExecutionDeadline(t *testing.T) {
	for _, tc := range []struct {
		name             string
		parent, timeout  time.Duration
		want             time.Duration
		parentHasNoLimit bool
	}{
		{name: "ContextEarlier", parent: time.Minute, timeout: time.Hour, want: time.Minute},
		{name: "TimeoutEarlier", parent: time.Hour, timeout: time.Minute, want: time.Minute},
		{name: "NoTimeout", parent: time.Minute, timeout: 0, want: time.Minute},
		{name: "NoContextDeadline", timeout: time.Minute, want: time.Minute, parentHasNoLimit: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parent := context.Background()
			if !tc.parentHasNoLimit {
				var cancel context.CancelFunc
				parent, cancel = context.WithTimeout(parent, tc.parent)
				defer cancel()
			}
			start := time.Now()
			ctx, cancel := InternalExecutionContext(parent, tc.timeout)
			defer cancel()
			deadline, ok := ctx.Deadline()
			if !ok {
				t.Fatal("execution has no deadline")
			}
			if got := deadline.Sub(start); got > tc.want+time.Second || got < tc.want-time.Second {
				t.Fatalf("deadline in %v, want about %v", got, tc.want)
			}
		})
	}
}
