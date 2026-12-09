// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/observe"
	"github.com/scylladb/gocql/v2/retry"
	"github.com/scylladb/gocql/v2/routing"
)

// TestLayeredOptionsSpeculationWithTrace lays call options that ask for a
// CQL trace over view defaults that speculate: the result does both, keeps
// the view's consistency and takes the call's timeout.
func TestLayeredOptionsSpeculationWithTrace(t *testing.T) {
	speculation := constantSpeculation{delay: time.Millisecond}
	view := testOptions(Options{Speculation: speculation, Consistency: cql.Some(cql.ConsistencyQuorum), ExecutionTimeout: cql.Some(time.Second)})
	call := testOptions(Options{CQLTrace: cql.Some(true), ExecutionTimeout: cql.Some(time.Minute)})
	layered, err := layerOptions(view, call)
	if err != nil {
		t.Fatal(err)
	}
	resolved, err := resolveOptionValues(nil, layered.Values())
	if err != nil {
		t.Fatal(err)
	}
	if resolved.InternalProfile.Speculation != speculation || !resolved.InternalOptions.CQLTrace.Value {
		t.Fatalf("layered options speculate with %v and trace %v, want both", resolved.InternalProfile.Speculation, resolved.InternalOptions.CQLTrace)
	}
	if resolved.InternalProfile.Consistency != cql.ConsistencyQuorum || resolved.InternalProfile.ExecutionTimeout != time.Minute {
		t.Fatalf("layered options resolve to %v and %v, want QUORUM and the call's minute", resolved.InternalProfile.Consistency, resolved.InternalProfile.ExecutionTimeout)
	}
	// The call disables the view's speculation.
	off, err := layerOptions(view, testOptions(Options{Speculation: retry.NoSpeculation{}}))
	if err != nil {
		t.Fatal(err)
	}
	if resolved, _ := resolveOptionValues(nil, off.Values()); resolved.InternalProfile.Speculation != nil {
		t.Fatalf("NoSpeculation over a speculating view resolves to %v", resolved.InternalProfile.Speculation)
	}
}

// TestLayeredOptionsCache checks the cache a view keeps of call options laid
// over its defaults: the same options again return the cached result without
// allocating, one set of options shared by two views stays cached on both,
// so alternating between them allocates nothing, and a zero side returns the
// other.
func TestLayeredOptionsCache(t *testing.T) {
	view := testOptions(Options{Consistency: cql.Some(cql.ConsistencyQuorum)})
	other := testOptions(Options{Consistency: cql.Some(cql.ConsistencyTwo)})
	call := testOptions(Options{PageSize: cql.Some(3)})
	var viewCache, otherCache layerCache
	first, err := viewCache.layered(view, call)
	if err != nil {
		t.Fatal(err)
	}
	if again, _ := viewCache.layered(view, call); again.p != first.p {
		t.Fatal("the same options over the same view compiled again")
	}
	second, _ := otherCache.layered(other, call)
	if second.p == first.p || second.Values().Consistency.Value != cql.ConsistencyTwo || second.Values().PageSize != cql.Some(3) {
		t.Fatalf("options over another view = %+v", second.Values())
	}
	if allocs := testing.AllocsPerRun(100, func() {
		_, _ = viewCache.layered(view, call)
		_, _ = otherCache.layered(other, call)
	}); allocs != 0 {
		t.Fatalf("alternating one set of options between two views allocated %v times", allocs)
	}
	if again, _ := viewCache.layered(view, call); again.p != first.p {
		t.Fatal("using the options on another view evicted them from the first")
	}
	// More distinct options than slots evict the oldest, without growing.
	for i := range layerSlots {
		_, _ = viewCache.layered(view, testOptions(Options{PageSize: cql.Some(10 + i)}))
	}
	if again, _ := viewCache.layered(view, call); again.p == first.p {
		t.Fatal("the cache kept more options than it has slots")
	}
	if got, _ := layerOptions(CompiledOptions{}, call); got.p != call.p {
		t.Fatal("options over zero defaults are not the options themselves")
	}
	if got, _ := layerOptions(view, CompiledOptions{}); got.p != view.p {
		t.Fatal("zero options over defaults are not the defaults themselves")
	}
	// Prefetch over an unpaged view is ignored, since an unpaged result has
	// no next page.
	unpaged := testOptions(Options{PageSize: cql.Some(cql.Unpaged)})
	prefetch := testOptions(Options{Prefetch: cql.Some(1)})
	var unpagedCache layerCache
	if _, err := unpagedCache.layered(unpaged, prefetch); err != nil {
		t.Fatalf("prefetch over an unpaged view: %v", err)
	}
	// A combination that fails, options of two sessions, is cached too, and
	// fails before sending.
	own, foreign := foreignOptions(t, Options{PageSize: cql.Some(5)}, Options{Prefetch: cql.Some(1)})
	var foreignCache layerCache
	_, err = foreignCache.layered(own, foreign)
	if !hasErrorType[*ExecutionError](err) || !isOptionsValidation(err) {
		t.Fatalf("another session's options over a view = %v, want an ExecutionError around a ValidationError of options", err)
	}
	if _, again := foreignCache.layered(own, foreign); !errors.Is(again, err) {
		t.Fatalf("the failed combination was not cached: %v", again)
	}
}

// foreignOptions compiles own and other for two different sessions.
func foreignOptions(t *testing.T, own, other Options) (CompiledOptions, CompiledOptions) {
	t.Helper()
	s1, _, _ := runtimeTestSession(t, 0)
	s2, _, _ := runtimeTestSession(t, 0)
	a, err := NewCompiledOptions(s1, own)
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewCompiledOptions(s2, other)
	if err != nil {
		t.Fatal(err)
	}
	return a, b
}

// TestOverlayOptionFlags checks that a call can clear the flags a view sets.
func TestOverlayOptionFlags(t *testing.T) {
	base := Options{CQLTrace: cql.Some(true), SessionHooks: cql.Some(false)}
	out := overlayOptions(base, Options{CQLTrace: cql.Some(false), SessionHooks: cql.Some(true)})
	if out.CQLTrace.Value || !out.SessionHooks.Value {
		t.Fatalf("a call did not clear the view's flags: %+v", out)
	}
	if kept := overlayOptions(base, Options{}); !kept.CQLTrace.Value || kept.SessionHooks != cql.Some(false) {
		t.Fatalf("unset flags did not keep the view's: %+v", kept)
	}
}

// TestOverlayOptions checks overlayOptions field by field: each field over
// sets wins, unset fields keep base's, flags add up, observers join and a
// Target replaces the base's as a unit.
func TestOverlayOptions(t *testing.T) {
	hostA, hostB := cql.UUID{1}, cql.UUID{2}
	base := Options{
		PageSize: cql.Some(10), Consistency: cql.Some(cql.ConsistencyQuorum), SerialConsistency: cql.Some(cql.ConsistencyLocalSerial),
		Target:   cql.Some(metadata.Target{HostID: hostA, ShardID: cql.Some(uint32(1)), AnyShardFallback: true}),
		CQLTrace: cql.Some(true), Idempotent: cql.Some(true), CustomPayload: []cql.PayloadEntry{{Key: "a"}},
	}
	out := overlayOptions(base, Options{Consistency: cql.Some(cql.ConsistencyOne), Target: cql.Some(metadata.Target{HostID: hostB})})
	if out.Consistency.Value != cql.ConsistencyOne || out.PageSize != cql.Some(10) || out.SerialConsistency != cql.Some(cql.ConsistencyLocalSerial) {
		t.Fatalf("overlay = %+v", out)
	}
	if out.Target != cql.Some(metadata.Target{HostID: hostB}) {
		t.Fatalf("a host pin kept the base's shard: %+v", out)
	}
	if !out.CQLTrace.Value || !out.Idempotent.Value || len(out.CustomPayload) != 1 {
		t.Fatalf("overlay lost base fields: %+v", out)
	}
	var calls []string
	hooks := func(name string) observe.Hooks {
		return observe.Hooks{Attempt: func(context.Context, routing.AttemptStart) context.Context {
			calls = append(calls, name)
			return nil
		}}
	}
	joined := overlayOptions(Options{Hooks: hooks("view")}, Options{Hooks: hooks("call")})
	joined.Hooks.Attempt(t.Context(), routing.AttemptStart{})
	if len(calls) != 2 || calls[0] != "view" || calls[1] != "call" {
		t.Fatalf("joined observers ran %v, want view then call", calls)
	}
}
