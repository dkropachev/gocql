// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql

import (
	"context"
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/execopt"
	implSession "github.com/scylladb/gocql/v2/internal/session"
	implSettings "github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/retry"
	"github.com/scylladb/gocql/v2/routing"
)

// snapshotRouting is an application routing policy, which compiling options
// keeps as it is.
type snapshotRouting struct{ name string }

func (snapshotRouting) Pick(routing.Info, *metadata.Snapshot) (metadata.Route, bool) {
	return metadata.Route{}, false
}

func (snapshotRouting) Fallback(routing.Info, *metadata.Snapshot) routing.Plan { return nil }

func TestPublicOptionsSnapshot(t *testing.T) {
	payload := []byte("original")
	want := execopt.Options{
		RetryPolicy: retry.Safe{MaxAttempts: 7}, SpeculationPolicy: retry.NoSpeculation{},
		RoutingPolicy:    snapshotRouting{"own"},
		CustomPayload:    []cql.PayloadEntry{{Key: "key", Value: payload}},
		ExecutionTimeout: cql.Some(time.Second), PageTimeout: cql.Some(2 * time.Second),
		Prefetch: cql.Some(false), PageSize: 5, Now: cql.Some(time.Unix(456, 0).UTC()),
		SerialConsistency: cql.Some(cql.ConsistencySerial), Consistency: cql.Some(cql.ConsistencyOne),
		Target: cql.Some(metadata.Target{
			HostID:  cql.MustParseUUID("00112233-4455-4677-8899-aabbccddeeff"),
			ShardID: cql.Some[uint32](2), AnyShardFallback: true,
		}),
		Idempotent: cql.Some(true), CQLTrace: cql.Some(true), SessionHooks: cql.Some(false),
	}
	if got := roundTripOptions(t, want); !reflect.DeepEqual(got, want) {
		t.Fatalf("public options lost settings:\n got %+v\nwant %+v", got, want)
	}
	if _, err := compileOptions(execopt.Options{Target: cql.Some(metadata.Target{HostID: want.Target.Value.HostID, AnyShardFallback: true})}); err == nil {
		t.Fatal("AnyShardFallback without a shard ID was accepted")
	}
	if _, err := compileOptions(execopt.Options{Target: cql.Some(metadata.Target{ShardID: cql.Some[uint32](1)})}); err == nil {
		t.Fatal("a Target without a host ID was accepted")
	}
	for _, level := range []cql.Consistency{cql.ConsistencyQuorum, cql.ConsistencyLocalOne, cql.Consistency(0xff)} {
		var v *cql.ValidationError
		if _, err := compileOptions(execopt.Options{SerialConsistency: cql.Some(level)}); !errors.As(err, &v) || v.Field != "SerialConsistency" {
			t.Fatalf("SerialConsistency %v = %v, want a SerialConsistency cql.ValidationError", level, err)
		}
	}
	if _, err := compileOptions(execopt.Options{RoutingPolicy: routing.NewPolicy(routing.Options{Remote: routing.RemoteOptions{MaxHostsPerDC: -1}})}); err == nil {
		t.Fatal("a routing policy with invalid options was accepted")
	}
	if _, err := compileOptions(execopt.Options{RoutingPolicy: routing.FilterHosts(routing.NewPolicy(routing.Options{}), nil)}); err == nil {
		t.Fatal("FilterHosts with a nil keep was accepted")
	}
	sampled := 0
	withSampler := want
	withSampler.CQLTraceSampler = func(context.Context, routing.Info) bool { sampled++; return true }
	bound := codecTestMust(compileOptions(withSampler))
	payload[0] = 'X'
	got := bound.Values()
	if string(got.CustomPayload[0].Value) != "original" {
		t.Fatal("bound public options borrowed the caller's payload")
	}
	if got.CQLTraceSampler == nil || !got.CQLTraceSampler(context.Background(), routing.Info{}) || sampled != 1 {
		t.Fatal("bound public options lost the CQL trace sampler")
	}
	got.CustomPayload[0].Key = "changed"
	if again := bound.Values(); again.CustomPayload[0].Key != "key" {
		t.Fatal("Values exposed mutable bound storage")
	}
	if zero := (execopt.CompiledOptions{}).Values(); !reflect.DeepEqual(zero, execopt.Options{}) {
		t.Fatalf("zero bound options do not return zero overrides: %+v", zero)
	}
}

// TestOptionsNow checks the validation of the field only the public options
// can get wrong: a Now whose seconds do not fit in an int32.
func TestOptionsNow(t *testing.T) {
	field := func(err error) string {
		if v, ok := errors.AsType[*cql.ValidationError](err); ok {
			return v.Field
		}
		return ""
	}
	for _, now := range []time.Time{time.Unix(math.MaxInt32+1, 0), time.Unix(math.MinInt32-1, 0)} {
		if _, err := compileOptions(execopt.Options{Now: cql.Some(now)}); field(err) != "Now" {
			t.Fatalf("Now %v = %v, want a Now ValidationError", now, err)
		}
	}
	got := codecTestMust(compileOptions(execopt.Options{Now: cql.Some(time.Unix(1234, 999))}))
	if seconds := implSession.CompiledOptions(got).Values().Now; !seconds.Set || seconds.Value != 1234 {
		t.Fatalf("Now is sent as %+v, want 1234 seconds", seconds)
	}
}

// compileOptions compiles o without a session, as tests that need no
// session's dialect checks do.
func compileOptions(o execopt.Options) (execopt.CompiledOptions, error) {
	values, err := internalOptions(o)
	if err != nil {
		return execopt.CompiledOptions{}, err
	}
	c, err := implSession.NewCompiledOptions(nil, values)
	return execopt.CompiledOptions(c), err
}

// roundTripOptions converts o to the internal options, compiles them and
// reads them back through execopt.CompiledOptions.Values.
func roundTripOptions(t *testing.T, o execopt.Options) execopt.Options {
	t.Helper()
	compiled, err := compileOptions(o)
	if err != nil {
		t.Fatal(err)
	}
	return execopt.CompiledOptions(compiled).Values()
}

// Keep public records and their implementation counterparts synchronized as
// settings are added. Private execution hooks deliberately stay internal.
func TestPublicOptionFields(t *testing.T) {
	// Every execution default is a field of execopt.Options, which
	// config.Builder.WithDefaults takes and Session.Defaults returns.
	// The engine names the policies Routing, Retry and Speculation; the
	// public fields are RoutingPolicy, RetryPolicy and SpeculationPolicy,
	// since every other public Routing is a routing.Info, and Retry and
	// Speculation name the hook and the per-attempt value types.
	publicName := func(name string) string {
		switch name {
		case "Routing", "Retry", "Speculation":
			return name + "Policy"
		}
		return name
	}
	internalName := func(name string) string {
		switch name {
		case "RoutingPolicy", "RetryPolicy", "SpeculationPolicy":
			return strings.TrimSuffix(name, "Policy")
		}
		return name
	}
	options, internalProfile := reflect.TypeFor[execopt.Options](), reflect.TypeFor[implSettings.Profile]()
	for i := range internalProfile.NumField() {
		if f := internalProfile.Field(i); f.IsExported() {
			if _, ok := options.FieldByName(publicName(f.Name)); !ok {
				t.Errorf("%s has no field %s", options, f.Name)
			}
		}
	}
	for _, pair := range [][2]reflect.Type{
		{reflect.TypeFor[execopt.Options](), reflect.TypeFor[implSession.Options]()},
		// execopt.StreamOptions has no Options: a stream's overrides come
		// from PreparedStream.With.
	} {
		public, internal := pair[0], pair[1]
		for i := range internal.NumField() {
			f := internal.Field(i)
			if f.IsExported() {
				if _, ok := public.FieldByName(publicName(f.Name)); !ok {
					t.Errorf("%s is missing %s", public, f.Name)
				}
			}
		}
		for i := range public.NumField() {
			f := public.Field(i)
			if !f.IsExported() {
				continue
			}
			if _, ok := internal.FieldByName(internalName(f.Name)); !ok {
				t.Errorf("%s is missing %s", internal, f.Name)
			}
		}
	}
}

// A second option fails every call before the handle is touched, with the same
// validation error: inside a not-executed ExecutionError for the calls that
// execute, bare for Routing, which sends nothing.
func TestTooManyOptions(t *testing.T) {
	ctx := context.Background()
	var p *Prepared[int32, []byte]
	var dst []byte
	two := []execopt.CompiledOptions{{}, {}}
	check := func(name string, err error) {
		t.Helper()
		if ve, ok := errors.AsType[*cql.ValidationError](err); !ok || ve.Field != "options" || ve.Err.Error() != "at most one CompiledOptions" {
			t.Errorf("%s: error %v", name, err)
		}
		if _, ok := errors.AsType[*cqlerr.ExecutionError](err); !ok || cqlerr.ExecutionStatusOf(err) != cqlerr.NotExecuted {
			t.Errorf("%s: %v is not a not-executed ExecutionError (status %v)", name, err, cqlerr.ExecutionStatusOf(err))
		}
	}
	_, err := p.Routing(1, two...)
	if ve, ok := errors.AsType[*cql.ValidationError](err); !ok || ve.Field != "options" {
		t.Errorf("Routing: error %v", err)
	}
	if _, ok := errors.AsType[*cqlerr.ExecutionError](err); ok {
		t.Errorf("Routing sends nothing, but returned an ExecutionError: %v", err)
	}
	var s *Session
	_, err = s.UnpreparedExec(ctx, cql.Write("INSERT", cql.NoParams), cql.NoParams, two...)
	check("UnpreparedExec", err)
	_, err = s.UnpreparedCommand(ctx, "x", two...)
	check("UnpreparedCommand", err)
	_, _, err = s.UnpreparedOne(ctx, cql.Statement[cql.EmptyParams, []byte]{CQL: "SELECT", Params: cql.NoParams, Rows: cql.OneColumn(cql.ByteSliceCodec)}, cql.NoParams, &dst, two...)
	check("UnpreparedOne", err)
	_, _, err = s.UnpreparedApply(ctx, cql.Statement[cql.EmptyParams, []byte]{CQL: "UPDATE", Params: cql.NoParams, Rows: cql.OneColumn(cql.ByteSliceCodec)}, cql.NoParams, two...)
	check("UnpreparedApply", err)
	_, err = s.UnpreparedEach(ctx, cql.Statement[cql.EmptyParams, []byte]{CQL: "SELECT", Params: cql.NoParams, Rows: cql.OneColumn(cql.ByteSliceCodec)}, cql.NoParams, &dst, func(*[]byte) error { return nil }, two...)
	check("UnpreparedEach", err)
	for _, err := range s.UnpreparedAll(ctx, cql.Statement[cql.EmptyParams, []byte]{CQL: "SELECT", Params: cql.NoParams, Rows: cql.OneColumn(cql.ByteSliceCodec)}, cql.NoParams, &dst, two...) {
		check("UnpreparedAll", err)
	}
	_, _, err = p.Apply(ctx, 1, two...)
	check("Apply", err)
	_, err = p.Exec(ctx, 1, two...)
	check("Exec", err)
	_, _, err = p.One(ctx, 1, &dst, two...)
	check("One", err)
	_, err = p.Each(ctx, 1, &dst, func(*[]byte) error { return nil }, two...)
	check("Each", err)
	yields := 0
	for row, err := range p.All(ctx, 1, &dst, two...) {
		yields++
		if row != nil {
			t.Error("All yielded a row")
		}
		check("All", err)
	}
	if yields != 1 {
		t.Errorf("All: %d yields, want 1", yields)
	}
	_, err = p.Run(ctx, 1, two...)
	check("Run", err)
	_, err = p.RunPage(ctx, 1, cql.PageState{}, 0, two...)
	check("RunPage", err)
	for _, size := range []int{-1, cql.Unpaged + 1} {
		_, err = p.RunPage(ctx, 1, cql.PageState{}, size)
		if !isValidationField(err, "pageSize") || cqlerr.ExecutionStatusOf(err) != cqlerr.NotExecuted {
			t.Errorf("RunPage with page size %d: %v (status %v), want a not-executed pageSize ValidationError", size, err, cqlerr.ExecutionStatusOf(err))
		}
		var w *Worker[int32, []byte]
		_, err = w.RunPage(ctx, 1, cql.PageState{}, size)
		if !isValidationField(err, "pageSize") || cqlerr.ExecutionStatusOf(err) != cqlerr.NotExecuted {
			t.Errorf("Worker.RunPage with page size %d: %v (status %v), want a not-executed pageSize ValidationError", size, err, cqlerr.ExecutionStatusOf(err))
		}
	}
	var batch *Batch
	_, err = batch.Exec(ctx, two...)
	check("Batch.Exec", err)
	_, _, err = batch.Apply(ctx, two...)
	check("Batch.Apply", err)
	_, err = batch.RunConditional[[]byte](ctx, nil, two...)
	check("Batch.RunConditional", err)
}

// TestPreparedStreamWith checks that With on a PreparedStream view lays its
// defaults over the view's, keeping the fields the new defaults leave unset,
// and that defaults With cannot compile are kept by later views and fail
// Worker before the handle is touched.
func TestPreparedStreamWith(t *testing.T) {
	ps := new(PreparedStream[cql.EmptyParams, cql.EmptyRow])
	a := execopt.Options{Consistency: cql.Some(cql.ConsistencyQuorum), PageSize: 7}
	b := execopt.Options{Consistency: cql.Some(cql.ConsistencyOne)}
	view := ps.With(a).With(b)
	internal := (*implSession.PreparedStream[cql.EmptyParams, cql.EmptyRow])(view)
	if err := internal.DefaultsError(); err != nil {
		t.Fatal(err)
	}
	if got := internal.Defaults().Values(); got.Consistency != cql.Some(cql.ConsistencyOne) || got.PageSize != 7 {
		t.Fatalf("With(a).With(b) defaults = %+v, want b's consistency and a's page size", got)
	}
	bad := ps.With(a).With(execopt.Options{PageSize: -1})
	_, err := bad.Worker()
	// Worker sends nothing: the view's error is the bare ValidationError
	// Err returns, not an ExecutionError around it.
	if _, ok := errors.AsType[*cqlerr.ExecutionError](err); ok {
		t.Fatalf("Worker of a stream view with a negative page size = %v, want no ExecutionError", err)
	}
	if !errors.Is(bad.Err(), err) || ps.Err() != nil || view.Err() != nil {
		t.Fatalf("Err of the stream views = %v, %v, %v, want nil, nil, %v", ps.Err(), view.Err(), bad.Err(), err)
	}
	if !isValidationField(err, "PageSize") {
		t.Fatalf("Worker of a stream view with a negative page size = %v, want a ValidationError of PageSize", err)
	}
	if _, again := bad.With(b).Worker(); !errors.Is(again, err) {
		t.Fatalf("With on a broken stream view dropped its error: %v", again)
	}
}
