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

	"github.com/scylladb/gocql/v2/config"
	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/execopt"
	implSession "github.com/scylladb/gocql/v2/internal/session"
	implSettings "github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/retry"
)

func TestPublicOptionsSnapshot(t *testing.T) {
	builder := config.NewProfile().WithPageSize(11)
	payload := []byte("original")
	want := execopt.Options{
		Retry: retry.Safe{MaxAttempts: 7}, Speculation: retry.NoSpeculation{}, Keyspace: "ks",
		CustomPayload: []cql.PayloadEntry{{Key: "key", Value: cql.Nullable[cql.Bytes]{Valid: true, Value: cql.BorrowBytes(payload)}}},
		Timeout:       cql.Some(time.Second), PageTimeout: cql.Some(2 * time.Second),
		Prefetch: cql.Some(false), PageSize: 5, Now: cql.Some(time.Unix(456, 0).UTC()),
		ShardID: cql.Some[uint32](2), AnyShardFallback: cql.Some(true),
		SerialConsistency: cql.Some(cql.ConsistencySerial), Consistency: cql.Some(cql.ConsistencyOne),
		HostID:     cql.Some(cql.MustParseUUID("00112233-4455-4677-8899-aabbccddeeff")),
		Idempotent: cql.Some(true), CQLTrace: cql.Some(true), NoSessionObserver: cql.Some(false),
	}
	if got := roundTripOptions(t, want); !reflect.DeepEqual(got, want) {
		t.Fatalf("public options lost settings:\n got %+v\nwant %+v", got, want)
	}
	if _, err := compileOptions(execopt.Options{HostID: want.HostID, AnyShardFallback: cql.Some(true)}); err == nil {
		t.Fatal("AnyShardFallback without a shard ID was accepted")
	}
	if _, err := compileOptions(execopt.Options{AnyShardFallback: cql.Some(false)}); err != nil {
		t.Fatalf("a cleared AnyShardFallback without a shard ID = %v", err)
	}
	for _, level := range []cql.Consistency{cql.ConsistencyQuorum, cql.ConsistencyLocalOne, cql.Consistency(0xff)} {
		var v *cql.ValidationError
		if _, err := compileOptions(execopt.Options{SerialConsistency: cql.Some(level)}); !errors.As(err, &v) || v.Field != "SerialConsistency" {
			t.Fatalf("SerialConsistency %v = %v, want a SerialConsistency cql.ValidationError", level, err)
		}
	}
	withProfile := want
	withProfile.Profile = builder
	bound := codecTestMust(compileOptions(withProfile))
	builder.WithPageSize(99)
	payload[0] = 'X'
	got := bound.Values()
	if profileValues(got.Profile).PageSize != 11 || string(ownedBytesForTest(got.CustomPayload[0].Value.Value)) != "original" {
		t.Fatal("bound public options borrowed caller profile builder or payload")
	}
	got.Profile.WithPageSize(100)
	got.CustomPayload[0].Key = "changed"
	if again := bound.Values(); profileValues(again.Profile).PageSize != 11 || again.CustomPayload[0].Key != "key" {
		t.Fatal("Values exposed mutable bound storage")
	}
	if zero := (execopt.CompiledOptions{}).Values(); !reflect.DeepEqual(zero, execopt.Options{}) {
		t.Fatalf("zero bound options do not return zero overrides: %+v", zero)
	}
}

// TestOptionsNowAndProfile checks the validation of the fields only the
// public options can get wrong: a Now whose seconds do not fit in an int32
// and a Profile builder, whose errors name its setter.
func TestOptionsNowAndProfile(t *testing.T) {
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
	if _, err := compileOptions(execopt.Options{Profile: &config.ProfileBuilder{}}); field(err) != "Profile" {
		t.Fatalf("zero ProfileBuilder = %v, want a Profile ValidationError", err)
	}
	if _, err := compileOptions(execopt.Options{Profile: config.NewProfile().WithPageSize(-1)}); field(err) != "WithPageSize" {
		t.Fatalf("negative page size = %v, want a WithPageSize ValidationError", err)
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

func TestOptionsProfileMustBeBuilt(t *testing.T) {
	literal := config.Profile{PageSize: 1000}
	_, err := compileOptions(execopt.Options{Profile: literal.Builder()})
	if v, ok := errors.AsType[*cql.ValidationError](err); !ok || v.Field != "Profile" || !strings.Contains(err.Error(), "NewProfile") {
		t.Fatalf("compiling a Profile literal = %v, want a profile ValidationError naming NewProfile", err)
	}
	built := defaultProfile()
	built.PageSize = 1000
	compiled := codecTestMust(compileOptions(execopt.Options{Profile: built.Builder()}))
	got := execopt.CompiledOptions(compiled).Values().Profile
	if got == nil {
		t.Fatal("compiled options lost the profile")
	}
	if p := profileValues(got); p.PageSize != 1000 || !p.InternalBuilt() {
		t.Fatalf("edited driver profile = %+v", p)
	}
}

// profileValues returns the validated settings of a profile builder, so a
// test can read its values back.
func profileValues(b *config.ProfileBuilder) implSettings.Profile {
	return codecTestMust(implSettings.InternalProfileFromBuilder(b))
}

// Keep public records and their implementation counterparts synchronized as
// settings are added. Private execution hooks deliberately stay internal.
func TestPublicOptionFields(t *testing.T) {
	for _, pair := range [][2]reflect.Type{
		{reflect.TypeFor[config.Profile](), reflect.TypeFor[implSettings.Profile]()},
		{reflect.TypeFor[execopt.Options](), reflect.TypeFor[implSession.Options]()},
		{reflect.TypeFor[execopt.PrepareOptions](), reflect.TypeFor[implSession.PrepareOptions]()},
		// execopt.StreamOptions has no Options: a stream's overrides come
		// from PreparedStream.With.
	} {
		public, internal := pair[0], pair[1]
		for i := range internal.NumField() {
			f := internal.Field(i)
			if f.IsExported() {
				if _, ok := public.FieldByName(f.Name); !ok {
					t.Errorf("%s is missing %s", public, f.Name)
				}
			}
		}
		for i := range public.NumField() {
			f := public.Field(i)
			if !f.IsExported() {
				continue
			}
			if _, ok := internal.FieldByName(f.Name); !ok {
				t.Errorf("%s is missing %s", internal, f.Name)
			}
		}
	}
}

// A second option fails every call before the handle is touched, with the same
// validation error.
func TestTooManyOptions(t *testing.T) {
	ctx := context.Background()
	var p *Prepared[int32, []byte]
	var s *testSession
	var dst []byte
	two := []execopt.CompiledOptions{{}, {}}
	check := func(name string, err error) {
		t.Helper()
		if ve, ok := errors.AsType[*cql.ValidationError](err); !ok || ve.Field != "options" || ve.Err.Error() != "at most one CompiledOptions" {
			t.Errorf("%s: error %v", name, err)
		}
	}
	_, err := p.Exec(ctx, 1, two...)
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
	_, err = s.ExecBatch(ctx, nil, two...)
	check("ExecBatch", err)
	_, err = s.RunConditionalBatch[[]byte](ctx, nil, nil, two...)
	check("RunConditionalBatch", err)
	checkPrepare := func(name string, err error) {
		t.Helper()
		if ve, ok := errors.AsType[*cql.ValidationError](err); !ok || ve.Field != "options" || ve.Err.Error() != "at most one PrepareOptions" {
			t.Errorf("%s: error %v", name, err)
		}
	}
	_, err = s.Prepare(ctx, cql.Statement[int32, []byte]{}, execopt.PrepareOptions{}, execopt.PrepareOptions{})
	checkPrepare("Prepare", err)
	_, err = s.PrepareStream(ctx, cql.StreamStatement[int32, []byte]{}, execopt.PrepareOptions{}, execopt.PrepareOptions{})
	checkPrepare("PrepareStream", err)
}

// TestPreparedStreamWith checks that With on a PreparedStream view lays its
// defaults over the view's, keeping the fields the new defaults leave unset,
// and that a combination that fails is kept by later views and fails
// Worker before the handle is touched.
func TestPreparedStreamWith(t *testing.T) {
	ps := new(PreparedStream[cql.EmptyParams, cql.EmptyRow])
	a := codecTestMust(compileOptions(execopt.Options{Consistency: cql.Some(cql.ConsistencyQuorum), PageSize: 7}))
	b := codecTestMust(compileOptions(execopt.Options{Consistency: cql.Some(cql.ConsistencyOne)}))
	view := ps.With(a).With(b)
	internal := (*implSession.PreparedStream[cql.EmptyParams, cql.EmptyRow])(view)
	if err := internal.DefaultsError(); err != nil {
		t.Fatal(err)
	}
	if got := internal.Defaults().Values(); got.Consistency != cql.Some(cql.ConsistencyOne) || got.PageSize != 7 {
		t.Fatalf("With(a).With(b) defaults = %+v, want b's consistency and a's page size", got)
	}
	unpaged := codecTestMust(compileOptions(execopt.Options{PageSize: cql.Unpaged}))
	prefetch := codecTestMust(compileOptions(execopt.Options{Prefetch: cql.Some(true)}))
	bad := ps.With(unpaged).With(prefetch)
	_, err := bad.Worker()
	if _, ok := errors.AsType[*cqlerr.ExecutionError](err); !ok {
		t.Fatalf("Worker of prefetch over an unpaged stream view = %v, want an ExecutionError", err)
	}
	if _, ok := errors.AsType[*cqlerr.UnsupportedSettingError](err); !ok {
		t.Fatalf("Worker of prefetch over an unpaged stream view = %v, want an UnsupportedSettingError", err)
	}
	if _, again := bad.With(b).Worker(); !errors.Is(again, err) {
		t.Fatalf("With on a broken stream view dropped its error: %v", again)
	}
}
