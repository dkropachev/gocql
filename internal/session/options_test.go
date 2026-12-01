// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	frm "github.com/scylladb/gocql/v2/internal/frame"
	"github.com/scylladb/gocql/v2/internal/model"
	"github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/internal/transport"
	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/retry"
)

func TestOptions(t *testing.T) {
	t.Run("RetryOverride", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			policy   retry.Policy
			attempts int32
		}{
			{"Inherit", nil, 2},
			{"Never", retry.NeverRetry{}, 1},
		} {
			t.Run(tc.name, func(t *testing.T) {
				s, _, peers := runtimeTestSession(t, 2)
				profile := settings.InternalDefaultProfile()
				profile.Retry = retry.Safe{MaxAttempts: 2}
				InternalRuntimeFor(s).InternalSetProfile(&profile)
				var attempts atomic.Int32
				var serve pinServe
				serve.start(t, peers, func(_ int, _ string, stream int) []byte {
					if attempts.Add(1) == 1 {
						return errorResponse(t, stream, cqlerr.CodeOverloaded, nil)
					}
					return typedTestResponse(t, 4, stream, runtimeRowsBody(nil, "value"))
				})
				q := pinTestQuery(t, s, testOptions(Options{Retry: tc.policy}))
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				var dst []byte
				found, _, err := q.One(ctx, cql.NoParams, &dst)
				if tc.attempts == 1 {
					if err == nil || cqlerr.KindOf(err) != cqlerr.KindOverloaded {
						t.Fatalf("Never lost the original failure: %v", err)
					}
				} else if err != nil || !found || string(dst) != "value" {
					t.Fatalf("inherited retry failed: found %t, row %q, error %v", found, dst, err)
				}
				if got := attempts.Load(); got != tc.attempts {
					t.Fatalf("attempts = %d, want %d", got, tc.attempts)
				}
			})
		}
	})

	t.Run("CompileOptions", func(t *testing.T) {
		t.Run("KeepsEmptyOnSessionDefault", func(t *testing.T) {
			s, _ := attachmentSession()
			zero, err := InternalCompileOptions(s, Options{})
			if err != nil || zero.p != nil {
				t.Fatalf("empty values bound to %+v, %v; want the zero CompiledOptions", zero.p, err)
			}
			set, err := InternalCompileOptions(s, Options{Idempotent: cql.Some(true)})
			if err != nil || set.p == nil || set.p.rt == nil {
				t.Fatalf("values not bound to the session: %+v, %v", set.p, err)
			}
			if _, err := InternalCompileOptions(nil, Options{Idempotent: cql.Some(true)}); err == nil {
				t.Fatal("values bound without a session")
			}
		})
	})

	t.Run("NewOptions", func(t *testing.T) {
		t.Run("FreezesValues", func(t *testing.T) {
			payload := []byte("value")
			values := Options{PageSize: 10, CustomPayload: []cql.PayloadEntry{{Key: "k", Value: payload}}}
			o, err := NewCompiledOptions(nil, values)
			if err != nil {
				t.Fatal(err)
			}
			payload[0] = 'X'
			values.CustomPayload[0].Key = "changed"
			got := o.Values()
			if got.PageSize != 10 || got.CustomPayload[0].Key != "k" || string(got.CustomPayload[0].Value) != "value" {
				t.Fatalf("frozen options changed: page size %d, payload %q=%q", got.PageSize, got.CustomPayload[0].Key, got.CustomPayload[0].Value)
			}
			got.PageSize = 30
			got.CustomPayload[0].Key = "other"
			if again := o.Values(); again.PageSize != 10 || again.CustomPayload[0].Key != "k" {
				t.Fatal("Values exposed frozen storage")
			}
		})

		t.Run("RejectsInvalidValues", func(t *testing.T) {
			// Each error's Field is the execopt.Options field's Go name.
			invalid := map[string]Options{
				"Consistency":       {Consistency: cql.Option[cql.Consistency]{Set: true, Value: cql.Consistency(0xff)}},
				"SerialConsistency": {SerialConsistency: cql.Some(cql.ConsistencyQuorum)},
				"ExecutionTimeout":  {ExecutionTimeout: cql.Option[time.Duration]{Set: true, Value: -1}},
				"PageTimeout":       {PageTimeout: cql.Option[time.Duration]{Set: true, Value: -1}},
				"PageSize":          {PageSize: -1},
				"Prefetch":          {Prefetch: cql.Option[int]{Set: true, Value: 2}},
				"Target":            {Target: cql.Some(metadata.Target{ShardID: cql.Some[uint32](1)})},
				"CustomPayload":     {CustomPayload: []cql.PayloadEntry{{Key: "k"}, {Key: "k"}}},
			}
			for field, values := range invalid {
				_, err := NewCompiledOptions(nil, values)
				if v, ok := errors.AsType[*cql.ValidationError](err); !ok || v.Field != field {
					t.Errorf("%s: NewCompiledOptions = %v, want a cql.ValidationError for %s", field, err, field)
				}
			}
			fallback := Options{Target: cql.Some(metadata.Target{HostID: cql.UUID{1}, AnyShardFallback: true})}
			if _, err := NewCompiledOptions(nil, fallback); err == nil {
				t.Error("AnyShardFallback without a shard accepted")
			}
			if _, err := NewCompiledOptions(nil, Options{PageSize: cql.Unpaged}); err != nil {
				t.Errorf("cql.Unpaged rejected: %v", err)
			}
		})

		t.Run("SerialConsistencyOverrides", func(t *testing.T) {
			for _, want := range []cql.Consistency{cql.ConsistencySerial, cql.ConsistencyLocalSerial} {
				set, err := resolveOptionValues(nil, Options{SerialConsistency: cql.Some(want)})
				if err != nil {
					t.Fatal(err)
				}
				if !set.InternalProfile.SerialConsistency.Set || set.InternalProfile.SerialConsistency.Value != want {
					t.Fatalf("SerialConsistency = %+v, want %v", set.InternalProfile.SerialConsistency, want)
				}
			}
			inherited, err := resolveOptionValues(nil, Options{})
			if err != nil {
				t.Fatal(err)
			}
			if inherited.InternalProfile.SerialConsistency != settings.InternalDefaultProfile().SerialConsistency {
				t.Fatalf("SerialConsistency = %+v, want the profile's", inherited.InternalProfile.SerialConsistency)
			}
		})
	})

	t.Run("Resolve", func(t *testing.T) {
		t.Run("BoundSession", func(t *testing.T) {
			s, rt := attachmentSession()
			sessionProfile := settings.InternalDefaultProfile()
			sessionProfile.PageSize = 7
			rt.InternalSetProfile(&sessionProfile)
			var scratch InternalResolvedOptions

			var zero CompiledOptions
			if r := zero.resolve(rt, &scratch); r != &rt.defaultOptions || r.InternalProfile.PageSize != 7 {
				t.Fatal("zero options do not use the session default", r.InternalProfile.PageSize)
			}

			overrides := Options{Consistency: cql.Option[cql.Consistency]{Set: true, Value: cql.ConsistencyOne}}
			bound, err := NewCompiledOptions(s, overrides)
			if err != nil {
				t.Fatal(err)
			}
			r := bound.resolve(rt, &scratch)
			if r != &bound.p.resolved || r.InternalProfile.PageSize != 7 || r.InternalProfile.Consistency != cql.ConsistencyOne {
				t.Fatal("options not resolved for their session at creation", r.InternalProfile)
			}

			// On another session, bound options are resolved again for that
			// session: its defaults apply, not those of the binding session.
			_, other := attachmentSession()
			otherProfile := settings.InternalDefaultProfile()
			otherProfile.PageSize = 11
			other.InternalSetProfile(&otherProfile)
			scratch = InternalResolvedOptions{}
			if r := bound.resolve(other, &scratch); r != &scratch || r.InternalProfile.PageSize != 11 || r.InternalProfile.Consistency != cql.ConsistencyOne {
				t.Fatal("bound options not resolved for another session", r.InternalProfile)
			}
			if r := bound.resolveFixed(other); r == &bound.p.resolved || r.InternalProfile.PageSize != 11 || r.templates == nil {
				t.Fatal("bound options not fixed for another session", r.InternalProfile)
			}
			unbound := testOptions(overrides)
			scratch = InternalResolvedOptions{}
			if r := unbound.resolve(rt, &scratch); r != &scratch || r.InternalProfile.PageSize != 7 {
				t.Fatal("options without a session not resolved for this one", r.InternalProfile)
			}
		})
	})

	t.Run("Templates", func(t *testing.T) {
		t.Run("EncodedAtResolution", func(t *testing.T) {
			own := settings.InternalDefaultProfile()
			own.PageSize = 10
			o := testOptions(withProfile(Options{}, &own))
			resolved := o.p.resolved
			if resolved.templates == nil {
				t.Fatal("options resolved without templates")
			}
			for version := byte(4); version <= 5; version++ {
				for _, ts := range []bool{false, true} {
					w := &model.AttemptRequest{PageSize: 10, DefaultTimestamp: ts, SerialConsistency: own.SerialConsistency.Value}
					want := &resolved.templates[version-4][0]
					if ts {
						want = &resolved.templates[version-4][1]
					}
					if got := paramsTemplate(&resolved, w, version); got == nil || got != want {
						t.Fatalf("v%d timestamp %v: template not the resolved one", version, ts)
					}
				}
			}
			// A v5 EXECUTE sends no keyspace, so it takes the keyspace-less template
			// whatever keyspace its statement was prepared in.
			for _, ts := range []bool{false, true} {
				w := &model.AttemptRequest{PageSize: 10, DefaultTimestamp: ts, SerialConsistency: own.SerialConsistency.Value, Keyspace: "prepared_ks"}
				setPrepared(w, &InternalHostPrepared{InternalId: []byte{1}}, &transport.Conn{})
				if w.Keyspace != "" {
					t.Fatal("EXECUTE kept the keyspace")
				}
				want := &resolved.templates[2][0]
				if ts {
					want = &resolved.templates[2][1]
				}
				got := paramsTemplate(&resolved, w, 5)
				if got == nil || got != want || got.Flags&frm.FlagWithKeyspace != 0 {
					t.Fatalf("EXECUTE timestamp %v: not the keyspace-less resolved template", ts)
				}
			}
			// Another keyspace, an unpaged request and protocol v3 fall back.
			if got := paramsTemplate(&resolved, &model.AttemptRequest{PageSize: 10, SerialConsistency: own.SerialConsistency.Value, Keyspace: "other"}, 5); got == &resolved.templates[1][0] {
				t.Fatal("template used for another keyspace")
			}
			if got := paramsTemplate(&resolved, &model.AttemptRequest{}, 4); got == &resolved.templates[0][0] {
				t.Fatal("template used for an unpaged request")
			}
			if resolved.templates.find(&model.AttemptRequest{PageSize: 10, SerialConsistency: own.SerialConsistency.Value}, 3) != nil {
				t.Fatal("template found for protocol v3")
			}
		})

		// Requests the resolved options have no template for encode field by field:
		// a batch, and options resolved for one execution.
		t.Run("ParamsFallbacks", func(t *testing.T) {
			_, rt := attachmentSession()
			profile := &rt.defaultOptions.InternalProfile
			w := &model.AttemptRequest{PageSize: int(profile.PageSize), SerialConsistency: profile.SerialConsistency.Value}
			if paramsTemplate(&rt.defaultOptions, w, 4) == nil {
				t.Fatal("no template for the session's default options")
			}
			w.Batch = &model.TypedBatchRequest{}
			if paramsTemplate(&rt.defaultOptions, w, 4) != nil {
				t.Fatal("a batch took a template")
			}
			var scratch InternalResolvedOptions
			if paramsTemplate(&scratch, &model.AttemptRequest{}, 4) != nil {
				t.Fatal("options resolved for one execution took a template")
			}
		})
	})
}
