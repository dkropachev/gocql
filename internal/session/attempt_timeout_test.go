// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	implEndpoint "github.com/scylladb/gocql/v2/internal/endpoint"
	"github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/retry"
)

// TestAttemptTimeoutRetries checks that an attempt whose host does not
// answer within AttemptTimeout fails with ErrTimeoutNoResponse and goes to
// the retry policy, which moves an idempotent statement to the next host,
// on the direct path and the general one; without a retry the execution
// fails with that error, well before its PageTimeout.
func TestAttemptTimeoutRetries(t *testing.T) {
	for _, general := range []bool{false, true} {
		for _, retries := range []bool{true, false} {
			s, conns, peers := runtimeTestSession(t, 2)
			go func() {
				// The first host reads the request and never answers.
				_ = typedTestReadRequest(t, conns[0], peers[0])
			}()
			go func() {
				stream, ok := serverRead(peers[1])
				if !ok {
					return
				}
				_, _ = peers[1].Write(typedTestResponse(t, 4, stream, runtimeRowsBody(nil, "row")))
			}()
			routes := &runtimePolicy{}
			for _, c := range conns {
				routes.targets = append(routes.targets, metadata.Target{HostID: implEndpoint.InternalHostInfoHostUUID(c.InternalHost)})
			}
			profile := settings.InternalDefaultProfile()
			profile.Routing = routes
			profile.Retry = retry.Safe{}
			if !retries {
				profile.Retry = retry.NeverRetry{}
			}
			if general {
				profile.Speculation = neverSpeculate{}
			}
			options := withProfile(Options{Idempotent: cql.Some(true), AttemptTimeout: cql.Some(time.Second), PageTimeout: cql.Some(25 * time.Second)}, new(profile))
			bound := runtimeQuery(t)
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			started := time.Now()
			page, err := RunPage(ctx, s, bound, cql.PageState{}, 0, testOptions(options))
			elapsed := time.Since(started)
			if page != nil {
				page.Close()
			}
			cancel()
			bound.Close()
			s.Close()
			if retries {
				if err != nil {
					t.Fatalf("general %t: RunPage = %v, want the second host's page", general, err)
				}
				continue
			}
			if !errors.Is(err, cqlerr.ErrTimeoutNoResponse) || cqlerr.KindOf(err) != cqlerr.KindTimeout {
				t.Fatalf("general %t: RunPage = %v (kind %v), want ErrTimeoutNoResponse", general, err, cqlerr.KindOf(err))
			}
			if got := cqlerr.ExecutionStatusOf(err); got != cqlerr.MaybeExecuted {
				t.Errorf("general %t: ExecutionStatusOf = %v, want MaybeExecuted", general, got)
			}
			if elapsed > 20*time.Second {
				t.Errorf("general %t: the attempt took %v; AttemptTimeout did not end it", general, elapsed)
			}
		}
	}
}

// TestAttemptTimeoutOption checks that AttemptTimeout resolves and overlays
// as the other timeouts do, and that a negative one is rejected.
func TestAttemptTimeoutOption(t *testing.T) {
	resolved, err := resolveOptionValues(nil, Options{AttemptTimeout: cql.Some(time.Second)})
	if err != nil || resolved.InternalProfile.AttemptTimeout != time.Second {
		t.Fatalf("resolve = %v, %v; want 1s", resolved.InternalProfile.AttemptTimeout, err)
	}
	if def, _ := resolveOptionValues(nil, Options{}); def.InternalProfile.AttemptTimeout != 0 {
		t.Errorf("default AttemptTimeout = %v, want off", def.InternalProfile.AttemptTimeout)
	}
	_, err = resolveOptionValues(nil, Options{AttemptTimeout: cql.Some(-time.Second)})
	if v, ok := errors.AsType[*cql.ValidationError](err); !ok || v.Field != "AttemptTimeout" {
		t.Errorf("negative AttemptTimeout: %v, want a ValidationError on AttemptTimeout", err)
	}
	over := overlayOptions(Options{AttemptTimeout: cql.Some(time.Second)}, Options{AttemptTimeout: cql.Some(time.Duration(0))})
	if over.AttemptTimeout != cql.Some(time.Duration(0)) {
		t.Errorf("overlay = %v, want a set zero", over.AttemptTimeout)
	}
	p := settings.InternalDefaultProfile()
	p.AttemptTimeout = -1
	if v, ok := errors.AsType[*cql.ValidationError](p.ValidateProfile()); !ok || v.Field != "WithDefaults.AttemptTimeout" {
		t.Errorf("ValidateProfile = %v, want a ValidationError on WithDefaults.AttemptTimeout", v)
	}
}
