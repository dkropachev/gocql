// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/model"
	"github.com/scylladb/gocql/v2/internal/settings"
)

// TestOnePageSize checks the page size One sends: the one its call's or
// view's options set, or else the session's capped at onePageRows, an
// unpaged default included. Each sends the resolved page size.
func TestOnePageSize(t *testing.T) {
	for _, tc := range []struct {
		name    string
		session int32 // the session's default page size; 0 keeps the driver's
		call    int   // the call's PageSize
		want    int32 // the page size on the wire, -1 for none
	}{
		{name: "Default", want: onePageRows},
		{name: "SmallerSessionDefault", session: 1, want: 1},
		{name: "UnpagedSessionDefault", session: cql.Unpaged, want: onePageRows},
		{name: "CallPageSize", call: 50, want: 50},
		{name: "CallUnpaged", call: cql.Unpaged, want: -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, _, peers := runtimeTestSession(t, 1)
			defer s.Close()
			defer peers[0].Close()
			if tc.session != 0 {
				profile := settings.InternalDefaultProfile()
				profile.PageSize = tc.session
				if tc.session == cql.Unpaged {
					profile.PageSize = 0
				}
				InternalRuntimeFor(s).InternalSetProfile(&profile)
			}
			requests := make(chan oneShotRequest, 1)
			p := oneShotPrepare(t, s, peers[0], requests)
			var options CompiledOptions
			if tc.call != 0 {
				options = testOptions(Options{PageSize: cql.Some(tc.call)})
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			errs := make(chan error, 1)
			go func() {
				var dst []byte
				_, _, err := p.One(ctx, 1, &dst, options)
				errs <- err
			}()
			r := <-requests
			if r.pageSize != tc.want {
				t.Errorf("One sent page size %d, want %d", r.pageSize, tc.want)
			}
			if _, err := peers[0].Write(typedTestResponse(t, 4, r.stream, runtimeRowsBody(nil, "row"))); err != nil {
				t.Fatal(err)
			}
			if err := <-errs; err != nil {
				t.Fatal(err)
			}
			if tc.call != 0 || tc.session != 0 {
				return
			}
			// Each, on the same pooled query, sends the resolved page size.
			waitIdle(t, p, 1)
			go func() {
				var dst []byte
				_, err := p.Each(ctx, 1, &dst, func(*[]byte) error { return nil }, options)
				errs <- err
			}()
			r = <-requests
			if want := InternalRuntimeFor(s).defaultOptions.InternalProfile.PageSize; r.pageSize != want {
				t.Errorf("Each sent page size %d, want %d", r.pageSize, want)
			}
			if _, err := peers[0].Write(typedTestResponse(t, 4, r.stream, runtimeRowsBody(nil, "row"))); err != nil {
				t.Fatal(err)
			}
			if err := <-errs; err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestOnePageSizeTemplates checks that options resolved once encode the
// parameters blocks One sends with its page size, so One encodes no field
// by field, and that options whose page size One keeps encode none.
func TestOnePageSizeTemplates(t *testing.T) {
	s, _, _ := runtimeTestSession(t, 1)
	defer s.Close()
	defaults := &InternalRuntimeFor(s).defaultOptions
	if defaults.oneTemplates == nil {
		t.Fatal("the session defaults have no One templates")
	}
	w := &model.AttemptRequest{PageSize: onePageRows, SerialConsistency: defaults.InternalProfile.SerialConsistency.Value}
	if paramsTemplate(&InternalResolvedOptions{templates: defaults.oneTemplates}, w, 4) == nil {
		t.Fatal("no One template matches a One request")
	}
	own, err := NewCompiledOptions(s, Options{PageSize: cql.Some(50)})
	if err != nil {
		t.Fatal(err)
	}
	if own.p.resolved.oneTemplates != nil {
		t.Fatal("options that set a page size have One templates")
	}
}
