// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/internal/binding"
	"github.com/scylladb/gocql/v2/internal/settings"
)

// TestDefaultTimeouts checks that the default profile bounds each page, not
// the whole execution: a scan whose loop body is slow is not cut off, while
// a page that gets no answer still fails, and preparation keeps a bound.
func TestDefaultTimeouts(t *testing.T) {
	t.Run("Profile", func(t *testing.T) {
		p := settings.InternalDefaultProfile()
		if p.ExecutionTimeout != 0 || p.PageTimeout != 30*time.Second {
			t.Fatalf("default Timeout %v, PageTimeout %v; want 0 and 30s", p.ExecutionTimeout, p.PageTimeout)
		}
	})

	// The default profile, with its page timeout shortened so the test runs
	// fast: the loop body spends several page timeouts in total, and the
	// scan still ends with every row.
	pageTimeoutQuery := func(t *testing.T) (*Query[cql.EmptyParams, []byte], func(bodies ...[]byte) chan struct{}) {
		t.Helper()
		s, conns, peers := runtimeTestSession(t, 1)
		statement := binding.Statement[cql.EmptyParams, []byte]{Kind: cql.OrdinaryStatement, CQL: "SELECT value FROM ks.tbl", Params: cql.NoParams, Rows: cql.RowWithReset(func(*[]byte) {}, cql.Column("value", cql.ByteSliceCodec, func(dst *[]byte) *[]byte { return dst }))}
		profile := settings.InternalDefaultProfile()
		profile.PageTimeout = 100 * time.Millisecond
		q := codecTestMust(unpreparedQuery(s, statement, withProfile(Options{}, new(profile))))
		t.Cleanup(q.Close)
		serve := func(bodies ...[]byte) chan struct{} {
			served := make(chan struct{})
			go func() {
				defer close(served)
				for _, body := range bodies {
					stream := typedTestReadRequest(t, conns[0], peers[0])
					if body == nil {
						continue // never answered
					}
					if _, err := peers[0].Write(typedTestResponse(t, 4, stream, body)); err != nil {
						t.Error(err)
						return
					}
				}
			}()
			return served
		}
		return q, serve
	}

	t.Run("SlowLoopBodyNotCutOff", func(t *testing.T) {
		q, serve := pageTimeoutQuery(t)
		served := serve(runtimeRowsBody([]byte{1}, "a", "b"), runtimeRowsBody([]byte{2}, "c"), runtimeRowsBody(nil, "d"))
		var got []string
		dst := make([]byte, 0, 8)
		started := time.Now()
		_, err := q.Each(context.Background(), cql.EmptyParams{}, &dst, func(row *[]byte) error {
			got = append(got, string(*row))
			time.Sleep(80 * time.Millisecond)
			return nil
		})
		<-served
		if err != nil || strings.Join(got, ",") != "a,b,c,d" {
			t.Fatal(got, err)
		}
		if elapsed := time.Since(started); elapsed < 300*time.Millisecond {
			t.Fatalf("the loop body took %v, want more than three page timeouts", elapsed)
		}
	})

	t.Run("PageStillBounded", func(t *testing.T) {
		q, serve := pageTimeoutQuery(t)
		served := serve(nil)
		dst := make([]byte, 0, 8)
		started := time.Now()
		_, _, err := q.One(context.Background(), cql.EmptyParams{}, &dst)
		<-served
		if !errors.Is(err, cqlerr.ErrRequestTimeout) || time.Since(started) > 5*time.Second {
			t.Fatal("unanswered page", err, time.Since(started))
		}
	})

	t.Run("Prepare", func(t *testing.T) {
		for _, test := range []struct {
			timeout, page, want time.Duration
		}{
			{0, 0, 0},
			{0, 30 * time.Second, 30 * time.Second},
			{10 * time.Second, 0, 10 * time.Second},
			{10 * time.Second, 30 * time.Second, 10 * time.Second},
			{time.Minute, 30 * time.Second, 30 * time.Second},
		} {
			p := settings.Profile{ExecutionTimeout: test.timeout, PageTimeout: test.page}
			if got := prepareTimeout(p); got != test.want {
				t.Errorf("prepareTimeout(Timeout %v, PageTimeout %v) = %v, want %v", test.timeout, test.page, got, test.want)
			}
		}
		if got := prepareTimeout(settings.InternalDefaultProfile()); got != 30*time.Second {
			t.Errorf("default prepare timeout %v, want 30s", got)
		}
	})
}
