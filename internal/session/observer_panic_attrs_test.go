// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"encoding/binary"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	implCluster "github.com/scylladb/gocql/v2/internal/cluster"
	"github.com/scylladb/gocql/v2/internal/model"
	"github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/observe"
	"github.com/scylladb/gocql/v2/retry"
	routing2 "github.com/scylladb/gocql/v2/routing"
)

// panicRecord is what an "observer panicked" record carries.
type panicRecord struct {
	hook      string
	requestID uint64
	panic     string
	stack     string
}

// panicAttrs records the "observer panicked" records.
type panicAttrs struct {
	mu      sync.Mutex
	records []panicRecord
}

func (h *panicAttrs) Enabled(context.Context, slog.Level) bool { return true }
func (h *panicAttrs) WithAttrs([]slog.Attr) slog.Handler       { return h }
func (h *panicAttrs) WithGroup(string) slog.Handler            { return h }
func (h *panicAttrs) Handle(_ context.Context, r slog.Record) error {
	if r.Message != "observer panicked" {
		return nil
	}
	var rec panicRecord
	r.Attrs(func(a slog.Attr) bool {
		switch a.Key {
		case "hook":
			rec.hook = a.Value.String()
		case "request_id":
			rec.requestID = a.Value.Uint64()
		case "panic":
			rec.panic = a.Value.String()
		case "stack":
			rec.stack = a.Value.String()
		}
		return true
	})
	h.mu.Lock()
	h.records = append(h.records, rec)
	h.mu.Unlock()
	return nil
}

func (h *panicAttrs) take() []panicRecord {
	h.mu.Lock()
	defer h.mu.Unlock()
	records := h.records
	h.records = nil
	return records
}

// TestObserverPanicAttributes checks that a hook's panic is logged naming
// the hook, the request, when there is one, and the stack of the panic.
func TestObserverPanicAttributes(t *testing.T) {
	// The hook attribute names the observe.Hooks member, or the end
	// function it returned, in one style, as the observe.Hooks doc lists them.
	names := []string{implCluster.HookRequest, implCluster.HookRequestEnd, implCluster.HookAttempt, implCluster.HookAttemptEnd, implCluster.HookPrepare, implCluster.HookPrepareEnd, implCluster.HookRetry, implCluster.HookLearn, implCluster.HookCQLTraceSampler}
	if got, want := strings.Join(names, " "), "Request RequestEnd Attempt AttemptEnd Prepare PrepareEnd Retry Learn CQLTraceSampler"; got != want {
		t.Fatalf("hook names %q, want %q", got, want)
	}
	check := func(t *testing.T, logs *panicAttrs, requestID uint64, want ...string) {
		t.Helper()
		got := logs.take()
		if len(got) != len(want) {
			t.Fatalf("logged %+v, want hooks %q", got, want)
		}
		for i, rec := range got {
			if rec.hook != want[i] || rec.panic != want[i] || rec.requestID != requestID || !strings.Contains(rec.stack, "goroutine") || !strings.Contains(rec.stack, "observer_panic_attrs_test.go") {
				t.Errorf("record %d = hook %q, request %d, panic %q, stack %q; want hook %q of request %d with its stack", i, rec.hook, rec.requestID, rec.panic, rec.stack, want[i], requestID)
			}
		}
	}

	t.Run("Request", func(t *testing.T) {
		s, _, peers := runtimeTestSession(t, 1)
		defer s.Close()
		logs := new(panicAttrs)
		implCluster.SessionData(s).InternalLogger = slog.New(logs)
		void := binary.BigEndian.AppendUint32(nil, 1)
		go serveLoopback(peers[0], func([]byte) []byte { return void }, nil)
		var id atomic.Uint64
		profile := settings.InternalDefaultProfile()
		profile.CQLTraceSampler = func(routing2.Info) bool { panic(implCluster.HookCQLTraceSampler) }
		hooks := observe.Hooks{
			Request: func(_ context.Context, start observe.RequestStart) (context.Context, func(observe.RequestEvent)) {
				id.Store(start.RequestID)
				panic(implCluster.HookRequest)
			},
			Attempt: func(context.Context, routing2.AttemptStart) func(routing2.AttemptEvent) {
				panic(implCluster.HookAttempt)
			},
		}
		b := runtimeQuery(t)
		defer b.Close()
		if _, err := Exec(context.Background(), s, b, testOptions(withProfile(Options{Observer: hooks}, &profile))); err != nil {
			t.Fatal(err)
		}
		check(t, logs, id.Load(), implCluster.HookCQLTraceSampler, implCluster.HookRequest, implCluster.HookAttempt)
	})

	t.Run("Ends", func(t *testing.T) {
		s, _, peers := runtimeTestSession(t, 1)
		defer s.Close()
		logs := new(panicAttrs)
		implCluster.SessionData(s).InternalLogger = slog.New(logs)
		void := binary.BigEndian.AppendUint32(nil, 1)
		var sent atomic.Int32
		go serveLoopback(peers[0], func([]byte) []byte {
			if sent.Add(1) == 1 {
				return loopbackOverloaded
			}
			return void
		}, nil)
		var id atomic.Uint64
		profile := settings.InternalDefaultProfile()
		profile.Retry = retryOnce{}
		hooks := observe.Hooks{
			Request: func(ctx context.Context, start observe.RequestStart) (context.Context, func(observe.RequestEvent)) {
				id.Store(start.RequestID)
				return ctx, func(observe.RequestEvent) { panic(implCluster.HookRequestEnd) }
			},
			Attempt: func(context.Context, routing2.AttemptStart) func(routing2.AttemptEvent) {
				return func(routing2.AttemptEvent) { panic(implCluster.HookAttemptEnd) }
			},
			Retry: func(context.Context, retry.Attempt, retry.Decision) { panic(implCluster.HookRetry) },
		}
		b := runtimeQuery(t)
		defer b.Close()
		if _, err := Exec(context.Background(), s, b, testOptions(withProfile(Options{Observer: hooks}, &profile))); err != nil {
			t.Fatal(err)
		}
		check(t, logs, id.Load(), implCluster.HookAttemptEnd, implCluster.HookRetry, implCluster.HookAttemptEnd, implCluster.HookRequestEnd)
	})

	t.Run("Prepare", func(t *testing.T) {
		s, conns, peers := runtimeTestSession(t, 1)
		defer s.Close()
		logs := new(panicAttrs)
		implCluster.SessionData(s).InternalLogger = slog.New(logs)
		rt := InternalRuntimeFor(s)
		rt.config.Observer = observe.Hooks{Prepare: func(_ context.Context, start observe.PrepareStart) func(observe.PrepareEvent) {
			if start.Reprepare {
				return func(observe.PrepareEvent) { panic(implCluster.HookPrepareEnd) }
			}
			panic(implCluster.HookPrepare)
		}}
		rt.observerHooks = &rt.config.Observer
		columns := cql.NewColumns(cql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "value", Type: cql.BlobType})
		go func() {
			for i := range 2 {
				_, stream, _, err := readRequest(peers[0])
				if err != nil {
					return
				}
				if _, err := peers[0].Write(typedTestResponse(t, 4, stream, preparedBody([]byte{byte(i + 1)}, cql.NewColumns(), columns))); err != nil {
					return
				}
			}
		}()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		options := new(PrepareOptions)
		PrepareOptionsData(options).InternalConnection = conns[0]
		state, err := rt.prepareTyped(ctx, "SELECT value FROM ks.tbl", "ks", *options)
		if err != nil {
			t.Fatal(err)
		}
		// Session.Prepare's PREPARE belongs to no request.
		check(t, logs, 0, implCluster.HookPrepare)
		if _, err := rt.prepareForRequest(ctx, conns[0], state, model.EncodedValues{Columns: cql.NewColumns()}, true, nil, prepareCaller{id: 42}); err != nil {
			t.Fatal(err)
		}
		check(t, logs, 42, implCluster.HookPrepareEnd)
	})
}
