// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	implEndpoint "github.com/scylladb/gocql/v2/internal/endpoint"
	"github.com/scylladb/gocql/v2/internal/model"
	"github.com/scylladb/gocql/v2/internal/pool"
	"github.com/scylladb/gocql/v2/observe"
)

// TestPrepareObserved checks that each PREPARE the session sends, for
// Session.Prepare and again on a host, reaches the Prepare hook and the
// session's metrics, failures included, and that only a PREPARE a request
// sends names that request. Each names the host's location and says when
// it finished.
func TestPrepareObserved(t *testing.T) {
	s, conns, peers := runtimeTestSession(t, 1)
	defer s.Close()
	host := implEndpoint.HostInfoData(conns[0].InternalHost)
	host.InternalDataCenter = "dc1"
	host.InternalRack = "r1"
	rt := InternalRuntimeFor(s)
	// The connection belongs to a host pool, whose counters Session.HostMetrics
	// reports; the original owner is restored before the session closes.
	counters := new(pool.HostCounters)
	owner := conns[0].InternalErrorHandler
	conns[0].InternalErrorHandler = &pool.InternalHostConnPool{InternalCounters: counters}
	defer func() { conns[0].InternalErrorHandler = owner }()
	var mu sync.Mutex
	var starts []observe.PrepareStart
	var events []observe.PrepareEvent
	hooks := observe.Hooks{
		Prepare: func(ctx context.Context, start observe.PrepareStart) context.Context {
			mu.Lock()
			starts = append(starts, start)
			mu.Unlock()
			return ctx
		},
		PrepareEnd: func(_ context.Context, e observe.PrepareEvent) {
			mu.Lock()
			events = append(events, e)
			mu.Unlock()
		},
	}
	rt.config.Hooks = hooks
	rt.observerHooks = &rt.config.Hooks

	columns := cql.NewColumns(cql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "value", Type: cql.BlobType})
	served := make(chan error, 1)
	go func() {
		for i := range 3 {
			_, stream, _, err := readRequest(peers[0])
			if err != nil {
				served <- err
				return
			}
			response := typedTestResponse(t, 4, stream, preparedBody([]byte{byte(i + 1)}, cql.NewColumns(), columns))
			if i == 2 {
				response = errorResponse(t, stream, cqlerr.CodeInvalid, nil)
			}
			if _, err := peers[0].Write(response); err != nil {
				served <- err
				return
			}
		}
		served <- nil
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	options := new(PrepareOptions)
	PrepareOptionsData(options).InternalConnection = conns[0]
	state, err := rt.prepareTyped(ctx, "SELECT value FROM ks.tbl", "ks", *options)
	if err != nil {
		t.Fatal(err)
	}
	// The host forgot the statement: request 42 prepares it again.
	if _, err := rt.prepareForRequest(ctx, conns[0], state, model.EncodedValues{Columns: cql.NewColumns()}, true, nil, prepareCaller{id: 42}); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.prepareTyped(ctx, "SELECT bad FROM ks.tbl", "ks", *options); err == nil {
		t.Fatal("failed PREPARE accepted")
	}
	if err := <-served; err != nil {
		t.Fatal(err)
	}

	m := rt.metricsSnapshot()
	if m.Prepares != 3 || m.Reprepares != 1 || m.PrepareErrors != 1 {
		t.Fatalf("Prepares, Reprepares, PrepareErrors = %d, %d, %d; want 3, 1, 1", m.Prepares, m.Reprepares, m.PrepareErrors)
	}
	// The host's counters count the same PREPAREs, as Session.HostMetrics
	// reports them.
	if p, r, e := counters.Prepares.Load(), counters.Reprepares.Load(), counters.PrepareErrors.Load(); p != 3 || r != 1 || e != 1 {
		t.Fatalf("host Prepares, Reprepares, PrepareErrors = %d, %d, %d; want 3, 1, 1", p, r, e)
	}
	if m.Requests != 0 || m.Attempts != 0 {
		t.Fatalf("PREPAREs counted as requests or attempts: %+v", m)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(starts) != 3 || len(events) != 3 {
		t.Fatalf("hook saw %d starts and %d ends, want 3 of each", len(starts), len(events))
	}
	for i, want := range []struct {
		statement string
		reprepare bool
		failed    bool
		requestID uint64
	}{{"SELECT value FROM ks.tbl", false, false, 0}, {"SELECT value FROM ks.tbl", true, false, 42}, {"SELECT bad FROM ks.tbl", false, true, 0}} {
		start, event := starts[i], events[i]
		if start.Statement != want.statement || start.Keyspace != "ks" || start.Reprepare != want.reprepare || start.RequestID != want.requestID || start.HostID != conns[0].InternalHostID() || start.SessionID != s.ID() || start.Started.IsZero() ||
			start.Datacenter != "dc1" || start.Rack != "r1" || start.ShardID != connShard(conns[0]) {
			t.Errorf("start %d = %+v, want %+v", i, start, want)
		}
		if (event.Err != nil) != want.failed || event.Kind != cqlerr.KindOf(event.Err) || event.Latency < 0 || !event.Finished.Equal(event.Started.Add(event.Latency)) {
			t.Errorf("event %d = %+v, want failed %v", i, event, want.failed)
		}
	}
}

// TestRequestPrepareUsesExecutionHooks checks that a PREPARE a request sends
// reaches that execution's Prepare hook, the set its Attempt and Retry hooks
// come from, so execopt.Options.Hooks with SessionHooks
// cql.Some(false) keeps the session's hook out, while Session.Prepare keeps
// the session's.
func TestRequestPrepareUsesExecutionHooks(t *testing.T) {
	s, conns, peers := runtimeTestSession(t, 1)
	defer s.Close()
	rt := InternalRuntimeFor(s)
	var mu sync.Mutex
	seen := map[string][]uint64{}
	record := func(name string) observe.Hooks {
		return observe.Hooks{Prepare: func(_ context.Context, start observe.PrepareStart) context.Context {
			mu.Lock()
			seen[name] = append(seen[name], start.RequestID)
			mu.Unlock()
			return nil
		}}
	}
	rt.config.Hooks = record("session")
	rt.observerHooks = &rt.config.Hooks
	execution := record("execution")

	columns := cql.NewColumns(cql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "value", Type: cql.BlobType})
	served := make(chan error, 1)
	go func() {
		for i := range 3 {
			_, stream, _, err := readRequest(peers[0])
			if err != nil {
				served <- err
				return
			}
			if _, err := peers[0].Write(typedTestResponse(t, 4, stream, preparedBody([]byte{byte(i + 1)}, cql.NewColumns(), columns))); err != nil {
				served <- err
				return
			}
		}
		served <- nil
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	options := new(PrepareOptions)
	PrepareOptionsData(options).InternalConnection = conns[0]
	state, err := rt.prepareTyped(ctx, "SELECT value FROM ks.tbl", "ks", *options)
	if err != nil {
		t.Fatal(err)
	}
	// Request 7 runs with its own hooks only; request 8 with none.
	for _, l := range []*logicalExecution{{id: 7, observerCtx: ctx, hooks: &execution}, {id: 8, observerCtx: ctx}} {
		if _, err := rt.prepareForRequest(ctx, conns[0], state, model.EncodedValues{Columns: cql.NewColumns()}, true, nil, l.prepareCaller()); err != nil {
			t.Fatal(err)
		}
	}
	if err := <-served; err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if got := seen["session"]; len(got) != 1 || got[0] != 0 {
		t.Errorf("session hook saw requests %v, want only Session.Prepare's 0", got)
	}
	if got := seen["execution"]; len(got) != 1 || got[0] != 7 {
		t.Errorf("execution hook saw requests %v, want [7]", got)
	}
}
