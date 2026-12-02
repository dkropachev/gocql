// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"encoding/binary"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/observe"
	routing2 "github.com/scylladb/gocql/v2/routing"
)

// requestIDHooks records the RequestID the Request and Attempt hooks saw.
type requestIDHooks struct{ request, attempt atomic.Uint64 }

func (h *requestIDHooks) hooks() observe.Hooks {
	return observe.Hooks{
		Request: func(ctx context.Context, start observe.RequestStart) context.Context {
			h.request.Store(start.RequestID)
			return ctx
		},
		Attempt: func(ctx context.Context, start routing2.AttemptStart) context.Context {
			h.attempt.Store(start.RequestID)
			return ctx
		},
	}
}

func (h *requestIDHooks) check(t *testing.T, name string, result cql.Result) {
	t.Helper()
	if result.RequestID == 0 || result.RequestID != h.request.Load() || result.RequestID != h.attempt.Load() {
		t.Fatalf("%s: Result.RequestID = %d, Request hook saw %d, Attempt hook %d", name, result.RequestID, h.request.Load(), h.attempt.Load())
	}
}

// TestResultRequestID checks that a Result carries the RequestID its hooks
// saw, on the direct and the general path, across pages, and in a failed
// execution's ExecutionError.
func TestResultRequestID(t *testing.T) {
	t.Run("Exec", func(t *testing.T) {
		s, _, peers := runtimeTestSession(t, 1)
		void := binary.BigEndian.AppendUint32(nil, 1)
		go serveLoopback(peers[0], func([]byte) []byte { return void }, nil)
		b := runtimeWrite(t)
		defer b.Close()
		var previous uint64
		for _, general := range []bool{false, true} {
			h := new(requestIDHooks)
			options := Options{Hooks: h.hooks()}
			if general {
				options = withProfile(options, generalPathProfile())
			}
			result, err := Exec(context.Background(), s, b, testOptions(options))
			if err != nil {
				t.Fatal(err)
			}
			h.check(t, "Exec", result)
			if result.RequestID == previous {
				t.Fatalf("two executions share RequestID %d", previous)
			}
			previous = result.RequestID
		}
	})
	t.Run("Failure", func(t *testing.T) {
		s, _, peers := runtimeTestSession(t, 1)
		go serveLoopback(peers[0], func([]byte) []byte { return loopbackOverloaded }, nil)
		b := runtimeWrite(t)
		defer b.Close()
		h := new(requestIDHooks)
		result, err := Exec(context.Background(), s, b, testOptions(Options{Hooks: h.hooks()}))
		if err == nil {
			t.Fatal("Exec of an overloaded node succeeded")
		}
		h.check(t, "Exec result", result)
		failure, ok := errors.AsType[*ExecutionError](err)
		if !ok {
			t.Fatalf("err = %T, want an ExecutionError", err)
		}
		h.check(t, "ExecutionError.Result", failure.Result)
		if len(failure.Attempts) == 0 || failure.Attempts[0].RequestID != result.RequestID {
			t.Fatalf("attempt failures %+v do not name RequestID %d", failure.Attempts, result.RequestID)
		}
	})
	t.Run("Pages", func(t *testing.T) {
		s, _, peers := runtimeTestSession(t, 1)
		var pages atomic.Int32
		go serveLoopback(peers[0], func([]byte) []byte {
			if pages.Add(1) == 1 {
				return runtimeRowsBody([]byte{1}, "first")
			}
			return runtimeRowsBody(nil, "second")
		}, nil)
		b := runtimeQuery(t)
		defer b.Close()
		h := new(requestIDHooks)
		rows, err := Run(context.Background(), s, b, testOptions(Options{Hooks: h.hooks()}))
		if err != nil {
			t.Fatal(err)
		}
		var row cql.Bytes
		n := 0
		for rows.NextInto(&row) {
			n++
		}
		if err := rows.Close(); err != nil || n != 2 {
			t.Fatalf("read %d rows, %v", n, err)
		}
		h.check(t, "Run", rows.Info())
	})
	t.Run("Refused", func(t *testing.T) {
		s, _, _ := runtimeTestSession(t, 0)
		result, err := Exec[cql.Bytes](context.Background(), s, nil, CompiledOptions{})
		if err == nil || result.RequestID != 0 {
			t.Fatalf("refused Exec = %+v, %v; want RequestID 0 and an error", result, err)
		}
	})
}

// TestResultLogValueRequestID checks that a Result logs its RequestID as
// request_id, and leaves it out when zero.
func TestResultLogValueRequestID(t *testing.T) {
	find := func(r cql.Result) (uint64, bool) {
		for _, attr := range r.LogValue().Group() {
			if attr.Key == "request_id" {
				return attr.Value.Uint64(), true
			}
		}
		return 0, false
	}
	if id, ok := find(cql.Result{RequestID: 42}); !ok || id != 42 {
		t.Fatalf("request_id = %d, %t; want 42", id, ok)
	}
	if _, ok := find(cql.Result{}); ok {
		t.Fatal("a zero RequestID was logged")
	}
}
