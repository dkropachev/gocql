// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/binding"
	frm "github.com/scylladb/gocql/v2/internal/frame"
	routing2 "github.com/scylladb/gocql/v2/routing"
)

func unpreparedQueries(s *Session) int {
	rt := InternalRuntimeFor(s.Core())
	rt.InternalMu.Lock()
	defer rt.InternalMu.Unlock()
	return len(rt.queries)
}

func TestUnpreparedCalls(t *testing.T) {
	t.Run("EachAndErrorsReleaseQueries", func(t *testing.T) {
		core := loopbackTestSession(t, "pone")
		s := InternalWrapSession(core)
		statement := binding.Statement[int32, cql.Bytes]{CQL: "SELECT value FROM ks.tbl WHERE k = ?", Params: cql.OneParam(cql.Int32Codec), Rows: cql.OneColumn(cql.BytesViewCodec), BindMarkers: cql.NewColumns(cql.ColumnSpec{Name: "k", Type: cql.IntType})}
		sentinel := errors.New("stop consumer")
		for _, callbackError := range []error{nil, sentinel} {
			var dst cql.Bytes
			result, err := s.UnpreparedEach(context.Background(), statement, int32(1), &dst, func(row *cql.Bytes) error {
				if string(ownedBytesForTest(*row)) != loopbackValue {
					t.Error("bad borrowed value during callback")
				}
				return callbackError
			})
			if !errors.Is(err, callbackError) || result.FetchedRows != 1 {
				t.Fatal(result, err)
			}
			// Rows that ran out or failed clear dst, so it keeps no view of
			// the released response.
			if !reflect.ValueOf(dst).IsZero() {
				t.Fatalf("Each left its last borrowed row in dst: %v", dst)
			}
		}
		// A nil dst gives each row a new R the caller may keep: its
		// borrowed fields are detached.
		var kept []*cql.Bytes
		for row, err := range s.UnpreparedAll(context.Background(), statement, int32(1), nil) {
			if err != nil {
				t.Fatal(err)
			}
			kept = append(kept, row)
		}
		if len(kept) != 1 || string(ownedBytesForTest(*kept[0])) != loopbackValue {
			t.Fatalf("All(nil) kept %d rows; want one detached row holding %q", len(kept), loopbackValue)
		}
		if _, err := s.UnpreparedEach(context.Background(), statement, int32(1), new(cql.Bytes), nil); err == nil {
			t.Fatal("nil callback accepted")
		}
		if _, _, err := s.UnpreparedOne(context.Background(), statement, int32(1), new(cql.Bytes), CompiledOptions{}, CompiledOptions{}); err == nil {
			t.Fatal("multiple options accepted")
		}
		deadline := time.Now().Add(5 * time.Second)
		for unpreparedQueries(s) != 0 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		if n := unpreparedQueries(s); n != 0 {
			t.Fatalf("one-shot calls retained %d queries", n)
		}
	})
	t.Run("CancellationLeavesDrainWithSession", func(t *testing.T) {
		core, conns, peers := runtimeTestSession(t, 1)
		s := InternalWrapSession(core)
		entered, release := make(chan struct{}), make(chan struct{})
		defer close(release)
		observer := &execVoidObserver{onAttempt: func(routing2.AttemptEvent) { close(entered); <-release }}
		options := testOptions(withProfile(Options{Hooks: hooksOf(observer)}, generalPathProfile()))
		served := make(chan struct{})
		go func() {
			defer close(served)
			stream := typedTestReadRequest(t, conns[0], peers[0])
			if _, err := peers[0].Write(typedTestResponse(t, 4, stream, []byte{0, 0, 0, frm.ResultKindVoid})); err != nil {
				t.Error(err)
			}
		}()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		returned := make(chan error, 1)
		go func() {
			_, err := s.UnpreparedExec(ctx, binding.Statement[cql.EmptyParams, cql.EmptyRow]{CQL: "INSERT INTO ks.tbl(k) VALUES(1)"}, cql.NoParams, options)
			returned <- err
		}()
		<-entered
		cancel()
		select {
		case err := <-returned:
			if !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("one-shot cleanup blocked its cancelled caller")
		}
		if n := unpreparedQueries(s); n != 1 {
			t.Fatalf("session lost the draining execution: %d queries", n)
		}
		<-served
	})
}
