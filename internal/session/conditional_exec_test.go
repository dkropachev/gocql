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
	"github.com/scylladb/gocql/v2/internal/model"
	"github.com/scylladb/gocql/v2/routing"
)

// An Exec of a statement or batch known to be conditional is rejected before
// anything is sent: its result reports whether it applied, which Exec cannot
// return, so sending it would apply a write the caller cannot inspect.
func TestConditionalExecRejected(t *testing.T) {
	check := func(t *testing.T, err error) {
		t.Helper()
		var validation *cql.ValidationError
		if !errors.As(err, &validation) || validation.Field != "Exec" {
			t.Fatalf("err = %v, want a cql.ValidationError for Exec", err)
		}
		if status := cqlerr.ExecutionStatusOf(err); status != cqlerr.NotExecuted {
			t.Fatalf("status = %v, want NotExecuted", status)
		}
		if kind := cqlerr.KindOf(err); kind != cqlerr.KindInvalid {
			t.Fatalf("kind = %v, want invalid", kind)
		}
	}
	t.Run("Statement", func(t *testing.T) {
		// The session has no connections: a request that was sent would fail
		// with a connection error instead.
		s, _, _ := runtimeTestSession(t, 0)
		b, err := BindUnpreparedBorrowed(binding.Statement[cql.EmptyParams, cql.Bytes]{Kind: cql.ConditionalStatement, CQL: "UPDATE ks.tbl SET v = 1 WHERE k = 1 IF v = 0", Params: cql.NoParams, Rows: cql.OneColumn(cql.BytesViewCodec)}, cql.NewColumns(), cql.NoParams)
		if err != nil {
			t.Fatal(err)
		}
		defer b.Close()
		_, err = Exec(context.Background(), s, b, CompiledOptions{})
		check(t, err)
		if m := s.Metrics(); m.Requests != 0 {
			t.Fatalf("a rejected Exec counted a request: %+v", m)
		}
	})
	t.Run("Batch", func(t *testing.T) {
		s, _, _ := runtimeTestSession(t, 0)
		for _, kinds := range [][]cql.StatementKind{
			{cql.ConditionalStatement},
			{cql.OrdinaryStatement, cql.ConditionalStatement},
		} {
			var batch Batch
			for _, kind := range kinds {
				if err := batch.add(s, cqlText{}, "UPDATE t SET v=1", &routing.Info{StatementKind: kind}, false, false, model.EncodedValues{}); err != nil {
					t.Fatal(err)
				}
			}
			_, err := InternalWrapSession(s).ExecBatch(context.Background(), &batch, CompiledOptions{})
			check(t, err)
		}
	})
}

// SERIAL consistency makes a read a Paxos read that is routed like a
// conditional statement, but its result is ordinary rows: Exec rejects it
// before sending it, as any statement with result columns, and One with a
// nil destination runs it.
func TestExecSerialConsistencyReadIsRejectedUpFront(t *testing.T) {
	s, _, peers := runtimeTestSession(t, 1)
	defer peers[0].Close()
	requests := make(chan oneShotRequest, 1)
	p := oneShotPrepare(t, s, peers[0], requests)
	opts := testOptions(Options{Consistency: cql.Option[cql.Consistency]{Set: true, Value: cql.ConsistencySerial}})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := p.Exec(ctx, 1, opts)
	select {
	case r := <-requests:
		t.Fatalf("Exec of a SERIAL read sent %+v", r)
	default:
	}
	validation, ok := errors.AsType[*cql.ValidationError](err)
	if !ok || validation.Field != "Exec" || cqlerr.ExecutionStatusOf(err) != cqlerr.NotExecuted {
		t.Fatalf("err = %v, want a ValidationError for Exec before sending", err)
	}
	if !strings.Contains(err.Error(), "One(ctx, value, nil)") {
		t.Fatalf("err = %v, want the One(ctx, value, nil) hint", err)
	}
}

// An unprepared SELECT is rejected by its first word before it is sent, with
// the error a prepared statement with result columns gets.
func TestExecUnpreparedSelectRejectedUpFront(t *testing.T) {
	s, _, _ := runtimeTestSession(t, 0)
	for _, text := range []string{"SELECT v FROM ks.tbl", "  select * from ks.tbl", "/* c */ SELECT v FROM ks.tbl"} {
		b, err := BindUnpreparedBorrowed(binding.Statement[cql.EmptyParams, cql.EmptyRow]{CQL: text, Params: cql.NoParams, Rows: cql.Row[cql.EmptyRow]()}, cql.NewColumns(), cql.NoParams)
		if err != nil {
			t.Fatal(err)
		}
		_, err = Exec(context.Background(), s, b, CompiledOptions{})
		b.Close()
		validation, ok := errors.AsType[*cql.ValidationError](err)
		if !ok || validation.Field != "Exec" || cqlerr.ExecutionStatusOf(err) != cqlerr.NotExecuted {
			t.Fatalf("%q: err = %v, want a ValidationError for Exec before sending", text, err)
		}
		if !strings.Contains(err.Error(), "or run it for its effect alone with One(ctx, value, nil)") {
			t.Fatalf("%q: err = %v, want the shared message", text, err)
		}
	}
	if m := s.Metrics(); m.Requests != 0 {
		t.Fatalf("a rejected Exec counted a request: %+v", m)
	}
}
