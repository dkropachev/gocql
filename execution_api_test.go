// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql

import (
	"context"
	"encoding/binary"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/config"
	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/execopt"
	implSession "github.com/scylladb/gocql/v2/internal/session"
	implSettings "github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/retry"
	"github.com/scylladb/gocql/v2/routing"
)

// TestPreparedRouting reads a statement's routing from the Prepared itself,
// with no Worker: the statement's table and kind, and the consistency and
// host pin of the options passed, or of the session's defaults without
// them. It sends nothing.
func TestPreparedRouting(t *testing.T) {
	f := newLifetimeFixture(t)
	info, err := f.p.Routing(gridKey)
	if err != nil {
		t.Fatal(err)
	}
	if info.Keyspace != "ks" || info.Table != "tbl" || info.StatementKind != cql.OrdinaryStatement || info.Target.Set {
		t.Fatalf("Routing = %+v, want ks.tbl, ordinary, no host pin", info)
	}
	host := cql.UUID{15: 1}
	options, err := f.s.CompileOptions(execopt.Options{Consistency: cql.Some(cql.ConsistencyLocalOne), Target: cql.Some(metadata.Target{HostID: host})})
	if err != nil {
		t.Fatal(err)
	}
	info, err = f.p.Routing(gridKey, options)
	if err != nil {
		t.Fatal(err)
	}
	if info.Consistency != cql.ConsistencyLocalOne || info.Target != cql.Some(metadata.Target{HostID: host}) {
		t.Fatalf("Routing with options = %+v, want LOCAL_ONE pinned to %s", info, host)
	}
	// A Partition gives the request its table and token.
	if _, err := f.s.CompileOptions(execopt.Options{RetryPolicy: retry.Backoff{Min: -time.Second}}); !isValidationField(err, "RetryPolicy") {
		t.Fatalf("CompileOptions of a Backoff with a negative Min = %v, want a ValidationError of RetryPolicy", err)
	}
	part, err := f.s.CompileOptions(execopt.Options{Partition: cql.Some(routing.Partition{Table: "other", Token: 42})})
	if err != nil {
		t.Fatal(err)
	}
	if info, err := f.p.Routing(gridKey, part); err != nil || info.Keyspace != "ks" || info.Table != "other" || info.Token != cql.Some[int64](42) {
		t.Fatalf("Routing with a Partition = %+v, %v; want ks.other at token 42", info, err)
	}
	if _, err := f.s.CompileOptions(execopt.Options{Partition: cql.Some(routing.Partition{Token: 42})}); !isValidationField(err, "Partition.Table") {
		t.Fatalf("CompileOptions of a Partition without a table = %v, want a ValidationError of Partition.Table", err)
	}
	serial, err := f.s.CompileOptions(execopt.Options{Consistency: cql.Some(cql.ConsistencySerial)})
	if err != nil {
		t.Fatal(err)
	}
	// A SERIAL read keeps its own kind; its consistency routes it as
	// conditional.
	if info, err := f.p.Routing(gridKey, serial); err != nil || info.StatementKind != cql.OrdinaryStatement || !info.Consistency.IsSerial() {
		t.Fatalf("Routing of a SERIAL read = %+v, %v; want an ordinary statement at SERIAL", info, err)
	}
	if _, err := f.p.Routing(gridKey, options, options); err == nil {
		t.Fatal("Routing took two CompiledOptions")
	}
	if _, err := new(Prepared[int32, []byte]).Routing(gridKey); !errors.As(err, new(*cql.ValidationError)) {
		t.Fatalf("zero Prepared.Routing = %v, want a cql.ValidationError", err)
	}
	if err := f.s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := f.p.Routing(gridKey); !errors.Is(err, cqlerr.ErrClosed) {
		t.Fatalf("Routing after Session.Close = %v, want cqlerr.ErrClosed", err)
	}
}

// TestPreparedStreamRouting checks that PreparedStream.Routing reports what
// Prepared.Routing does for the same statement, lays the options over a
// view's defaults, and returns its errors bare: it sends nothing.
func TestPreparedStreamRouting(t *testing.T) {
	f := newLifetimeFixture(t)
	want, err := f.p.Routing(gridKey)
	if err != nil {
		t.Fatal(err)
	}
	got, err := f.ps.Routing(gridKey)
	if err != nil {
		t.Fatal(err)
	}
	if got.Keyspace != "ks" || got.Table != "tbl" || got.Token != want.Token || got.StatementKind != want.StatementKind || got.Consistency != want.Consistency {
		t.Fatalf("PreparedStream.Routing = %+v, want %+v", got, want)
	}
	host := cql.UUID{15: 1}
	quorum := execopt.Options{Consistency: cql.Some(cql.ConsistencyQuorum)}
	pinned := f.s.MustCompileOptions(execopt.Options{Target: cql.Some(metadata.Target{HostID: host})})
	info, err := f.ps.With(quorum).Routing(gridKey, pinned)
	if err != nil {
		t.Fatal(err)
	}
	if info.Consistency != cql.ConsistencyQuorum || info.Target != cql.Some(metadata.Target{HostID: host}) {
		t.Fatalf("Routing of a QUORUM view pinned by the call = %+v", info)
	}
	if _, err := f.ps.Routing(gridKey, pinned, pinned); !isValidationField(err, "options") {
		t.Fatalf("Routing with two options = %v, want a ValidationError of options", err)
	}
	other, _, _ := runtimeTestSession(t, 0)
	foreign := other.MustCompileOptions(execopt.Options{Consistency: cql.Some(cql.ConsistencyOne)})
	for name, call := range map[string]func() error{
		"call options": func() error { _, err := f.ps.Routing(gridKey, foreign); return err },
	} {
		err := call()
		if !isValidationField(err, "options") {
			t.Errorf("%s of another session: %v, want a ValidationError of options", name, err)
		}
		if _, ok := errors.AsType[*cqlerr.ExecutionError](err); ok {
			t.Errorf("%s of another session: %v is an ExecutionError, but Routing sends nothing", name, err)
		}
	}
	if _, err := f.ps.With(quorum).With(execopt.Options{PageSize: -1}).Routing(gridKey); !isValidationField(err, "PageSize") {
		t.Errorf("Routing of a stream view With could not compile = %v, want a ValidationError of PageSize", err)
	} else if _, ok := errors.AsType[*cqlerr.ExecutionError](err); ok {
		t.Errorf("Routing of a stream view With could not compile = %v is an ExecutionError, but Routing sends nothing", err)
	}
	if _, err := new(PreparedStream[int32, []byte]).Routing(gridKey); !errors.As(err, new(*cql.ValidationError)) {
		t.Fatalf("zero PreparedStream.Routing = %v, want a cql.ValidationError", err)
	}
	if err := f.s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := f.ps.Routing(gridKey); !errors.Is(err, cqlerr.ErrClosed) {
		t.Fatalf("Routing after Session.Close = %v, want cqlerr.ErrClosed", err)
	}
}

// TestPreparedPlan checks that Prepared.Plan and PreparedStream.Plan return
// the routes under the policy an execution would use: the session's
// default, a view's, then the call's, and a pinned host alone.
func TestPreparedPlan(t *testing.T) {
	f := newLifetimeFixture(t)
	info, err := f.p.Routing(gridKey)
	if err != nil {
		t.Fatal(err)
	}
	want, err := routing.RoutesFor(f.s.Defaults().RoutingPolicy, info, f.s.Metadata())
	if err != nil || len(want) == 0 {
		t.Fatalf("RoutesFor = %v, %v; want routes", want, err)
	}
	ids := func(routes []metadata.Route) []cql.UUID {
		var out []cql.UUID
		for _, r := range routes {
			out = append(out, r.HostID())
		}
		return out
	}
	for name, plan := range map[string]func(...execopt.CompiledOptions) ([]metadata.Route, error){
		"Prepared":       func(o ...execopt.CompiledOptions) ([]metadata.Route, error) { return f.p.Plan(gridKey, o...) },
		"PreparedStream": func(o ...execopt.CompiledOptions) ([]metadata.Route, error) { return f.ps.Plan(gridKey, o...) },
	} {
		got, err := plan()
		if err != nil || !slices.Equal(ids(got), ids(want)) {
			t.Errorf("%s.Plan = %v, %v; want the default policy's %v", name, got, err, want)
		}
		host := want[0].HostID()
		pinned := f.s.MustCompileOptions(execopt.Options{Target: cql.Some(metadata.Target{HostID: host})})
		if got, err := plan(pinned); err != nil || len(got) != 1 || got[0].HostID() != host {
			t.Errorf("%s.Plan pinned to %s = %v, %v", name, host, got, err)
		}
		if _, err := plan(pinned, pinned); !isValidationField(err, "options") {
			t.Errorf("%s.Plan with two options = %v, want a ValidationError of options", name, err)
		}
	}
	// A view's policy, and over it the call's, decide the routes.
	none := execopt.Options{RoutingPolicy: routing.PlanFunc(func(routing.Info, *metadata.Snapshot) routing.Plan { return routing.PlanOf() })}
	builtin := f.s.MustCompileOptions(execopt.Options{RoutingPolicy: routing.NewPolicy(routing.Options{})})
	if got, err := f.p.With(none).Plan(gridKey); err != nil || len(got) != 0 {
		t.Errorf("Plan of a view routing nowhere = %v, %v; want no routes", got, err)
	}
	if got, err := f.p.With(none).Plan(gridKey, builtin); err != nil || len(got) == 0 {
		t.Errorf("Plan of a call's policy over the view's = %v, %v; want routes", got, err)
	}
	if got, err := f.ps.With(none).Plan(gridKey); err != nil || len(got) != 0 {
		t.Errorf("PreparedStream.Plan of a view routing nowhere = %v, %v; want no routes", got, err)
	}
	if _, err := new(PreparedStream[int32, []byte]).Plan(gridKey); !errors.As(err, new(*cql.ValidationError)) {
		t.Fatalf("zero PreparedStream.Plan = %v, want a cql.ValidationError", err)
	}
	if err := f.s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := f.p.Plan(gridKey); !errors.Is(err, cqlerr.ErrClosed) {
		t.Fatalf("Plan after Session.Close = %v, want cqlerr.ErrClosed", err)
	}
}

// casAppliedBody is a v4 ROWS result of the [applied] column alone, one row
// per value.
func casAppliedBody(applied ...bool) []byte {
	b := binary.BigEndian.AppendUint32(nil, 2)
	b = binary.BigEndian.AppendUint32(b, 1) // global table spec
	b = binary.BigEndian.AppendUint32(b, 1)
	for _, name := range []string{"ks", "tbl", "[applied]"} {
		b = binary.BigEndian.AppendUint16(b, uint16(len(name)))
		b = append(b, name...)
	}
	b = binary.BigEndian.AppendUint16(b, uint16(cql.KindBoolean))
	b = binary.BigEndian.AppendUint32(b, uint32(len(applied)))
	for _, a := range applied {
		b = binary.BigEndian.AppendUint32(b, 1)
		if a {
			b = append(b, 1)
		} else {
			b = append(b, 0)
		}
	}
	return b
}

// waitPooledIdle fails t unless every pooled query of s becomes idle soon.
func waitPooledIdle(t *testing.T, s *Session, what string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for implSession.InternalPooledBusy(s.internal().Core()) != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%s: a pooled query is still busy", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestApplyBatch sends conditional batches with Batch.Apply: one that applied,
// one that did not, on Cassandra's one row or ScyllaDB's row per statement,
// and one whose rows disagree, then a result with no rows and a cancelled
// context, which fail. Each call releases its pooled query before it
// returns, so the session closes at once, and a batch with no conditional
// member is rejected before it is sent.
func TestApplyBatch(t *testing.T) {
	s, _, peers := runtimeTestSession(t, 1)
	var answer atomic.Pointer[[]byte]
	srv := newGridServer(t, peers[0], func(r gridRequest) []byte {
		return typedTestResponse(t, 4, r.stream, *answer.Load())
	})
	defer srv.stop(t, peers[0])
	defer func() { _ = s.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	update, err := s.Prepare(ctx, gridUpdate(cql.ConditionalStatement))
	if err != nil {
		t.Fatal(err)
	}
	var batch Batch
	for range 2 {
		if err := batch.Add(update, gridKey); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		name    string
		body    []byte
		rows    int64
		applied bool
	}{
		{"applied", casAppliedBody(true), 1, true},
		{"applied per statement", casAppliedBody(true, true), 2, true},
		{"not applied", casAppliedBody(false, false), 2, false},
		{"rows disagree", casAppliedBody(true, false), 2, false},
	} {
		answer.Store(&c.body)
		applied, result, err := batch.Apply(ctx)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if applied != c.applied || result.Attempts != 1 || result.FetchedRows != c.rows {
			t.Fatalf("%s: Batch.Apply = %v, %+v; want %v from %d rows of one attempt", c.name, applied, result, c.applied, c.rows)
		}
		waitPooledIdle(t, s, c.name)
	}
	// A response without the [applied] rows fails the call, and so does a
	// cancelled context; either way the call releases its pooled query.
	empty := casAppliedBody()
	answer.Store(&empty)
	if applied, result, err := batch.Apply(ctx); err == nil || applied || result.Attempts != 1 {
		t.Fatalf("Batch.Apply of a result with no rows = %v, %+v, %v; want an error after one attempt", applied, result, err)
	}
	waitPooledIdle(t, s, "no rows")
	cancelled, cancelNow := context.WithCancel(ctx)
	cancelNow()
	if applied, _, err := batch.Apply(cancelled); !errors.Is(err, context.Canceled) || applied {
		t.Fatalf("Batch.Apply with a cancelled context = %v, %v; want context.Canceled", applied, err)
	}
	waitPooledIdle(t, s, "cancelled")
	if _, _, err := batch.Apply(ctx, execopt.CompiledOptions{}, execopt.CompiledOptions{}); !errors.As(err, new(*cql.ValidationError)) {
		t.Fatalf("Batch.Apply with two options = %v, want a cql.ValidationError", err)
	}

	ordinary, err := s.Prepare(ctx, gridUpdate(cql.OrdinaryStatement))
	if err != nil {
		t.Fatal(err)
	}
	var plain Batch
	if err := plain.Add(ordinary, gridKey); err != nil {
		t.Fatal(err)
	}
	sent := len(srv.sent())
	if _, _, err := plain.Apply(ctx); !errors.As(err, new(*cql.ValidationError)) {
		t.Fatalf("Batch.Apply of an ordinary batch = %v, want a cql.ValidationError", err)
	}
	if len(srv.sent()) != sent {
		t.Fatal("Batch.Apply sent an ordinary batch")
	}
	// A nil decoder is a third way to read [applied] alone: it is rejected,
	// pointing to cql.CASApplied and Apply, before anything is sent.
	if _, err := batch.RunConditional[cql.EmptyRow](ctx, nil); err == nil || !strings.Contains(err.Error(), "cql.CASApplied") {
		t.Fatalf("Batch.RunConditional with a nil decoder = %v, want a cql.ValidationError", err)
	} else if invalid, ok := errors.AsType[*cql.ValidationError](err); !ok || invalid.Field != "decoder" {
		t.Fatalf("Batch.RunConditional with a nil decoder = %v, want a cql.ValidationError for decoder", err)
	}
	if len(srv.sent()) != sent {
		t.Fatal("Batch.RunConditional sent a batch with a nil decoder")
	}
	// A BATCH response is a single page: paging options do not apply to a
	// batch and are ignored, so options compiled for statements serve
	// batches too.
	appliedBody := casAppliedBody(true)
	answer.Store(&appliedBody)
	for field, options := range map[string]execopt.Options{
		"PageSize": {PageSize: 10},
		"Prefetch": {Prefetch: cql.Some(false)},
	} {
		compiled := s.MustCompileOptions(options)
		if ok, _, err := batch.Apply(ctx, compiled); err != nil || !ok {
			t.Fatalf("Batch.Apply with %s = %v, %v; want it applied, %s ignored", field, ok, err, field)
		}
		waitPooledIdle(t, s, field)
	}
	if len(srv.sent()) != sent+2 {
		t.Fatalf("batches with paging options sent %d requests, want 2", len(srv.sent())-sent)
	}
	sent = len(srv.sent())

	// UnpreparedApply reports [applied] of an occasional conditional
	// statement, and rejects one known not to be conditional before sending.
	body := casAppliedBody(false)
	answer.Store(&body)
	conditional := cql.Write("UPDATE ks.tbl SET v = 1 WHERE k = 0 IF EXISTS", cql.NoParams)
	applied, result, err := s.UnpreparedApply(ctx, conditional, cql.EmptyParams{}, s.MustCompileOptions(execopt.Options{SerialConsistency: cql.Some(cql.ConsistencySerial)}))
	if err != nil || applied || result.Attempts != 1 {
		t.Fatalf("UnpreparedApply = %v, %+v, %v; want not applied after one attempt", applied, result, err)
	}
	sent = len(srv.sent())
	if _, _, err := s.UnpreparedApply(ctx, cql.Write("UPDATE ks.tbl SET v = 1 WHERE k = 0", cql.NoParams), cql.EmptyParams{}); !errors.As(err, new(*cql.ValidationError)) {
		t.Fatalf("UnpreparedApply of an ordinary statement = %v, want a cql.ValidationError", err)
	}
	if _, _, err := s.UnpreparedApply(ctx, conditional, cql.EmptyParams{}, execopt.CompiledOptions{}, execopt.CompiledOptions{}); !errors.As(err, new(*cql.ValidationError)) {
		t.Fatalf("UnpreparedApply with two options = %v, want a cql.ValidationError", err)
	}
	if len(srv.sent()) != sent {
		t.Fatal("UnpreparedApply sent a rejected statement")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := batch.Apply(ctx); !errors.Is(err, cqlerr.ErrClosed) {
		t.Fatalf("Batch.Apply after Close = %v, want cqlerr.ErrClosed", err)
	}
}

// TestEmptyBatch sends a batch with no members, which belongs to no session:
// every send fails with the batch's cql.ValidationError before anything is
// sent, and a nil batch does too.
func TestEmptyBatch(t *testing.T) {
	ctx := context.Background()
	for _, batch := range []*Batch{new(Batch), nil} {
		if _, err := batch.Exec(ctx); !isValidationField(err, "batch") {
			t.Errorf("Exec of %v = %v, want a batch cql.ValidationError", batch, err)
		}
		if applied, _, err := batch.Apply(ctx); !isValidationField(err, "batch") || applied {
			t.Errorf("Apply of %v = %v, %v, want a batch cql.ValidationError", batch, applied, err)
		}
		if _, err := batch.RunConditional(ctx, cql.CASApplied); !isValidationField(err, "batch") {
			t.Errorf("RunConditional of %v = %v, want a batch cql.ValidationError", batch, err)
		}
	}
}

// TestPreparedStreamSessionDefaults runs a stream worker whose view takes
// the session's defaults compiled as options: their Prefetch, set true, is
// ignored, as streams never prefetch.
func TestPreparedStreamSessionDefaults(t *testing.T) {
	f := newLifetimeFixture(t)
	defaults := f.s.Defaults()
	if defaults.Prefetch != cql.Some(true) {
		t.Fatalf("Session.Defaults().Prefetch = %+v, want cql.Some(true)", defaults.Prefetch)
	}
	w, err := f.ps.With(defaults).Worker()
	if err != nil {
		t.Fatalf("Worker of a view with the session's defaults: %v", err)
	}
	defer w.Close()
	stream, err := w.Run(f.ctx, gridKey)
	if err != nil {
		t.Fatalf("Run with a set Prefetch: %v", err)
	}
	dst := make([]byte, 0, 16)
	var got string
	for row, err := range stream.All(&dst) {
		if err != nil {
			t.Fatal(err)
		}
		got += string(*row)
	}
	if got != "abc" {
		t.Fatalf("stream rows = %q, want every page's rows", got)
	}
}

// TestRowStreamAll ranges over a RowStream: the loop decodes every page into
// the seeded destination, and breaking out of it, or panicking in its body,
// closes the stream, so the worker runs again at once instead of reporting
// cqlerr.ErrBusy.
func TestRowStreamAll(t *testing.T) {
	f := newLifetimeFixture(t)
	w, err := f.ps.With(gridOptions).Worker()
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	stream, err := w.Run(f.ctx, gridKey)
	if err != nil {
		t.Fatal(err)
	}
	dst := make([]byte, 0, 16)
	var got string
	for row, err := range stream.All(&dst) {
		if err != nil {
			t.Fatal(err)
		}
		if row != &dst {
			t.Fatal("RowStream.All did not yield dst")
		}
		got += string(*row)
	}
	if got != "abc" {
		t.Fatalf("RowStream.All = %q, want every page's rows", got)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("Close after All = %v", err)
	}
	if !stream.OutputStarted() {
		t.Fatal("OutputStarted = false after rows were written")
	}
	if r := stream.Result(); r.FetchedRows != 3 || r.Attempts != 2 {
		t.Fatalf("Result = %+v, want three rows from two attempts", r)
	}

	stream, err = w.Run(f.ctx, gridKey)
	if err != nil {
		t.Fatal(err)
	}
	for row, err := range stream.All(&dst) {
		if err != nil || string(*row) != "a" {
			t.Fatalf("first row = %q, %v", *row, err)
		}
		break
	}
	if stream.NextInto(&dst) {
		t.Fatal("NextInto returned a row after the loop broke")
	}
	again, err := w.Run(f.ctx, gridKey)
	if err != nil {
		t.Fatalf("Run after a broken loop = %v, want the stream closed", err)
	}

	// A panic in the loop body also closes the stream.
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("the loop body's panic did not propagate")
			}
		}()
		for range again.All(&dst) {
			panic("loop body")
		}
	}()
	if again.NextInto(&dst) {
		t.Fatal("NextInto returned a row after the loop body panicked")
	}
	last, err := w.Run(f.ctx, gridKey)
	if err != nil {
		t.Fatalf("Run after a panicking loop = %v, want the stream closed", err)
	}
	// A nil dst decodes into one R that All allocates and reuses: every row
	// is yielded through the same pointer.
	var nilGot string
	var first *[]byte
	for row, err := range last.All(nil) {
		if err != nil {
			t.Fatalf("All(nil) = %v", err)
		}
		if first == nil {
			first = row
		} else if row != first {
			t.Fatal("All(nil) yielded a new pointer for a later row")
		}
		nilGot += string(*row)
	}
	if nilGot != "abc" || !last.OutputStarted() {
		t.Fatalf("All(nil) = %q, OutputStarted %v; want every row", nilGot, last.OutputStarted())
	}
	next, err := w.Run(f.ctx, gridKey)
	if err != nil {
		t.Fatalf("Run after All(nil) = %v, want the stream closed", err)
	}
	_ = next.Close()

	// With no growth allowed, the R All(nil) allocates has no capacity, so
	// the first row that needs some fails.
	exact, err := f.ps.With(gridOptions).Worker(execopt.StreamOptions{MaxGrowBytes: cql.Some(0)})
	if err != nil {
		t.Fatal(err)
	}
	defer exact.Close()
	exactStream, err := exact.Run(f.ctx, gridKey)
	if err != nil {
		t.Fatal(err)
	}
	var rows, capacityErrs int
	for _, err := range exactStream.All(nil) {
		if err == nil {
			rows++
		} else if _, ok := errors.AsType[*cql.StreamCapacityError](err); ok {
			capacityErrs++
		} else {
			t.Fatalf("All(nil) without growth = %v, want a cql.StreamCapacityError", err)
		}
	}
	if rows != 0 || capacityErrs != 1 {
		t.Fatalf("All(nil) without growth yielded %d rows and %d capacity errors", rows, capacityErrs)
	}
}

// isValidationField reports whether err is a cql.ValidationError for field.
func isValidationField(err error, field string) bool {
	v, ok := errors.AsType[*cql.ValidationError](err)
	return ok && v.Field == field
}

// TestPreparedWith runs a statement through views made by With: a call
// without options uses the view's defaults, options passed to a call are laid
// over them field by field, and p itself keeps the session defaults. Views
// share p's preparation and pool, and a Worker of a view takes its defaults.
func TestPreparedWith(t *testing.T) {
	f := newLifetimeFixture(t)
	quorumValues := execopt.Options{Consistency: cql.Some(cql.ConsistencyQuorum), PageSize: 7}
	oneValues := execopt.Options{Consistency: cql.Some(cql.ConsistencyOne)}
	one := f.s.MustCompileOptions(oneValues)
	view := f.p.With(quorumValues)
	var dst []byte
	sent := func(what string, want cql.Consistency, wantPageSize int32, call func() error) {
		t.Helper()
		before := len(f.srv.sent())
		if err := call(); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		// A prefetch of the previous call's next page can land after it
		// returned; only first-page requests belong to this call.
		var requests []gridRequest
		for _, r := range f.srv.sent()[before:] {
			if r.pageState == "" {
				requests = append(requests, r)
			}
		}
		if len(requests) == 0 || requests[0].consistency != want || requests[0].pageSize != wantPageSize {
			t.Fatalf("%s sent %+v, want %v with page size %d", what, requests, want, wantPageSize)
		}
	}
	sent("view.One", cql.ConsistencyQuorum, 7, func() error { _, _, err := view.One(f.ctx, gridKey, &dst); return err })
	// The call's consistency wins; the view's page size stays.
	sent("view.One with options", cql.ConsistencyOne, 7, func() error { _, _, err := view.One(f.ctx, gridKey, &dst, one); return err })
	sent("view.One with options again", cql.ConsistencyOne, 7, func() error { _, _, err := view.One(f.ctx, gridKey, &dst, one); return err })
	sent("view.One with zero options", cql.ConsistencyQuorum, 7, func() error {
		_, _, err := view.One(f.ctx, gridKey, &dst, execopt.CompiledOptions{})
		return err
	})
	// Options that set neither field keep both of the view's.
	timeout := f.s.MustCompileOptions(execopt.Options{ExecutionTimeout: cql.Some(time.Minute)})
	sent("view.One with a timeout", cql.ConsistencyQuorum, 7, func() error { _, _, err := view.One(f.ctx, gridKey, &dst, timeout); return err })
	// One without a page size of its call or view asks for at most two rows.
	sent("p.One", cql.ConsistencyLocalQuorum, 2, func() error { _, _, err := f.p.One(f.ctx, gridKey, &dst); return err })
	sent("p.One with options", cql.ConsistencyOne, 2, func() error { _, _, err := f.p.One(f.ctx, gridKey, &dst, one); return err })
	sent("view.Each", cql.ConsistencyQuorum, 7, func() error {
		_, err := view.Each(f.ctx, gridKey, &dst, func(*[]byte) error { return nil })
		return err
	})
	// With on a view lays its options over the view's defaults, so the
	// view's page size stays; With on p replaces them whole.
	sent("view.With(one).Run", cql.ConsistencyOne, 7, func() error {
		rows, err := view.With(oneValues).Run(f.ctx, gridKey)
		if err != nil {
			return err
		}
		return rows.Close()
	})
	sent("p.With(one).Run", cql.ConsistencyOne, 5000, func() error {
		rows, err := f.p.With(oneValues).Run(f.ctx, gridKey)
		if err != nil {
			return err
		}
		return rows.Close()
	})
	if info, err := view.Routing(gridKey); err != nil || info.Consistency != cql.ConsistencyQuorum {
		t.Fatalf("view.Routing = %+v, %v; want QUORUM", info, err)
	}
	if info, err := view.Routing(gridKey, one); err != nil || info.Consistency != cql.ConsistencyOne {
		t.Fatalf("view.Routing with options = %+v, %v; want ONE", info, err)
	}
	if view.Info().Table != f.p.Info().Table || view.Columns().Len() != 1 {
		t.Fatal("the view does not share p's preparation")
	}
	// Statement returns a copy of the statement p was prepared from, the
	// same for a view; changing the copy changes neither.
	statement := view.Statement()
	if statement.CQL != gridSelect().CQL || statement.Rows == nil || statement.Params == nil || statement.BindMarkers.Len() != 1 {
		t.Fatalf("view.Statement = %+v, want gridSelect()", statement)
	}
	statement.CQL = "changed"
	if f.p.Statement().CQL != gridSelect().CQL {
		t.Fatal("changing Statement's copy changed the prepared statement")
	}
	// A Prefetch over an unpaged view is ignored: an unpaged result has no
	// next page.
	unpaged := f.p.With(execopt.Options{PageSize: cql.Unpaged})
	prefetch := f.s.MustCompileOptions(execopt.Options{Prefetch: cql.Some(true)})
	if _, _, err := unpaged.One(f.ctx, gridKey, &dst, prefetch); err != nil {
		t.Fatalf("unpaged view with a prefetch: %v", err)
	}
	w, err := view.Worker()
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	sent("view.Worker().One", cql.ConsistencyQuorum, 7, func() error { _, _, err := w.One(f.ctx, gridKey, &dst); return err })

	// With given options Session.CompileOptions rejects makes a view whose
	// calls, Routing and Worker fail before sending, with Err set.
	invalid := unpaged.With(execopt.Options{PageSize: -1})
	if err := invalid.Err(); !isValidationField(err, "PageSize") {
		t.Fatalf("Err of a view given a negative page size = %v, want a ValidationError of PageSize", err)
	}
	if _, err := invalid.Worker(); !isValidationField(err, "PageSize") {
		t.Fatalf("Worker of a view given a negative page size = %v, want a ValidationError of PageSize", err)
	}
	if _, err := invalid.Routing(gridKey); !isValidationField(err, "PageSize") {
		t.Fatalf("Routing of a view given a negative page size = %v, want a ValidationError of PageSize", err)
	}
	before := len(f.srv.sent())
	if _, _, err := invalid.One(f.ctx, gridKey, &dst); !isValidationField(err, "PageSize") || len(f.srv.sent()) != before {
		t.Fatalf("One on a view given a negative page size = %v, sent %d; want a ValidationError of PageSize before sending", err, len(f.srv.sent())-before)
	}
	if err := invalid.With(quorumValues).Err(); !isValidationField(err, "PageSize") {
		t.Fatalf("a view of an invalid view = %v, want its ValidationError of PageSize", err)
	}
	if err := f.p.With(execopt.Options{RetryPolicy: retry.Backoff{Max: -time.Second}}).Err(); !isValidationField(err, "RetryPolicy") {
		t.Fatalf("With of a Backoff with a negative Max: Err = %v, want a ValidationError of RetryPolicy", err)
	}
	if err := f.p.With(execopt.Options{Now: cql.Some(time.Unix(1<<40, 0))}).Err(); !isValidationField(err, "Now") {
		t.Fatalf("Err of a view given a Now out of range = %v, want a ValidationError of Now", err)
	}
	// Call options another session compiled still fail the call.
	other, _, _ := runtimeTestSession(t, 0)
	defer func() { _ = other.Close() }()
	foreign := other.MustCompileOptions(execopt.Options{Consistency: cql.Some(cql.ConsistencyOne)})
	if _, _, err := view.One(f.ctx, gridKey, &dst, foreign); !isValidationField(err, "options") || len(f.srv.sent()) != before {
		t.Fatalf("One on a view given another session's call options = %v, sent %d; want a ValidationError of options before sending", err, len(f.srv.sent())-before)
	}
	if _, _, err := new(Prepared[int32, []byte]).With(quorumValues).One(f.ctx, gridKey, &dst); !errors.As(err, new(*cql.ValidationError)) {
		t.Fatalf("One on a view of a zero Prepared = %v, want a cql.ValidationError", err)
	}

	// A view that speculates a statement that is not idempotent fails every
	// call, and its Worker, before sending.
	speculate := execopt.Options{SpeculationPolicy: retry.FixedSpeculation{After: time.Hour, MaxAttempts: 2}}
	futile := f.p.With(speculate)
	before = len(f.srv.sent())
	if _, _, err := futile.One(f.ctx, gridKey, &dst); !errors.As(err, new(*cql.ValidationError)) || len(f.srv.sent()) != before {
		t.Fatalf("One on a view speculating a non-idempotent statement = %v, sent %d; want a cql.ValidationError before sending", err, len(f.srv.sent())-before)
	}
	if _, _, err := futile.One(f.ctx, gridKey, &dst, one); !errors.As(err, new(*cql.ValidationError)) {
		t.Fatalf("One with options on the view = %v, want a cql.ValidationError", err)
	}
	if _, err := futile.Worker(); !errors.As(err, new(*cql.ValidationError)) {
		t.Fatalf("Worker of the view = %v, want a cql.ValidationError", err)
	}
	// Err, Worker and Routing, which send nothing, return the view's error
	// as it is; the calls that execute wrap it in a not-executed
	// ExecutionError.
	for _, v := range []*Prepared[int32, []byte]{invalid, futile} {
		err := v.Err()
		if _, ok := errors.AsType[*cql.ValidationError](err); !ok {
			t.Fatalf("Err of a broken view = %v, want a cql.ValidationError", err)
		}
		if _, ok := errors.AsType[*cqlerr.ExecutionError](err); ok {
			t.Fatalf("Err of a broken view = %v, want no ExecutionError", err)
		}
		if _, werr := v.Worker(); werr != err {
			t.Fatalf("Worker of a broken view = %v, want Err's %v", werr, err)
		}
		if _, rerr := v.Routing(gridKey); rerr != err {
			t.Fatalf("Routing of a broken view = %v, want Err's %v", rerr, err)
		}
		_, _, oerr := v.One(f.ctx, gridKey, &dst)
		if e, ok := errors.AsType[*cqlerr.ExecutionError](oerr); !ok || e.ExecutionStatus() != cqlerr.NotExecuted || !errors.Is(oerr, err) {
			t.Fatalf("One of a broken view = %v, want a not-executed ExecutionError around %v", oerr, err)
		}
	}
	if err := f.p.Err(); err != nil {
		t.Fatalf("Err of a prepared statement = %v", err)
	}
	if err := view.Err(); err != nil {
		t.Fatalf("Err of a valid view = %v", err)
	}
	// A FixedSpeculation without a positive After is refused when compiled.
	hedge := execopt.Options{SpeculationPolicy: retry.FixedSpeculation{MaxAttempts: 3}, Idempotent: cql.Some(true)}
	if _, err := f.s.CompileOptions(hedge); err == nil {
		t.Fatal("CompileOptions with a zero FixedSpeculation.After succeeded")
	} else if v, ok := errors.AsType[*cql.ValidationError](err); !ok || v.Field != "SpeculationPolicy" {
		t.Fatalf("CompileOptions with a zero After = %v, want a cql.ValidationError of SpeculationPolicy", err)
	}
	// A pointer is checked as the value is, and a nil one is not.
	if _, err := f.s.CompileOptions(execopt.Options{SpeculationPolicy: &retry.FixedSpeculation{}}); err == nil {
		t.Fatal("CompileOptions with a zero *FixedSpeculation.After succeeded")
	}
	var nilSpeculation *retry.FixedSpeculation
	if _, err := f.s.CompileOptions(execopt.Options{SpeculationPolicy: nilSpeculation}); err != nil {
		t.Fatalf("CompileOptions with a nil *FixedSpeculation = %v", err)
	}
	// The view's own Idempotent makes it eligible, and a view that turns
	// speculation off is not checked.
	speculate.Idempotent = cql.Some(true)
	sent("speculating idempotent view.One", cql.ConsistencyLocalQuorum, 2, func() error {
		_, _, err := f.p.With(speculate).One(f.ctx, gridKey, &dst)
		return err
	})
	sent("NoSpeculation view.One", cql.ConsistencyLocalQuorum, 2, func() error {
		_, _, err := f.p.With(execopt.Options{SpeculationPolicy: retry.NoSpeculation{}}).One(f.ctx, gridKey, &dst)
		return err
	})
}

// TestUnpreparedCommand sends CQL text with nothing to bind as one QUERY,
// with the options passed, and rejects a second options value before
// sending anything.
func TestUnpreparedCommand(t *testing.T) {
	s, _, peers := runtimeTestSession(t, 1)
	void := binary.BigEndian.AppendUint32(nil, 1)
	srv := newGridServer(t, peers[0], func(r gridRequest) []byte {
		return typedTestResponse(t, 4, r.stream, void)
	})
	defer srv.stop(t, peers[0])
	defer func() { _ = s.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	result, err := s.UnpreparedCommand(ctx, "TRUNCATE ks.tbl", s.MustCompileOptions(execopt.Options{Consistency: cql.Some(cql.ConsistencyAll)}))
	if err != nil {
		t.Fatal(err)
	}
	if result.Attempts != 1 || result.AchievedConsistency != cql.Some(cql.ConsistencyAll) {
		t.Fatalf("Result = %+v, want one attempt at ALL", result)
	}
	if sent := srv.sent(); len(sent) != 1 || sent[0].consistency != cql.ConsistencyAll || sent[0].batch {
		t.Fatalf("sent %+v, want one QUERY at ALL", sent)
	}
	result, err = s.UnpreparedCommand(ctx, "TRUNCATE ks.tbl", execopt.CompiledOptions{}, execopt.CompiledOptions{})
	if !errors.As(err, new(*cql.ValidationError)) {
		t.Fatalf("UnpreparedCommand with two options = %v, want a cql.ValidationError", err)
	}
	if result.AchievedConsistency.Set {
		t.Fatalf("refused Result = %+v, want no AchievedConsistency", result)
	}
	if len(srv.sent()) != 1 {
		t.Fatal("UnpreparedCommand with two options sent a request")
	}
	// A statement cql.Select built that is not a SELECT is refused before
	// anything is sent, prepared or not.
	for _, text := range []string{
		"UPDATE ks.tbl SET v = 1 WHERE k = 1 IF v = 0",
		"UPDATE ks.counters SET n = n + 1 WHERE k = 1",
		"INSERT INTO ks.tbl (k, v) VALUES (1, 2)",
	} {
		write := cql.Select(text, cql.NoParams, cql.Row[cql.EmptyRow]())
		if _, err := s.UnpreparedExec(ctx, write, cql.NoParams); !errors.As(err, new(*cql.ValidationError)) {
			t.Fatalf("UnpreparedExec(Select(%q)) = %v, want a cql.ValidationError", text, err)
		}
		if _, err := s.Prepare(ctx, write); !errors.As(err, new(*cql.ValidationError)) {
			t.Fatalf("Prepare(Select(%q)) = %v, want a cql.ValidationError", text, err)
		}
	}
	if len(srv.sent()) != 1 {
		t.Fatal("a Select-built write sent a request")
	}
}

// TestSessionDefaults reads back the execution defaults a session was
// configured with, and the driver's defaults for a zero Session.
func TestSessionDefaults(t *testing.T) {
	if got, want := new(Session).Defaults(), driverDefaults(); got.PageSize != want.PageSize || got.Consistency != want.Consistency || got.ExecutionTimeout != want.ExecutionTimeout || got.PageSize != 5000 {
		t.Fatalf("zero Session.Defaults() = %+v, want the driver's defaults %+v", got, want)
	}
	cfg, err := config.New(config.ScyllaV4, "127.0.0.1").
		WithDefaults(execopt.Options{PageSize: 10, Consistency: cql.Some(cql.ConsistencyLocalOne), ExecutionTimeout: cql.Some(3 * time.Second)}).
		Build()
	if err != nil {
		t.Fatal(err)
	}
	resolved, err := implSettings.InternalResolvePublic(cfg)
	if err != nil {
		t.Fatal(err)
	}
	s, _, _ := runtimeTestSession(t, 1)
	defer func() { _ = s.Close() }()
	runtimeFor(s).InternalSetProfile(resolved.DefaultProfile)
	d := s.Defaults()
	if d.PageSize != 10 || d.Consistency != cql.Some(cql.ConsistencyLocalOne) || d.ExecutionTimeout != cql.Some(3*time.Second) ||
		d.PageTimeout != cql.Some(30*time.Second) || d.Prefetch != cql.Some(true) || d.RetryPolicy == nil || d.RoutingPolicy == nil || d.SpeculationPolicy == nil {
		t.Fatalf("Session.Defaults() = %+v, want page size 10, LOCAL_ONE, 3s and every other default set", d)
	}
	// The defaults validate as defaults and as a call's options, and
	// changing the returned value leaves the session's alone.
	d.PageSize = 20
	if _, err := config.New(config.ScyllaV4, "127.0.0.1").WithDefaults(d).Build(); err != nil {
		t.Fatalf("WithDefaults(Session.Defaults()): %v", err)
	}
	if _, err := s.CompileOptions(d); err != nil {
		t.Fatalf("CompileOptions(Session.Defaults()): %v", err)
	}
	if again := s.Defaults(); again.PageSize != 10 {
		t.Fatalf("Session.Defaults().PageSize = %d after changing a returned copy, want 10", again.PageSize)
	}
	// Idempotent is no default: WithDefaultIdempotence chooses the
	// session's, so the defaults compiled as a call's options do not mark
	// a statement unsafe.
	if d.Idempotent.Set {
		t.Fatalf("Session.Defaults().Idempotent = %+v, want unset", d.Idempotent)
	}
	// DefaultIdempotence reports it instead.
	if s.DefaultIdempotence() || new(Session).DefaultIdempotence() {
		t.Fatal("DefaultIdempotence = true, want the default false")
	}
	idempotent := *resolved.DefaultProfile
	idempotent.Idempotent = true
	runtimeFor(s).InternalSetProfile(&idempotent)
	if !s.DefaultIdempotence() {
		t.Fatal("DefaultIdempotence = false for an idempotent default profile")
	}
	runtimeFor(s).InternalSetProfile(resolved.DefaultProfile)
	// Unpaged defaults keep their prefetch, which an unpaged result ignores,
	// and still compile as a call's options.
	unpagedCfg, err := config.New(config.ScyllaV4, "127.0.0.1").WithDefaults(execopt.Options{PageSize: cql.Unpaged}).Build()
	if err != nil {
		t.Fatal(err)
	}
	unpaged := unpagedCfg.Defaults()
	if unpaged.PageSize != cql.Unpaged || unpaged.Prefetch != cql.Some(true) {
		t.Fatalf("unpaged Config.Defaults() = %+v", unpaged)
	}
	if _, err := s.CompileOptions(unpaged); err != nil {
		t.Fatalf("CompileOptions of unpaged defaults: %v", err)
	}
}
