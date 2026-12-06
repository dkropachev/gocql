// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/execopt"
	"github.com/scylladb/gocql/v2/internal/cqltype"
)

// TestPageStateResumesOnAnotherSession checks that a page state,
// carried as a text cursor the way an application would hand it to a client and
// back, resumes the same statement on another session: the second session
// sends the token unchanged and returns the next page. The last page's
// cursor, sent back once more, returns an empty, complete page and sends
// nothing.
func TestPageStateResumesOnAnotherSession(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	run := func(state cql.PageState, worker bool) (string, cql.PageState, []gridRequest) {
		t.Helper()
		s, _, peers := runtimeTestSession(t, 1)
		srv := newGridServer(t, peers[0], gridPages(t))
		defer srv.stop(t, peers[0])
		defer func() { _ = s.Close() }()
		p, err := s.Prepare(ctx, gridSelect())
		if err != nil {
			t.Fatal(err)
		}
		var page Page[[]byte]
		p = p.With(execopt.Options{PageSize: cql.Some(2)})
		if worker {
			w, werr := p.Worker()
			if werr != nil {
				t.Fatal(werr)
			}
			defer w.Close()
			page, err = w.RunPage(ctx, gridKey, state)
		} else {
			page, err = p.RunPage(ctx, gridKey, state, execopt.CompiledOptions{})
		}
		if err != nil {
			t.Fatal(err)
		}
		defer page.Close()
		var rows string
		var row []byte
		for page.NextInto(&row) {
			rows += string(row)
		}
		if err := page.Err(); err != nil {
			t.Fatal(err)
		}
		return rows, page.State(), srv.sent()
	}
	rows, state, _ := run(cql.PageState{}, false)
	if rows != "ab" || !state.More() {
		t.Fatalf("first page %q, more %v", rows, state.More())
	}
	token := cqltype.PageToken(state)
	resumed, err := cql.ParsePageState(state.Cursor())
	if err != nil {
		t.Fatal(err)
	}
	rows, state, sent := run(resumed, false)
	if rows != "c" || !state.Complete() {
		t.Fatalf("resumed page %q, complete %v", rows, state.Complete())
	}
	if len(sent) != 1 || sent[0].pageState != string(token) {
		t.Fatalf("second session sent %+v, want page state %q", sent, token)
	}
	done, err := cql.ParsePageState(state.Cursor())
	if err != nil || !done.Complete() {
		t.Fatalf("complete cursor %q parsed to %+v, %v", state.Cursor(), done, err)
	}
	for _, worker := range []bool{false, true} {
		rows, state, sent = run(done, worker)
		if rows != "" || !state.Complete() || len(sent) != 0 {
			t.Fatalf("complete state (worker %v) returned rows %q, complete %v, sent %+v; want an empty complete page and no request", worker, rows, state.Complete(), sent)
		}
	}
}

// TestCompletePageStateChecks checks that RunPage with a complete state,
// which sends nothing, still refuses a closed worker or session, a worker
// with an open handle, and a nil or cancelled context, returning a failed page
// whose State is the complete state it took.
func TestCompletePageStateChecks(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done, err := cql.ParsePageState("Ag")
	if err != nil || !done.Complete() {
		t.Fatalf("complete state %+v, %v", done, err)
	}
	cancelled, cancelNow := context.WithCancel(ctx)
	cancelNow()
	s, _, peers := runtimeTestSession(t, 1)
	srv := newGridServer(t, peers[0], gridPages(t))
	defer srv.stop(t, peers[0])
	defer func() { _ = s.Close() }()
	p, err := s.Prepare(ctx, gridSelect())
	if err != nil {
		t.Fatal(err)
	}
	w, err := p.Worker()
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	check := func(name string, page Page[[]byte], err, want error) {
		t.Helper()
		if !errors.Is(err, want) || page.Err() != err || !page.State().Complete() {
			t.Errorf("%s: RunPage returned %v, %v; want %v", name, page, err, want)
		}
	}

	page, err := w.RunPage(cancelled, gridKey, done)
	check("Worker, cancelled ctx", page, err, context.Canceled)
	page, err = p.RunPage(cancelled, gridKey, done, execopt.CompiledOptions{})
	check("Prepared, cancelled ctx", page, err, context.Canceled)
	var nilCtx context.Context
	if page, err = w.RunPage(nilCtx, gridKey, done); err == nil || page.Err() != err || !page.State().Complete() {
		t.Errorf("Worker, nil ctx: RunPage returned %v, %v; want an error", page, err)
	}
	if page, err = p.RunPage(nilCtx, gridKey, done, execopt.CompiledOptions{}); err == nil || page.Err() != err || !page.State().Complete() {
		t.Errorf("Prepared, nil ctx: RunPage returned %v, %v; want an error", page, err)
	}

	rows, err := w.Run(ctx, gridKey)
	if err != nil {
		t.Fatal(err)
	}
	page, err = w.RunPage(ctx, gridKey, done)
	check("Worker, open Rows", page, err, cqlerr.ErrBusy)
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	page, err = w.RunPage(ctx, gridKey, done)
	if err != nil || !page.State().Complete() {
		t.Fatalf("Worker after Rows.Close: RunPage returned %v, %v; want a complete page", page, err)
	}
	page.Close()

	w.Close()
	page, err = w.RunPage(ctx, gridKey, done)
	check("Worker, closed", page, err, cqlerr.ErrClosed)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	page, err = p.RunPage(ctx, gridKey, done, execopt.CompiledOptions{})
	check("Prepared, closed session", page, err, cqlerr.ErrClosed)
}

// TestRowsStateRunFrom checks that Rows.PageStart names the page being read and
// that Prepared.RunFrom resumes Run's rows from it, reading that page again:
// a scan that checkpoints Rows.PageStart skips no row. A sealed cursor carries
// the state through an untrusted client.
func TestRowsStateRunFrom(t *testing.T) {
	f := newLifetimeFixture(t)
	rows, err := f.p.Run(f.ctx, gridKey, f.options)
	if err != nil {
		t.Fatal(err)
	}
	var row []byte
	var got string
	var checkpoint cql.PageState
	for rows.NextInto(&row) {
		got += string(row)
		if string(row) == "c" {
			checkpoint = rows.PageStart()
		} else if !rows.PageStart().IsZero() {
			t.Fatalf("State on the first page = %v, want start", rows.PageStart())
		}
	}
	if err := rows.Close(); err != nil || got != "abc" || !checkpoint.More() || !rows.PageStart().Complete() {
		t.Fatalf("Run read %q, %v; checkpoint %v, final State %v", got, err, checkpoint, rows.PageStart())
	}
	key := []byte("0123456789abcdef0123456789abcdef")
	resume, err := cql.OpenPageState(key, checkpoint.SealedCursor(key, []byte(gridSelect().CQL)), []byte(gridSelect().CQL))
	if err != nil {
		t.Fatal(err)
	}
	rows, err = f.p.RunFrom(f.ctx, gridKey, resume, f.options)
	if err != nil {
		t.Fatal(err)
	}
	got = ""
	for rows.NextInto(&row) {
		got += string(row)
	}
	if err := rows.Close(); err != nil || got != "c" {
		t.Fatalf("RunFrom read %q, %v; want c", got, err)
	}
	if state := (Rows[[]byte]{}).PageStart(); !state.Complete() {
		t.Fatalf("zero Rows PageStart = %v, want complete", state)
	}
}
