// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/execopt"
)

// shortPageServer answers like a ScyllaDB node that cuts pages short: the
// result is the rows a to h, a page holds at most three rows whatever the
// page size, and the page resumed at row 3 is empty, with a state that
// still has more. A page state "oN" or "eN" resumes at row N. Key 9 answers
// every page with an empty page and the same state, which makes no progress.
// fail names page states answered with an Invalid error.
type shortPageServer struct {
	fail map[string]bool
	mu   sync.Mutex
}

func (s *shortPageServer) failing(state string, on bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail == nil {
		s.fail = map[string]bool{}
	}
	s.fail[state] = on
}

func (s *shortPageServer) answer(t *testing.T) func(gridRequest) []byte {
	const data = "abcdefgh"
	return func(r gridRequest) []byte {
		s.mu.Lock()
		fail := s.fail[r.pageState]
		s.mu.Unlock()
		if fail {
			return gridError(t, r.stream, cqlerr.CodeInvalid)
		}
		if r.key == 9 {
			return typedTestResponse(t, 4, r.stream, runtimeRowsBody([]byte("x")))
		}
		at := 0
		if r.pageState != "" {
			at, _ = strconv.Atoi(r.pageState[1:])
		}
		if r.pageState == "o3" {
			return typedTestResponse(t, 4, r.stream, runtimeRowsBody([]byte("e3")))
		}
		n := len(data) - at
		if r.pageSize >= 0 {
			n = min(n, int(r.pageSize))
		}
		n = min(n, 3)
		var rows []string
		for _, c := range data[at : at+n] {
			rows = append(rows, string(c))
		}
		var token []byte
		if at+n < len(data) {
			token = []byte("o" + strconv.Itoa(at+n))
		}
		return typedTestResponse(t, 4, r.stream, runtimeRowsBody(token, rows...))
	}
}

type shortPageFixture struct {
	ctx    context.Context
	s      *Session
	srv    *gridServer
	server *shortPageServer
	p      *Prepared[int32, []byte]
}

func newShortPageFixture(t *testing.T) *shortPageFixture {
	t.Helper()
	s, _, peers := runtimeTestSession(t, 1)
	server := &shortPageServer{}
	srv := newGridServer(t, peers[0], server.answer(t))
	t.Cleanup(func() { srv.stop(t, peers[0]) })
	t.Cleanup(func() { _ = s.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	p, err := s.Prepare(ctx, gridSelect())
	if err != nil {
		t.Fatal(err)
	}
	return &shortPageFixture{ctx: ctx, s: s, srv: srv, server: server, p: p}
}

// stateAt returns the page state the server resumes at, as a page returns
// it: the state after a page of n rows from the start.
func (f *shortPageFixture) stateAt(t *testing.T, n int) cql.PageState {
	t.Helper()
	page, err := f.p.RunPage(f.ctx, gridKey, cql.PageState{}, n)
	if err != nil {
		t.Fatal(err)
	}
	_ = page.Close()
	return page.State()
}

func joinRows(rows [][]byte) string {
	var b strings.Builder
	for _, r := range rows {
		b.Write(r)
	}
	return b.String()
}

// TestFailedCallHandles checks that Run, RunFrom, RunPage, Worker.Run and
// Worker.RunPage that fail return a handle whose Err and Close are the error
// and whose state is the one the call took, the start state for Run, so a
// checkpoint loop resumes there instead of reading the scan as complete.
// The zero handles keep reporting complete.
func TestFailedCallHandles(t *testing.T) {
	f := newShortPageFixture(t)
	at3 := f.stateAt(t, 3)
	if !at3.More() {
		t.Fatalf("state after 3 rows = %v", at3)
	}
	f.server.failing("", true)
	f.server.failing("o3", true)
	w, err := f.p.Worker()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	checkRows := func(name string, rows Rows[[]byte], err error, want cql.PageState) {
		t.Helper()
		if err == nil {
			t.Fatalf("%s: no error", name)
		}
		var row []byte
		if rows.Err() != err || rows.Close() != err || rows.NextInto(&row) || !rows.PageStart().Equal(want) {
			t.Fatalf("%s: Err %v, Close %v, PageStart %v; want %v and %v", name, rows.Err(), rows.Close(), rows.PageStart(), err, want)
		}
		if _, err := rows.Retain(); !errors.Is(err, cqlerr.ErrNoCurrentRow) {
			t.Fatalf("%s: Retain = %v", name, err)
		}
		if _, err := rows.CloneRow(); !errors.Is(err, cqlerr.ErrNoCurrentRow) {
			t.Fatalf("%s: CloneRow = %v", name, err)
		}
		if rows.Columns().Len() != 0 {
			t.Fatalf("%s: Columns %v", name, rows.Columns())
		}
		var failure *cqlerr.ExecutionError
		if errors.As(err, &failure) && rows.Result().Attempts != failure.Result.Attempts {
			t.Fatalf("%s: Result %+v, want the error's %+v", name, rows.Result(), failure.Result)
		}
	}
	checkPage := func(name string, page Page[[]byte], err error, want cql.PageState) {
		t.Helper()
		if err == nil {
			t.Fatalf("%s: no error", name)
		}
		var row []byte
		if page.Err() != err || page.Close() != err || page.NextInto(&row) || page.Remaining() != 0 || !page.State().Equal(want) {
			t.Fatalf("%s: Err %v, Close %v, State %v; want %v and %v", name, page.Err(), page.Close(), page.State(), err, want)
		}
		if _, err := page.Retain(); !errors.Is(err, cqlerr.ErrNoCurrentRow) {
			t.Fatalf("%s: Retain = %v", name, err)
		}
		if _, err := page.CloneRow(); !errors.Is(err, cqlerr.ErrNoCurrentRow) {
			t.Fatalf("%s: CloneRow = %v", name, err)
		}
		if page.Columns().Len() != 0 {
			t.Fatalf("%s: Columns %v", name, page.Columns())
		}
		var failure *cqlerr.ExecutionError
		if errors.As(err, &failure) && page.Result().Attempts != failure.Result.Attempts {
			t.Fatalf("%s: Result %+v, want the error's %+v", name, page.Result(), failure.Result)
		}
	}
	rows, err := f.p.Run(f.ctx, gridKey)
	checkRows("Run", rows, err, cql.PageState{})
	rows, err = f.p.RunFrom(f.ctx, gridKey, at3)
	checkRows("RunFrom", rows, err, at3)
	opts, err := f.s.CompileOptions(execopt.Options{})
	if err != nil {
		t.Fatal(err)
	}
	rows, err = f.p.RunFrom(f.ctx, gridKey, at3, opts, opts)
	checkRows("RunFrom, two options", rows, err, at3)
	rows, err = w.Run(f.ctx, gridKey)
	checkRows("Worker.Run", rows, err, cql.PageState{})
	page, err := f.p.RunPage(f.ctx, gridKey, at3, 2)
	checkPage("RunPage", page, err, at3)
	page, err = f.p.RunPage(f.ctx, gridKey, at3, -1)
	checkPage("RunPage, bad size", page, err, at3)
	page, err = w.RunPage(f.ctx, gridKey, at3, 2)
	checkPage("Worker.RunPage", page, err, at3)
	page, err = w.RunPage(f.ctx, gridKey, at3, -1)
	checkPage("Worker.RunPage, bad size", page, err, at3)

	// A checkpoint loop keeps the failed call's state and resumes there.
	f.server.failing("", false)
	state := at3
	var got string
	for attempt := 0; !state.Complete(); attempt++ {
		if attempt == 1 {
			f.server.failing("o3", false)
		}
		if attempt > 2 {
			t.Fatal("the scan did not finish")
		}
		rows, err := f.p.RunFrom(f.ctx, gridKey, state)
		if err == nil {
			for row, rerr := range rows.All(nil) {
				if rerr != nil {
					err = rerr
					break
				}
				got += string(*row)
			}
		}
		state = rows.PageStart()
	}
	if got != "defgh" {
		t.Fatalf("checkpoint loop read %q, want defgh", got)
	}

	if !(Rows[[]byte]{}).PageStart().Complete() || !(Page[[]byte]{}).State().Complete() {
		t.Fatal("a zero handle is not complete")
	}
}

// TestReadPage checks that ReadPage fills a page across short and empty
// pages, asking each time for the rows still missing, returns the state
// after its last row, and returns nothing for a complete state without a
// request; that a failure returns the rows of whole pages before it with the
// state of the failed page; that a server making no progress fails it; and
// that a bad n is rejected.
func TestReadPage(t *testing.T) {
	f := newShortPageFixture(t)
	sent := len(f.srv.sent())
	rows, next, res, err := f.p.ReadPage(f.ctx, gridKey, cql.PageState{}, 5)
	if err != nil || joinRows(rows) != "abcde" || !next.More() || res.FetchedRows != 5 {
		t.Fatalf("ReadPage(start, 5) = %q, %v, %d rows fetched, %v", joinRows(rows), next, res.FetchedRows, err)
	}
	var sizes []int32
	for _, r := range f.srv.sent()[sent:] {
		sizes = append(sizes, r.pageSize)
	}
	if len(sizes) != 3 || sizes[0] != 5 || sizes[1] != 2 || sizes[2] != 2 {
		t.Fatalf("page sizes sent = %v, want [5 2 2]", sizes)
	}
	rows[0][0] = 'z' // rows are owned
	rest, done, _, err := f.p.ReadPage(f.ctx, gridKey, next, 5)
	if err != nil || joinRows(rest) != "fgh" || !done.Complete() {
		t.Fatalf("ReadPage(next, 5) = %q, %v, %v", joinRows(rest), done, err)
	}
	sent = len(f.srv.sent())
	none, still, _, err := f.p.ReadPage(f.ctx, gridKey, done, 5)
	if err != nil || len(none) != 0 || !still.Complete() || len(f.srv.sent()) != sent {
		t.Fatalf("ReadPage(complete) = %d rows, %v, %v, %d requests", len(none), still, err, len(f.srv.sent())-sent)
	}

	// A failed fetch keeps the rows of the pages before it.
	f.server.failing("e3", true)
	rows, next, res, err = f.p.ReadPage(f.ctx, gridKey, cql.PageState{}, 5)
	if err == nil || joinRows(rows) != "abc" || !next.More() || res.FetchedRows != 3 {
		t.Fatalf("failed ReadPage = %q, %v, %d rows fetched, %v", joinRows(rows), next, res.FetchedRows, err)
	}
	if _, ok := errors.AsType[*cqlerr.ExecutionError](err); !ok {
		t.Fatalf("failed ReadPage error %T, want an ExecutionError", err)
	}
	f.server.failing("e3", false)
	rows, _, _, err = f.p.ReadPage(f.ctx, gridKey, next, 2)
	if err != nil || joinRows(rows) != "de" {
		t.Fatalf("ReadPage from the failed state = %q, %v", joinRows(rows), err)
	}

	if _, _, _, err := f.p.ReadPage(f.ctx, 9, cql.PageState{}, 5); !errors.Is(err, cqlerr.ErrPagingNoProgress) {
		t.Fatalf("ReadPage without progress = %v, want ErrPagingNoProgress", err)
	}
	for _, pageSize := range []int{0, -1, cql.Unpaged + 1} {
		var verr *cql.ValidationError
		if _, st, _, err := f.p.ReadPage(f.ctx, gridKey, next, pageSize); !errors.As(err, &verr) || verr.Field != "pageSize" || !st.Equal(next) || cqlerr.ExecutionStatusOf(err) != cqlerr.NotExecuted {
			t.Fatalf("ReadPage(pageSize=%d) = %v, %v; want a not-executed ValidationError of pageSize and the state back", pageSize, st, err)
		}
	}
	opts, err := f.s.CompileOptions(execopt.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := f.p.ReadPage(f.ctx, gridKey, next, 1, opts, opts); err == nil {
		t.Fatal("ReadPage accepted two options")
	}
	rows, _, _, err = f.p.ReadPage(f.ctx, gridKey, cql.PageState{}, cql.Unpaged)
	if err != nil || joinRows(rows) != "abcdefgh" {
		t.Fatalf("ReadPage(Unpaged) = %q, %v", joinRows(rows), err)
	}
}

// TestPages checks that Pages yields every page in order, the empty one
// included, with and without prefetch, that each page's State resumes after
// it, that a break discards the page fetched ahead, that a failure is
// yielded with the state of the failed page, from which Pages resumes, and
// that a complete state yields nothing.
func TestPages(t *testing.T) {
	for _, prefetch := range []bool{true, false} {
		t.Run(strconv.FormatBool(prefetch), func(t *testing.T) {
			f := newShortPageFixture(t)
			opts, err := f.s.CompileOptions(execopt.Options{PageSize: 3, Prefetch: cql.Some(prefetch)})
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			var last cql.PageState
			for page, err := range f.p.Pages(f.ctx, gridKey, cql.PageState{}, opts) {
				if err != nil {
					t.Fatal(err)
				}
				rows, err := Collect(page.All(nil))
				if err != nil {
					t.Fatal(err)
				}
				got = append(got, joinRows(rows))
				last = page.State()
			}
			if strings.Join(got, "|") != "abc||def|gh" || !last.Complete() {
				t.Fatalf("pages %q, last state %v", got, last)
			}

			for range f.p.Pages(f.ctx, gridKey, cql.PageState{}, opts) {
				break
			}

			f.server.failing("o6", true)
			var failed cql.PageState
			got = nil
			for page, err := range f.p.Pages(f.ctx, gridKey, cql.PageState{}, opts) {
				if err != nil {
					if page.Err() != err {
						t.Fatalf("failed page Err %v, want %v", page.Err(), err)
					}
					failed = page.State()
					continue
				}
				rows, _ := Collect(page.All(nil))
				got = append(got, joinRows(rows))
			}
			if strings.Join(got, "|") != "abc||def" || !failed.More() || failed.Cursor() != "AW82" {
				t.Fatalf("pages before the failure %q, failed state %v (%q)", got, failed, failed.Cursor())
			}
			f.server.failing("o6", false)
			got = nil
			for page, err := range f.p.Pages(f.ctx, gridKey, failed, opts) {
				if err != nil {
					t.Fatal(err)
				}
				rows, _ := Collect(page.All(nil))
				got = append(got, joinRows(rows))
			}
			if strings.Join(got, "|") != "gh" {
				t.Fatalf("pages resumed %q, want gh", got)
			}

			for range f.p.Pages(f.ctx, gridKey, last, opts) {
				t.Fatal("a complete state yielded a page")
			}
			for _, err := range f.p.Pages(f.ctx, 9, cql.PageState{}, opts) {
				if err != nil {
					if !errors.Is(err, cqlerr.ErrPagingNoProgress) {
						t.Fatalf("Pages without progress = %v", err)
					}
				}
			}
			for page, err := range f.p.Pages(f.ctx, gridKey, last, opts, opts) {
				if err == nil || !page.State().Equal(last) {
					t.Fatalf("Pages with two options = %v, %v", page.State(), err)
				}
			}
		})
	}
}

// TestClosedHandleReuse checks that closing a page or rows again, after
// they released their pooled query, leaves alone the execution another
// goroutine runs on that query meanwhile. The window is narrow; the session
// package's TestPage/Close/AgainLeavesTheQueryAlone pins it down.
func TestClosedHandleReuse(t *testing.T) {
	f := newShortPageFixture(t)
	opts, err := f.s.CompileOptions(execopt.Options{PageSize: 3})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for g := range 4 {
		wg.Go(func() {
			for range 100 {
				var got string
				if g%2 == 0 {
					page, err := f.p.RunPage(f.ctx, gridKey, cql.PageState{}, 3, opts)
					if err != nil {
						errs <- err
						return
					}
					rows, err := Collect(page.All(nil))
					if err == nil {
						err = page.Close()
					}
					if err != nil {
						errs <- err
						return
					}
					got = joinRows(rows)
				} else {
					r, err := f.p.Run(f.ctx, gridKey, opts)
					if err != nil {
						errs <- err
						return
					}
					rows, err := Collect(r.All(nil))
					if err == nil {
						err = r.Close()
					}
					if err != nil {
						errs <- err
						return
					}
					got = joinRows(rows)
				}
				if want := map[bool]string{true: "abc", false: "abcdefgh"}[g%2 == 0]; got != want {
					errs <- errors.New("rows " + got + ", want " + want)
					return
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}
