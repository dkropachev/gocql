// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cqltrace

import (
	"context"
	"errors"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/retry"
)

func TestNodes(t *testing.T) {
	a, b, c := netip.MustParseAddr("10.0.0.1"), netip.MustParseAddr("10.0.0.2"), netip.MustParseAddr("10.0.0.3")
	info := Info{Coordinator: a, Events: []Event{{Source: b}, {Source: a}, {}, {Source: c}, {Source: b}}}
	if got := info.Nodes(); !slices.Equal(got, []netip.Addr{a, b, c}) {
		t.Fatalf("Nodes() = %v", got)
	}
	if got := (Info{}).Nodes(); len(got) != 0 {
		t.Fatalf("empty Nodes() = %v", got)
	}
}

func TestString(t *testing.T) {
	event := cql.MinTimeUUID(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
	info := Info{
		Ref:         cql.CQLTraceRef{ID: cql.UUID{15: 1}},
		Coordinator: netip.MustParseAddr("10.0.0.1"),
		Duration:    1500 * time.Microsecond,
		Events:      []Event{{ID: event, Activity: "Parsing", Source: netip.MustParseAddr("10.0.0.2"), Elapsed: 42 * time.Microsecond}},
	}
	got := info.String()
	for _, want := range []string{"Tracing session: " + info.Ref.ID.String(), "coordinator 10.0.0.1, client -", "duration 1.5ms", " Parsing | 2026-01-02 03:04:05.000000 | 10.0.0.2 | 42\n"} {
		if !strings.Contains(got, want) {
			t.Fatalf("String() lacks %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "page") {
		t.Fatalf("String() of an Info without a Ref names a page:\n%s", got)
	}
	info.Ref = cql.CQLTraceRef{ID: info.Ref.ID, Page: 2, Attempt: 3, Failed: true, Speculative: true}
	if got := info.String(); !strings.HasPrefix(got, "Tracing session: "+info.Ref.ID.String()+" (page 2, attempt 3, failed, speculative)\n") {
		t.Fatalf("String() with a Ref:\n%s", got)
	}
}

func TestSessionStatementColumns(t *testing.T) {
	cassandra, scylla := sessionStatement(false), sessionStatement(true)
	for _, column := range []string{"request_size", "response_size"} {
		if strings.Contains(cassandra.CQL, column) {
			t.Fatalf("Cassandra statement selects %s: %s", column, cassandra.CQL)
		}
		if !strings.Contains(scylla.CQL, column) {
			t.Fatalf("ScyllaDB statement lacks %s: %s", column, scylla.CQL)
		}
	}
	parameters := cql.MapType(cql.TextType, cql.TextType)
	types := map[string]cql.DataType{
		"coordinator": cql.InetType, "client": cql.InetType, "started_at": cql.TimestampType,
		"duration": cql.IntType, "command": cql.TextType, "request": cql.TextType, "parameters": parameters,
		"request_size": cql.IntType, "response_size": cql.IntType,
	}
	for _, statement := range []cql.Statement[cql.UUID, sessionRow]{cassandra, scylla} {
		var columns []cql.ColumnSpec
		for _, name := range strings.Split(strings.TrimSuffix(strings.TrimPrefix(statement.CQL, "SELECT "), " FROM system_traces.sessions WHERE session_id = ?"), ", ") {
			columns = append(columns, cql.ColumnSpec{Name: name, Type: types[name]})
		}
		// Every selected column has a field and every field a selected column.
		if _, err := statement.Rows.Compile(cql.NewColumns(columns...)); err != nil {
			t.Fatalf("%s: %v", statement.CQL, err)
		}
	}
}

func TestFill(t *testing.T) {
	row := sessionRow{
		Coordinator: cql.Nullable[netip.Addr]{Value: netip.MustParseAddr("10.0.0.1"), Valid: true},
		Started:     cql.Nullable[cql.Timestamp]{Value: 1000, Valid: true},
		Duration:    cql.Nullable[int32]{Value: 250, Valid: true},
		Parameters:  cql.Nullable[map[string]string]{Value: map[string]string{"query": "SELECT 1"}, Valid: true},
		RequestSize: cql.Nullable[int32]{Value: 7, Valid: true},
	}
	var info Info
	row.fill(&info)
	if info.Started.UnixMilli() != 1000 || info.Duration != 250*time.Microsecond || info.Parameters["query"] != "SELECT 1" {
		t.Fatalf("fill = %+v", info)
	}
	if !info.RequestSize.Set || info.RequestSize.Value != 7 || info.ResponseSize.Set || info.Client.IsValid() {
		t.Fatalf("fill optional fields = %+v", info)
	}
}

func TestNotReady(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	read := errors.New("read failed")
	if err := notReady(ctx, read); err != read {
		t.Fatalf("live ctx: %v", err)
	}
	cancel()
	err := notReady(ctx, context.Canceled)
	if !errors.Is(err, ErrNotReady) || !errors.Is(err, context.Canceled) {
		t.Fatalf("ended ctx: %v", err)
	}
	if err := wait(ctx, time.Hour); !errors.Is(err, ErrNotReady) || !errors.Is(err, context.Canceled) {
		t.Fatalf("wait: %v", err)
	}
}

// TestReadOptions checks that Fetch reads at ONE unless Fetcher.Consistency
// is set, and that its reads are idempotent, untraced, never
// speculate and leave the session's hooks out, so the profile's CQL trace
// sampler is never offered a trace read. The session package's
// TestCQLTraceReadOptions runs these options against a profile that samples
// and speculates.
func TestReadOptions(t *testing.T) {
	if got := (Fetcher{}).consistency(); got != cql.ConsistencyOne {
		t.Fatalf("unset Consistency reads at %v, want ONE", got)
	}
	if got := (Fetcher{options: FetcherOptions{Consistency: cql.Some(cql.ConsistencyLocalOne)}}).consistency(); got != cql.ConsistencyLocalOne {
		t.Fatalf("Consistency LOCAL_ONE reads at %v", got)
	}
	o := readOptions(cql.ConsistencyLocalOne)
	if o.Consistency != cql.Some(cql.ConsistencyLocalOne) || o.Idempotent != cql.Some(true) || o.CQLTrace != cql.Some(false) || o.SessionHooks != cql.Some(false) {
		t.Fatalf("readOptions = %+v", o)
	}
	if _, ok := o.SpeculationPolicy.(retry.NoSpeculation); !ok {
		t.Fatalf("readOptions speculation %T, want retry.NoSpeculation", o.SpeculationPolicy)
	}
}

func TestSettle(t *testing.T) {
	events := func(n int) []Event { return make([]Event, n) }
	// reads returns each count in turn, then repeats the last one.
	reads := func(counts ...int) (func(context.Context) ([]Event, error), *int) {
		calls := new(int)
		return func(context.Context) ([]Event, error) {
			i := min(*calls, len(counts)-1)
			*calls++
			return events(counts[i]), nil
		}, calls
	}
	fast := Fetcher{options: FetcherOptions{Settle: cql.Some(time.Millisecond)}}
	// bounded keeps a settle loop that never settles from hanging the suite.
	bounded := func(t *testing.T) context.Context {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		t.Cleanup(cancel)
		return ctx
	}

	t.Run("Stable", func(t *testing.T) {
		info := Info{Events: events(2)}
		read, calls := reads(2)
		if err := fast.settle(bounded(t), &info, read); err != nil || !info.Settled || len(info.Events) != 2 || *calls != 1 {
			t.Fatalf("err %v, settled %v, events %d, reads %d", err, info.Settled, len(info.Events), *calls)
		}
	})
	t.Run("Growing", func(t *testing.T) {
		info := Info{Events: events(1)}
		read, calls := reads(2, 3, 3)
		if err := fast.settle(bounded(t), &info, read); err != nil || !info.Settled || len(info.Events) != 3 || *calls != 3 {
			t.Fatalf("err %v, settled %v, events %d, reads %d", err, info.Settled, len(info.Events), *calls)
		}
	})
	t.Run("ShrinkingKeepsLargerRead", func(t *testing.T) {
		info := Info{Events: events(3)}
		read, calls := reads(1, 3)
		if err := fast.settle(bounded(t), &info, read); err != nil || !info.Settled || len(info.Events) != 3 || *calls != 2 {
			t.Fatalf("err %v, settled %v, events %d, reads %d", err, info.Settled, len(info.Events), *calls)
		}
	})
	t.Run("Off", func(t *testing.T) {
		info := Info{Events: events(1)}
		read, calls := reads(5)
		if err := (Fetcher{options: FetcherOptions{Settle: cql.Some[time.Duration](0)}}).settle(bounded(t), &info, read); err != nil || info.Settled || *calls != 0 {
			t.Fatalf("err %v, settled %v, reads %d", err, info.Settled, *calls)
		}
	})
	t.Run("DefaultWaits200ms", func(t *testing.T) {
		info := Info{Events: events(1)}
		read, _ := reads(1)
		start := time.Now()
		if err := (Fetcher{}).settle(bounded(t), &info, read); err != nil || !info.Settled {
			t.Fatalf("err %v, settled %v", err, info.Settled)
		}
		if elapsed := time.Since(start); elapsed < 200*time.Millisecond {
			t.Fatalf("settled after %v, want at least 200ms", elapsed)
		}
	})
	t.Run("ContextEndsWhileSettling", func(t *testing.T) {
		ctx, cancel := context.WithCancel(bounded(t))
		info := Info{Events: events(1)}
		calls := 0
		read := func(context.Context) ([]Event, error) {
			calls++
			cancel()
			return nil, context.Canceled
		}
		if err := fast.settle(ctx, &info, read); err != nil || info.Settled || len(info.Events) != 1 || calls != 1 {
			t.Fatalf("err %v, settled %v, events %d, reads %d", err, info.Settled, len(info.Events), calls)
		}
		// A context that has already ended stops the wait before any read.
		calls = 0
		if err := fast.settle(ctx, &info, read); err != nil || info.Settled || calls != 0 {
			t.Fatalf("ended ctx: err %v, settled %v, reads %d", err, info.Settled, calls)
		}
	})
	t.Run("ReadError", func(t *testing.T) {
		info := Info{Events: events(1)}
		failure := errors.New("read failed")
		read := func(context.Context) ([]Event, error) { return nil, failure }
		if err := fast.settle(bounded(t), &info, read); err != failure || info.Settled {
			t.Fatalf("err %v, settled %v", err, info.Settled)
		}
	})
}

func TestFetchReadiness(t *testing.T) {
	ready := sessionRow{Duration: cql.Nullable[int32]{Value: 1500, Valid: true}, Command: cql.Nullable[string]{Value: "QUERY", Valid: true}}
	notYet := sessionRow{Command: cql.Nullable[string]{Value: "QUERY", Valid: true}}
	type sessionRead struct {
		row   sessionRow
		found bool
		err   error
	}
	// reader returns each result in turn, then repeats the last one, and
	// counts the reads.
	reader := func(results ...sessionRead) (func(context.Context) (sessionRow, bool, error), *int) {
		calls := new(int)
		return func(context.Context) (sessionRow, bool, error) {
			r := results[min(*calls, len(results)-1)]
			*calls++
			return r.row, r.found, r.err
		}, calls
	}
	events := func(counts ...int) (func(context.Context) ([]Event, error), *int) {
		calls := new(int)
		return func(context.Context) ([]Event, error) {
			n := counts[min(*calls, len(counts)-1)]
			*calls++
			return make([]Event, n), nil
		}, calls
	}
	fast := Fetcher{options: FetcherOptions{Poll: cql.Some(time.Millisecond), Settle: cql.Some(time.Millisecond)}}
	id := cql.NewRandomUUID()
	bounded := func(t *testing.T) context.Context {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		t.Cleanup(cancel)
		return ctx
	}

	// The session is ready once its row has a duration and an event is
	// visible: an absent row, a row without a duration and a ready row
	// without events all poll again.
	t.Run("PollsUntilReady", func(t *testing.T) {
		readSession, sessionReads := reader(sessionRead{}, sessionRead{row: notYet, found: true}, sessionRead{row: ready, found: true})
		readEvents, eventReads := events(0, 2)
		info, err := fast.fetch(bounded(t), cql.CQLTraceRef{ID: id}, readSession, readEvents)
		if err != nil {
			t.Fatal(err)
		}
		if info.Ref.ID != id || info.Duration != 1500*time.Microsecond || info.Command != "QUERY" || len(info.Events) != 2 || !info.Settled {
			t.Fatalf("info %+v", info)
		}
		// Two polls before the row was ready, one that found no events,
		// one ready; then a settling read of the events.
		if *sessionReads != 4 || *eventReads != 3 {
			t.Fatalf("session reads %d, event reads %d", *sessionReads, *eventReads)
		}
	})
	t.Run("NotReady", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		readSession, _ := reader(sessionRead{row: notYet, found: true})
		readEvents, _ := events(0)
		info, err := fast.fetch(ctx, cql.CQLTraceRef{ID: id}, readSession, readEvents)
		if !errors.Is(err, ErrNotReady) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err %v, want ErrNotReady and the context's error", err)
		}
		if info.Ref.ID != id || info.Events != nil {
			t.Fatalf("info %+v", info)
		}
	})
	// MaxWait bounds the wait when ctx does not: a session never ready
	// fails with ErrNotReady once it passes.
	t.Run("MaxWait", func(t *testing.T) {
		readSession, _ := reader(sessionRead{row: notYet, found: true})
		readEvents, _ := events(0)
		f := fast
		f.options.MaxWait = cql.Some(20 * time.Millisecond)
		start := time.Now()
		info, err := f.fetch(context.Background(), cql.CQLTraceRef{ID: id}, readSession, readEvents)
		if !errors.Is(err, ErrNotReady) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err %v, want ErrNotReady and context.DeadlineExceeded", err)
		}
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Fatalf("waited %v past MaxWait", elapsed)
		}
		if info.Ref.ID != id {
			t.Fatalf("info %+v", info)
		}
		// MaxWait off leaves ctx alone to bound the wait.
		f.options.MaxWait = cql.Some[time.Duration](0)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()
		if _, err := f.fetch(ctx, cql.CQLTraceRef{ID: id}, readSession, readEvents); !errors.Is(err, ErrNotReady) || ctx.Err() == nil {
			t.Fatalf("err %v before ctx ended", err)
		}
	})
	// A read the ended context fails reports ErrNotReady too.
	t.Run("ReadFailsAsContextEnds", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		readSession := func(context.Context) (sessionRow, bool, error) {
			cancel()
			return sessionRow{}, false, context.Canceled
		}
		readEvents, _ := events(0)
		if _, err := fast.fetch(ctx, cql.CQLTraceRef{ID: id}, readSession, readEvents); !errors.Is(err, ErrNotReady) || !errors.Is(err, context.Canceled) {
			t.Fatalf("err %v", err)
		}
	})
	// Any other read failure is returned as it is, not as ErrNotReady.
	t.Run("ReadError", func(t *testing.T) {
		failure := errors.New("read failed")
		readSession, sessionReads := reader(sessionRead{err: failure})
		readEvents, _ := events(0)
		if _, err := fast.fetch(bounded(t), cql.CQLTraceRef{ID: id}, readSession, readEvents); err != failure || *sessionReads != 1 {
			t.Fatalf("err %v after %d reads", err, *sessionReads)
		}
		readSession, _ = reader(sessionRead{row: ready, found: true})
		readEvents = func(context.Context) ([]Event, error) { return nil, failure }
		if _, err := fast.fetch(bounded(t), cql.CQLTraceRef{ID: id}, readSession, readEvents); err != failure {
			t.Fatalf("event read: err %v", err)
		}
	})
	// A zero reference names no session: Fetch fails at once instead of
	// polling until MaxWait passes.
	t.Run("ZeroRef", func(t *testing.T) {
		start := time.Now()
		ref := cql.CQLTraceRef{Page: 1, Attempt: 2}
		info, err := Fetch(context.Background(), nil, ref)
		if v, ok := errors.AsType[*cql.ValidationError](err); !ok || v.Field != "ref" || info.Ref != ref {
			t.Fatalf("err %v, info %+v", err, info)
		}
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Fatalf("zero ref waited %v", elapsed)
		}
	})
	t.Run("NilSession", func(t *testing.T) {
		info, err := Fetch(context.Background(), nil, cql.CQLTraceRef{ID: id})
		if _, ok := errors.AsType[*cql.ValidationError](err); !ok || info.Ref.ID != id {
			t.Fatalf("err %v, info %+v", err, info)
		}
	})
}

// TestFetcherDurations checks that NewFetcher accepts unset durations, which
// Fetch reads as their defaults, cql.Some[time.Duration](0) for MaxWait and Settle, and
// rejects a negative duration, and a zero Poll, by field name before any Fetch.
func TestFetcherDurations(t *testing.T) {
	for _, o := range []FetcherOptions{{}, {MaxWait: cql.Some[time.Duration](0), Settle: cql.Some[time.Duration](0), Poll: cql.Some(time.Millisecond)}, {MaxWait: cql.Some(time.Second), Settle: cql.Some(time.Second)}} {
		if _, err := NewFetcher(o); err != nil {
			t.Errorf("%+v: %v", o, err)
		}
	}
	for _, c := range []struct {
		field string
		o     FetcherOptions
	}{
		{"MaxWait", FetcherOptions{MaxWait: cql.Some(-time.Second)}},
		{"Settle", FetcherOptions{Settle: cql.Some(-time.Second)}},
		{"Poll", FetcherOptions{Poll: cql.Some(-time.Millisecond)}},
		{"Poll", FetcherOptions{Poll: cql.Some[time.Duration](0)}},
	} {
		field, o := c.field, c.o
		f, err := NewFetcher(o)
		if v, ok := errors.AsType[*cql.ValidationError](err); !ok || v.Field != field {
			t.Errorf("%s: err %v", field, err)
		}
		if f != (Fetcher{}) {
			t.Errorf("%s: NewFetcher returned %+v with its error", field, f)
		}
	}
}

// TestFetcherZeroRef checks that a Fetcher fails a zero reference at once
// with a ValidationError of "ref", the only check left to Fetch.
func TestFetcherZeroRef(t *testing.T) {
	ref := cql.CQLTraceRef{}
	info, err := Fetcher{}.Fetch(context.Background(), nil, ref)
	if v, ok := errors.AsType[*cql.ValidationError](err); !ok || v.Field != "ref" || info.Ref != ref {
		t.Errorf("err %v, info %+v", err, info)
	}
}

// TestFetchAllZeroRef checks that FetchAll fails a zero reference's slot at
// once, as Fetch fails it, and reads the others.
func TestFetchAllZeroRef(t *testing.T) {
	refs := []cql.CQLTraceRef{{Attempt: 1}, {Attempt: 2}}
	infos, err := FetchAll(context.Background(), nil, refs)
	if len(infos) != 2 || infos[0].Ref != refs[0] || infos[1].Ref != refs[1] {
		t.Fatalf("infos %+v", infos)
	}
	if v, ok := errors.AsType[*cql.ValidationError](err); !ok || v.Field != "ref" {
		t.Fatalf("err %v", err)
	}
}

func TestFetchAll(t *testing.T) {
	ok, bad := cql.UUID{15: 1}, cql.UUID{15: 2}
	refs := []cql.CQLTraceRef{{ID: ok, Attempt: 1, Failed: true}, {ID: bad, Attempt: 2}, {ID: ok, Attempt: 3}}
	broken := errors.New("broken")
	var read []cql.UUID
	var attempts []int
	infos, err := fetchAll(context.Background(), refs, func(_ context.Context, ref cql.CQLTraceRef) (Info, error) {
		id := ref.ID
		read = append(read, id)
		attempts = append(attempts, ref.Attempt)
		if id == bad {
			return Info{Ref: cql.CQLTraceRef{ID: id}, Command: "partial"}, broken
		}
		return Info{Ref: cql.CQLTraceRef{ID: id}, Command: "QUERY"}, nil
	})
	if !slices.Equal(read, []cql.UUID{ok, bad, ok}) || !slices.Equal(attempts, []int{1, 2, 3}) {
		t.Fatalf("read %v, attempts %v", read, attempts)
	}
	if len(infos) != 3 || infos[0].Command != "QUERY" || infos[1].Ref.ID != bad || infos[1].Command != "" || infos[2].Command != "QUERY" {
		t.Fatalf("infos %+v", infos)
	}
	if infos[1].Ref != refs[1] || infos[0].Ref.Attempt != 0 {
		t.Fatalf("a failed slot's Ref is %+v, want %+v; a read one keeps fetch's", infos[1].Ref, refs[1])
	}
	if !errors.Is(err, broken) || !strings.Contains(err.Error(), bad.String()) {
		t.Fatalf("error %v", err)
	}
	if infos, err := fetchAll(context.Background(), nil, nil); len(infos) != 0 || err != nil {
		t.Fatalf("no refs: %v, %v", infos, err)
	}
	// With no references, neither public form reads the session.
	if infos, err := FetchAll(context.Background(), nil, nil); len(infos) != 0 || err != nil {
		t.Fatalf("FetchAll with no refs: %v, %v", infos, err)
	}
	if infos, err := (Fetcher{options: FetcherOptions{Settle: cql.Some[time.Duration](0)}}).FetchAll(context.Background(), nil, []cql.CQLTraceRef{}); len(infos) != 0 || err != nil {
		t.Fatalf("Fetcher.FetchAll with no refs: %v, %v", infos, err)
	}
}
