// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql

import (
	"context"
	"errors"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/execopt"
	implBinding "github.com/scylladb/gocql/v2/internal/binding"
)

// The shapes of the query types are checked by the compiler: only a Select
// has Returns, PageSize and One; only an update has AsCounterUpdate; a
// counter update has no Conditional.
var (
	_ func(context.Context, ...cql.Value) (cql.Result, error)                             = (*Write)(nil).Execute
	_ func(context.Context, ...cql.Value) (cql.CASRow[cql.DynamicRow], cql.Result, error) = (*WriteReturning[cql.DynamicRow])(nil).Execute
	_ func(context.Context, ...cql.Value) (cql.CASRow[cql.EmptyRow], cql.Result, error)   = (*WriteReturning[cql.EmptyRow])(nil).Execute
	_ func(context.Context, ...cql.Value) (cql.DynamicRow, bool, cql.Result, error)       = (*Select[cql.DynamicRow])(nil).One
	_ func(context.Context, ...cql.Value) (cql.Result, error)                             = (*Select[cql.DynamicRow])(nil).Status
	_ func(context.Context, ...cql.Value) (Response, error)                               = (*Raw)(nil).Execute
	_ func(context.Context) (cql.Result, error)                                           = (*Schema)(nil).Execute
	_ func(SelectBuilder[cql.DynamicRow]) SelectBuilder[string]                           = returnsString
	_ func(UpdateBuilder) CounterUpdateBuilder                                            = UpdateBuilder.AsCounterUpdate
	_ func(InsertBuilder) WriteReturningBuilder[cql.EmptyRow]                             = InsertBuilder.ReturnsApplied[cql.EmptyRow]
	_ func(UpdateBuilder) WriteReturningBuilder[cql.DynamicRow]                           = UpdateBuilder.ReturnsApplied[cql.DynamicRow]
	_ func(DeleteBuilder) WriteReturningBuilder[cql.EmptyRow]                             = DeleteBuilder.ReturnsApplied[cql.EmptyRow]
	_ func(Query, string) SelectBuilder[cql.DynamicRow]                                   = Query.Select
	_ func(Query, string) DescribeBuilder                                                 = Query.Describe
)

func returnsString(b SelectBuilder[cql.DynamicRow]) SelectBuilder[string] { return b.Returns[string]() }

func TestBuildCheck(t *testing.T) {
	ctx := context.Background()
	q := new(Session).Query()
	cases := map[string]func() error{
		"select/insert text": func() error { _, err := q.Select("INSERT INTO ks.t (k) VALUES (1)").Build(ctx); return err },
		"insert/select text": func() error { _, err := q.Insert("SELECT 1").Build(ctx); return err },
		"update/delete text": func() error { _, err := q.Update("DELETE FROM ks.t WHERE k = 1").Build(ctx); return err },
		"create/drop text":   func() error { _, err := q.Create("DROP TABLE ks.t").Build(ctx); return err },
		"describe/select":    func() error { _, err := q.Describe("SELECT 1").Build(ctx); return err },
		"empty":              func() error { _, err := q.Select("  ").Build(ctx); return err },
	}
	for name, f := range cases {
		if err := f(); !errors.As(err, new(*cql.ValidationError)) {
			t.Errorf("%s: Build = %v, want a ValidationError", name, err)
		}
	}
	// USE is refused by every verb, Raw included.
	if _, err := q.Raw("use ks").Build(ctx); !errors.Is(err, cqlerr.ErrUseStmt) {
		t.Errorf("Raw(USE) = %v, want ErrUseStmt", err)
	}
	if _, err := q.Do(ctx, "USE ks"); !errors.Is(err, cqlerr.ErrUseStmt) {
		t.Errorf("Do(USE) = %v, want ErrUseStmt", err)
	}
	// Leading whitespace and case are not a mismatch; DESC is DESCRIBE.
	for name, b := range map[string]spec{
		"select":   q.spec("  select v FROM ks.t", "SELECT"),
		"describe": q.spec("desc keyspace ks", "DESCRIBE", "DESC"),
		"raw":      q.spec("BEGIN BATCH APPLY BATCH"),
	} {
		if err := b.check(); err != nil {
			t.Errorf("%s: check = %v", name, err)
		}
	}
}

func TestBuilderDeclaresKind(t *testing.T) {
	s := new(Session)
	ctx := context.Background()
	// An IF in the text is not scanned: the verb says what the statement is.
	w, err := s.Query().Update("UPDATE ks.t SET v = 1 WHERE k = 1 IF v = 0").Unprepared().Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := implBinding.FromPublic(&w.eng.stmt); !got.Declared || got.Kind != cql.OrdinaryStatement || got.Idempotent || got.CounterUpdate {
		t.Errorf("Update: %+v", got)
	}
	c, err := s.Query().Insert("INSERT INTO ks.t (k) VALUES (1)").ReturnsApplied[cql.EmptyRow]().Unprepared().Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := implBinding.FromPublic(&c.eng.stmt); !got.Declared || got.Kind != cql.ConditionalStatement {
		t.Errorf("ReturnsApplied: %+v", got)
	}
	sel, err := s.Query().Select("SELECT v FROM ks.t").Unprepared().Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := implBinding.FromPublic(&sel.eng.stmt); !got.Declared || got.Kind != cql.OrdinaryStatement || !got.Idempotent {
		t.Errorf("Select: %+v", got)
	}
	r, err := s.Query().Select("SELECT v FROM ks.t").Returns[string]().Unprepared().Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := implBinding.FromPublic(&r.eng.stmt); !got.Declared || got.Kind != cql.OrdinaryStatement || !got.Idempotent || got.CQL != "SELECT v FROM ks.t" {
		t.Errorf("Returns: %+v", got)
	}
	cu, err := s.Query().Update("UPDATE ks.c SET n = n + ? WHERE k = 1").AsCounterUpdate().Unprepared().Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := implBinding.FromPublic(&cu.eng.stmt); !got.CounterUpdate || !got.Declared || got.Kind != cql.OrdinaryStatement || got.Idempotent {
		t.Errorf("AsCounterUpdate: %+v", got)
	}
	for name, kind := range map[string]cql.StatementKind{"create": cql.UnknownStatement} {
		sc, err := s.Query().Create("CREATE TABLE ks.t (k int PRIMARY KEY)").Build(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if got := implBinding.FromPublic(&sc.stmt); !got.Declared || got.Kind != kind {
			t.Errorf("%s: %+v", name, got)
		}
	}
	d, err := s.Query().Describe("DESCRIBE KEYSPACE ks").Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := implBinding.FromPublic(&d.stmt); !got.Declared || got.Kind != cql.UnknownStatement || !got.Idempotent {
		t.Errorf("Describe: %+v", got)
	}
}

func TestBuildersCopy(t *testing.T) {
	q := new(Session).Query().Select("SELECT v FROM ks.t")

	u := q.Unprepared()
	if q.unprepared || !u.unprepared {
		t.Fatal("Unprepared changed the receiver")
	}
	p := q.PageSize(7)
	if q.hasDefaults || q.defaults.PageSize.Set {
		t.Fatalf("PageSize changed the receiver: %+v", q.spec)
	}
	if got, ok := p.defaults.PageSize.Get(); !ok || got != 7 {
		t.Fatalf("copy defaults = %+v", p.defaults)
	}
	if n := p.PageSize(cql.Unpaged); p.defaults.PageSize.Value != 7 || n.defaults.PageSize.Value != cql.Unpaged {
		t.Fatal("chained PageSize changed an earlier builder")
	}
	o := q.PageSize(7).Options(execopt.Options{Consistency: cql.Some(cql.ConsistencyOne)})
	if o.defaults.PageSize.Set || o.defaults.Consistency.Value != cql.ConsistencyOne {
		t.Fatalf("Options kept the old page size or lost its own: %+v", o.defaults)
	}
	payload := []cql.PayloadEntry{{Key: "a", Value: []byte("1")}}
	o = q.Options(execopt.Options{CustomPayload: payload})
	payload[0].Key = "changed"
	if o.defaults.CustomPayload[0].Key != "a" {
		t.Fatal("the builder shares the caller's payload slice")
	}
	r := q.Unprepared().PageSize(4).Returns[int64]()
	if !r.unprepared || r.defaults.PageSize.Value != 4 {
		t.Fatalf("Returns dropped the mode or defaults: %+v", r.spec)
	}
}

func TestBuildFailsBeforeSending(t *testing.T) {
	ctx := context.Background()
	_, err := new(Session).Query().Select("SELECT v FROM ks.t").Unprepared().PageSize(-1).Build(ctx)
	var validation *cql.ValidationError
	if !errors.As(err, &validation) || validation.Field != "PageSize" {
		t.Fatalf("Build with an invalid page size = %v, want a PageSize ValidationError", err)
	}
}

func TestQueryWithoutSession(t *testing.T) {
	ctx := context.Background()
	var nilSession *Session
	var validation *cql.ValidationError
	if _, err := nilSession.Query().Select("SELECT 1").Build(ctx); !errors.As(err, &validation) || validation.Field != "session" {
		t.Errorf("Build with no session = %v", err)
	}
	if _, err := nilSession.Query().Describe("DESCRIBE KEYSPACE ks").Build(ctx); !errors.As(err, &validation) {
		t.Errorf("Describe.Build with no session = %v", err)
	}
	if _, err := nilSession.Query().Do(ctx, "SELECT 1"); !errors.As(err, &validation) {
		t.Errorf("Do with no session = %v", err)
	}
}

func TestZeroQueriesFail(t *testing.T) {
	ctx := context.Background()
	var validation *cql.ValidationError
	if _, found, _, err := new(Select[cql.DynamicRow]).One(ctx); found || !errors.As(err, &validation) || cqlerr.ExecutionStatusOf(err) != cqlerr.NotExecuted {
		t.Errorf("zero Select.One = %v", err)
	}
	if _, err := new(Select[cql.DynamicRow]).Status(ctx); !errors.As(err, &validation) {
		t.Errorf("zero Select.Status = %v", err)
	}
	for _, err := range new(Select[cql.DynamicRow]).All(ctx) {
		if !errors.As(err, &validation) {
			t.Errorf("zero Select.All = %v", err)
		}
	}
	if _, err := new(Write).Execute(ctx); !errors.As(err, &validation) {
		t.Errorf("zero Write.Execute = %v", err)
	}
	if _, _, err := new(WriteReturning[cql.EmptyRow]).Execute(ctx); !errors.As(err, &validation) {
		t.Errorf("zero WriteReturning.Execute = %v", err)
	}
	if _, err := new(Schema).Execute(ctx); !errors.As(err, &validation) {
		t.Errorf("zero Schema.Execute = %v", err)
	}
	if _, err := new(Raw).Execute(ctx); !errors.As(err, &validation) {
		t.Errorf("zero Raw.Execute = %v", err)
	}
	if err := new(Write).AddTo(new(Batch)); !errors.As(err, &validation) {
		t.Errorf("zero Write.AddTo = %v", err)
	}
}

type fakeServer struct {
	kind    cql.StatementKind
	markers cql.Columns
	columns cql.Columns
}

func (f fakeServer) ServerKind() cql.StatementKind { return f.kind }
func (f fakeServer) BindMarkers() cql.Columns      { return f.markers }
func (f fakeServer) Columns() cql.Columns          { return f.columns }

func TestCrossCheck(t *testing.T) {
	counter := cql.NewColumns(cql.ColumnSpec{Name: "n", Type: cql.CounterType})
	plain := cql.NewColumns(cql.ColumnSpec{Name: "v", Type: cql.IntType})
	applied := cql.NewColumns(cql.ColumnSpec{Name: "[applied]", Type: cql.BooleanType}, cql.ColumnSpec{Name: "v", Type: cql.IntType})
	cases := []struct {
		name   string
		check  crossCheck
		server fakeServer
		fail   bool
	}{
		{"ordinary ok", crossCheck{kind: cql.OrdinaryStatement}, fakeServer{kind: cql.OrdinaryStatement}, false},
		{"ordinary but server LWT", crossCheck{kind: cql.OrdinaryStatement}, fakeServer{kind: cql.ConditionalStatement}, true},
		{"ordinary but [applied] column, server silent", crossCheck{kind: cql.OrdinaryStatement}, fakeServer{kind: cql.UnknownStatement, columns: applied}, true},
		{"ordinary, rows without [applied]", crossCheck{kind: cql.OrdinaryStatement}, fakeServer{kind: cql.OrdinaryStatement, columns: plain}, false},
		{"conditional but server ordinary", crossCheck{kind: cql.ConditionalStatement}, fakeServer{kind: cql.OrdinaryStatement}, true},
		{"conditional ok", crossCheck{kind: cql.ConditionalStatement}, fakeServer{kind: cql.ConditionalStatement}, false},
		{"conditional, server silent", crossCheck{kind: cql.ConditionalStatement}, fakeServer{kind: cql.UnknownStatement}, false},
		{"unknown never fails", crossCheck{kind: cql.UnknownStatement}, fakeServer{kind: cql.ConditionalStatement}, false},
		{"counter ok", crossCheck{kind: cql.OrdinaryStatement, counter: true, checkCounter: true}, fakeServer{kind: cql.OrdinaryStatement, markers: counter}, false},
		{"declared counter, none bound", crossCheck{kind: cql.OrdinaryStatement, counter: true, checkCounter: true}, fakeServer{kind: cql.OrdinaryStatement, markers: plain}, true},
		{"undeclared counter bound", crossCheck{kind: cql.OrdinaryStatement, checkCounter: true}, fakeServer{kind: cql.OrdinaryStatement, markers: counter}, true},
	}
	for _, c := range cases {
		err := c.check.verify(c.server)
		if (err != nil) != c.fail || (err != nil && !errors.As(err, new(*cql.ValidationError))) {
			t.Errorf("%s: verify = %v, want failure %v", c.name, err, c.fail)
		}
	}
}
