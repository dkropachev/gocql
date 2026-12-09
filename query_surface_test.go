// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql

import (
	"context"
	"errors"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/execopt"
)

// TestQueryBuildersWithoutSession runs the builders of Session.Query on a
// session-less Query: every method returns a copy, and Build fails with a
// cql.ValidationError instead of reaching a server.
func TestQueryBuildersWithoutSession(t *testing.T) {
	ctx := context.Background()
	defaults := execopt.Options{Consistency: cql.Some(cql.ConsistencyOne)}
	q := new(Session).Query()

	validation := func(name string, err error) {
		t.Helper()
		if !errors.As(err, new(*cql.ValidationError)) {
			t.Errorf("%s: Build = %v, want a cql.ValidationError", name, err)
		}
	}

	_, err := q.Insert("INSERT INTO ks.t (a) VALUES (?)").Options(defaults).Build(ctx)
	validation("Insert", err)
	_, err = q.Update("UPDATE ks.t SET a = ? WHERE k = 1").Options(defaults).Build(ctx)
	validation("Update", err)
	_, err = q.Update("UPDATE ks.t SET n = n + ? WHERE k = 1").AsCounterUpdate().Options(defaults).Unprepared().Build(ctx)
	validation("CounterUpdate", err)
	_, err = q.Delete("DELETE FROM ks.t WHERE k = 1").Unprepared().Options(defaults).Build(ctx)
	validation("Delete", err)
	_, err = q.Insert("INSERT INTO ks.t (a) VALUES (?) IF NOT EXISTS").ReturnsApplied[cql.EmptyRow]().Options(defaults).Build(ctx)
	validation("WriteReturning", err)

	for name, b := range map[string]SchemaBuilder{
		"Create":   q.Create("CREATE TABLE ks.t (k int PRIMARY KEY)"),
		"Alter":    q.Alter("ALTER TABLE ks.t ADD v int"),
		"Drop":     q.Drop("DROP TABLE ks.t"),
		"Truncate": q.Truncate("TRUNCATE ks.t"),
	} {
		_, err := b.Options(defaults).Build(ctx)
		validation(name, err)
	}

	_, err = q.Raw("SELECT 1").Options(defaults).PageSize(10).Build(ctx)
	validation("Raw", err)

	d := q.Describe("DESCRIBE KEYSPACES").Options(defaults).PageSize(10)
	_, err = d.Build(ctx)
	validation("Describe", err)

	batch := q.Batch().Options(defaults).Unlogged().Add()
	_, err = batch.Build(ctx)
	validation("Batch", err)
	returning := q.Batch().ReturnsApplied[cql.EmptyRow]().Options(defaults).Unlogged().Add()
	_, err = returning.Build(ctx)
	validation("BatchReturning", err)
}

// TestBuiltQueriesWithoutSession runs the verbs of the zero built queries,
// which have no session: each fails with a cql.ValidationError and sends
// nothing.
func TestBuiltQueriesWithoutSession(t *testing.T) {
	ctx := context.Background()
	var batch Batch

	var wr WriteReturning[cql.EmptyRow]
	if err := wr.AddTo(&batch, cql.IntValue(1)); err == nil {
		t.Error("the zero WriteReturning added itself to a batch")
	}
	var w Write
	if err := w.AddTo(&batch, cql.IntValue(1)); err == nil {
		t.Error("the zero Write added itself to a batch")
	}

	var d Describe
	if _, _, _, err := d.One(ctx); err == nil {
		t.Error("the zero Describe.One succeeded")
	}
	for _, err := range d.All(ctx) {
		if err == nil {
			t.Error("the zero Describe.All yielded a row")
		}
		break
	}
}

// TestResponseZero checks the zero Response is void and empty, and that
// ResponseKind names its values.
func TestResponseZero(t *testing.T) {
	var r Response
	if r.Kind() != VoidResponse {
		t.Errorf("Kind = %v, want %v", r.Kind(), VoidResponse)
	}
	if r.Columns().Len() != 0 {
		t.Errorf("Columns = %v", r.Columns())
	}
	_ = r.Result()
	if err := r.Err(); err != nil {
		t.Errorf("Err = %v", err)
	}
	for range r.All() {
		t.Error("the zero Response yielded a row")
	}
	if err := r.Close(); err != nil {
		t.Errorf("Close = %v", err)
	}
	for kind, want := range map[ResponseKind]string{VoidResponse: "void", RowsResponse: "rows", ResponseKind(9): "ResponseKind(9)"} {
		if got := kind.String(); got != want {
			t.Errorf("%d.String() = %q, want %q", uint8(kind), got, want)
		}
	}
}
