// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"errors"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/observe"
	"github.com/scylladb/gocql/v2/routing"
)

// TestPartitionOption checks that the Partition option gives a request the
// keyspace, table and token it routes by: an unprepared statement, which
// has no token of its own, and a prepared one, whose token it overrides. An
// empty Keyspace keeps the request's, and an empty Table is rejected.
func TestPartitionOption(t *testing.T) {
	s, _, _ := runtimeTestSession(t, 1)
	defer s.Close()
	admit := func(t *testing.T, b *Bound[cql.Bytes], part routing.Partition) routing.Info {
		t.Helper()
		var got observe.RequestStart
		hooks := observe.Hooks{Request: func(ctx context.Context, start observe.RequestStart) context.Context {
			got = start
			return ctx
		}}
		options, err := NewCompiledOptions(s, Options{Hooks: hooks, Partition: cql.Some(part)})
		if err != nil {
			t.Fatal(err)
		}
		if v := options.Values(); v.Partition != cql.Some(part) {
			t.Fatalf("Values().Partition = %+v, want %+v", v.Partition, part)
		}
		_, cancel, request, err := InternalAdmitExecution(context.Background(), s, b, options)
		if err != nil {
			t.Fatal(err)
		}
		cancel()
		request.InternalLogical.InternalFinish(cql.Result{}, context.Canceled)
		request.InternalLogical.releaseInput()
		return got.Routing
	}
	b := runtimeQuery(t)
	defer b.Close()
	info := admit(t, b, routing.Partition{Keyspace: "other", Table: "t2", Token: 7})
	if info.Keyspace != "other" || info.Table != "t2" || info.Token != cql.Some[int64](7) {
		t.Fatalf("unprepared routing = %+v, want other.t2 at token 7", info)
	}
	before := admit(t, b, routing.Partition{Table: "t2", Token: 7})
	if before.Table != "t2" || before.Token != cql.Some[int64](7) || before.Keyspace == "other" {
		t.Fatalf("routing without a Partition keyspace = %+v, want the request's keyspace, t2 at token 7", before)
	}

	columns := cql.NewColumns(cql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "value", Type: cql.BlobType})
	state, _ := preparedState(t, s, columns)
	handle := new(Prepared[cql.EmptyParams, cql.Bytes])
	storage := PreparedData(handle)
	storage.InternalState = state
	storage.params = codecTestMust(cql.NoParams.Compile(cql.NewColumns()))
	storage.rows = cql.OneColumn(cql.BytesViewCodec)
	pb := codecTestMust(BindBorrowed(handle, cql.EmptyParams{}))
	defer pb.Close()
	if info := admit(t, pb, routing.Partition{Table: "t3", Token: -5}); info.Table != "t3" || info.Token != cql.Some[int64](-5) {
		t.Fatalf("prepared routing = %+v, want t3 at token -5", info)
	}

	_, err := NewCompiledOptions(s, Options{Partition: cql.Some(routing.Partition{Keyspace: "ks", Token: 1})})
	if v, ok := errors.AsType[*cql.ValidationError](err); !ok || v.Field != "Partition.Table" {
		t.Fatalf("Partition without a table = %v, want a ValidationError of Partition.Table", err)
	}
}
