//go:build integration

// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package integration

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	gocql "github.com/scylladb/gocql/v2"
	"github.com/scylladb/gocql/v2/cql"
)

// TestSessionQueries runs the built queries, whose verb declares the
// statement's kind, both prepared and unprepared.
func TestSessionQueries(t *testing.T) {
	t.Parallel()
	for _, unprepared := range []bool{false, true} {
		t.Run(fmt.Sprintf("Unprepared=%v", unprepared), func(t *testing.T) {
			t.Parallel()
			session := createV2SessionFromConfig(createV2Cluster(), t, true)
			defer session.Close()
			table := testTableName(t)
			cassandraDDL(t, session, fmt.Sprintf("CREATE TABLE %s(id int PRIMARY KEY, v int)", table))
			ctx := t.Context()
			q := session.Query()

			insertSQL := fmt.Sprintf("INSERT INTO %s(id, v) VALUES (?, ?)", table)
			selectSQL := fmt.Sprintf("SELECT v FROM %s WHERE id = ?", table)
			allSQL := fmt.Sprintf("SELECT id, v FROM %s", table)
			createSQL := fmt.Sprintf("INSERT INTO %s(id, v) VALUES (?, ?) IF NOT EXISTS", table)
			var (
				write  *gocql.Write
				read   *gocql.Select[cql.DynamicRow]
				scalar *gocql.Select[int32]
				all    *gocql.Select[cql.DynamicRow]
				create *gocql.WriteReturning[cql.EmptyRow]
				err    error
			)
			if unprepared {
				write, err = q.Insert(insertSQL).Unprepared().Build(ctx)
				require.NoError(t, err)
				read, err = q.Select(selectSQL).Unprepared().Build(ctx)
				require.NoError(t, err)
				scalar, err = q.Select(selectSQL).Unprepared().Returns[int32]().Build(ctx)
				require.NoError(t, err)
				all, err = q.Select(allSQL).Unprepared().PageSize(1).Build(ctx)
				require.NoError(t, err)
				create, err = q.Insert(createSQL).ReturnsApplied[cql.EmptyRow]().Unprepared().Build(ctx)
			} else {
				write, err = q.Insert(insertSQL).Build(ctx)
				require.NoError(t, err)
				read, err = q.Select(selectSQL).Build(ctx)
				require.NoError(t, err)
				scalar, err = q.Select(selectSQL).Returns[int32]().Build(ctx)
				require.NoError(t, err)
				all, err = q.Select(allSQL).PageSize(1).Build(ctx)
				require.NoError(t, err)
				create, err = q.Insert(createSQL).ReturnsApplied[cql.EmptyRow]().Build(ctx)
			}
			require.NoError(t, err)

			_, err = write.Execute(ctx, cql.IntValue(1), cql.IntValue(10))
			require.NoError(t, err)
			_, err = write.Execute(ctx, cql.IntValue(2), cql.IntValue(20))
			require.NoError(t, err)

			row, found, _, err := read.One(ctx, cql.IntValue(1))
			require.NoError(t, err)
			require.True(t, found)
			v, err := row.Get("v")
			require.NoError(t, err)
			require.NotNil(t, v)

			got, found, _, err := scalar.One(ctx, cql.IntValue(2))
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, int32(20), got)

			_, found, _, err = scalar.One(ctx, cql.IntValue(99))
			require.NoError(t, err)
			require.False(t, found)

			res, err := read.Status(ctx, cql.IntValue(1))
			require.NoError(t, err)
			require.NotZero(t, res.RequestID)

			rows := 0
			for _, err := range all.All(ctx) {
				require.NoError(t, err)
				rows++
			}
			require.Equal(t, 2, rows)

			// The IF in the text is the statement's own, declared by the verb.
			applied, _, err := create.Execute(ctx, cql.IntValue(3), cql.IntValue(30))
			require.NoError(t, err)
			require.True(t, applied.Applied)
			again, _, err := create.Execute(ctx, cql.IntValue(3), cql.IntValue(31))
			require.NoError(t, err)
			require.False(t, again.Applied)
			require.False(t, again.Previous.Set, "ReturnsApplied[cql.EmptyRow] decodes no existing row")
		})
	}
}

// TestQueryBatch builds batches of built writes: an ordinary one, and a
// conditional one, whose rows differ between ScyllaDB and Cassandra and are
// read through cql.DynamicRow.
func TestQueryBatch(t *testing.T) {
	t.Parallel()
	session := createV2SessionFromConfig(createV2Cluster(), t, true)
	defer session.Close()
	table := testTableName(t)
	cassandraDDL(t, session, fmt.Sprintf("CREATE TABLE %s(id int PRIMARY KEY, v int)", table))
	ctx := t.Context()
	q := session.Query()

	put, err := q.Insert(fmt.Sprintf("INSERT INTO %s(id, v) VALUES (?, ?)", table)).Build(ctx)
	require.NoError(t, err)
	claim, err := q.Insert(fmt.Sprintf("INSERT INTO %s(id, v) VALUES (?, ?) IF NOT EXISTS", table)).ReturnsApplied[cql.DynamicRow]().Build(ctx)
	require.NoError(t, err)

	plain, err := q.Batch().Add(put, put).Build(ctx)
	require.NoError(t, err)
	_, err = plain.Execute(ctx,
		[]cql.Value{cql.IntValue(1), cql.IntValue(10)},
		[]cql.Value{cql.IntValue(1), cql.IntValue(11)})
	require.NoError(t, err)

	// A conditional batch stays in one partition; the first run applies, the
	// second does not.
	conditional, err := q.Batch().Add(claim, claim).ReturnsApplied[cql.DynamicRow]().Build(ctx)
	require.NoError(t, err)
	for _, want := range []bool{true, false} {
		rows, _, err := conditional.Execute(ctx,
			[]cql.Value{cql.IntValue(2), cql.IntValue(20)},
			[]cql.Value{cql.IntValue(2), cql.IntValue(21)})
		require.NoError(t, err)
		applied, err := rows.Applied()
		require.NoError(t, err)
		require.Equal(t, want, applied)
		require.NoError(t, rows.Close())
	}
}

// TestRawQueries runs statements of unknown kind: DDL through a verb builder,
// and a read and a write through Query.Do.
func TestRawQueries(t *testing.T) {
	t.Parallel()
	session := createV2SessionFromConfig(createV2Cluster(), t, true)
	defer session.Close()
	ctx := t.Context()
	table := testTableName(t)
	q := session.Query()

	create, err := q.Create(fmt.Sprintf("CREATE TABLE %s(id int PRIMARY KEY, v int)", table)).Build(ctx)
	require.NoError(t, err)
	_, err = create.Execute(ctx)
	require.NoError(t, err)

	resp, err := q.Do(ctx, fmt.Sprintf("INSERT INTO %s(id, v) VALUES (?, ?)", table), cql.IntValue(1), cql.IntValue(10))
	require.NoError(t, err)
	require.Equal(t, gocql.VoidResponse, resp.Kind())
	require.NoError(t, resp.Close())

	resp, err = q.Do(ctx, fmt.Sprintf("SELECT v FROM %s WHERE id = ?", table), cql.IntValue(1))
	require.NoError(t, err)
	require.Equal(t, gocql.RowsResponse, resp.Kind())
	n := 0
	for _, err := range resp.All() {
		require.NoError(t, err)
		n++
	}
	require.Equal(t, 1, n)

	_, err = q.Do(ctx, "USE ks")
	require.Error(t, err)
}
