//go:build integration

// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package integration

import (
	"context"
	"math"
	"slices"
	"testing"

	gocql "github.com/scylladb/gocql/v2"
	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/execopt"
	"github.com/scylladb/gocql/v2/metadata"
)

// tabletAuthority brackets routed queries with independent server reads.
// During a transition or disagreement it supplies no correctness credit.
type tabletObservation struct {
	last      int64
	replicas  []metadata.Target
	readNodes []cql.UUID
	stable    bool
}

func tabletAuthority(t *testing.T, ctx context.Context, s *gocql.Session, table cql.UUID, token int64) tabletObservation {
	t.Helper()
	type parameters struct {
		Table cql.UUID
		Token int64
	}
	statement := cql.Statement[parameters, cql.DynamicRow]{
		CQL:    "SELECT last_token,replicas,new_replicas,stage FROM system.tablets WHERE table_id=? AND last_token>=? LIMIT 1",
		Params: cql.Params(cql.Param("id", cql.UUIDCodec, func(p parameters) cql.UUID { return p.Table }), cql.Param("token", cql.Int64Codec, func(p parameters) int64 { return p.Token })),
		Rows:   cql.DynamicRows,
	}
	statement.BindMarkers = cql.NewColumns(cql.ColumnSpec{Name: "id", Type: cql.UUIDType}, cql.ColumnSpec{Name: "token", Type: cql.BigIntType})
	observation := tabletObservation{stable: true}
	for index, host := range s.Metadata().Hosts() {
		var rows []cql.DynamicRow
		var cur cql.DynamicRow
		info, err := s.UnpreparedEach(ctx, statement, parameters{table, token}, &cur, func(r *cql.DynamicRow) error {
			rows = append(rows, r.Clone())
			return nil
		}, bindOptions(s, execopt.Options{Target: cql.Some(metadata.Target{HostID: host.HostID}), PageSize: cql.Some(cql.Unpaged)}))
		if err != nil {
			t.Fatal(err)
		}
		if info.HostID != host.HostID {
			t.Fatal("authoritative read lost exact host pin", info.HostID, host.HostID)
		}
		observation.readNodes = append(observation.readNodes, info.HostID)
		if len(rows) == 0 {
			t.Fatal("authoritative tablet absent")
		}
		row := rows[0]
		last := codecTestMust(codecTestMust(row.Get("last_token")).Int64())
		list := codecTestMust(collectSeq(codecTestMust(row.Get("replicas")).Elements()))
		var replicas []metadata.Target
		for _, replica := range list {
			tuple := codecTestMust(collectSeq(replica.Elements()))
			if len(tuple) < 2 {
				t.Fatal("authoritative replica missing host or shard")
			}
			id := codecTestMust(tuple[0].UUID())
			shard := codecTestMust(tuple[1].Int64())
			if shard < 0 || shard > math.MaxUint32 {
				t.Fatal("invalid authoritative shard", shard)
			}
			if len(tuple) != 2 {
				t.Fatal("authoritative replica extra member", len(tuple))
			}
			replicas = append(replicas, metadata.Target{HostID: id, ShardID: cql.Option[uint32]{Set: true, Value: uint32(shard)}})
		}
		if codecTestMust(row.Get("new_replicas")).State() != cql.CellNull || codecTestMust(row.Get("stage")).State() != cql.CellNull {
			observation.stable = false
		}
		if len(rows) != 1 {
			t.Fatal("authoritative query count", len(rows))
		}
		if index == 0 {
			observation.last, observation.replicas = last, replicas
		} else if last != observation.last || !sameReplicaSet(replicas, observation.replicas) {
			observation.stable = false
		}
	}
	if len(observation.readNodes) == 0 {
		t.Fatal("no authoritative read nodes")
	}
	return observation
}

// replicaTargets returns the targets of replicas.
func replicaTargets(replicas []metadata.Replica) []metadata.Target {
	out := make([]metadata.Target, len(replicas))
	for i, r := range replicas {
		out[i] = r.Target()
	}
	return out
}

// Placement is a set of distinct host/shard destinations. Duplicate entries
// cannot satisfy an exact authoritative-set assertion in either direction.
func sameReplicaSet(a, b []metadata.Target) bool {
	if len(a) != len(b) {
		return false
	}
	for i, target := range a {
		if slices.Contains(a[:i], target) || !slices.Contains(b, target) {
			return false
		}
	}
	for i, target := range b {
		if slices.Contains(b[:i], target) {
			return false
		}
	}
	return true
}
