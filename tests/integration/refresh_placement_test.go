//go:build integration

// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package integration

import (
	"context"
	"errors"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cqlerr"
)

// TestRefreshPlacement checks that Session.RefreshPlacement loads every tablet of
// a table no request has reached, so its TokenRanges cover the ring and
// Replicas answers for every token, and that it returns the snapshot as it
// is for a vnode keyspace and fails for a table the snapshot does not hold.
func TestRefreshPlacement(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	session := createV2Session(t)
	defer session.Close()
	supported, err := v2TabletsSupported(ctx, session)
	if err != nil {
		t.Fatal(err)
	}
	if !supported {
		t.Skip("Tablets are not supported by this server")
	}
	table := v2SchemaRoutingName(t)
	if err := v2CreateTable(ctx, session, fmt.Sprintf(`CREATE TABLE %s (pk int PRIMARY KEY, v int) WITH tablets = {'min_tablet_count': 8}`, table)); err != nil {
		t.Fatal(err)
	}
	keyspace := ""
	for _, name := range session.Metadata().KeyspaceNames() {
		if _, ok := session.Metadata().Table(name, table); ok {
			keyspace = name
		}
	}
	if r, ok := session.Metadata().Replication(keyspace); !ok || !r.TabletBased {
		t.Skipf("keyspace %q does not use tablets", keyspace)
	}

	snapshot, err := session.RefreshPlacement(ctx, keyspace, table)
	if err != nil {
		t.Fatal(err)
	}
	ranges, complete, err := snapshot.TokenRanges(keyspace, table)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("RefreshPlacement loaded %d tablets", len(ranges))
	// The server may merge tablets below min_tablet_count, so the count
	// is not pinned: the ranges must cover the ring.
	if !complete || len(ranges) == 0 {
		t.Fatalf("TokenRanges after RefreshPlacement: %d ranges, complete %v; want complete", len(ranges), complete)
	}
	next := int64(math.MinInt64)
	for _, r := range ranges {
		if r.Start != next || len(r.Replicas) == 0 {
			t.Fatalf("range (%d, %d] with %d replicas does not follow %d", r.Start, r.End, len(r.Replicas), next)
		}
		next = r.End
		for _, token := range []int64{r.Start + 1, r.End} {
			replicas, err := snapshot.Replicas(keyspace, table, token)
			if err != nil || len(replicas) != len(r.Replicas) {
				t.Fatalf("Replicas(%d) = %v, %v; want the replicas of (%d, %d]", token, replicas, err, r.Start, r.End)
			}
			for _, replica := range replicas {
				if _, ok := snapshot.Host(replica.Host.HostID); !ok || !replica.ShardID.Set {
					t.Fatalf("replica %v of token %d is not a known host with a shard", replica, token)
				}
			}
		}
	}
	if next != math.MaxInt64 {
		t.Fatalf("the ranges end at %d, want the ring's end", next)
	}
	if session.Metadata().Generation() < snapshot.Generation() {
		t.Fatalf("RefreshPlacement returned generation %d, beyond the session's %d", snapshot.Generation(), session.Metadata().Generation())
	}

	// A vnode keyspace is placed by the token ring already.
	before := session.Metadata()
	if got, err := session.RefreshPlacement(ctx, "system", "local"); err != nil || got == nil {
		t.Fatalf("RefreshPlacement of a vnode keyspace = %v, %v; want the current snapshot", got, err)
	} else if got.Generation() < before.Generation() {
		t.Fatalf("RefreshPlacement of a vnode keyspace returned an older snapshot")
	}
	if _, err := session.RefreshPlacement(ctx, keyspace, "no_such_table"); !errors.Is(err, cqlerr.ErrNoTable) {
		t.Fatalf("RefreshPlacement of a missing table: %v, want ErrNoTable", err)
	}
	if _, err := session.RefreshPlacement(ctx, "no_such_keyspace", table); !errors.Is(err, cqlerr.ErrNoKeyspace) {
		t.Fatalf("RefreshPlacement of a missing keyspace: %v, want ErrNoKeyspace", err)
	}
}
