//go:build integration

// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package integration

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/config"
	"github.com/scylladb/gocql/v2/metadata"
)

// TestWaitMetadata checks that Session.WaitMetadata returns a snapshot that
// holds a table created without waiting for the metadata, returns at once
// for a condition the current snapshot meets, and ends with ctx.
func TestWaitMetadata(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	session := createV2Session(t, func(c *config.ConfigBuilder) {
		c.WithSchemaChange(config.SchemaChange{Wait: config.SchemaChangeWaitNone})
	})
	defer session.Close()

	keyspace := ""
	for _, name := range session.Metadata().KeyspaceNames() {
		if _, ok := session.Metadata().Replication(name); ok && session.Metadata().Coverage(name) == metadata.CoverageFull && name != "system" {
			keyspace = name
			break
		}
	}
	calls := 0
	if _, err := session.WaitMetadata(ctx, func(*metadata.Snapshot) bool { calls++; return true }); err != nil || calls != 1 {
		t.Fatalf("WaitMetadata of a met condition: %v after %d calls", err, calls)
	}

	table := v2SchemaRoutingName(t)
	if _, err := v2Exec(ctx, session, fmt.Sprintf("CREATE TABLE %s.%s (pk int PRIMARY KEY)", keyspace, table)); err != nil {
		t.Fatal(err)
	}
	m, err := session.WaitMetadata(ctx, func(m *metadata.Snapshot) bool {
		_, ok := m.Table(keyspace, table)
		return ok
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := m.Table(keyspace, table); !ok {
		t.Fatalf("WaitMetadata returned a snapshot without %s.%s", keyspace, table)
	}

	short, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	defer stop()
	if m, err := session.WaitMetadata(short, func(*metadata.Snapshot) bool { return false }); !errors.Is(err, context.DeadlineExceeded) || m == nil {
		t.Fatalf("WaitMetadata of an unmet condition = %v, %v; want the snapshot and the deadline", m, err)
	}
	if _, err := session.WaitMetadata(ctx, nil); err == nil {
		t.Fatal("WaitMetadata accepted a nil predicate")
	}
}
