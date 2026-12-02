// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cluster

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/event"
	implMetadata "github.com/scylladb/gocql/v2/internal/metadata"
	"github.com/scylladb/gocql/v2/metadata"
)

// TestRefreshSchema checks the single-keyspace refresh Session.RefreshSchema
// runs: it publishes the keyspace's new schema, turns a dropped keyspace into
// an error that wraps cqlerr.ErrNoKeyspace without the internal sentinel, and
// validates its arguments.
func TestRefreshSchema(t *testing.T) {
	t.Parallel()

	t.Run("Reloads", func(t *testing.T) {
		t.Parallel()
		s, mock := refreshAllSchemaSession(t)
		mock.mu.Lock()
		mock.knownKeyspaces["ks2"] = append(mock.knownKeyspaces["ks2"], tableInfo{name: "t4", columns: []columnInfo{{name: "id", kind: "partition_key"}}})
		mock.mu.Unlock()
		before := s.Metadata().Generation()
		sub, err := s.Subscribe(event.Filter{})
		if err != nil {
			t.Fatal(err)
		}
		published, _ := s.MetadataSignal()
		if err := s.RefreshSchema(context.Background(), "ks2"); err != nil {
			t.Fatal(err)
		}
		select {
		case <-published:
		default:
			t.Error("the refresh's publication did not signal")
		}
		m := s.Metadata()
		// The refresh delivers what it found, which no server event reported.
		if got := drain(sub); len(got) != 1 || got[0].Change != event.ChangeSchemaRefreshed || got[0].Keyspace != "ks2" || got[0].Generation != m.Generation() {
			t.Errorf("events %v, want one SCHEMA_REFRESHED of ks2 at generation %d", got, m.Generation())
		}
		if m.Generation() <= before {
			t.Errorf("generation %d, want above %d", m.Generation(), before)
		}
		if _, ok := m.Table("ks2", "t4"); !ok {
			t.Error("new table t4 not published")
		}
	})

	t.Run("Dropped", func(t *testing.T) {
		t.Parallel()
		s, mock := refreshAllSchemaSession(t)
		mock.mu.Lock()
		delete(mock.knownKeyspaces, "ks2")
		mock.mu.Unlock()
		sub, err := s.Subscribe(event.Filter{Keyspace: "ks2"})
		if err != nil {
			t.Fatal(err)
		}
		err = s.RefreshSchema(context.Background(), "ks2")
		if got := drain(sub); len(got) != 1 || got[0].Change != event.ChangeDropped || got[0].ObjectKind != metadata.ObjectKeyspace || got[0].Keyspace != "ks2" {
			t.Errorf("events %v, want one DROPPED KEYSPACE ks2", got)
		}
		if !errors.Is(err, cqlerr.ErrNoKeyspace) || errors.Is(err, implMetadata.InternalErrKeyspaceDoesNotExist) {
			t.Fatalf("RefreshSchema of a dropped keyspace = %v, want cqlerr.ErrNoKeyspace without the internal sentinel", err)
		}
		if _, ok := s.Metadata().Keyspace("ks2"); ok {
			t.Error("dropped keyspace still published")
		}
	})

	t.Run("Invalid", func(t *testing.T) {
		t.Parallel()
		s, _ := refreshAllSchemaSession(t)
		//nolint:staticcheck // a nil context is what is checked
		if err := s.RefreshSchema(nil, "ks1"); !errors.As(err, new(*cql.ValidationError)) {
			t.Errorf("nil context: %v, want a ValidationError", err)
		}
		err := s.RefreshSchema(context.Background(), "")
		if !errors.As(err, new(*cql.ValidationError)) || !errors.Is(err, cqlerr.ErrNoKeyspace) {
			t.Errorf("empty keyspace: %v, want a ValidationError wrapping ErrNoKeyspace", err)
		}
		// A quoted CQL identifier is no keyspace name: the error points to
		// metadata.Name, as event.Filter.Keyspace's does.
		err = s.RefreshSchema(context.Background(), `"MyApp"`)
		if !errors.As(err, new(*cql.ValidationError)) || !errors.Is(err, cqlerr.ErrNoKeyspace) || !strings.Contains(err.Error(), "metadata.Name") {
			t.Errorf("quoted keyspace: %v, want a ValidationError wrapping ErrNoKeyspace that names metadata.Name", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := s.RefreshSchema(ctx, "ks1"); !errors.Is(err, context.Canceled) {
			t.Errorf("cancelled context: %v", err)
		}
		_ = s.Close()
		if err := s.RefreshSchema(context.Background(), "ks1"); !errors.Is(err, cqlerr.ErrClosed) {
			t.Errorf("closed session: %v, want ErrClosed", err)
		}
		if err := new(Core).RefreshSchema(context.Background(), "ks1"); !errors.Is(err, cqlerr.ErrNoControl) {
			t.Errorf("no control connection: %v, want ErrNoControl", err)
		}
	})
}
