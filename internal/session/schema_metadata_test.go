// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/event"
	"github.com/scylladb/gocql/v2/internal/cluster"
	implCluster "github.com/scylladb/gocql/v2/internal/cluster"
	oldevents "github.com/scylladb/gocql/v2/internal/events"
	frm "github.com/scylladb/gocql/v2/internal/frame"
	"github.com/scylladb/gocql/v2/internal/logging"
	"github.com/scylladb/gocql/v2/internal/protocol"
	"github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/metadata"
)

func TestSchemaMetadata(t *testing.T) {
	t.Run("Publication", func(t *testing.T) {
		t.Run("CannotCrossDrop", func(t *testing.T) {
			s, _ := refreshAllSchemaSession(t)
			before := s.Metadata()
			base := settings.DefaultConfig("localhost")
			policy := &blockingPolicy{RoutingPolicy: base.DefaultProfile.Routing, entered: make(chan struct{}), release: make(chan struct{})}
			profile := *base.DefaultProfile
			profile.Routing = policy
			base.DefaultProfile = &profile
			s.ConfigureV2Peripheral(base)
			policy.block.Store(true)
			done := make(chan struct{})
			go func() { defer close(done); s.PublishV2Metadata() }()
			<-policy.entered
			s.PublishV2Event(&oldevents.SchemaChangeTableEvent{Change: "DROPPED", Keyspace: "ks1", Table: "t1"})
			after := s.Metadata()
			close(policy.release)
			<-done
			if s.Metadata().Generation() < after.Generation() {
				t.Fatal("publication generation moved backwards")
			}
			if ks, _ := s.Metadata().Keyspace("ks1"); ks.Tables["t1"] != nil {
				t.Fatal("old builder resurrected dropped table")
			}
			if ks, _ := before.Keyspace("ks1"); ks.Tables["t1"] == nil {
				t.Fatal("retained snapshot mutated")
			}
		})

		t.Run("ContentionEmitsResync", func(t *testing.T) {
			s := func() *cluster.Core {
				opaqueStorageValuexxxxxxxxxxxxxx := new(cluster.Core)
				implCluster.SessionData(opaqueStorageValuexxxxxxxxxxxxxx).InternalHostSource = &cluster.InternalRingDescriber{}
				implCluster.SessionData(opaqueStorageValuexxxxxxxxxxxxxx).InternalLogger = logging.Nop()
				return opaqueStorageValuexxxxxxxxxxxxxx
			}()
			defer s.Close()
			s.Metadata()
			config := settings.DefaultConfig("localhost")
			profile := *config.DefaultProfile
			profile.Routing = unstablePolicy{RoutingPolicy: profile.Routing, session: s}
			config.DefaultProfile = &profile
			s.ConfigureV2Peripheral(config)
			sub, _ := s.Subscribe(event.Filter{Capacity: 4})
			s.HandleNodeEvent([]protocol.Frame{&frm.StatusChangeEventFrame{Change: "DOWN", Host: net.IPv4(127, 0, 0, 1), Port: 9042}})
			ev := <-sub.Events()
			if ev.Kind != event.KindOverflow || ev.Change != "PUBLICATION_RESYNC" {
				t.Fatal("unpublished delta escaped", ev)
			}
			// The subscription stays open with nothing else queued.
			select {
			case e, ok := <-sub.Events():
				t.Fatal("an event followed the resync marker", e, ok)
			default:
			}
		})
	})

	t.Run("Refresh", func(t *testing.T) {
		t.Run("CapabilityAndScope", func(t *testing.T) {
			s, mock := refreshAllSchemaSession(t)
			implCluster.SessionData(s).InternalUseSystemSchema = false
			if err := s.RefreshV2AllSchema(context.Background()); err == nil {
				t.Fatal("unsupported schema silently succeeded")
			} else {
				if _, ok := errors.AsType[*settings.UnsupportedSettingError](err); !ok {
					t.Fatal(err)
				}
			}
			implCluster.SessionData(s).InternalUseSystemSchema = true
			for _, mode := range []metadata.Mode{metadata.ModeNone, metadata.ModeReplication, metadata.ModeFull} {
				config := settings.DefaultConfig("localhost")
				config.Metadata.Mode = mode
				config.Metadata.Keyspaces = []string{"ks1"}
				s.ConfigureV2Peripheral(config)
				mock.mu.Lock()
				mock.queries = nil
				mock.mu.Unlock()
				if err := s.RefreshV2AllSchema(context.Background()); err != nil {
					t.Fatal(mode, err)
				}
				mock.mu.Lock()
				queries := append([]queryRecord(nil), mock.queries...)
				mock.mu.Unlock()
				if mode == metadata.ModeNone && len(queries) != 0 {
					t.Fatal("disabled schema issued optional queries", queries)
				}
				for _, q := range queries {
					if strings.Contains(q.stmt, "'ks2'") {
						t.Fatal("filtered keyspace queried", q)
					}
				}
				if mode == metadata.ModeReplication {
					ks, _ := s.Metadata().Keyspace("ks1")
					if ks == nil || len(ks.Tables) != 0 {
						t.Fatal("minimal metadata expanded schema")
					}
					// Keyspaces mode reads keyspace rows only.
					for _, q := range queries {
						if !strings.Contains(q.stmt, "system_schema.keyspaces") && !strings.Contains(q.stmt, "system_schema.scylla_keyspaces") {
							t.Fatal("keyspaces mode read more than keyspaces", q.stmt)
						}
					}
				}
			}
		})

		t.Run("PartialBaseReadRetainsSnapshot", func(t *testing.T) {
			s, mock := refreshAllSchemaSession(t)
			mock.mu.Lock()
			mock.queryError = errors.New("base schema denied temporarily")
			mock.mu.Unlock()
			err := s.RefreshV2Keyspace(context.Background(), "ks1")
			if _, ok := errors.AsType[*cqlerr.PartialRefreshError](err); !ok {
				t.Fatal("retained stale base schema lacks partial error", err)
			}
			if ks, _ := s.Metadata().Keyspace("ks1"); ks == nil || ks.Tables["t1"] == nil {
				t.Fatal("base read failure erased valid schema")
			}
			if len(s.Metadata().Diagnostics()) == 0 {
				t.Fatal("stale schema not observable")
			}
		})

		t.Run("TableCannotCrossDropAndFailure", func(t *testing.T) {
			s, mock := refreshAllSchemaSession(t)
			entered, release := make(chan struct{}), make(chan struct{})
			var gate atomic.Bool
			mock.iterFor = func(stmt string) *nativeResultFixture {
				if strings.Contains(stmt, "FROM system_schema.tables") && gate.CompareAndSwap(false, true) {
					close(entered)
					<-release
				}
				return nil
			}
			done := make(chan error, 1)
			go func() {
				done <- implCluster.SessionData(s).InternalMetadataDescriber.InternalRefreshTableSchema("ks1", "t1")
			}()
			<-entered
			s.PublishV2Event(&oldevents.SchemaChangeTableEvent{Change: "DROPPED", Keyspace: "ks1", Table: "t1"})
			close(release)
			err := <-done
			if _, ok := errors.AsType[*cqlerr.PartialRefreshError](err); !ok {
				t.Fatal("stale table refresh accepted", err)
			}
			if ks, _ := s.Metadata().Keyspace("ks1"); ks.Tables["t1"] != nil {
				t.Fatal("stale table refresh resurrected table")
			}
			// A later failing keyspace read preserves the latest valid snapshot, including
			// the table tombstone, rather than the pre-drop retained schema.
			mock.mu.Lock()
			mock.queryError = errors.New("temporary failure")
			mock.mu.Unlock()
			_ = s.RefreshV2Keyspace(context.Background(), "ks1")
			if ks, _ := s.Metadata().Keyspace("ks1"); ks.Tables["t1"] != nil {
				t.Fatal("failure fallback resurrected table")
			}
		})
	})

	t.Run("Retry", func(t *testing.T) {
		t.Run("RejectedAfterShutdown", func(t *testing.T) {
			s := func() *cluster.Core {
				opaqueStorageValuexxxxxxxxxxxxxxx := new(cluster.Core)
				return opaqueStorageValuexxxxxxxxxxxxxxx
			}()

			s.CloseV2Peripheral()
			s.StartV2SchemaRetry()
			if s.Peripheral().InternalRetryScheduled.Load() {
				t.Fatal("denied worker retained a retry registration")
			}
			s.Close()
		})
	})
}
