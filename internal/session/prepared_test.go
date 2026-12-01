/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements. See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership. The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package session

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	implCql "github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/event"
	"github.com/scylladb/gocql/v2/internal/binding"
	"github.com/scylladb/gocql/v2/internal/cluster"
	implCluster "github.com/scylladb/gocql/v2/internal/cluster"
	"github.com/scylladb/gocql/v2/internal/cqltype"
	implEndpoint "github.com/scylladb/gocql/v2/internal/endpoint"
	"github.com/scylladb/gocql/v2/internal/logging"
	"github.com/scylladb/gocql/v2/internal/metadata"
	"github.com/scylladb/gocql/v2/internal/model"
	implModel "github.com/scylladb/gocql/v2/internal/model"
	"github.com/scylladb/gocql/v2/internal/routing"
	"github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/internal/transport"
	metadata2 "github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/observe"
)

func TestPrepared(t *testing.T) {
	t.Run("Conflict", func(t *testing.T) {
		t.Run("OverflowPropagatesAndRetries", func(t *testing.T) {
			s := func() *cluster.Core {
				opaqueStorageValue := new(cluster.Core)
				implCluster.SessionData(opaqueStorageValue).InternalLogger = logging.Nop()
				return opaqueStorageValue
			}()
			implCluster.SessionData(s).InternalCtx, implCluster.SessionData(s).InternalCancel = context.WithCancel(context.Background())
			defer s.Close()
			cols := implCql.NewColumns(implCql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "value", Type: implCql.BlobType})
			state, old := preparedState(t, s, cols)
			host := implCql.UUID{15: 2}
			other := *old
			state.publishHost(host, &other, false, nil)
			page := testPage(t, "retained")
			defer page.Close()
			var view implCql.Bytes
			if !page.NextInto(&view) {
				t.Fatal(page.Err())
			}
			retained := codecTestMust(page.Retain())
			defer retained.Close()
			p := s.Peripheral()
			p.InternalMu.Lock()
			p.InternalPreparedRefreshScopes = make(map[string]uint64)
			for i := 0; i < cluster.InternalMaxPreparedRefreshScopes; i++ {
				p.InternalPreparedRefreshScopes[fmt.Sprint(i)] = 1
			}
			p.InternalMu.Unlock()
			changed := implCql.NewColumns(implCql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "value", Type: implCql.IntType})
			response := &transport.InternalResponsePage{ResponseData: model.ResponseData{Kind: 2, Columns: changed, MetadataID: []byte("conflict")}}
			err := selectPreparedResponse(state, host, &other, other.InternalMetadataID, true, response)
			if protocol, ok := errors.AsType[*implCql.ProtocolError](err); !ok || protocol.Stage != "prepared schema reconciliation" {
				t.Fatal("overflow disappeared from logical result", err)
			}
			if !state.conflictDirty.Load() || state.conflictEpoch.Load() != 0 {
				t.Fatal("unscheduled conflict not left dirty")
			}
			cancelled, cancel := context.WithCancel(context.Background())
			cancel()
			if _, err := InternalRuntimeFor(s).prepareOnConnExpected(cancelled, nil, state, model.EncodedValues{}, false, nil); !errors.Is(err, context.Canceled) {
				t.Fatal("canceled waiter performed reconciliation work", err)
			}
			if err := state.reconcilePendingConflict(); !hasErrorType[*implCql.ProtocolError](err) {
				t.Fatal("future operation silently bypassed unresolved conflict", err)
			}
			if string(ownedBytesForTest(view)) != "retained" {
				t.Fatal("earlier delivered page invalidated")
			}
			p.InternalMu.Lock()
			delete(p.InternalPreparedRefreshScopes, "0")
			p.InternalMu.Unlock()
			if err := state.reconcilePendingConflict(); err != nil {
				t.Fatal("available scope did not retry", err)
			}
			p.InternalMu.Lock()
			_, queued := p.InternalPreparedRefreshScopes["ks"]
			p.InternalMu.Unlock()
			if !queued || state.conflictEpoch.Load() == 0 {
				t.Fatal("retry was not registered")
			}
		})

		t.Run("RefreshRetriesDirtyScope", func(t *testing.T) {
			s, mock := refreshAllSchemaSession(t)
			backend := &scopedSchemaBackend{schemaDataMock: mock, keyspace: "ks1", queried: make(chan struct{})}
			backend.fail.Store(true)
			implCluster.SessionData(s).InternalControl = backend
			p := s.Peripheral()
			p.InternalMu.Lock()
			p.InternalConfig = settings.DefaultConfig("localhost")
			p.InternalConfig.Metadata.Mode = metadata2.ModeNone
			p.InternalMu.Unlock()
			state := &InternalPreparedState{InternalSession: s, InternalInfo: PreparedInfo{Keyspace: "ks1", Table: "t1"}}
			if err := state.noteMetadataConflict(); err != nil {
				t.Fatal(err)
			}
			<-backend.queried
			p.InternalMu.Lock()
			_, dirty := p.InternalPreparedRefreshScopes["ks1"]
			p.InternalMu.Unlock()
			if !dirty {
				t.Fatal("failed scope was dropped")
			}
			waitReconciliation(t, p)
			if backend.calls.Load() != 2 {
				t.Fatal("failed required scope did not retry", backend.calls.Load())
			}
		})

		t.Run("RescheduleAfterReconciliation", func(t *testing.T) {
			s := func() *cluster.Core {
				opaqueStorageValuex := new(cluster.Core)
				implCluster.SessionData(opaqueStorageValuex).InternalLogger = logging.Nop()
				return opaqueStorageValuex
			}()
			implCluster.SessionData(s).InternalCtx, implCluster.SessionData(s).InternalCancel = context.WithCancel(context.Background())
			defer s.Close()
			state := &InternalPreparedState{InternalSession: s, InternalInfo: PreparedInfo{Keyspace: "ks", Table: "tbl"}}
			if err := state.noteMetadataConflict(); err != nil {
				t.Fatal(err)
			}
			first := state.conflictEpoch.Load()
			if err := state.noteMetadataConflict(); err != nil || state.conflictEpoch.Load() != first {
				t.Fatal("same conflict not coalesced")
			}
			p := s.Peripheral()
			p.InternalMu.Lock()
			delete(p.InternalPreparedRefreshScopes, "ks")
			p.InternalSchemaReconciled.Add(1)
			p.InternalMu.Unlock()
			if err := state.noteMetadataConflict(); err != nil || state.conflictEpoch.Load() == first {
				t.Fatal("future conflicts permanently suppressed", err)
			}
		})

		t.Run("RunsOnlyRelevantTypedRefresh", func(t *testing.T) {
			for _, mode := range []string{"disabled", "excluded", "minimal"} {
				t.Run(mode, func(t *testing.T) {
					s, mock := refreshAllSchemaSession(t)
					p := s.Peripheral()
					p.InternalMu.Lock()
					p.InternalConfig = settings.DefaultConfig("localhost")
					if mode == "disabled" {
						p.InternalConfig.Metadata.Mode = metadata2.ModeNone
					} else if mode == "excluded" {
						p.InternalConfig.Metadata.Keyspaces = []string{"ks2"}
					} else {
						p.InternalConfig.Metadata.Mode = metadata2.ModeKeyspaces
					}
					p.InternalMu.Unlock()
					before := s.Metadata()
					backend := &scopedSchemaBackend{schemaDataMock: mock, keyspace: "ks1", queried: make(chan struct{})}
					implCluster.SessionData(s).InternalControl = backend
					mock.mu.Lock()
					mock.knownKeyspaces["ks1"] = append(mock.knownKeyspaces["ks1"], tableInfo{name: "from_conflict", columns: []columnInfo{{name: "id", kind: "partition_key"}}})
					mock.mu.Unlock()
					state := &InternalPreparedState{InternalSession: s, InternalInfo: PreparedInfo{Keyspace: "ks1", Table: "t1"}}
					for i := 0; i < 1000; i++ {
						if err := state.noteMetadataConflict(); err != nil {
							t.Fatal(err)
						}
					}
					select {
					case <-backend.queried:
					case <-time.After(3 * time.Second):
						t.Fatal("required relevant refresh did not query typed source")
					}
					waitReconciliation(t, p)
					if backend.calls.Load() != 1 {
						t.Fatal("required refresh not coalesced", backend.calls.Load())
					}
					if after := s.Metadata(); routing.SnapshotData(after).InternalKeyspaces["ks1"].Tables["from_conflict"] != nil || mode != "minimal" && after != before || mode == "minimal" && len(routing.SnapshotData(after).InternalKeyspaces["ks1"].Tables) != 0 {
						t.Fatal("required refresh broadened public metadata")
					}
					if err := state.reconcilePendingConflict(); err != nil || state.conflictDirty.Load() {
						t.Fatal("successful reconciliation left conflict dirty", err)
					}
				})
			}
		})
	})

	t.Run("Discovery", func(t *testing.T) {
		t.Run("CapacityZeroAndConcurrentMisses", func(t *testing.T) {
			for _, capacity := range []int{0, 1} {
				t.Run(fmt.Sprint(capacity), func(t *testing.T) {
					s, conns, peers := runtimeTestSession(t, 1)
					implCluster.SessionData(s).InternalCfg.Keyspace = "ks"
					rt := InternalRuntimeFor(s)
					rt.InternalSetProfile(settings.DefaultConfig("localhost").DefaultProfile)
					rt.config.PreparedCacheSize = capacity
					columns := implCql.NewColumns(implCql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "value", Type: codecTestMust(implCql.ScalarType(implCql.KindBlob))})
					serverDone := make(chan error, 1)
					go func() {
						streams := make([]int, 2)
						for i := range streams {
							_, stream, _, err := readRequest(peers[0])
							if err != nil {
								serverDone <- err
								return
							}
							streams[i] = stream
						}
						for i, stream := range streams {
							if _, err := peers[0].Write(typedTestResponse(t, 4, stream, preparedBody([]byte{byte(i + 1)}, implCql.NewColumns(), columns))); err != nil {
								serverDone <- err
								return
							}
						}
						serverDone <- nil
					}()
					ctx, cancel := context.WithTimeout(context.Background(), time.Second)
					defer cancel()
					done := make(chan error, 2)
					for _, cql := range []string{"A", "B"} {
						go func(cql string) {
							_, err := InternalRuntimeFor(s).prepareTyped(ctx, cql, "ks", *func() *PrepareOptions {
								opaqueStorageValuexxxxxxxxxxxxxx := new(PrepareOptions)
								PrepareOptionsData(opaqueStorageValuexxxxxxxxxxxxxx).InternalConnection = conns[0]
								return opaqueStorageValuexxxxxxxxxxxxxx
							}())
							done <- err
						}(cql)
					}
					for i := 0; i < 2; i++ {
						if err := <-done; err != nil {
							t.Fatal(err)
						}
					}
					if err := <-serverDone; err != nil {
						t.Fatal(err)
					}
					rt.InternalMu.Lock()
					count, order := len(rt.InternalPrepared), len(rt.InternalPrepareOrder)
					rt.InternalMu.Unlock()
					if count != capacity || order != capacity {
						t.Fatal("concurrent discovery exceeded capacity", count, order, capacity)
					}
				})
			}
		})

		// TestPrepared/Discovery/ProfileTimeoutBoundsPrepare checks that
		// Session.Prepare is bounded by the session's default profile ExecutionTimeout
		// when its context has no deadline, and by the context when that ends
		// first.
		t.Run("ProfileTimeoutBoundsPrepare", func(t *testing.T) {
			for _, tc := range []struct {
				name         string
				profile, ctx time.Duration
			}{
				{name: "ProfileEarlier", profile: 50 * time.Millisecond},
				{name: "ContextEarlier", profile: time.Minute, ctx: 50 * time.Millisecond},
			} {
				t.Run(tc.name, func(t *testing.T) {
					s, conns, peers := runtimeTestSession(t, 1)
					implCluster.SessionData(s).InternalCfg.Keyspace = "ks"
					rt := InternalRuntimeFor(s)
					profile := settings.InternalDefaultProfile()
					profile.ExecutionTimeout = tc.profile
					rt.InternalSetProfile(&profile)
					go func() { _, _, _, _ = readRequest(peers[0]) }() // never answered
					ctx := context.Background()
					if tc.ctx > 0 {
						var cancel context.CancelFunc
						ctx, cancel = context.WithTimeout(ctx, tc.ctx)
						defer cancel()
					}
					options := new(PrepareOptions)
					PrepareOptionsData(options).InternalConnection = conns[0]
					done := make(chan error, 1)
					go func() {
						_, err := rt.prepareTyped(ctx, "SELECT value FROM ks.tbl", "ks", *options)
						done <- err
					}()
					select {
					case err := <-done:
						if !errors.Is(err, context.DeadlineExceeded) {
							t.Fatalf("prepare returned %v, want context.DeadlineExceeded", err)
						}
					case <-time.After(5 * time.Second):
						t.Fatal("prepare was not bounded")
					}
				})
			}
		})

		// TestPrepared/Discovery/CancelledStarterDoesNotFailJoiner checks that
		// a caller that joined another caller's PREPARE of the same statement
		// does not inherit that caller's cancellation: it prepares again.
		t.Run("CancelledStarterDoesNotFailJoiner", func(t *testing.T) {
			s, conns, peers := runtimeTestSession(t, 1)
			implCluster.SessionData(s).InternalCfg.Keyspace = "ks"
			rt := InternalRuntimeFor(s)
			columns := implCql.NewColumns(implCql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "value", Type: codecTestMust(implCql.ScalarType(implCql.KindBlob))})
			options := new(PrepareOptions)
			PrepareOptionsData(options).InternalConnection = conns[0]
			const statement = "SELECT value FROM ks.tbl"
			firstRead := make(chan struct{})
			serverDone := make(chan error, 1)
			go func() {
				// The starter's PREPARE is never answered; the joiner's retry is.
				if _, _, _, err := readRequest(peers[0]); err != nil {
					serverDone <- err
					return
				}
				close(firstRead)
				_, stream, _, err := readRequest(peers[0])
				if err == nil {
					_, err = peers[0].Write(typedTestResponse(t, 4, stream, preparedBody([]byte("id"), implCql.NewColumns(), columns)))
				}
				serverDone <- err
			}()
			starterCtx, cancelStarter := context.WithCancel(context.Background())
			defer cancelStarter()
			starter := make(chan error, 1)
			go func() {
				_, err := rt.prepareTyped(starterCtx, statement, "ks", *options)
				starter <- err
			}()
			select {
			case <-firstRead:
			case <-time.After(5 * time.Second):
				t.Fatal("starter sent no PREPARE")
			}
			rt.InternalMu.Lock()
			flight := rt.preparing[prepareCacheKey{InternalCql: statement, InternalKeyspace: "ks"}]
			rt.InternalMu.Unlock()
			if flight == nil {
				t.Fatal("no flight for the starter's PREPARE")
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			joiner := make(chan error, 1)
			go func() {
				_, err := rt.prepareTyped(ctx, statement, "ks", *options)
				joiner <- err
			}()
			for flight.joined.Load() == 0 {
				if ctx.Err() != nil {
					t.Fatal("joiner did not join the starter's PREPARE")
				}
				runtime.Gosched()
			}
			cancelStarter()
			if err := <-starter; !errors.Is(err, context.Canceled) {
				t.Fatalf("starter returned %v, want context.Canceled", err)
			}
			if err := <-joiner; err != nil {
				t.Fatalf("joiner returned %v", err)
			}
			if err := <-serverDone; err != nil {
				t.Fatal(err)
			}
		})

		t.Run("OrderRemovesAllDuplicates", func(t *testing.T) {
			a, b := prepareCacheKey{InternalCql: "a"}, prepareCacheKey{InternalCql: "b"}
			rt := &InternalSessionRuntime{InternalPrepareOrder: []prepareCacheKey{a, b, a}}
			rt.touchPrepare(a)
			if len(rt.InternalPrepareOrder) != 2 || rt.InternalPrepareOrder[0] != b || rt.InternalPrepareOrder[1] != a {
				t.Fatal("duplicate LRU order", rt.InternalPrepareOrder)
			}
			rt.forgetPrepareOrder(a)
			if len(rt.InternalPrepareOrder) != 1 || rt.InternalPrepareOrder[0] != b {
				t.Fatal("forget did not remove key")
			}
		})

		t.Run("StaleFailurePreservesBound", func(t *testing.T) {
			s, conns, peers := runtimeTestSession(t, 1)
			implCluster.SessionData(s).InternalCfg.Keyspace = "ks"
			cols := implCql.NewColumns(implCql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "value", Type: codecTestMust(implCql.ScalarType(implCql.KindBlob))})
			state, _ := preparedState(t, s, cols)
			rt := InternalRuntimeFor(s)
			rt.config.PreparedCacheSize = 1
			key := prepareCacheKey{InternalCql: "A", InternalKeyspace: "ks"}
			rt.InternalPrepared[key] = state
			rt.InternalPrepareOrder = []prepareCacheKey{key}
			s.InvalidatePreparedSchema(event.Event{Keyspace: "ks", ObjectKind: event.ObjectTable, Object: "tbl"})
			done := make(chan error, 1)
			go func() {
				for i := 0; i < 3; i++ {
					_, stream, _, err := readRequest(peers[0])
					if err != nil {
						done <- err
						return
					}
					var response []byte
					if i == 0 {
						response = errorResponse(t, stream, cqlerr.CodeServer, nil)
					} else {
						response = typedTestResponse(t, 4, stream, preparedBody([]byte{byte(i)}, implCql.NewColumns(), cols))
					}
					if _, err = peers[0].Write(response); err != nil {
						done <- err
						return
					}
				}
				done <- nil
			}()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			options := *func() *PrepareOptions {
				opaqueStorageValuexxxxxxxxxxxxx := new(PrepareOptions)
				PrepareOptionsData(opaqueStorageValuexxxxxxxxxxxxx).InternalConnection = conns[0]
				return opaqueStorageValuexxxxxxxxxxxxx
			}()
			if _, err := InternalRuntimeFor(s).prepareTyped(ctx, "A", "ks", options); err == nil {
				t.Fatal("failed prepare accepted")
			}
			rt.InternalMu.Lock()
			staleOrder := len(rt.InternalPrepareOrder)
			rt.InternalMu.Unlock()
			if staleOrder != 0 {
				t.Fatal("stale failed entry retained LRU record")
			}
			if _, err := InternalRuntimeFor(s).prepareTyped(ctx, "B", "ks", options); err != nil {
				t.Fatal(err)
			}
			if _, err := InternalRuntimeFor(s).prepareTyped(ctx, "C", "ks", options); err != nil {
				t.Fatal(err)
			}
			rt.InternalMu.Lock()
			count, order := len(rt.InternalPrepared), len(rt.InternalPrepareOrder)
			_, latest := rt.InternalPrepared[prepareCacheKey{InternalCql: "C", InternalKeyspace: "ks"}]
			rt.InternalMu.Unlock()
			if count != 1 || order != 1 || !latest {
				t.Fatal("discovery cache exceeded bound", count, order)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})

		t.Run("WarmHandleSurvivesCacheLock", func(t *testing.T) {
			s, conns, _ := runtimeTestSession(t, 1)
			cols := implCql.NewColumns(implCql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "value", Type: codecTestMust(implCql.ScalarType(implCql.KindBlob))})
			state, hp := preparedState(t, s, cols)
			rt := InternalRuntimeFor(s)
			rt.InternalMu.Lock()
			done := make(chan error, 1)
			go func() {
				got, e := InternalRuntimeFor(s).prepareOnConn(context.Background(), conns[0], state, implModel.EncodedValues{}, false)
				if e == nil && got != hp {
					e = errors.New("wrong entry")
				}
				done <- e
			}()
			select {
			case e := <-done:
				if e != nil {
					t.Fatal(e)
				}
			case <-time.After(time.Second):
				rt.InternalMu.Unlock()
				t.Fatal("warm execution used session discovery lock")
			}
			rt.InternalMu.Unlock()
		})
	})

	t.Run("HostFlights", func(t *testing.T) {
		t.Run("CancellationAndSchemaCompatibility", func(t *testing.T) {
			for _, incompatible := range []bool{false, true} {
				t.Run(fmt.Sprint(incompatible), func(t *testing.T) {
					s, conns, peers := runtimeTestSession(t, 1)
					conn := conns[0]
					columns := implCql.NewColumns(implCql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "value", Type: codecTestMust(implCql.ScalarType(implCql.KindBlob))})
					state, old := preparedState(t, s, columns)
					entered, release := make(chan struct{}), make(chan struct{})
					serverDone := make(chan error, 1)
					go func() {
						op, stream, _, err := readRequest(peers[0])
						if err != nil {
							serverDone <- err
							return
						}
						if op != 9 {
							serverDone <- fmt.Errorf("opcode %d", op)
							return
						}
						close(entered)
						<-release
						params := implCql.NewColumns()
						if incompatible {
							params = implCql.NewColumns(implCql.ColumnSpec{Name: "new", Type: codecTestMust(implCql.ScalarType(implCql.KindInt))})
						}
						_, err = peers[0].Write(typedTestResponse(t, 4, stream, preparedBody([]byte("new"), params, columns)))
						serverDone <- err
					}()
					ctx, cancel := context.WithCancel(context.Background())
					done := make(chan error)
					go func() {
						_, e := InternalRuntimeFor(s).prepareOnConnExpected(ctx, conn, state, implModel.EncodedValues{Columns: implCql.NewColumns()}, true, old)
						done <- e
					}()
					<-entered
					second := make(chan error)
					go func() {
						_, e := InternalRuntimeFor(s).prepareOnConnExpected(context.Background(), conn, state, implModel.EncodedValues{Columns: implCql.NewColumns()}, true, old)
						second <- e
					}()
					deadline := time.Now().Add(time.Second)
					for {
						state.InternalMu.RLock()
						flight := state.preparing[implEndpoint.InternalHostInfoHostUUID(conn.InternalHost)]
						waiters := int32(0)
						if flight != nil {
							waiters = flight.waiters.Load()
						}
						state.InternalMu.RUnlock()
						if waiters >= 2 {
							break
						}
						if time.Now().After(deadline) {
							t.Fatal("waiter did not join")
						}
						runtime.Gosched()
					}
					cancel()
					if e := <-done; !errors.Is(e, context.Canceled) {
						t.Fatal(e)
					}
					close(release)
					err := <-second
					if incompatible {
						// By default the error carries no statement text.
						if changed, ok := errors.AsType[*cqlerr.SchemaChangedError](err); !ok || changed.Reason != cqlerr.SchemaChangedParameters || changed.Statement != "" {
							t.Fatal(err)
						}
					} else if err != nil {
						t.Fatal(err)
					}
					if err := <-serverDone; err != nil {
						t.Fatal(err)
					}
					if !incompatible {
						if hp := state.host(implEndpoint.InternalHostInfoHostUUID(conn.InternalHost)); hp == old || !bytes.Equal(hp.InternalId, []byte("new")) {
							t.Fatal("host ID not updated")
						}
					}
				})
			}
		})

		t.Run("ColdHostsDoNotSerialize", func(t *testing.T) {
			s, conns, peers := runtimeTestSession(t, 2)
			columns := implCql.NewColumns(implCql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "value", Type: codecTestMust(implCql.ScalarType(implCql.KindBlob))})
			state, old := preparedState(t, s, columns)
			firstRead, release := make(chan struct{}), make(chan struct{})
			servers := make(chan error, 2)
			go func() {
				_, stream, _, err := readRequest(peers[0])
				close(firstRead)
				<-release
				if err == nil {
					_, err = peers[0].Write(typedTestResponse(t, 4, stream, preparedBody([]byte("first"), implCql.NewColumns(), columns)))
				}
				servers <- err
			}()
			go func() {
				_, stream, _, err := readRequest(peers[1])
				if err == nil {
					_, err = peers[1].Write(typedTestResponse(t, 4, stream, preparedBody([]byte("second"), implCql.NewColumns(), columns)))
				}
				servers <- err
			}()
			first := make(chan error, 1)
			go func() {
				_, err := InternalRuntimeFor(s).prepareOnConnExpected(context.Background(), conns[0], state, implModel.EncodedValues{Columns: implCql.NewColumns()}, true, old)
				first <- err
			}()
			<-firstRead
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			entry, err := InternalRuntimeFor(s).prepareOnConn(ctx, conns[1], state, implModel.EncodedValues{Columns: implCql.NewColumns()}, false)
			if err != nil || !bytes.Equal(entry.InternalId, []byte("second")) {
				t.Fatal("unrelated host serialized", err)
			}
			close(release)
			if err := <-first; err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 2; i++ {
				if err := <-servers; err != nil {
					t.Fatal(err)
				}
			}
		})

		t.Run("ConflictingHostsCoalesce", func(t *testing.T) {
			s := func() *cluster.Core {
				opaqueStorageValuexxxxxxxxxx := new(cluster.Core)
				implCluster.SessionData(opaqueStorageValuexxxxxxxxxx).InternalLogger = logging.Nop()
				return opaqueStorageValuexxxxxxxxxx
			}()
			implCluster.SessionData(s).InternalCtx, implCluster.SessionData(s).InternalCancel = context.WithCancel(context.Background())
			defer s.Close()
			columns := implCql.NewColumns(implCql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "value", Type: codecTestMust(implCql.ScalarType(implCql.KindBlob))})
			state, old := preparedState(t, s, columns)
			host := implCql.UUID{15: 2}
			second := *old
			state.publishHost(host, &second, false, nil)
			changed := implCql.NewColumns(implCql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "value", Type: codecTestMust(implCql.ScalarType(implCql.KindInt))})
			for i := 0; i < 100; i++ {
				response := &transport.InternalResponsePage{ResponseData: implModel.ResponseData{Kind: 2, Columns: changed, MetadataID: []byte("conflict")}}
				if err := selectPreparedResponse(state, host, &second, second.InternalMetadataID, true, response); err != nil {
					t.Fatal(err)
				}
				if !response.Columns.Equal(changed) {
					t.Fatal("matching response metadata lost")
				}
			}
			if !state.conflictRefresh.Load() || !s.Peripheral().InternalRetryScheduled.Load() {
				t.Fatal("conflict not scheduled")
			}
			state.InternalMu.RLock()
			latest := state.loadView().result
			state.InternalMu.RUnlock()
			if latest != old.InternalResult {
				t.Fatal("remote order guessed")
			}
			if old.InternalEpoch.InternalCurrent() {
				t.Fatal("conflicting cache entries not invalidated")
			}
		})

		t.Run("WorkerShutdownJoins", func(t *testing.T) {
			s, conns, peers := runtimeTestSession(t, 1)
			cols := implCql.NewColumns(implCql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "value", Type: codecTestMust(implCql.ScalarType(implCql.KindBlob))})
			state, old := preparedState(t, s, cols)
			requested := make(chan struct{})
			go func() { _, _, _, _ = readRequest(peers[0]); close(requested) }()
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() {
				_, err := InternalRuntimeFor(s).prepareOnConnExpected(ctx, conns[0], state, implModel.EncodedValues{Columns: implCql.NewColumns()}, true, old)
				done <- err
			}()
			<-requested
			cancel()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			closed := make(chan error, 1)
			go func() { closed <- s.Close() }()
			select {
			case err := <-closed:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(time.Second):
				t.Fatal("session did not join prepare worker")
			}
			state.InternalMu.RLock()
			pending := len(state.preparing)
			state.InternalMu.RUnlock()
			if pending != 0 {
				t.Fatal("worker retained after close")
			}
		})
	})

	t.Run("Metadata", func(t *testing.T) {
		t.Run("ConditionalAbsentResult", func(t *testing.T) {
			for _, tc := range []struct {
				name      string
				kind      implCql.StatementKind
				initial   bool
				badResult bool
				// serverOrdinary: the server flags lightweight
				// transactions and does not flag this one.
				serverOrdinary bool
				// prepareError: PREPARE already shows a result without
				// the CAS shape, so Prepare fails on it.
				prepareError bool
				// rejected: the kind contradicts the CASRows decoder and
				// the IF, or the statement can never be conditional, so
				// Prepare fails before it sends anything.
				rejected bool
				// cql replaces the INSERT IF NOT EXISTS the case prepares.
				cql string
			}{
				{name: "unknown", kind: implCql.UnknownStatement},
				{name: "conditional", kind: implCql.ConditionalStatement},
				{name: "invalid-execute-metadata", kind: implCql.ConditionalStatement, badResult: true},
				{name: "ordinary-rejected", kind: implCql.OrdinaryStatement, rejected: true},
				{name: "select-rejected", kind: implCql.UnknownStatement, rejected: true, cql: "SELECT id FROM ks.tbl WHERE id = 1"},
				{name: "conditional-select-rejected", kind: implCql.ConditionalStatement, rejected: true, cql: "SELECT id FROM ks.tbl WHERE id = 1"},
				// Metadata that PREPARE returns without a leading [applied]
				// column cannot fit CASRows, so Prepare rejects it.
				{name: "present-metadata-rejected", kind: implCql.UnknownStatement, initial: true, prepareError: true},
				{name: "present-metadata-rejected-conditional", kind: implCql.ConditionalStatement, initial: true, prepareError: true},
				// A server that says the statement is no lightweight
				// transaction returns no [applied] column at all.
				{name: "server-ordinary-rejected", kind: implCql.UnknownStatement, serverOrdinary: true, prepareError: true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					s, conns, peers := runtimeTestSession(t, 1)
					defer s.Close()
					defer peers[0].Close()
					if tc.serverOrdinary {
						conns[0].InternalFramers.InternalDefaults.InternalFlagLWT = 1 << 30
						conns[0].InternalRefreshNativeProtocol()
					}
					ctx, cancel := context.WithTimeout(context.Background(), time.Second)
					defer cancel()
					if tc.rejected {
						text := tc.cql
						if text == "" {
							text = "INSERT INTO ks.tbl(id)VALUES(1)IF NOT EXISTS"
						}
						_, err := Prepare(ctx, s, binding.Statement[implCql.EmptyParams, implCql.CASResult[implCql.DynamicRow]]{CQL: text, Kind: tc.kind, Params: implCql.NoParams, Rows: implCql.CASRows(implCql.DynamicRows)}, PrepareOptions{})
						if !hasErrorType[*implCql.ValidationError](err) {
							t.Fatalf("%s: %v, want a ValidationError", text, err)
						}
						return
					}
					boolType := codecTestMust(implCql.ScalarType(implCql.KindBoolean))
					columns := implCql.NewColumns(implCql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "wrong", Type: boolType})
					initial := implCql.NewColumns()
					if tc.initial {
						initial = columns
					}
					done := make(chan error, 1)
					go func() {
						op, stream, _, err := readRequest(peers[0])
						if err != nil {
							done <- err
							return
						}
						if op != 9 {
							done <- fmt.Errorf("expected PREPARE got %d", op)
							return
						}
						if _, err = peers[0].Write(typedTestResponse(t, 4, stream, preparedBody([]byte("cas"), implCql.NewColumns(), initial))); err != nil || tc.prepareError {
							done <- err
							return
						}
						op, stream, _, err = readRequest(peers[0])
						if err != nil {
							done <- err
							return
						}
						if op != 10 {
							done <- fmt.Errorf("expected EXECUTE got %d", op)
							return
						}
						name := "[applied]"
						if tc.badResult {
							name = "wrong"
						}
						body := binary.BigEndian.AppendUint32(nil, 2)
						body = binary.BigEndian.AppendUint32(body, 1)
						body = binary.BigEndian.AppendUint32(body, 1)
						for _, v := range []string{"ks", "tbl", name} {
							body = binary.BigEndian.AppendUint16(body, uint16(len(v)))
							body = append(body, v...)
						}
						body = binary.BigEndian.AppendUint16(body, uint16(implCql.KindBoolean))
						body = binary.BigEndian.AppendUint32(body, 1)
						body = binary.BigEndian.AppendUint32(body, 1)
						body = append(body, 1)
						_, err = peers[0].Write(typedTestResponse(t, 4, stream, body))
						done <- err
					}()
					prepared, err := Prepare(ctx, s, binding.Statement[implCql.EmptyParams, implCql.CASResult[implCql.DynamicRow]]{CQL: "INSERT INTO ks.tbl(id)VALUES(1)IF NOT EXISTS", Kind: tc.kind, Params: implCql.NoParams, Rows: implCql.CASRows(implCql.DynamicRows)}, PrepareOptions{})
					if tc.prepareError {
						if !hasErrorType[*implCql.ValidationError](err) {
							t.Fatalf("PREPARE metadata without the CAS shape: %v, want a ValidationError", err)
						}
						if err := <-done; err != nil {
							t.Fatal(err)
						}
						return
					}
					if err != nil {
						t.Fatal(err)
					}
					if PreparedData(prepared).plans.plan != nil {
						t.Fatal("absent shape compiled eagerly")
					}
					bound := codecTestMust(BindOwned(prepared, implCql.NoParams))
					defer bound.Close()
					rows, err := Run(ctx, s, bound, CompiledOptions{})
					if tc.badResult {
						if !hasErrorType[*implCql.ValidationError](err) {
							t.Fatalf("actual metadata was not validated before output: %v", err)
						}
					} else {
						if err != nil {
							t.Fatal(err)
						}
						var out implCql.CASResult[implCql.DynamicRow]
						if !rows.NextInto(&out) || !out.Applied || out.Previous.Set {
							t.Fatal("conditional result", out, rows.Err())
						}
						if rows.NextInto(&out) || rows.Close() != nil {
							t.Fatal("conditional result completion", rows.Err())
						}
					}
					if err := <-done; err != nil {
						t.Fatal(err)
					}
				})
			}
		})

		t.Run("DependencyTypesAndSnapshotChanges", func(t *testing.T) {
			s := func() *cluster.Core {
				opaqueStorageValuexx := new(cluster.Core)
				implCluster.SessionData(opaqueStorageValuexx).InternalLogger = logging.Nop()
				return opaqueStorageValuexx
			}()
			integer := codecTestMust(implCql.ScalarType(implCql.KindInt))
			udt := codecTestMust(implCql.UDTType("ks", "wanted", implCql.ColumnSpec{Name: "n", Type: integer}))
			columns := implCql.NewColumns(implCql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "v", Type: udt})
			_, hp := preparedState(t, s, columns)
			s.InvalidatePreparedSchema(event.Event{Keyspace: "ks", Object: "unrelated", ObjectKind: event.ObjectType})
			if !hp.InternalEpoch.InternalCurrent() {
				t.Fatal("unrelated UDT invalidated")
			}
			s.InvalidatePreparedSchema(event.Event{Keyspace: "ks", Object: "wanted", ObjectKind: event.ObjectType})
			if hp.InternalEpoch.InternalCurrent() {
				t.Fatal("UDT dependency ignored")
			}
			tracker := InternalRuntimeFor(s).InternalSchemaTracker()
			d := tracker.InternalDependencies("ks", implCql.NewColumns(), columns)
			stamp := d.InternalSnapshot()
			old := routing.NewMetadataSnapshot(routing.SnapshotState{InternalPartitioner: "p", InternalKeyspaces: map[string]*metadata2.Keyspace{"ks": {Name: "ks", Tables: map[string]*metadata2.Table{"tbl": {Name: "tbl", Keyspace: "ks"}}}}})
			next := routing.NewMetadataSnapshot(routing.SnapshotState{InternalPartitioner: "p", InternalKeyspaces: map[string]*metadata2.Keyspace{"ks": metadata.InternalCloneV2Keyspace(routing.SnapshotData(old).InternalKeyspaces["ks"])}})
			s.UpdatePreparedSchemaSnapshot(old, next)
			if !stamp.InternalCurrent() {
				t.Fatal("unchanged refresh invalidated")
			}
			routing.SnapshotData(next).InternalKeyspaces["ks"].Tables["other"] = &metadata2.Table{Keyspace: "ks", Name: "other"}
			s.UpdatePreparedSchemaSnapshot(old, next)
			if !stamp.InternalCurrent() {
				t.Fatal("unrelated refresh invalidated")
			}
			delete(routing.SnapshotData(next).InternalKeyspaces["ks"].Tables, "tbl")
			s.UpdatePreparedSchemaSnapshot(old, next)
			if stamp.InternalCurrent() {
				t.Fatal("table drop refresh ignored")
			}
		})

		t.Run("IntroducesUDTDependency", func(t *testing.T) {
			s := func() *cluster.Core {
				opaqueStorageValuexxx := new(cluster.Core)
				implCluster.SessionData(opaqueStorageValuexxx).InternalLogger = logging.Nop()
				return opaqueStorageValuexxx
			}()
			columns := implCql.NewColumns(implCql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "value", Type: codecTestMust(implCql.ScalarType(implCql.KindBlob))})
			state, old := preparedState(t, s, columns)
			udt := codecTestMust(implCql.UDTType("ks", "introduced", implCql.ColumnSpec{Name: "n", Type: codecTestMust(implCql.ScalarType(implCql.KindInt))}))
			changed := implCql.NewColumns(implCql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "value", Type: udt})
			response := &transport.InternalResponsePage{ResponseData: implModel.ResponseData{Kind: 2, Columns: changed, MetadataID: []byte("next")}}
			if err := selectPreparedResponse(state, implCql.UUID{15: 1}, old, old.InternalMetadataID, true, response, state.InternalDependencies.InternalTracker.InternalStart()); err != nil {
				t.Fatal(err)
			}
			current := state.host(implCql.UUID{15: 1})
			if current == old || !current.InternalEpoch.InternalCurrent() {
				t.Fatal("changed result not installed")
			}
			s.InvalidatePreparedSchema(event.Event{Keyspace: "ks", ObjectKind: event.ObjectType, Object: "introduced"})
			if current.InternalEpoch.InternalCurrent() || state.cacheCurrent() {
				t.Fatal("new UDT dependency was not registered")
			}
		})

		t.Run("RetainedAcrossSchemaChange", func(t *testing.T) {
			s := func() *cluster.Core {
				opaqueStorageValue := new(cluster.Core)
				implCluster.SessionData(opaqueStorageValue).InternalLogger = logging.Nop()
				return opaqueStorageValue
			}()
			columns := implCql.NewColumns(implCql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "value", Type: codecTestMust(implCql.ScalarType(implCql.KindBlob))})
			state, hp := preparedState(t, s, columns)
			s.InvalidatePreparedSchema(event.Event{Keyspace: "other", Object: "other", ObjectKind: event.ObjectTable})
			if !hp.InternalEpoch.InternalCurrent() {
				t.Fatal("unrelated keyspace invalidated")
			}
			s.InvalidatePreparedSchema(event.Event{Keyspace: "ks", Object: "other", ObjectKind: event.ObjectTable})
			if !hp.InternalEpoch.InternalCurrent() {
				t.Fatal("unrelated table invalidated")
			}
			s.InvalidatePreparedSchema(event.Event{Keyspace: "ks", Object: "tbl", ObjectKind: event.ObjectTable})
			if hp.InternalEpoch.InternalCurrent() {
				t.Fatal("related table not invalidated")
			}
			response := &transport.InternalResponsePage{ResponseData: implModel.ResponseData{NoMetadata: true, ColumnCount: 1}}
			if err := selectPreparedResponse(state, implCql.UUID{15: 1}, hp, hp.InternalMetadataID, true, response); err != nil || response.InternalMetadata != hp.InternalResult || !response.Columns.Equal(columns) {
				t.Fatal("retained response rejected", err)
			}
			for _, bad := range []*transport.InternalResponsePage{{ResponseData: implModel.ResponseData{NoMetadata: true, ColumnCount: 2}}, {ResponseData: implModel.ResponseData{NoMetadata: true, ColumnCount: 1, MetadataID: []byte("bad")}}} {
				if selectPreparedResponse(state, implCql.UUID{15: 1}, hp, hp.InternalMetadataID, true, bad) == nil {
					t.Fatal("mismatched metadata accepted")
				}
			}
		})
	})

	t.Run("Publication", func(t *testing.T) {
		t.Run("ExactEntryEpochAndOpaqueIDs", func(t *testing.T) {
			s := func() *cluster.Core {
				opaqueStorageValuex := new(cluster.Core)
				implCluster.SessionData(opaqueStorageValuex).InternalLogger = logging.Nop()
				return opaqueStorageValuex
			}()
			blob := codecTestMust(implCql.ScalarType(implCql.KindBlob))
			columns := implCql.NewColumns(implCql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "value", Type: blob})
			state, old := preparedState(t, s, columns)
			id := implCql.UUID{15: 1}
			newer := *old
			newer.InternalRevision++
			newer.InternalMetadataID = []byte("a")
			state.publishHost(id, &newer, false, nil)
			response := &transport.InternalResponsePage{ResponseData: implModel.ResponseData{Kind: 2, Columns: columns, MetadataID: []byte("z")}}
			if err := selectPreparedResponse(state, id, old, old.InternalMetadataID, true, response); err != nil {
				t.Fatal(err)
			}
			if state.host(id) != &newer {
				t.Fatal("stale response replaced newer entry")
			}
			response = &transport.InternalResponsePage{ResponseData: implModel.ResponseData{Kind: 2, Columns: columns, MetadataID: []byte("0")}}
			if err := selectPreparedResponse(state, id, &newer, newer.InternalMetadataID, true, response); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(state.host(id).InternalMetadataID, []byte("0")) {
				t.Fatal("opaque IDs treated as ordered")
			}
			current := state.host(id)
			s.InvalidatePreparedSchema(event.Event{Keyspace: "ks", Object: "tbl", ObjectKind: event.ObjectTable})
			response = &transport.InternalResponsePage{ResponseData: implModel.ResponseData{Kind: 2, Columns: columns, MetadataID: []byte("later")}}
			_ = selectPreparedResponse(state, id, current, current.InternalMetadataID, true, response)
			if state.host(id) != current {
				t.Fatal("stale schema publication")
			}
		})

		t.Run("InitialDoesNotCacheChangedEpoch", func(t *testing.T) {
			s, conns, peers := runtimeTestSession(t, 1)
			implCluster.SessionData(s).InternalCfg.Keyspace = "ks"
			columns := implCql.NewColumns(implCql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "value", Type: codecTestMust(implCql.ScalarType(implCql.KindBlob))})
			serverDone := make(chan error, 1)
			go func() {
				_, stream, _, err := readRequest(peers[0])
				if err == nil {
					s.InvalidatePreparedSchema(event.Event{Keyspace: "ks", ObjectKind: event.ObjectTable, Object: "tbl"})
					_, err = peers[0].Write(typedTestResponse(t, 4, stream, preparedBody([]byte("old"), implCql.NewColumns(), columns)))
				}
				serverDone <- err
			}()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			state, err := InternalRuntimeFor(s).prepareTyped(ctx, "SELECT value FROM ks.tbl", "ks", *func() *PrepareOptions {
				opaqueStorageValuexxxxxxxxxxxx := new(PrepareOptions)
				PrepareOptionsData(opaqueStorageValuexxxxxxxxxxxx).InternalConnection = conns[0]
				return opaqueStorageValuexxxxxxxxxxxx
			}())
			if err != nil {
				t.Fatal(err)
			}
			if state.cacheCurrent() {
				t.Fatal("prepare crossing relevant epoch accepted as current")
			}
			rt := InternalRuntimeFor(s)
			rt.InternalMu.Lock()
			count := len(rt.InternalPrepared)
			rt.InternalMu.Unlock()
			if count != 0 {
				t.Fatal("stale initial prepare published")
			}
			if err := <-serverDone; err != nil {
				t.Fatal(err)
			}
		})

		t.Run("NewDependencyEventFences", func(t *testing.T) {
			s := func() *cluster.Core {
				opaqueStorageValuexxxx := new(cluster.Core)
				implCluster.SessionData(opaqueStorageValuexxxx).InternalLogger = logging.Nop()
				return opaqueStorageValuexxxx
			}()
			columns := implCql.NewColumns(implCql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "value", Type: codecTestMust(implCql.ScalarType(implCql.KindBlob))})
			state, old := preparedState(t, s, columns)
			started := state.InternalDependencies.InternalTracker.InternalStart()
			s.InvalidatePreparedSchema(event.Event{Keyspace: "ks", ObjectKind: event.ObjectType, Object: "introduced"})
			udt := codecTestMust(implCql.UDTType("ks", "introduced", implCql.ColumnSpec{Name: "n", Type: codecTestMust(implCql.ScalarType(implCql.KindInt))}))
			changed := implCql.NewColumns(implCql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "value", Type: udt})
			response := &transport.InternalResponsePage{ResponseData: implModel.ResponseData{Kind: 2, Columns: changed, MetadataID: []byte("stale")}}
			if err := selectPreparedResponse(state, implCql.UUID{15: 1}, old, old.InternalMetadataID, true, response, started); err != nil {
				t.Fatal(err)
			}
			if state.host(implCql.UUID{15: 1}) != old {
				t.Fatal("new dependency event lost")
			}
			if !response.Columns.Equal(changed) {
				t.Fatal("losing response lost supplied metadata")
			}
		})

		t.Run("ResultDoesNotOverwriteReplacement", func(t *testing.T) {
			for _, change := range []string{"entry", "epoch"} {
				t.Run(change, func(t *testing.T) {
					s, conns, peers := runtimeTestSession(t, 1)
					cols := implCql.NewColumns(implCql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "value", Type: codecTestMust(implCql.ScalarType(implCql.KindBlob))})
					state, old := preparedState(t, s, cols)
					received, release := make(chan struct{}), make(chan struct{})
					serverDone := make(chan error, 1)
					go func() {
						_, stream, _, err := readRequest(peers[0])
						close(received)
						<-release
						if err == nil {
							_, err = peers[0].Write(typedTestResponse(t, 4, stream, preparedBody([]byte("late"), implCql.NewColumns(), cols)))
						}
						serverDone <- err
					}()
					result := make(chan *InternalHostPrepared, 1)
					failure := make(chan error, 1)
					go func() {
						entry, err := InternalRuntimeFor(s).prepareOnConnExpected(context.Background(), conns[0], state, implModel.EncodedValues{Columns: implCql.NewColumns()}, true, old)
						result <- entry
						failure <- err
					}()
					<-received
					expected := old
					if change == "entry" {
						replacement := *old
						replacement.InternalId = []byte("current")
						expected = &replacement
						state.InternalMu.Lock()
						state.publishHost(implCql.UUID{15: 1}, expected, false, nil)
						state.InternalMu.Unlock()
					} else {
						s.InvalidatePreparedSchema(event.Event{Keyspace: "ks", ObjectKind: event.ObjectTable, Object: "tbl"})
					}
					close(release)
					entry := <-result
					if err := <-failure; err != nil {
						t.Fatal(err)
					}
					if !bytes.Equal(entry.InternalId, []byte("late")) {
						t.Fatal("losing response unavailable")
					}
					state.InternalMu.RLock()
					actual := state.host(implCql.UUID{15: 1})
					state.InternalMu.RUnlock()
					if actual != expected {
						t.Fatal("late prepare overwrote replacement")
					}
					if err := <-serverDone; err != nil {
						t.Fatal(err)
					}
				})
			}
		})
	})

	t.Run("Reprepare", func(t *testing.T) {
		t.Run("PagingNeverReencodes", func(t *testing.T) {
			s, conns, peers := runtimeTestSession(t, 1)
			implCluster.SessionData(s).InternalCfg.Keyspace = "ks"
			typ := codecTestMust(implCql.ScalarType(implCql.KindBlob))
			columns := implCql.NewColumns(implCql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "value", Type: typ})
			state, old := preparedState(t, s, columns)
			state.InternalParameters = columns
			state.InternalInfo.PartitionKeyIndexes = []int{0}
			count := 0
			params := codecTestMust(implCql.OneParam[[]byte](countingBlobEncoder{calls: &count}).Compile(columns))
			handle := func() *Prepared[[]byte,
				implCql.Bytes] {
				opaqueStorageValuexxxxx := new(Prepared[[]byte,
					implCql.Bytes])
				PreparedData(opaqueStorageValuexxxxx).InternalState = state
				PreparedData(opaqueStorageValuexxxxx).params = params
				PreparedData(opaqueStorageValuexxxxx).rows = implCql.OneColumn(implCql.BytesViewCodec)
				PreparedData(opaqueStorageValuexxxxx).plans = &InternalResultPlanCache[implCql.Bytes]{}
				return opaqueStorageValuexxxxx
			}()
			input := []byte("canonical-payload")
			bound := codecTestMust(BindBorrowed(handle, input))
			spy := &canonicalWriter{testWriter: conns[0].InternalW, payload: input}
			conns[0].InternalW = spy
			defer bound.Close()
			serverDone := make(chan error, 1)
			go func() {
				for step := 0; step < 5; step++ {
					op, stream, body, err := readRequest(peers[0])
					if err != nil {
						serverDone <- err
						return
					}
					if step == 2 {
						if op != 9 {
							serverDone <- fmt.Errorf("wanted PREPARE got %d", op)
							return
						}
						_, err = peers[0].Write(typedTestResponse(t, 4, stream, preparedBody([]byte("new"), columns, columns, 0)))
					} else {
						if op != 10 || !bytes.Contains(body, input) {
							serverDone <- fmt.Errorf("missing original execution bytes step %d", step)
							return
						}
						switch step {
						case 0:
							_, err = peers[0].Write(errorResponse(t, stream, cqlerr.CodeServer, nil))
						case 1:
							_, err = peers[0].Write(errorResponse(t, stream, cqlerr.CodeUnprepared, old.InternalId))
						case 3:
							_, err = peers[0].Write(typedTestResponse(t, 4, stream, runtimeRowsBody([]byte("a"), "one")))
						case 4:
							_, err = peers[0].Write(typedTestResponse(t, 4, stream, runtimeRowsBody(nil, "two")))
						}
					}
					if err != nil {
						serverDone <- err
						return
					}
				}
				serverDone <- nil
			}()
			profile := settings.InternalDefaultProfile()
			profile.Retry = retryOnce{}
			// The PREPARE the request sends carries its request's ID, and
			// its Prepare hook sees the context the Request hook returned.
			type spanKey struct{}
			var requestID atomic.Uint64
			var mu sync.Mutex
			var prepares []observe.PrepareStart
			var prepareSpans []any
			rt := InternalRuntimeFor(s)
			rt.config.Observer = observe.Hooks{
				Request: func(ctx context.Context, start observe.RequestStart) (context.Context, func(observe.RequestEvent)) {
					requestID.Store(start.RequestID)
					return context.WithValue(ctx, spanKey{}, "request span"), nil
				},
				Prepare: func(ctx context.Context, start observe.PrepareStart) func(observe.PrepareEvent) {
					mu.Lock()
					prepares = append(prepares, start)
					prepareSpans = append(prepareSpans, ctx.Value(spanKey{}))
					mu.Unlock()
					return nil
				},
			}
			rt.observerHooks = &rt.config.Observer
			options := testOptions(withProfile(Options{}, new(profile)))
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			rows := codecTestMust(Run(ctx, s, bound, options))
			defer rows.Close()
			bound.Close()
			var dst implCql.Bytes
			var values []string
			for rows.NextInto(&dst) {
				values = append(values, string(ownedBytesForTest(dst)))
			}
			if err := rows.Err(); err != nil {
				t.Fatal(err)
			}
			if fmt.Sprint(values) != "[one two]" || count != 1 {
				t.Fatal(values, count)
			}
			if err := bound.Wait(ctx); err != nil {
				t.Fatal(err)
			}
			if err := <-serverDone; err != nil {
				t.Fatal(err)
			}
			mu.Lock()
			defer mu.Unlock()
			if len(prepares) != 1 || !prepares[0].Reprepare || prepares[0].RequestID == 0 || prepares[0].RequestID != requestID.Load() {
				t.Fatalf("PREPAREs %+v, want one re-prepare of request %d", prepares, requestID.Load())
			}
			if prepareSpans[0] != "request span" {
				t.Fatalf("Prepare hook context carries %v, want the Request hook's", prepareSpans[0])
			}
			if spy.bytes.Load() != int64(4*len(input)) {
				t.Fatal("canonical writer bytes", spy.bytes.Load())
			}
			t.Logf("canonical writer attempts=4 payload_backing_bytes=%d", spy.bytes.Load())
			_ = conns
		})

		// Result-only schema evolution cannot invalidate an input with no partition-key
		// components. The existing parameterized hasher/order regressions stay strict.
		t.Run("ResultOnlyShapeWithoutRoutingHasher", func(t *testing.T) {
			s, conns, peers := runtimeTestSession(t, 1)
			defer s.Close()
			defer peers[0].Close()
			typ := codecTestMust(implCql.ScalarType(implCql.KindBlob))
			oldColumns := implCql.NewColumns(implCql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "value", Type: typ})
			state, old := preparedState(t, s, oldColumns)
			state.partitioner = "known-before-schema-invalidation"
			newColumns := implCql.NewColumns(cqltype.ColumnSlice(oldColumns)[0], implCql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "added", Type: typ})
			done := make(chan error, 1)
			go func() {
				_, stream, _, err := readRequest(peers[0])
				if err == nil {
					_, err = peers[0].Write(typedTestResponse(t, 4, stream, preparedBody([]byte("changed"), implCql.NewColumns(), newColumns)))
				}
				done <- err
			}()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			updated, err := InternalRuntimeFor(s).prepareOnConnExpected(ctx, conns[0], state, model.EncodedValues{Columns: implCql.NewColumns()}, true, old)
			if err != nil {
				t.Fatal(err)
			}
			if !updated.InternalColumns.Equal(newColumns) || state.InternalParameters.Len() != 0 || len(state.InternalInfo.PartitionKeyIndexes) != 0 {
				t.Fatal("result-only reprepare changed canonical inputs")
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})

		t.Run("RoutingChangesFailBeforeResend", func(t *testing.T) {
			for _, mode := range []string{"partition-key-order", "table", "type", "partitioner", "conditional"} {
				t.Run(mode, func(t *testing.T) {
					s, conns, peers := runtimeTestSession(t, 1)
					typ := codecTestMust(implCql.ScalarType(implCql.KindBlob))
					parameters := implCql.NewColumns(implCql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "a", Type: typ}, implCql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "b", Type: typ})
					columns := implCql.NewColumns(cqltype.ColumnSlice(parameters)[0])
					state, old := preparedState(t, s, columns)
					state.InternalParameters = parameters
					state.InternalInfo.PartitionKeyIndexes = []int{0, 1}
					current, pk := parameters, []int{0, 1}
					switch mode {
					case "partition-key-order":
						pk = []int{1, 0}
					case "table":
						changed := append([]implCql.ColumnSpec(nil), cqltype.ColumnSlice(parameters)...)
						changed[0].Table = "other"
						current = implCql.NewColumns(changed...)
					case "type":
						changed := append([]implCql.ColumnSpec(nil), cqltype.ColumnSlice(parameters)...)
						changed[1].Type = codecTestMust(implCql.ScalarType(implCql.KindInt))
						current = implCql.NewColumns(changed...)
					case "partitioner":
						state.partitioner = "different"
					case "conditional":
						state.InternalInfo.StatementKind = implCql.ConditionalStatement
					}
					done := make(chan error, 1)
					go func() {
						_, stream, _, err := readRequest(peers[0])
						if err == nil {
							_, err = peers[0].Write(typedTestResponse(t, 4, stream, preparedBody([]byte("new"), current, columns, pk...)))
						}
						done <- err
					}()
					ctx, cancel := context.WithTimeout(context.Background(), time.Second)
					defer cancel()
					// Statement text is reported only under
					// WithErrorStatementText, cut to its limit.
					InternalRuntimeFor(s).config.ErrorStatementBytes = 4
					state.InternalStatement = "UPDATE ks.tbl SET v = 1"
					_, err := InternalRuntimeFor(s).prepareOnConnExpected(ctx, conns[0], state, implModel.EncodedValues{Columns: parameters}, true, old)
					changed, ok := errors.AsType[*cqlerr.SchemaChangedError](err)
					if !ok {
						t.Fatal(mode, err)
					}
					want := map[string]cqlerr.SchemaChangedReason{
						"partition-key-order": cqlerr.SchemaChangedRouting, "table": cqlerr.SchemaChangedParameters,
						"type": cqlerr.SchemaChangedParameters, "partitioner": cqlerr.SchemaChangedRouting,
						"conditional": cqlerr.SchemaChangedKind,
					}[mode]
					if changed.Reason != want || changed.Statement != "UPDA..." || !strings.Contains(changed.Error(), want.String()) || strings.Contains(changed.Error(), "UPDA") {
						t.Fatalf("%s: Reason %v, Statement %q, message %q; want %v", mode, changed.Reason, changed.Statement, changed.Error(), want)
					}
					if state.host(implCql.UUID{15: 1}) != old {
						t.Fatal("incompatible prepare installed")
					}
					if err := <-done; err != nil {
						t.Fatal(err)
					}
				})
			}
		})

		t.Run("StreamReconcileBeforeContinuation", func(t *testing.T) {
			for _, fail := range []bool{false, true} {
				t.Run(fmt.Sprintf("continuation-error=%t", fail), func(t *testing.T) { streamReconcile(t, fail) })
			}
		})
	})
}
