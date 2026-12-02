/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
/*
 * Content before git sha 34fdeebefcbf183ed7f916f931aa0586fdaa1b40
 * Copyright (c) 2012, The Gocql authors,
 * provided under the BSD-3-Clause License.
 * See the NOTICE file distributed with this work for additional information.
 */

package session

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/internal/binding"
	frm "github.com/scylladb/gocql/v2/internal/frame"
	"github.com/scylladb/gocql/v2/internal/routing"
	"github.com/scylladb/gocql/v2/metadata"
)

func TestSchemaAgreement(t *testing.T) {
	t.Run("Await", func(t *testing.T) {
		// TestSchemaAgreement/Await/BoundedByMaxWait verifies that a stalled
		// system.peers/system.local query cannot make awaitSchemaAgreement block past
		// MaxWaitSchemaAgreement, even when MetadataSchemaRequestTimeout is much larger.
		t.Run("BoundedByMaxWait", func(t *testing.T) {
			srv := NewTestServer(t, defaultProto, context.Background())
			defer srv.Stop()

			const maxWaitSchemaAgreement = 200 * time.Millisecond
			const metadataSchemaRequestTimeout = 5 * time.Second

			cluster := testCluster(defaultProto, srv.Address)
			cluster.MaxWaitSchemaAgreement = maxWaitSchemaAgreement
			cluster.MetadataSchemaRequestTimeout = metadataSchemaRequestTimeout

			session, err := cluster.Open()
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer session.Close()

			conn := session.GetConn()
			if conn == nil {
				t.Fatal("unable to get a connection")
			}

			atomic.StoreInt32(&srv.stallSystemQueries, 1)

			start := time.Now()
			err = session.AwaitV2SchemaAgreementOn(context.Background(), conn)
			elapsed := time.Since(start)

			if err == nil {
				t.Fatal("expected an error from a stalled schema agreement query, got nil")
			}
			if elapsed >= metadataSchemaRequestTimeout {
				t.Fatalf("awaitSchemaAgreement took %v, expected to return near MaxWaitSchemaAgreement (%v), not wait for MetadataSchemaRequestTimeout (%v)",
					elapsed, maxWaitSchemaAgreement, metadataSchemaRequestTimeout)
			}
		})

		// Under AgreementAllHosts a down host the filter accepts blocks
		// agreement.
		t.Run("ChecksEnabledDownHostsUnderAllHosts", func(t *testing.T) {
			for _, success := range []bool{false, true} {
				t.Run(fmt.Sprint(success), func(t *testing.T) {
					s, id, missing := agreementSession(t)
					config := s.Peripheral().InternalConfig
					config.Metadata.AgreementAllHosts = true
					s.ConfigureV2Peripheral(config)
					hosts := []metadata.HostSnapshot{{HostID: missing, Enabled: true, Up: false}}
					if success {
						c, _ := agreementConn(t, s, id, cql.NewRandomUUID(), 0)
						agreementPool(s, c)
						hosts = append(hosts, metadata.HostSnapshot{HostID: id, Enabled: true, Up: true})
					}
					s.Peripheral().InternalSnapshot.Store(routing.NewMetadataSnapshot(routing.SnapshotState{InternalHosts: hosts}))
					version, err := s.AwaitSchemaAgreement(context.Background())
					if !errors.Is(err, context.DeadlineExceeded) || !version.IsZero() {
						t.Fatal("missing enabled host/zero successes counted as agreement", err)
					}
					// The agreement's own timeout is the driver's, not the
					// caller's deadline, and the error names the down host.
					if !errors.Is(err, cqlerr.ErrRequestTimeout) || cqlerr.KindOf(err) != cqlerr.KindTimeout {
						t.Fatalf("err = %v (%v); want the agreement timeout", err, cqlerr.KindOf(err))
					}
					agreement, ok := errors.AsType[*cqlerr.SchemaAgreementError](err)
					if !ok || agreement.Applied || len(agreement.Unreachable) != 1 || agreement.Unreachable[0] != missing {
						t.Fatalf("err = %#v; want the down host unreachable", err)
					}
					if _, reported := agreement.Versions[id]; reported != success || len(agreement.Versions) != map[bool]int{false: 0, true: 1}[success] {
						t.Fatalf("Versions = %v", agreement.Versions)
					}
				})
			}
		})

		// By default a down host is skipped and reported in Skipped, while an
		// up host without a connection still blocks agreement.
		t.Run("SkipsDownHosts", func(t *testing.T) {
			s, id, down := agreementSession(t)
			want := cql.NewRandomUUID()
			c, _ := agreementConn(t, s, id, want, 0)
			agreementPool(s, c)
			s.Peripheral().InternalSnapshot.Store(routing.NewMetadataSnapshot(routing.SnapshotState{InternalHosts: []metadata.HostSnapshot{{HostID: down, Enabled: true, Up: false}, {HostID: id, Enabled: true, Up: true}}}))
			// AwaitSchemaAgreement returns the version the hosts agreed on.
			if version, err := s.AwaitSchemaAgreement(context.Background()); err != nil || version != want {
				t.Fatalf("AwaitSchemaAgreement = %v, %v; want %v (a down host must not block agreement)", version, err, want)
			}

			unconnected := cql.NewRandomUUID()
			s.Peripheral().InternalSnapshot.Store(routing.NewMetadataSnapshot(routing.SnapshotState{InternalHosts: []metadata.HostSnapshot{{HostID: down, Enabled: true, Up: false}, {HostID: id, Enabled: true, Up: true}, {HostID: unconnected, Enabled: true, Up: true}}}))
			_, err := s.AwaitSchemaAgreement(context.Background())
			agreement, ok := errors.AsType[*cqlerr.SchemaAgreementError](err)
			if !ok || !errors.Is(err, cqlerr.ErrRequestTimeout) {
				t.Fatalf("err = %v; want the agreement timeout", err)
			}
			if len(agreement.Unreachable) != 1 || agreement.Unreachable[0] != unconnected {
				t.Fatalf("Unreachable = %v; want the up host without a connection", agreement.Unreachable)
			}
			if len(agreement.Skipped) != 1 || agreement.Skipped[0] != down {
				t.Fatalf("Skipped = %v; want the down host", agreement.Skipped)
			}
			if !strings.Contains(err.Error(), "1 down hosts skipped") {
				t.Fatalf("Error() = %q; want the skipped count", err)
			}

			// With every host down there is nothing to wait for.
			s.Peripheral().InternalSnapshot.Store(routing.NewMetadataSnapshot(routing.SnapshotState{InternalHosts: []metadata.HostSnapshot{{HostID: down, Enabled: true, Up: false}}}))
			_, err = s.AwaitSchemaAgreement(context.Background())
			if !errors.Is(err, cqlerr.ErrNoConnections) || cqlerr.KindOf(err) != cqlerr.KindConnection || !strings.Contains(err.Error(), "schema agreement failed (0 schema versions, 0 unreachable hosts, 1 down hosts skipped): no eligible hosts") {
				t.Fatalf("err = %v; want ErrNoConnections", err)
			}
			if agreement, ok := errors.AsType[*cqlerr.SchemaAgreementError](err); !ok || len(agreement.Skipped) != 1 {
				t.Fatalf("err = %#v; want the down host skipped", err)
			}
		})

		// The coordinator of a schema change is waited for even while the
		// metadata marks it down.
		t.Run("KeepsDownCoordinator", func(t *testing.T) {
			s, id, _ := agreementSession(t)
			coordinator, count := agreementConn(t, s, id, cql.NewRandomUUID(), 0)
			s.Peripheral().InternalSnapshot.Store(routing.NewMetadataSnapshot(routing.SnapshotState{InternalHosts: []metadata.HostSnapshot{{HostID: id, Enabled: true, Up: false}}}))
			if err := s.AwaitV2SchemaAgreementOn(context.Background(), coordinator); err != nil {
				t.Fatal(err)
			}
			if count.Load() != 1 {
				t.Fatal("down coordinator not queried", count.Load())
			}
		})

		t.Run("RetainsExcludedCoordinator", func(t *testing.T) {
			s, id, coordinatorID := agreementSession(t)
			version := cql.NewRandomUUID()
			c, _ := agreementConn(t, s, id, version, 0)
			agreementPool(s, c)
			coordinator, count := agreementConn(t, s, coordinatorID, version, 0)
			s.Peripheral().InternalSnapshot.Store(routing.NewMetadataSnapshot(routing.SnapshotState{InternalHosts: []metadata.HostSnapshot{{HostID: id, Enabled: true, Up: true}, {HostID: cql.NewRandomUUID(), Enabled: false}}}))
			if err := s.AwaitV2SchemaAgreementOn(context.Background(), coordinator); err != nil {
				t.Fatal(err)
			}
			if count.Load() != 1 {
				t.Fatal("excluded exact coordinator not queried", count.Load())
			}
			different, _ := agreementConn(t, s, coordinatorID, cql.NewRandomUUID(), 0)
			if err := s.AwaitV2SchemaAgreementOn(context.Background(), different); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal("older topology agreement ignored coordinator schema", err)
			}
		})

		t.Run("TerminalAuthorization", func(t *testing.T) {
			s, id, _ := agreementSession(t)
			c, count := agreementConn(t, s, id, cql.NewRandomUUID(), cqlerr.CodeUnauthorized)
			agreementPool(s, c)
			s.Peripheral().InternalSnapshot.Store(routing.NewMetadataSnapshot(routing.SnapshotState{InternalHosts: []metadata.HostSnapshot{{HostID: id, Enabled: true, Up: true}}}))
			_, err := s.AwaitSchemaAgreement(context.Background())
			if request, ok := errors.AsType[cqlerr.ServerError](err); !ok || request.Code() != cqlerr.CodeUnauthorized {
				t.Fatal(err)
			}
			if count.Load() != 1 {
				t.Fatal("authorization retried", count.Load())
			}
		})
	})

	t.Run("DDL", func(t *testing.T) {
		t.Run("ErrorNeverRetriesStatement", func(t *testing.T) {
			s, conns, peers := runtimeTestSession(t, 1)
			conn := conns[0]
			config := InternalRuntimeFor(s).config
			config.Metadata.AutomaticAgreement = true
			config.Metadata.RefreshAfterAgreement = false
			config.Metadata.AgreementTimeout = 100 * time.Millisecond
			InternalRuntimeFor(s).config = config
			s.ConfigureV2Peripheral(config)
			snapshot := s.Metadata()
			snapshotCopy := *snapshot
			routing.SnapshotData(&snapshotCopy).InternalHosts = append([]metadata.HostSnapshot(nil), routing.SnapshotData(snapshot).InternalHosts...)
			routing.SnapshotData(&snapshotCopy).InternalHosts = append(routing.SnapshotData(&snapshotCopy).InternalHosts, metadata.HostSnapshot{HostID: cql.NewRandomUUID(), Enabled: true, Up: true})
			s.Peripheral().InternalSnapshot.Store(&snapshotCopy)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			var ddl atomic.Int32
			done := make(chan struct{})
			go func() {
				defer close(done)
				for {
					var header [9]byte
					if _, err := io.ReadFull(peers[0], header[:]); err != nil {
						return
					}
					size := binary.BigEndian.Uint32(header[5:])
					body := make([]byte, size)
					if _, err := io.ReadFull(peers[0], body); err != nil {
						return
					}
					stream := int(binary.BigEndian.Uint16(header[2:4]))
					query := ""
					if len(body) >= 4 {
						n := int(binary.BigEndian.Uint32(body))
						if n <= len(body)-4 {
							query = string(body[4 : 4+n])
						}
					}
					if strings.HasPrefix(query, "CREATE") {
						ddl.Add(1)
						response := binary.BigEndian.AppendUint32(nil, frm.ResultKindSchemaChanged)
						for _, v := range []string{"CREATED", "KEYSPACE", "schema_events"} {
							response = binary.BigEndian.AppendUint16(response, uint16(len(v)))
							response = append(response, v...)
						}
						if _, err := peers[0].Write(typedTestResponse(t, 4, stream, response)); err != nil {
							return
						}
					} else {
						if _, err := peers[0].Write(errorResponse(t, stream, cqlerr.CodeUnauthorized, nil)); err != nil {
							return
						}
					}
				}
			}()
			b := codecTestMust(BindUnpreparedOwned(binding.Statement[cql.EmptyParams, cql.EmptyRow]{CQL: "CREATE KEYSPACE schema_events", Params: cql.NoParams}, cql.NewColumns(), cql.NoParams))
			defer b.Close()
			_, err := Exec(ctx, s, b, testOptions(*func() *Options {
				opaqueStorageValuexxxxxx := new(Options)
				OptionsData(opaqueStorageValuexxxxxx).InternalConnection = conn
				opaqueStorageValuexxxxxx.Idempotent = cql.Some(true)
				opaqueStorageValuexxxxxx.Retry = retryOnce{}
				return opaqueStorageValuexxxxxx
			}()))
			if agreement, ok := errors.AsType[*cqlerr.SchemaAgreementError](err); !ok || !agreement.Applied {
				t.Fatal("successful DDL failure not distinguished", err)
			}
			if cqlerr.ExecutionStatusOf(err) != cqlerr.PartiallyExecuted {
				t.Fatal("successful DDL failure not PartiallyExecuted", err)
			}
			conn.Close()
			peers[0].Close()
			<-done
			if ddl.Load() != 1 {
				t.Fatal("successful DDL replayed", ddl.Load())
			}
		})

		t.Run("StatusSurvivesAgreementCancellation", func(t *testing.T) {
			s, conns, peers := runtimeTestSession(t, 1)
			conn := conns[0]
			config := InternalRuntimeFor(s).config
			config.Metadata.AutomaticAgreement = true
			config.Metadata.RefreshAfterAgreement = false
			InternalRuntimeFor(s).config = config
			s.ConfigureV2Peripheral(config)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			entered, serverDone := make(chan struct{}), make(chan struct{})
			go func() {
				defer close(serverDone)
				stream := typedTestReadRequest(t, conn, peers[0])
				body := binary.BigEndian.AppendUint32(nil, frm.ResultKindSchemaChanged)
				for _, value := range []string{"CREATED", "KEYSPACE", "schema_events"} {
					body = binary.BigEndian.AppendUint16(body, uint16(len(value)))
					body = append(body, value...)
				}
				if _, err := peers[0].Write(typedTestResponse(t, 4, stream, body)); err != nil {
					return
				}
				typedTestReadRequest(t, conn, peers[0])
				close(entered)
				<-ctx.Done()
			}()
			bound := codecTestMust(BindUnpreparedOwned(binding.Statement[cql.EmptyParams, cql.EmptyRow]{CQL: "CREATE KEYSPACE schema_events", Params: cql.NoParams}, cql.NewColumns(), cql.NoParams))
			defer bound.Close()
			result := make(chan error, 1)
			go func() {
				_, err := Exec(ctx, s, bound, testOptions(*func() *Options {
					opaqueStorageValuexxxxxxxxxxxxx := new(Options)
					OptionsData(opaqueStorageValuexxxxxxxxxxxxx).InternalConnection = conn
					return opaqueStorageValuexxxxxxxxxxxxx
				}()))
				result <- err
			}()
			<-entered
			cancel()
			err := <-result
			if agreement, ok := errors.AsType[*cqlerr.SchemaAgreementError](err); !errors.Is(err, context.Canceled) || !ok || !agreement.Applied {
				t.Fatal("canceled post-DDL agreement lost acknowledged success", err)
			}
			conn.Close()
			peers[0].Close()
			<-serverDone
		})
	})
}
