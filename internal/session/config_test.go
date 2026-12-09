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
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"net"
	"net/netip"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	implCql "github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/internal/binding"
	"github.com/scylladb/gocql/v2/internal/cluster"
	implCluster "github.com/scylladb/gocql/v2/internal/cluster"
	implRouting "github.com/scylladb/gocql/v2/internal/routing"
	"github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/internal/streams"
	"github.com/scylladb/gocql/v2/retry"
	"github.com/scylladb/gocql/v2/routing"
)

type runtimeBlockingDNS struct{ done chan struct{} }

func (d runtimeBlockingDNS) LookupNetIP(ctx context.Context, _, _ string) ([]netip.Addr, error) {
	select {
	case <-d.done:
		return nil, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestConfig(t *testing.T) {
	t.Run("Defaults", func(t *testing.T) {
		t.Run("Transport", func(t *testing.T) {
			c := settings.DefaultConfig("localhost")
			if c.ConnectTimeout != 5*time.Second || c.DNSTimeout != 5*time.Second || c.ReadTimeout != 0 || c.WriteTimeout != 0 || c.SocketKeepalive != 0 || c.KeepaliveInterval != 30*time.Second || c.KeepaliveTimeout != 30*time.Second || c.Pool.AdvancedShardAwareness.SourcePortStart != 49152 || c.Pool.AdvancedShardAwareness.SourcePortEnd != 65535 {
				t.Fatal("transport defaults", c)
			}
			for _, change := range []func(*settings.Config){func(c *settings.Config) { c.Pool.ConnectionsPerShard = 0 }, func(c *settings.Config) { c.Pool.MaxRequestsPerConnection = 0 }, func(c *settings.Config) { c.Pool.MaxOrphanedStreams = -1 }, func(c *settings.Config) { c.Pool.AdvancedShardAwareness.SourcePortStart = 0 }, func(c *settings.Config) {
				c.Pool.AdvancedShardAwareness = settings.AdvancedShardAwarenessOptions{Enabled: true, SourcePortStart: 65535, SourcePortEnd: 49152}
			}, func(c *settings.Config) { c.Linger = implCql.Option[time.Duration]{Value: -time.Second, Set: true} }} {
				invalid := settings.DefaultConfig("localhost")
				change(&invalid)
				if err := invalid.Validate(); err == nil {
					t.Fatal("invalid transport setting accepted")
				}
			}
			for _, capacity := range []int{1, 2, 63, 64, 65, 32768} {
				gen := streams.NewLimited(capacity)
				seen := make(map[int]bool)
				for i := 0; i < capacity; i++ {
					id, ok := gen.GetStream()
					if !ok || id < 0 || id >= capacity || seen[id] {
						t.Fatal("inexact capacity", capacity, id, ok)
					}
					seen[id] = true
				}
				if _, ok := gen.GetStream(); ok || gen.Available() != 0 || !seen[0] {
					t.Fatal("capacity/stream zero", capacity)
				}
			}
		})

		t.Run("ZeroSemantics", func(t *testing.T) {
			c := settings.DefaultConfig("localhost")
			p := *c.DefaultProfile
			if c.Metadata.PeriodicRefresh != time.Minute || c.Metadata.RequestTimeout != 31*time.Second || p.ExecutionTimeout != 0 || p.PageTimeout != 30*time.Second || p.Prefetch != 1 || p.PageSize != 5000 || p.Consistency != implCql.ConsistencyLocalQuorum {
				t.Fatal(c.Metadata, p)
			}
			for _, edit := range []func(*settings.Config){func(c *settings.Config) { c.Metadata.AgreementTimeout = 0 }, func(c *settings.Config) { c.Metadata.AgreementPoll = 0 }, func(c *settings.Config) {
				c.Metadata.ServerTimeout = implCql.Option[time.Duration]{Set: true, Value: -time.Millisecond}
			}} {
				invalid := settings.DefaultConfig("localhost")
				edit(&invalid)
				if invalid.Validate() == nil {
					t.Fatal("invalid explicit setting accepted")
				}
			}
			// A zero connect, DNS or metadata timeout would remove the bound,
			// so it is rejected; zero turns periodic refresh and the server
			// timeout off.
			for _, edit := range []func(*settings.Config){func(c *settings.Config) { c.ConnectTimeout = 0 }, func(c *settings.Config) { c.DNSTimeout = 0 }, func(c *settings.Config) { c.Metadata.RequestTimeout = 0 }} {
				invalid := settings.DefaultConfig("localhost")
				edit(&invalid)
				if invalid.Validate() == nil {
					t.Fatal("a zero timeout was accepted")
				}
			}
			c.Metadata.PeriodicRefresh = 0
			c.Metadata.ServerTimeout = implCql.Option[time.Duration]{Set: true, Value: 0}
			if err := c.Validate(); err != nil {
				t.Fatal(err)
			}
			s := func() *cluster.Core {
				opaqueStorageValue := new(cluster.Core)
				return opaqueStorageValue
			}()

			InternalRuntimeFor(s).InternalSetProfile(c.DefaultProfile)
			options := testOptions(Options{ExecutionTimeout: implCql.Option[time.Duration]{Set: true}, PageTimeout: implCql.Option[time.Duration]{Set: true}, SerialConsistency: implCql.Some(implCql.ConsistencyLocalSerial), Prefetch: implCql.Option[int]{Set: true}, Now: func(routing.NowInfo) time.Time { return time.Unix(1, 0) }})
			resolved, err := resolveOptions(s, options)
			if err != nil {
				t.Fatal(err)
			}
			// A set zero timeout option removes the profile's limit.
			if resolved.InternalProfile.ExecutionTimeout != 0 || resolved.InternalProfile.PageTimeout != 0 || resolved.InternalProfile.Prefetch != 0 || resolved.InternalProfile.SerialConsistency != implCql.Some(implCql.ConsistencyLocalSerial) || resolved.InternalOptions.Now == nil {
				t.Fatal(resolved)
			}
		})
	})

	t.Run("PagingSettings", func(t *testing.T) {
		t.Run("ManualAndBatchIgnorePaging", func(t *testing.T) {
			s, _, _ := runtimeTestSession(t, 0)
			b := runtimeQuery(t)
			defer b.Close()
			// An unpaged result has no next page: its prefetch is ignored.
			unpaged, err := InternalCompileOptions(s, Options{PageSize: implCql.Some(implCql.Unpaged), Prefetch: implCql.Option[int]{Set: true, Value: 1}})
			if err != nil || InternalResolveFor(s, unpaged).InternalProfile.Prefetch != 0 {
				t.Fatal("unpaged with prefetch", err)
			}
			// RunPage never prefetches, and a BATCH response is a single
			// page, so their paging options are ignored: the calls get past
			// validation to look for a connection, which this session lacks.
			_, err = RunPage(context.Background(), s, b, implCql.PageState{}, 0, testOptions(Options{Prefetch: implCql.Option[int]{Set: true, Value: 1}}))
			if hasErrorType[*implCql.ValidationError](err) || !errors.Is(err, cqlerr.ErrNoConnections) {
				t.Fatal("RunPage with prefetch:", err)
			}
			var batch Batch
			if err := InternalAddBound(&batch, s, b); err != nil {
				t.Fatal(err)
			}
			_, err = InternalWrapSession(s).RunBatch(context.Background(), &batch, implCql.Row[implCql.EmptyRow](), testOptions(Options{PageSize: implCql.Some(1)}))
			if hasErrorType[*implCql.ValidationError](err) || !errors.Is(err, cqlerr.ErrNoConnections) {
				t.Fatal("batch with a page size:", err)
			}
		})
	})

	t.Run("Report", func(t *testing.T) {
		t.Run("CurrentTypedProfile", func(t *testing.T) {
			config := settings.DefaultConfig("127.0.0.1")
			profile := *config.DefaultProfile
			routing, err := implRouting.NewRoutingPolicy(routing.Options{Datacenter: "dc", Rack: "rack", Remote: routing.RemoteOptions{Fallback: routing.RemoteNonLocal}, Latency: routing.LatencyOptions{Enabled: true}, FixedReplicaOrder: true, NoLeaderAware: true})
			if err != nil {
				t.Fatal(err)
			}
			profile.Routing = routing
			profile.Retry = retry.Safe{MaxAttempts: 7}
			profile.PageSize = 23
			config.DefaultProfile = &profile
			s := func() *cluster.Core {
				opaqueStorageValue := new(cluster.Core)
				implCluster.SessionData(opaqueStorageValue).InternalCfg = *cluster.InternalNewClusterSettings()
				implCluster.SessionData(opaqueStorageValue).InternalTypedState = &InternalSessionRuntime{InternalProfile: config.DefaultProfile, config: config}
				return opaqueStorageValue
			}()
			report := s.BuildQueryReport()
			if report.Defaults.Page.Size != 23 || report.Retry.Policy.(cluster.InternalRetryPolicySimpleReport).MaxRetries != 6 {
				t.Fatalf("typed defaults: %+v", report)
			}
			location := report.LoadBalancing.NodePreference.(cluster.InternalNodeLocationRackReport)
			if location.LocalDC != "dc" || location.LocalRack != "rack" {
				t.Fatalf("typed locality: %+v", location)
			}
			policy := report.LoadBalancing.Policy.(cluster.InternalLoadBalancingTokenAwareReport)
			if !policy.FallbackToNonPreferredNodes || policy.AdaptiveOrdering.Signals[0] != "latency" {
				t.Fatalf("typed routing: %+v", policy)
			}
			profile.PageSize = 37
			profile.Retry = retry.Safe{MaxAttempts: 1}
			config.DefaultProfile = &profile
			next := s.BuildQueryReport()
			if next.Defaults.Page.Size != 37 || next.Retry.Policy.(cluster.InternalRetryPolicySimpleReport).MaxRetries != 0 {
				t.Fatalf("replaced profile: %+v", next)
			}
		})

		t.Run("Retry", func(t *testing.T) {
			for _, tc := range []struct{ attempts, want int }{{-1, 2}, {0, 2}, {1, 0}, {3, 2}, {7, 6}} {
				got := cluster.InternalBuildRetryPolicyReport(retry.Safe{MaxAttempts: tc.attempts})
				want := cluster.InternalRetryPolicySimpleReport{Type: "simple", MaxRetries: tc.want}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("attempts %d: got %#v want %#v", tc.attempts, got, want)
				}
			}
			for _, policy := range []retry.Policy{(*customRetry)(nil), &customRetry{}} {
				got := cluster.InternalBuildRetryPolicyReport(policy).(cluster.InternalRetryPolicyCustomReport)
				if got.Name != "customRetry" || got.Type != "custom" {
					t.Fatalf("custom report: %+v", got)
				}
			}
		})
	})

	t.Run("Snapshot", func(t *testing.T) {
		config := settings.DefaultConfig("localhost")
		config.TLS = &tls.Config{ServerName: "original"}
		config.Metadata.Keyspaces = []string{"ks"}
		copy := config.Snapshot()
		config.ContactPoints[0] = "changed"
		config.Metadata.Keyspaces[0] = "changed"
		config.TLS.ServerName = "changed"
		delete(config.Partitioners, "Murmur3Partitioner")
		if copy.ContactPoints[0] != "localhost" || copy.Metadata.Keyspaces[0] != "ks" || copy.TLS.ServerName != "original" || copy.Partitioners["Murmur3Partitioner"] == nil {
			t.Fatal("configuration aliases mutable input")
		}
		for _, edit := range []func(*settings.Config){func(c *settings.Config) { c.Protocol = 6 }, func(c *settings.Config) { c.Metadata.AgreementPoll = -1 }, func(c *settings.Config) { c.Limits.MaxMetadataDepth = 129 }, func(c *settings.Config) { c.Pool.MaxRequestsPerConnection = 32769 }, func(c *settings.Config) { c.Metadata.Keyspaces = []string{"a", "a"} }} {
			invalid := settings.DefaultConfig("localhost")
			edit(&invalid)
			err := invalid.Validate()
			if _, ok := errors.AsType[*implCql.ValidationError](err); !ok {
				t.Fatalf("validation error %v", err)
			}
		}
	})

	t.Run("SocketBuffers", func(t *testing.T) {
		t.Run("ReachActualSocket", func(t *testing.T) {
			listener := codecTestMust(net.Listen("tcp", "127.0.0.1:0"))
			defer listener.Close()
			accepted := make(chan net.Conn, 1)
			go func() {
				c, e := listener.Accept()
				if e == nil {
					accepted <- c
				}
			}()
			raw := codecTestMust(net.Dial("tcp", listener.Addr().String()))
			defer raw.Close()
			peer := <-accepted
			defer peer.Close()
			wrapped := &socketOptions{TCPConn: raw.(*net.TCPConn)}
			config := settings.DefaultConfig("localhost")
			config.ReceiveBuffer = 4096
			config.SendBuffer = 8192
			config.Linger = implCql.Option[time.Duration]{Set: true, Value: 2 * time.Second}
			config.SocketKeepalive = 7 * time.Second
			if err := applyV2SocketOptions(wrapped, config, "tcp"); err != nil {
				t.Fatal(err)
			}
			if wrapped.read != 4096 || wrapped.write != 8192 || wrapped.linger != 2 || wrapped.period != 7*time.Second {
				t.Fatal("socket settings were not applied", wrapped)
			}
			// Zero buffers keep the OS's sizes; a chosen zero linger is set.
			zero := config
			zero.ReceiveBuffer, zero.SendBuffer = 0, 0
			zero.Linger = implCql.Option[time.Duration]{Set: true}
			if err := applyV2SocketOptions(wrapped, zero, "tcp"); err != nil {
				t.Fatal(err)
			}
			if wrapped.read != 4096 || wrapped.write != 8192 || wrapped.linger != 0 || wrapped.readCalls != 1 || wrapped.writeCalls != 1 || wrapped.lingerCalls != 2 {
				t.Fatal("zero buffers were applied or the zero linger was omitted", wrapped)
			}
			// Pipe has no TCP preflight controls, so each requested option reaches its
			// own unsupported-setting branch rather than failing earlier at NODELAY.
			for _, field := range []string{"receive", "send", "linger"} {
				a, b := net.Pipe()
				c := settings.DefaultConfig("localhost")
				switch field {
				case "receive":
					c.ReceiveBuffer = config.ReceiveBuffer
				case "send":
					c.SendBuffer = config.SendBuffer
				case "linger":
					c.Linger = config.Linger
				}
				e := applyV2SocketOptions(a, c, "tcp")
				a.Close()
				b.Close()
				if unsupported, ok := errors.AsType[*settings.UnsupportedSettingError](e); !ok || unsupported.Setting != "WithSocket" || !strings.Contains(unsupported.Reason, map[string]string{"receive": "Socket.ReceiveBuffer", "send": "Socket.SendBuffer", "linger": "Socket.Linger"}[field]) {
					t.Fatal("wrong unsupported setting", field, e)
				}
			}
		})

		t.Run("UnsupportedKeepTypedError", func(t *testing.T) {
			a, b := net.Pipe()
			defer a.Close()
			defer b.Close()
			config := settings.DefaultConfig("localhost")
			config.ReceiveBuffer = 4096
			if err := applyV2SocketOptions(a, config, "tcp"); !hasErrorType[*settings.UnsupportedSettingError](err) {
				t.Fatal("unsupported backend setting", err)
			}
		})
	})

	t.Run("TimestampGenerator", func(t *testing.T) {
		t.Run("OnceAcrossRetryAndPages", func(t *testing.T) {
			s, _, peers := runtimeTestSession(t, 1)
			defer s.Close()
			var calls atomic.Int32
			InternalRuntimeFor(s).config.Timestamps = settings.GeneratedTimestamps(func() (int64, bool) { calls.Add(1); return 987654321, true })
			done := make(chan error, 1)
			go func() {
				for step := 0; step < 4; step++ {
					_, stream, body, err := readRequest(peers[0])
					if err != nil {
						done <- err
						return
					}
					at := 4 + int(binary.BigEndian.Uint32(body[:4])) + 2
					hasTimestamp := body[at]&0x20 != 0
					if step < 3 {
						if !hasTimestamp || int64(binary.BigEndian.Uint64(body[len(body)-8:])) != 987654321 {
							done <- errors.New("generated timestamp changed across attempts/pages")
							return
						}
					}
					if step == 3 && hasTimestamp {
						done <- errors.New("conditional operation generated timestamp")
						return
					}
					var response []byte
					if step == 0 {
						response = errorResponse(t, stream, cqlerr.CodeServer, nil)
					} else if step == 1 {
						response = typedTestResponse(t, 4, stream, runtimeRowsBody([]byte("page"), "a"))
					} else {
						response = typedTestResponse(t, 4, stream, runtimeRowsBody(nil, "b"))
					}
					if _, err = peers[0].Write(response); err != nil {
						done <- err
						return
					}
				}
				done <- nil
			}()
			profile := settings.InternalDefaultProfile()
			profile.Prefetch = 0
			profile.Retry = retryOnce{}
			options := testOptions(withProfile(Options{}, new(profile)))
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			b := runtimeQuery(t)
			rows := codecTestMust(Run(ctx, s, b, options))
			var count int
			var row implCql.Bytes
			for rows.NextInto(&row) {
				count++
			}
			if err := rows.Close(); err != nil {
				t.Fatal(err)
			}
			b.Close()
			if err := b.Wait(ctx); err != nil {
				t.Fatal(err)
			}
			if count != 2 || calls.Load() != 1 {
				t.Fatal("generator not one per logical execution", count, calls.Load())
			}
			conditional := codecTestMust(BindUnpreparedBorrowed(binding.Statement[implCql.EmptyParams, implCql.Bytes]{Kind: implCql.ConditionalStatement, CQL: "UPDATE ks.tbl SET value = 0x01 WHERE k = 0 IF EXISTS", Params: implCql.NoParams, Rows: implCql.OneColumn(implCql.BytesViewCodec)}, implCql.NewColumns(), implCql.NoParams))
			unpaged := options.Values()
			unpaged.PageSize = implCql.Some(implCql.Unpaged)
			page := codecTestMust(RunPage(ctx, s, conditional, implCql.PageState{}, 0, testOptions(unpaged)))
			if err := page.Close(); err != nil {
				t.Fatal(err)
			}
			conditional.Close()
			if err := conditional.Wait(ctx); err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if calls.Load() != 1 {
				t.Fatal("conditional execution invoked generator", calls.Load())
			}
		})
	})
}
