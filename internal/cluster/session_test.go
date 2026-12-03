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
 * Copyright (c) 2016, The Gocql authors,
 * provided under the BSD-3-Clause License.
 * See the NOTICE file distributed with this work for additional information.
 */

package cluster

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/auth"
	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	endpoint2 "github.com/scylladb/gocql/v2/endpoint"
	"github.com/scylladb/gocql/v2/internal/connectivity"
	"github.com/scylladb/gocql/v2/internal/endpoint"
	implEndpoint "github.com/scylladb/gocql/v2/internal/endpoint"
	"github.com/scylladb/gocql/v2/internal/eventbus"
	"github.com/scylladb/gocql/v2/internal/events"
	frm "github.com/scylladb/gocql/v2/internal/frame"
	"github.com/scylladb/gocql/v2/internal/logging"
	"github.com/scylladb/gocql/v2/internal/pool"
	implPool "github.com/scylladb/gocql/v2/internal/pool"
	implProtocol "github.com/scylladb/gocql/v2/internal/protocol"
	"github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/internal/transport"
)

func TestSession(t *testing.T) {
	t.Run("EventBus", func(t *testing.T) {
		s := func() *Core {
			opaqueStorageValue := new(Core)
			SessionData(opaqueStorageValue).eventBus = eventbus.New[events.Event](eventbus.EventBusConfig{
				InputEventsQueueSize: 1,
			}, nil)
			SessionData(opaqueStorageValue).InternalLogger = logging.Nop()
			return opaqueStorageValue
		}()

		if err := SessionData(s).eventBus.Start(); err != nil {
			t.Fatalf("starting event bus: %v", err)
		}
		defer SessionData(s).eventBus.Stop()

		sub := sessionSubscribeToEvents(s, "test", 1, nil)
		defer sub.Stop()

		ev := &events.StatusChangeEvent{
			Change: "UP",
			Host:   net.ParseIP("127.0.0.1"),
			Port:   9042,
		}
		sessionPublishEvent(s, ev)

		select {
		case received := <-sub.Events():
			if received != ev {
				t.Fatalf("unexpected event pointer: got %p want %p", received, ev)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timeout waiting for event")
		}
	})

	// TestSession/GetHostPoolByID pins that GetHostPoolByID hands back a nil
	// interface rather than a typed nil.
	//
	// getPoolByHostID reports absence through its ok result, not through the
	// pointer, so returning that pointer unconditionally boxes a nil
	// *hostConnPool into a non-nil HostPoolInfo. A caller guarding with
	// `if pool != nil` would then get past the guard and panic on the first
	// method call -- the failure lands at the call site, far from the cause.
	t.Run("GetHostPoolByID", func(t *testing.T) {
		t.Parallel()

		session := func() *Core {
			opaqueStorageValuexxxxxx := new(Core)
			SessionData(opaqueStorageValuexxxxxx).InternalLogger = logging.Nop()
			return opaqueStorageValuexxxxxx
		}()
		SessionData(session).InternalPool = &implPool.InternalPolicyConnPool{InternalServices: session.NewPoolServices(), InternalHostConnPools: map[cql.UUID]*implPool.InternalHostConnPool{}}

		present := func() *endpoint.HostInfo {
			opaqueStorageValuexxxxxxx := new(endpoint.HostInfo)
			implEndpoint.HostInfoData(opaqueStorageValuexxxxxxx).InternalHostId = cql.NewRandomUUID()
			implEndpoint.HostInfoData(opaqueStorageValuexxxxxxx).InternalConnectAddress = net.ParseIP("127.0.40.1")
			return opaqueStorageValuexxxxxxx
		}()
		SessionData(session).InternalPool.InternalHostConnPools[implEndpoint.InternalHostInfoHostUUID(present)] = session.NewHostConnPool(present, 1, "")

		t.Run("present id returns the pool", func(t *testing.T) {
			info := sessionGetHostPoolByID(session, present.HostID())
			if info == nil {
				t.Fatal("pool for a known host was not returned")
			}
			if got := info.Host().ConnectAddress().String(); got != "127.0.40.1" {
				t.Errorf("pool belongs to %s, want 127.0.40.1", got)
			}
		})

		for _, tc := range []struct {
			name   string
			hostID string
		}{
			{"absent id", cql.NewRandomUUID().String()},
			{"malformed id", "not-a-uuid"},
			{"empty id", ""},
		} {
			t.Run(tc.name, func(t *testing.T) {
				info := sessionGetHostPoolByID(session, tc.hostID)
				if info != nil {
					// Not t.Fatal: calling through the interface is the point, and
					// it is what would panic before the fix.
					t.Errorf("got non-nil HostPoolInfo (%T) for %s", info, tc.name)
					t.Errorf("connection count reads %d", info.GetConnectionCount())
				}
			})
		}
	})

	// TestSession/IteratePool covers policyConnPool.iteratePool, the engine
	// behind the public Session.IterateHostPools. It had no coverage in either
	// lane.
	//
	// The behaviour worth pinning is the early exit: iteratePool holds a read lock
	// across the whole walk and breaks when the callback returns false, so a caller
	// can stop after finding what it wants. A refactor that dropped the break would
	// still pass a "visits everything" test.
	t.Run("IteratePool", func(t *testing.T) {
		t.Parallel()

		newPool := func(t *testing.T, ips ...string) *implPool.InternalPolicyConnPool {
			t.Helper()
			session := func() *Core {
				opaqueStorageValuexxxxx := new(Core)
				SessionData(opaqueStorageValuexxxxx).InternalLogger = logging.Nop()
				return opaqueStorageValuexxxxx
			}()
			p := &implPool.InternalPolicyConnPool{InternalHostConnPools: map[cql.UUID]*implPool.InternalHostConnPool{}}
			for _, ip := range ips {
				hp := newUndialedHostPool(t, session, ip)
				p.InternalHostConnPools[implEndpoint.InternalHostInfoHostUUID(hp.InternalHost)] = hp
			}
			return p
		}

		t.Run("visits every pool", func(t *testing.T) {
			t.Parallel()

			p := newPool(t, "127.0.20.1", "127.0.20.2", "127.0.20.3")

			seen := map[string]bool{}
			p.InternalIteratePool(func(info implPool.HostPoolInfo) bool {
				seen[info.Host().ConnectAddress().String()] = true
				return true
			})

			for _, want := range []string{"127.0.20.1", "127.0.20.2", "127.0.20.3"} {
				if !seen[want] {
					t.Errorf("pool for %s was never visited (saw %v)", want, seen)
				}
			}
		})

		t.Run("stops when the callback returns false", func(t *testing.T) {
			t.Parallel()

			p := newPool(t, "127.0.20.1", "127.0.20.2", "127.0.20.3")

			visits := 0
			p.InternalIteratePool(func(implPool.HostPoolInfo) bool {
				visits++
				return false
			})

			if visits != 1 {
				t.Errorf("callback ran %d times after returning false, want 1", visits)
			}
		})

		t.Run("empty pool never invokes the callback", func(t *testing.T) {
			t.Parallel()

			p := newPool(t)

			p.InternalIteratePool(func(implPool.HostPoolInfo) bool {
				t.Error("callback ran for a pool with no hosts")
				return true
			})
		})

		// iter is caller-supplied and runs under the pool's read lock, so it can
		// panic -- or a test callback can t.Fatal, which is a runtime.Goexit.
		// Either skips a bare RUnlock and strands the lock, and because the pool
		// never blocks on itself the symptom surfaces later and elsewhere: the next
		// addHost, removeHost or Close hangs, and the session silently stops
		// reacting to hosts coming up and going down.
		t.Run("a panicking callback does not strand the read lock", func(t *testing.T) {
			t.Parallel()

			p := newPool(t, "127.0.20.1")

			func() {
				defer func() { _ = recover() }()
				p.InternalIteratePool(func(implPool.HostPoolInfo) bool { panic("boom from the callback") })
			}()

			locked := make(chan struct{})
			go func() {
				p.InternalMu.Lock()
				p.InternalMu.Unlock()
				close(locked)
			}()

			select {
			case <-locked:
			case <-time.After(5 * time.Second):
				t.Fatal("pool is wedged: the read lock outlived a panic in the callback")
			}
		})
	})

	t.Run("Metrics", func(t *testing.T) {
		s := func() *Core {
			opaqueStorageValuexx := new(Core)
			return opaqueStorageValuexx
		}()

		for i := 1; i <= 100; i++ {
			s.RecordV2Latency(uint64(i), time.Duration(i)*time.Millisecond)
		}
		p := s.Peripheral()
		p.publishLatencySummary()
		m := s.Metrics()
		if m.LatencyP50 != 50*time.Millisecond || m.LatencyP95 != 95*time.Millisecond || m.LatencyP99 != 99*time.Millisecond {
			t.Fatal(m)
		}
		// With nothing recorded since, the previous figures stay.
		for range len(p.latencyBatches) + 1 {
			p.publishLatencySummary()
		}
		if m := s.Metrics(); m.LatencyP50 != 50*time.Millisecond || m.LatencyP99 != 99*time.Millisecond {
			t.Fatal("idle recomputation changed the percentiles:", m)
		}
		// The samples above are now older than the window, so only the new
		// ones count.
		s.RecordV2Latency(101, time.Second)
		p.publishLatencySummary()
		if m := s.Metrics(); m.LatencyP50 != time.Second || m.LatencyP99 != time.Second {
			t.Fatal("percentiles kept samples older than the window:", m)
		}
		// Past len(latency) samples, only the latest count.
		for i := range 2 * len(p.latency) {
			d := time.Millisecond
			if i >= len(p.latency) {
				d = time.Minute
			}
			s.RecordV2Latency(uint64(102+i), d)
		}
		p.publishLatencySummary()
		if m := s.Metrics(); m.LatencyP50 != time.Minute {
			t.Fatal("percentiles kept samples beyond the newest 1024:", m)
		}
		// A sample stored after a recomputation, however late, is picked up
		// by the next one.
		for range 2 * len(p.latencyBatches) {
			p.publishLatencySummary()
		}
		p.publishLatencySummary()
		s.RecordV2Latency(uint64(102+2*len(p.latency)), time.Hour)
		p.publishLatencySummary()
		if m := s.Metrics(); m.LatencyP50 != time.Hour {
			t.Fatal("percentiles missed a sample stored after a recomputation:", m)
		}
		generation := sessionTypedSchemaGeneration(s)
		s.PublishV2Metadata()
		if sessionTypedSchemaGeneration(s) != generation {
			t.Fatal("topology invalidated prepared schema")
		}
	})

	// The transport counts orphans in the counter the session hands its
	// connections, and Metrics must report that same counter.
	t.Run("MetricsOrphansFromConnections", func(t *testing.T) {
		typed := settings.DefaultConfig("127.0.0.1")
		cfg := InternalNewClusterSettings("127.0.0.1")
		s, err := newSessionCommonWithRuntime(*cfg, &typed, func(_ *Core, c settings.Config) *settings.Config { return &c })
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		orphans := s.privateStorage.InternalConnCfg.InternalOrphans
		if orphans == nil {
			t.Fatal("connections have no orphan counter")
		}
		orphans.Add(2)
		if got := s.Metrics().Orphans; got != 2 {
			t.Fatalf("Orphans = %d, want 2", got)
		}
	})

	// TestSession/NewSession covers an InitialReconnectionPolicy
	// that allows no attempts after Validate passed: connectSettings must return an
	// error, not go on without a control connection.
	t.Run("NewSession", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			name    string
			allowed int32
			wantErr string
		}{
			// Validate's call passes, Session.init's sees zero.
			{name: "after Validate", allowed: 1, wantErr: "no connection attempted"},
			// Session.init must keep the limit it checked, not ask again.
			{name: "after the check", allowed: 2, wantErr: "no host reachable during control connection: 127.0.0.1:1: "},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				t.Parallel()

				cfg := InternalNewClusterSettings("127.0.0.1")
				cfg.Port = 1 // refused, so an attempt fails fast
				cfg.InitialReconnectionPolicy = &shrinkingRetryPolicy{allowed: tt.allowed}
				cfg.Logger = logging.Nop()

				s, err := connectSettings(*cfg)
				if err == nil {
					s.Close()
					t.Fatal("connectSettings() = nil error, want one")
				}
				if !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("connectSettings() = %v, want %q", err, tt.wantErr)
				}
				if tt.allowed > 1 {
					if _, ok := errors.AsType[*net.OpError](err); !hasType[*cqlerr.ConnectError](err) || !ok {
						t.Fatalf("connectSettings() = %v, want a cqlerr.ConnectError wrapping a dial error", err)
					}
				}
			})
		}
	})

	t.Run("ConnectRetry", func(t *testing.T) {
		t.Parallel()

		var asked []int
		cfg := InternalNewClusterSettings("127.0.0.1")
		cfg.Port = 1 // refused, so an attempt fails fast
		cfg.Logger = logging.Nop()
		cfg.ConnectRetry = endpoint2.ReconnectFunc(func(r endpoint2.Reconnect) (time.Duration, bool) {
			attempt := r.Attempt
			asked = append(asked, attempt)
			// The policy sees each round's error, and no host.
			if r.Source != endpoint2.ReconnectConnect || !hasType[*cqlerr.ConnectError](r.Err) || r.Host.AddrPort.IsValid() {
				t.Errorf("Delay(%+v), want ReconnectConnect with the round's ConnectError and no host", r)
			}
			return 0, attempt < 3
		})
		s, err := connectSettings(*cfg)
		if err == nil {
			s.Close()
			t.Fatal("connectSettings() = nil error, want one")
		}
		if !hasType[*cqlerr.ConnectError](err) || !reflect.DeepEqual(asked, []int{1, 2, 3}) {
			t.Fatalf("connectSettings() = %v after asking for attempts %v, want a cqlerr.ConnectError after 1, 2 and 3", err, asked)
		}

		for err, want := range map[error]bool{
			&cqlerr.ConnectError{Hosts: []cqlerr.HostFailure{{Err: errors.New("refused")}}}:                                                 true,
			&cqlerr.ConnectError{Hosts: []cqlerr.HostFailure{{Err: cqlerr.NewOtherServerError(cqlerr.CodeBadCredentials, "bad password")}}}: false,
			fmt.Errorf("connect: %w", &cqlerr.ServerMismatchError{}):                                                                        false,
			&cqlerr.ConnectError{Hosts: []cqlerr.HostFailure{{Err: &cql.ValidationError{Field: "WithAuth"}}}}:                               false,
			// A route that changed while the connection opened is a race
			// with the topology, which another attempt can win.
			&cqlerr.ConnectError{Hosts: []cqlerr.HostFailure{{Err: connectivity.Superseded("route generation", "route changed while opening")}}}: true,
			// An authenticator class auth.Password does not allow cannot
			// change by retrying.
			&cqlerr.ConnectError{Hosts: []cqlerr.HostFailure{{Err: fmt.Errorf("auth: %w", auth.ErrNotAllowed)}}}: false,
			// A server asking for authentication from a session without
			// WithAuth cannot change by retrying either.
			&cqlerr.ConnectError{Hosts: []cqlerr.HostFailure{{Err: fmt.Errorf("auth: %w", auth.ErrNoProvider)}}}: false,
		} {
			if got := connectRetryable(err); got != want {
				t.Errorf("connectRetryable(%v) = %v, want %v", err, got, want)
			}
		}
	})

	// A contact point that fails to resolve is looked up again in each retry
	// round: the first rounds fail DNS, a later one dials the address.
	t.Run("ConnectRetryResolvesEachRound", func(t *testing.T) {
		t.Parallel()

		resolver := &flakyResolver{failures: 2, addr: netip.MustParseAddr("127.0.0.1")}
		var asked []int
		cfg := InternalNewClusterSettings("contact.invalid")
		cfg.Port = 1 // refused, so a dial fails fast
		cfg.Logger = logging.Nop()
		cfg.DNSResolver = resolver
		cfg.ConnectRetry = endpoint2.ReconnectFunc(func(r endpoint2.Reconnect) (time.Duration, bool) {
			attempt := r.Attempt
			asked = append(asked, attempt)
			return 0, attempt < 3
		})
		s, err := connectSettings(*cfg)
		if err == nil {
			s.Close()
			t.Fatal("connectSettings() = nil error, want one")
		}
		if got := resolver.calls.Load(); got != 3 || !reflect.DeepEqual(asked, []int{1, 2, 3}) {
			t.Fatalf("resolved %d times, asked for attempts %v; want 3 lookups after 1, 2 and 3", got, asked)
		}
		// The last rounds resolved the name and failed to dial it.
		if !hasType[*cqlerr.ConnectError](err) {
			t.Fatalf("connectSettings() = %v, want a cqlerr.ConnectError from dialing the resolved address", err)
		}
	})

	t.Run("NewSessionCommon", func(t *testing.T) {
		t.Run("LegacyPickerWhenTypedUnset", func(t *testing.T) {
			cfg := InternalNewClusterSettings("127.0.0.1")
			s, err := newSessionCommon(*cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			if s.privateStorage.InternalPool.InternalServices.Config != nil {
				t.Fatal("unset configuration became a typed override")
			}
			p := s.privateStorage.InternalPool.InternalServices.NewHostPool(new(endpoint.HostInfo), 2, "")
			defer p.Close()
			if err := p.InternalInitConnPicker(new(transport.Conn)); err != nil {
				t.Fatal(err)
			}
			if _, ok := p.InternalConnPicker.(*pool.InternalDefaultConnPicker); !ok {
				t.Fatalf("unset picker=%T", p.InternalConnPicker)
			}
		})

		t.Run("TypedPoolSnapshot", func(t *testing.T) {
			for _, tc := range []struct {
				name              string
				host, shard, want int
			}{{"default-unset-host", 0, 1, 2}, {"host-override", 3, 1, 3}, {"shard-override", 0, 3, 6}} {
				t.Run(tc.name, func(t *testing.T) {
					typed := settings.DefaultConfig("127.0.0.1")
					typed.Pool.ConnectionsPerHost = tc.host
					typed.Pool.ConnectionsPerShard = tc.shard
					cfg := InternalNewClusterSettings("127.0.0.1")
					var captured *settings.Config
					s, err := newSessionCommonWithRuntime(*cfg, &typed, func(s *Core, c settings.Config) *settings.Config {
						if s.privateStorage.InternalPool != nil || s.privateStorage.eventBus != nil || s.privateStorage.InternalMetadataDescriber != nil {
							t.Fatal("typed settings attached after coordinator publication")
						}
						captured = &c
						return captured
					})
					if err != nil {
						t.Fatal(err)
					}
					defer s.Close()
					physical := s.privateStorage.InternalConnCfg.TypedConfig
					if captured == nil || physical == nil || s.privateStorage.InternalPool.InternalServices.Config != physical || physical.Pool != captured.Pool {
						t.Fatal("transport/pool did not capture the initialized snapshot")
					}
					// Mutating the supplied configuration cannot change the captured counts.
					typed.Pool.ConnectionsPerHost = 99
					typed.Pool.ConnectionsPerShard = 99
					features := endpoint.ScyllaConnectionFeatures{}
					endpoint.ScyllaHostFeaturesData(&features.ScyllaHostFeatures).InternalNrShards = 2
					endpoint.ScyllaHostFeaturesData(&features.ScyllaHostFeatures).InternalMsbIgnore = 12
					conn := &transport.Conn{InternalScyllaSupported: features}
					p := s.privateStorage.InternalPool.InternalServices.NewHostPool(new(endpoint.HostInfo), 17, "")
					defer p.Close()
					if err := p.InternalInitConnPicker(conn); err != nil {
						t.Fatal(err)
					}
					picker, ok := p.InternalConnPicker.(*pool.InternalTypedConnPicker)
					if !ok {
						t.Fatalf("typed bootstrap selected %T", p.InternalConnPicker)
					}
					if got := picker.InternalTarget(); got != tc.want {
						t.Fatalf("captured target=%d want=%d", got, tc.want)
					}
				})
			}
		})
	})

	t.Run("NewSessionID", func(t *testing.T) {
		logger := slog.Default()

		id1 := newSessionID(logger)
		id2 := newSessionID(logger)

		if id1.IsZero() || id2.IsZero() {
			t.Fatal("expected non-empty session ids")
		}
		if id1 == id2 {
			t.Errorf("expected distinct session ids, got %q twice", id1)
		}
	})

	// TestSession/PseudoRandomUUID covers the fallback newSessionID uses if NewRandomUUID
	// ever reports an error. newSessionID cannot reach it on any supported Go
	// version, so the fallback is only exercised here: it must produce distinct,
	// well-formed random UUIDs.
	t.Run("PseudoRandomUUID", func(t *testing.T) {
		first := pseudoRandomUUID()
		second := pseudoRandomUUID()

		if first == second {
			t.Errorf("expected distinct uuids, got %q twice", first)
		}
		for _, u := range []cql.UUID{first, second} {
			if got := u.Version(); got != 4 {
				t.Errorf("expected uuid %q to be version 4, got %d", u, got)
			}
			if got := u.Variant(); got != cql.VariantIETF {
				t.Errorf("expected uuid %q to use the IETF variant, got %d", u, got)
			}
		}
	})

	t.Run("PublishMetadata", func(t *testing.T) {
		s := func() *Core {
			opaqueStorageValue := new(Core)
			return opaqueStorageValue
		}()

		first := s.Metadata()
		s.PublishV2Metadata()
		second := s.Metadata()
		if first == second || second.Generation() <= first.Generation() {
			t.Fatal("publication did not advance")
		}
		s.CloseV2Peripheral()
		if first.Generation() == 0 {
			t.Fatal("retained snapshot invalidated")
		}
	})

	t.Run("ResolveInitialEndpoint", func(t *testing.T) {
		t.Parallel()

		resolver := ipv4OnlyResolver{}

		tests := [...]struct {
			addr string
			ip   net.IP
		}{
			{"127.0.0.1", net.IPv4(127, 0, 0, 1)},
			{"localhost", net.IPv4(127, 0, 0, 1)}, // TODO: this may be host dependant
		}

		for i, test := range tests {
			hosts, err := endpoint.InternalResolveInitialEndpoint(resolver, test.addr, 1)
			if err != nil {
				t.Errorf("%d: %v", i, err)
				continue
			}

			host := hosts[0]
			if !host.ConnectAddress().Equal(test.ip) {
				t.Errorf("expected ip %v got %v for addr %q", test.ip, host.ConnectAddress(), test.addr)
			}
		}
	})

	// TestSession/StartupSessionID checks what actually reaches the wire:
	// every connection of a session shares the same SESSION_ID, distinct
	// sessions get distinct ones, and every STARTUP frame carries one.
	t.Run("StartupSessionID", func(t *testing.T) {
		// Enough connections per session that "they all agree" is a claim about a
		// set rather than about a single sample. The default NumConns of 2 would
		// technically do, but only the first connection is opened during session
		// initialization, so a test that did not wait would routinely observe just
		// that one and assert nothing.
		const connsPerSession = 3

		tests := []struct {
			name             string
			sessionCount     int
			expectedSessions int
		}{
			{name: "single session", sessionCount: 1, expectedSessions: 1},
			{name: "multiple sessions", sessionCount: 2, expectedSessions: 2},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()

				var (
					mu         sync.Mutex
					sessionIDs = map[string]int{}
					startups   int
				)

				srv := newTestServerOpts{
					addr:     "127.0.0.1:0",
					protocol: implProtocol.ProtoVersion4,
					recvHook: func(f *implProtocol.Framer) {
						if f.Header.Op != frm.OpStartup {
							return
						}
						// Consuming the frame body here is only safe because the fake
						// server does not read the body of a STARTUP request.
						opts := readStartupOptions(t, f)

						mu.Lock()
						defer mu.Unlock()
						startups++
						if id, ok := opts[transport.InternalSessionIDStartupKey]; ok {
							sessionIDs[id]++
						}
					},
				}.newServer(t, ctx)
				defer srv.Stop()

				sessions := make([]*Core, 0, tt.sessionCount)
				for i := 0; i < tt.sessionCount; i++ {
					cluster := testCluster(implProtocol.ProtoVersion4, srv.Address)
					cluster.NumConns = connsPerSession
					session, err := cluster.Open()
					if err != nil {
						t.Fatal(err)
					}
					defer session.Close()
					sessions = append(sessions, session)
				}

				// open only guarantees one connection per host: the rest of
				// the pool is filled asynchronously when NumConns > 1, so without
				// this wait the snapshot below would capture an arbitrary prefix of
				// the STARTUP frames. Waiting on the pool is what makes the counts
				// deterministic, and a connection only joins the pool once its
				// handshake has completed, which is strictly after the server has
				// run recvHook on its STARTUP.
				for i, session := range sessions {
					if err := waitForPoolSize(session, connsPerSession, 10*time.Second); err != nil {
						t.Fatalf("session %d: %s", i, err)
					}
				}

				mu.Lock()
				defer mu.Unlock()

				if len(sessionIDs) != tt.expectedSessions {
					t.Errorf("expected %d distinct SESSION_ID, got %d: %v", tt.expectedSessions, len(sessionIDs), sessionIDs)
				}

				// Every connection of a session, not merely the first, must report
				// the id that session's own ID reports. Keying by ID rather than
				// iterating the observed ids also pins the two ends of the
				// correlation together: an accessor that returned anything other
				// than the value on the wire would leave an application unable to
				// match its logs to a system.clients row, which is the reason the
				// id exists. Without the count check the test would pass on a
				// driver that generated a fresh id per connection, as long as only
				// one connection per session had been observed.
				for i, session := range sessions {
					if count := sessionIDs[session.ID().String()]; count < connsPerSession {
						t.Errorf("session %d: expected SESSION_ID %q to be reported by all %d of its connections, got %d: %v",
							i, session.ID(), connsPerSession, count, sessionIDs)
					}
				}

				// Every STARTUP frame must carry a SESSION_ID: summing the
				// per-id counts and comparing against the unconditional STARTUP
				// count catches a frame that omits SESSION_ID entirely, which
				// indexing sessionIDs by the (possibly absent) id would hide.
				var reported int
				for _, count := range sessionIDs {
					reported += count
				}
				if reported != startups {
					t.Errorf("expected every STARTUP frame to carry SESSION_ID: got %d STARTUP frames but only %d reported one", startups, reported)
				}
			})
		}
	})
}

// ipv4OnlyResolver resolves IPv4 addresses only, so "localhost" maps to
// 127.0.0.1 regardless of the host's resolver ordering.
type ipv4OnlyResolver struct{}

func (ipv4OnlyResolver) LookupNetIP(ctx context.Context, _, host string) ([]netip.Addr, error) {
	return net.DefaultResolver.LookupNetIP(ctx, "ip4", host)
}

// hasType reports whether err's tree holds an error of type T.
func hasType[T error](err error) bool {
	_, ok := errors.AsType[T](err)
	return ok
}

// flakyResolver fails its first failures lookups, then resolves every name
// to addr.
type flakyResolver struct {
	calls    atomic.Int32
	failures int32
	addr     netip.Addr
}

func (r *flakyResolver) LookupNetIP(_ context.Context, _, host string) ([]netip.Addr, error) {
	if r.calls.Add(1) <= r.failures {
		return nil, &net.DNSError{Err: "no such host", Name: host, IsNotFound: true}
	}
	return []netip.Addr{r.addr}, nil
}
