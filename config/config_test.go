// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package config

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/auth"
	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/endpoint"
	"github.com/scylladb/gocql/v2/event"
	"github.com/scylladb/gocql/v2/execopt"
	implSettings "github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/observe"
	"github.com/scylladb/gocql/v2/retry"
	"github.com/scylladb/gocql/v2/routing"
)

func mustBuildConfig(t *testing.T, b *Builder) Config {
	t.Helper()
	c, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	return c
}

// comparable drops the fields that hold fresh policies on every
// DefaultConfig call, and the reconnect probe Build adds, so the remaining
// settings compare with DeepEqual.
func comparable(c implSettings.Config) implSettings.Config {
	c.ReconnectFirst = implSettings.ReconnectProbe{}
	profile := *c.DefaultProfile
	profile.Routing = nil
	c.DefaultProfile = &profile
	return c
}

// TestConfigReadBack reads a built configuration's execution defaults back,
// and derives other defaults from them.
func TestConfigReadBack(t *testing.T) {
	var zero Config
	built := mustBuildConfig(t, New(ScyllaV4, "h")).Defaults()
	if d := zero.Defaults(); d.RoutingPolicy == nil || !reflect.DeepEqual(withoutRouting(d), withoutRouting(built)) {
		t.Fatalf("zero Config: defaults %+v, want the driver's %+v", d, built)
	}
	cfg := mustBuildConfig(t, New(ScyllaV4, "h").
		WithDefaults(execopt.Options{Consistency: cql.Some(cql.ConsistencyQuorum), PageSize: cql.Some(7), RetryPolicy: retry.NeverRetry{}}))
	d := cfg.Defaults()
	want := execopt.Options{
		Consistency: cql.Some(cql.ConsistencyQuorum), SerialConsistency: cql.Some(cql.ConsistencyLocalSerial),
		ExecutionTimeout: cql.Some(time.Duration(0)), PageTimeout: cql.Some(30 * time.Second), AttemptTimeout: cql.Some(time.Duration(0)), PageSize: cql.Some(7),
		Prefetch: cql.Some(true), RetryPolicy: retry.NeverRetry{}, SpeculationPolicy: retry.NoSpeculation{},
	}
	if d.RoutingPolicy == nil {
		t.Fatal("Defaults() has no routing policy")
	}
	d.RoutingPolicy = nil
	if !reflect.DeepEqual(d, want) {
		t.Fatalf("Defaults() = %+v, want %+v", d, want)
	}
	derived := cfg.Defaults()
	derived.Consistency = cql.Some(cql.ConsistencyOne)
	again := mustBuildConfig(t, New(ScyllaV4, "h").WithDefaults(derived)).Defaults()
	if again.Consistency != cql.Some(cql.ConsistencyOne) || again.PageSize != cql.Some(7) || again.RetryPolicy != (retry.NeverRetry{}) {
		t.Fatalf("derived defaults did not round-trip: %+v", again)
	}
	if cfg.Defaults().Consistency != cql.Some(cql.ConsistencyQuorum) {
		t.Fatal("deriving changed the base configuration")
	}
}

// withoutRouting returns o without its routing policy, which DefaultConfig
// makes anew on every call.
func withoutRouting(o execopt.Options) execopt.Options {
	o.RoutingPolicy = nil
	return o
}

func TestBuilder(t *testing.T) {
	t.Run("DefaultsMatchDriverDefaults", func(t *testing.T) {
		got := *mustBuildConfig(t, New(ScyllaV4, "10.0.0.1")).settings
		want := implSettings.DefaultConfig("10.0.0.1")
		want.Server = implSettings.ServerScylla // the dialect's, which DefaultConfig leaves open
		if !reflect.DeepEqual(comparable(got), comparable(want)) {
			t.Fatalf("New defaults differ from DefaultConfig:\n got %+v\nwant %+v", comparable(got), comparable(want))
		}
		if got.DefaultProfile.Routing == nil {
			t.Fatal("default profile has no routing policy")
		}
	})

	t.Run("ZeroConfigRejected", func(t *testing.T) {
		_, err := implSettings.InternalResolvePublic(Config{})
		if _, ok := errors.AsType[*cql.ValidationError](err); !ok || !strings.Contains(err.Error(), "config.New") {
			t.Fatalf("resolving Config{} = %v, want a validation error naming config.New", err)
		}
	})

	t.Run("BuildValidatesFinalSettings", func(t *testing.T) {
		b := New(ScyllaV4, "h").WithLimits(Limits{MaxRequestsPerConnection: -1})
		if _, err := b.Build(); err == nil {
			t.Fatal("Build accepted an invalid pool size")
		}
		b.WithLimits(Limits{MaxRequestsPerConnection: 2})
		mustBuildConfig(t, b)
	})

	t.Run("ApplicationVersionRequiresName", func(t *testing.T) {
		b := New(ScyllaV4, "h").WithStartup(Startup{ApplicationVersion: "1.0.0"})
		if _, err := b.Build(); err == nil {
			t.Fatal("Build accepted an application version without a name")
		} else if v, ok := errors.AsType[*cql.ValidationError](err); !ok || v.Field != "WithStartup" || !strings.Contains(err.Error(), "Startup.ApplicationVersion") {
			t.Fatalf("Build = %v, want a WithStartup ValidationError naming the field", err)
		}
		c := mustBuildConfig(t, b.WithStartup(Startup{ApplicationName: "app", ApplicationVersion: "1.0.0", ClientID: "c1", CQLVersion: "3.4.0"})).settings
		if c.Identity.ApplicationName != "app" || c.Identity.ApplicationVersion != "1.0.0" || c.Identity.ClientID != "c1" || c.CQLVersion != "3.4.0" {
			t.Fatalf("Startup did not reach the settings: %+v %q", c.Identity, c.CQLVersion)
		}
		// Each call replaces the whole setting: the zero Startup restores
		// the defaults.
		c = mustBuildConfig(t, b.WithStartup(Startup{})).settings
		if c.Identity.ApplicationName != "" || c.Identity.ClientID != "" || c.CQLVersion != "3.0.0" {
			t.Fatalf("the zero Startup kept earlier choices: %+v %q", c.Identity, c.CQLVersion)
		}
	})

	t.Run("LogRateLimit", func(t *testing.T) {
		if _, err := New(ScyllaV4, "h").WithLogRateLimit(cql.Some(-time.Second)).Build(); err == nil {
			t.Fatal("Build accepted a negative log rate limit")
		} else if v, ok := errors.AsType[*cql.ValidationError](err); !ok || v.Field != "WithLogRateLimit" {
			t.Fatalf("Build = %v, want a WithLogRateLimit ValidationError", err)
		}
		// Unset keeps the default, and cql.Some[time.Duration](0), a set zero, turns the limit off.
		for opt, want := range map[cql.Option[time.Duration]]time.Duration{{}: 10 * time.Second, cql.Some[time.Duration](0): 0, cql.Some(time.Minute): time.Minute} {
			if c := mustBuildConfig(t, New(ScyllaV4, "h").WithLogRateLimit(opt)).settings; c.LogRateLimit != want {
				t.Fatalf("WithLogRateLimit(%+v): LogRateLimit = %v, want %v", opt, c.LogRateLimit, want)
			}
		}
		if c := mustBuildConfig(t, New(ScyllaV4, "h").WithLogRateLimit(cql.Some[time.Duration](0)).WithLogRateLimit(cql.Option[time.Duration]{})).settings; c.LogRateLimit != 10*time.Second {
			t.Fatalf("an unset window after Off: LogRateLimit = %v, want the default", c.LogRateLimit)
		}
	})

	t.Run("PreparedCacheSize", func(t *testing.T) {
		// Unset keeps the default, and a set zero turns the cache off.
		for opt, want := range map[cql.Option[int]]int{{}: 1000, cql.Some(0): 0, cql.Some(5): 5} {
			if c := mustBuildConfig(t, New(ScyllaV4, "h").WithPreparedCacheSize(opt)).settings; c.PreparedCacheSize != want {
				t.Fatalf("WithPreparedCacheSize(%+v): PreparedCacheSize = %d, want %d", opt, c.PreparedCacheSize, want)
			}
		}
	})

	t.Run("ErrorStatementText", func(t *testing.T) {
		if _, err := New(ScyllaV4, "h").WithErrorStatementText(-1).Build(); err == nil {
			t.Fatal("Build accepted a negative error statement limit")
		} else if v, ok := errors.AsType[*cql.ValidationError](err); !ok || v.Field != "WithErrorStatementText" {
			t.Fatalf("Build = %v, want a WithErrorStatementText ValidationError", err)
		}
		if c := mustBuildConfig(t, New(ScyllaV4, "h").WithErrorStatementText(200)).settings; c.ErrorStatementBytes != 200 {
			t.Fatalf("ErrorStatementBytes = %d, want 200", c.ErrorStatementBytes)
		}
	})

	t.Run("LocalDatacenter", func(t *testing.T) {
		// A rack alone applies within the datacenter Connect infers.
		if c := mustBuildConfig(t, New(ScyllaV4, "h").WithLocalRack("r1")).settings; c.LocalDatacenter != "" || c.LocalRack != "r1" {
			t.Fatalf("rack alone: locality %q/%q", c.LocalDatacenter, c.LocalRack)
		}
		cfg := mustBuildConfig(t, New(ScyllaV4, "h").WithLocalRack("r1").WithLocalDatacenter("dc1"))
		if c := cfg.settings; c.LocalDatacenter != "dc1" || c.LocalRack != "r1" {
			t.Fatalf("locality %q/%q", c.LocalDatacenter, c.LocalRack)
		}
		if want := `local datacenter="dc1" local rack="r1"`; !strings.Contains(cfg.String(), want) {
			t.Fatalf("String() = %q, want it to contain %s", cfg.String(), want)
		}
		if c := mustBuildConfig(t, New(ScyllaV4, "h").WithLocalDatacenter("dc1").WithLocalRack("r1").WithLocalDatacenter("dc2")).settings; c.LocalDatacenter != "dc2" || c.LocalRack != "r1" {
			t.Fatalf("WithLocalDatacenter changed the rack: %q/%q", c.LocalDatacenter, c.LocalRack)
		}
		if c := mustBuildConfig(t, New(ScyllaV4, "h").WithLocalDatacenter("dc1").WithLocalRack("r1").WithLocalRack("").WithLocalDatacenter("")).settings; c.LocalDatacenter != "" || c.LocalRack != "" {
			t.Fatalf("cleared locality %q/%q", c.LocalDatacenter, c.LocalRack)
		}
	})

	// A default policy whose own datacenter or rack differs from the
	// session's, as is or wrapped, fails Build; one that agrees, or names
	// none, builds.
	t.Run("LocalityConflict", func(t *testing.T) {
		keep := func(*metadata.Snapshot, metadata.HostSnapshot) bool { return true }
		dc2 := routing.NewPolicy(routing.Options{Datacenter: "dc2"})
		for name, b := range map[string]*Builder{
			"datacenter":         New(ScyllaV4, "h").WithLocalDatacenter("dc1").WithDefaults(execopt.Options{RoutingPolicy: dc2}),
			"wrapped datacenter": New(ScyllaV4, "h").WithLocalDatacenter("dc1").WithDefaults(execopt.Options{RoutingPolicy: routing.FilterHosts(dc2, keep)}),
			"rack":               New(ScyllaV4, "h").WithLocalRack("r1").WithDefaults(execopt.Options{RoutingPolicy: routing.NewPolicy(routing.Options{Rack: "r2"})}),
		} {
			_, err := b.Build()
			if v, ok := errors.AsType[*cql.ValidationError](err); !ok || v.Field != "WithDefaults.RoutingPolicy" {
				t.Errorf("%s: Build = %v, want a ValidationError of WithDefaults.RoutingPolicy", name, err)
			}
		}
		for name, b := range map[string]*Builder{
			"same datacenter": New(ScyllaV4, "h").WithLocalDatacenter("dc2").WithLocalRack("r1").WithDefaults(execopt.Options{RoutingPolicy: dc2}),
			"policy only":     New(ScyllaV4, "h").WithDefaults(execopt.Options{RoutingPolicy: routing.Prefer(dc2, metadata.Route.Usable)}),
			"session only":    New(ScyllaV4, "h").WithLocalDatacenter("dc1"),
		} {
			if _, err := b.Build(); err != nil {
				t.Errorf("%s: Build = %v", name, err)
			}
		}
	})

	t.Run("NoContactPoints", func(t *testing.T) {
		for setter, b := range map[string]*Builder{"New": New(ScyllaV4), "WithContactPoints": New(ScyllaV4, "h").WithContactPoints()} {
			_, err := b.Build()
			if v, ok := errors.AsType[*cql.ValidationError](err); !ok || v.Field != setter || !strings.Contains(err.Error(), "WithContactPoints") {
				t.Fatalf("Build without contact points = %v, want a %s ValidationError naming WithContactPoints", err, setter)
			}
		}
	})

	t.Run("LastCallWins", func(t *testing.T) {
		c := mustBuildConfig(t, New(ScyllaV4, "h").WithPool(PerShard{Connections: 3}).WithPool(PerShard{Connections: 4, ShardAwarePort: cql.Some(false)}).
			WithDefaults(execopt.Options{Consistency: cql.Some(cql.ConsistencyOne), PageSize: cql.Some(9)}).
			WithDefaults(execopt.Options{Consistency: cql.Some(cql.ConsistencyAll)}).
			WithClientRoutes(ClientRoute{ConnectionID: "c1", Hostname: "a"}, ClientRoute{ConnectionID: "c2", Hostname: "x"}).
			WithClientRoutes(ClientRoute{ConnectionID: "c1", Hostname: "b"})).settings
		if c.Pool.ConnectionsPerShard != 4 || c.DefaultProfile.Consistency != cql.ConsistencyAll || c.DefaultProfile.PageSize != 5000 {
			t.Fatalf("pool %+v consistency %v", c.Pool, c.DefaultProfile.Consistency)
		}
		// The last WithClientRoutes replaces every route and override.
		if r := c.ClientRoutes; !reflect.DeepEqual(r.ConnectionIDs, []string{"c1"}) || !reflect.DeepEqual(r.HostnameOverrides, map[string]string{"c1": "b"}) {
			t.Fatalf("client routes = %+v", *r)
		}
	})

	t.Run("ExclusiveOptionsReplace", func(t *testing.T) {
		c := mustBuildConfig(t, New(ScyllaV4, "h").
			WithHeartbeat(Heartbeat{Interval: cql.Some(time.Second), Timeout: time.Second}).WithHeartbeat(Heartbeat{Interval: cql.Some[time.Duration](0)}).
			WithPool(PerHost{Connections: 4}).WithPool(PerShard{Connections: 2, ShardAwarePort: cql.Some(false)}).
			WithMetadata(Metadata{Refresh: cql.Some(time.Second)}).WithMetadata(Metadata{Refresh: cql.Some[time.Duration](0)}).
			WithPreparedCacheSize(cql.Some(10)).WithPreparedCacheSize(cql.Some(0)).
			WithTimestampGenerator(func() time.Time { return time.UnixMicro(1) }).WithTimestampGenerator(ServerTimestamps)).settings
		if c.KeepaliveInterval != 0 || c.Pool.ConnectionsPerHost != 0 || c.Pool.ConnectionsPerShard != 2 || c.Pool.AdvancedShardAwareness.Enabled ||
			c.Metadata.PeriodicRefresh != 0 || c.PreparedCacheSize != 0 || c.Timestamps.Mode() != implSettings.GeneratedTimestampMode {
			t.Fatalf("a later call did not replace an earlier one: %+v", c)
		}
		if c := mustBuildConfig(t, New(ScyllaV4, "h")).settings; c.Timestamps.Mode() != implSettings.DriverTimestampMode {
			t.Fatalf("default timestamps: mode %d", c.Timestamps.Mode())
		}
		if c := mustBuildConfig(t, New(ScyllaV4, "h").WithTimestampGenerator(func() time.Time { return time.UnixMicro(7).Add(999 * time.Nanosecond) })).settings; c.Timestamps.Mode() != implSettings.GeneratedTimestampMode {
			t.Fatalf("a user timestamp generator: mode %d", c.Timestamps.Mode())
		} else if ts, ok := c.Timestamps.Generator()(); !ok || ts != 7 {
			t.Fatalf("a user timestamp generator sent (%d, %t), want (7, true)", ts, ok)
		}
		// A zero time.Time sends no client timestamp, so ServerTimestamps,
		// and any generator that wraps it, leaves timestamps to the server.
		if got := ServerTimestamps(); !got.IsZero() {
			t.Fatalf("ServerTimestamps() = %v, want the zero time", got)
		}
		wrapped := func() time.Time { return ServerTimestamps() }
		for name, next := range map[string]func() time.Time{"ServerTimestamps": ServerTimestamps, "wrapped": wrapped} {
			if ts, ok := mustBuildConfig(t, New(ScyllaV4, "h").WithTimestampGenerator(next)).settings.Timestamps.Generator()(); ok {
				t.Fatalf("%s sent the client timestamp %d", name, ts)
			}
		}
		// nil restores the default, as for every other setter, also after
		// ServerTimestamps on a clone.
		base := New(ScyllaV4, "h").WithTimestampGenerator(ServerTimestamps)
		if c := mustBuildConfig(t, base.Clone().WithTimestampGenerator(nil)).settings; c.Timestamps.Mode() != implSettings.DriverTimestampMode {
			t.Fatalf("a nil timestamp generator: mode %d, want the default", c.Timestamps.Mode())
		}
		c = mustBuildConfig(t, New(ScyllaV4, "h").WithHeartbeat(Heartbeat{Interval: cql.Some[time.Duration](0)}).WithHeartbeat(Heartbeat{Interval: cql.Some(time.Second), Timeout: 2 * time.Second}).WithPool(PerShard{Connections: 2}).WithPool(PerHost{Connections: 4})).settings
		if c.KeepaliveInterval != time.Second || c.KeepaliveTimeout != 2*time.Second || c.Pool.ConnectionsPerHost != 4 {
			t.Fatalf("reverse order: %+v", c)
		}
	})

	t.Run("HostFilter", func(t *testing.T) {
		id := cql.UUID{1}
		c := mustBuildConfig(t, New(ScyllaV4, "h").WithHostFilter(func(h metadata.HostSnapshot) bool { return h.HostID == id })).settings
		if c.HostFilter == nil {
			t.Fatal("WithHostFilter did not set the filter")
		}
		if !c.HostFilter(metadata.HostSnapshot{HostID: id}) || c.HostFilter(metadata.HostSnapshot{HostID: cql.UUID{2}}) {
			t.Fatal("the filter does not keep only the chosen host")
		}
		if c := mustBuildConfig(t, New(ScyllaV4, "h").WithHostFilter(nil)).settings; c.HostFilter != nil {
			t.Fatal("WithHostFilter(nil) did not restore all nodes")
		}
	})

	// DocumentedDefaults pins the default each setter's doc names, so a
	// changed default fails here until its doc is updated too.
	t.Run("DocumentedDefaults", func(t *testing.T) {
		c := mustBuildConfig(t, New(ScyllaV4, "h")).settings
		p := c.DefaultProfile
		for name, ok := range map[string]bool{
			"WithPort 9042":                             c.Port == 9042,
			"WithKeyspace none":                         c.Keyspace == "",
			"WithAuth none":                             c.Auth == nil,
			"WithTLS plaintext":                         c.TLS == nil && c.TLSSource == nil && c.TLSPort == 0 && !c.TLSFallback,
			"WithCompression none":                      c.Compression == implSettings.CompressionNone,
			"WithStartup CQLVersion 3.0.0":              c.CQLVersion == "3.0.0",
			"WithLimits MaxFrameBytes 256 MiB":          c.Limits.MaxFrameBytes == 256<<20,
			"WithLimits MaxDecompressedBytes 256 MiB":   c.Limits.MaxDecompressedBytes == 256<<20,
			"WithLimits MaxMetadataDepth 64":            c.Limits.MaxMetadataDepth == 64,
			"WithLimits MaxPagingStates 65536":          c.Limits.MaxPagingStates == 65536,
			"WithLimits MaxPagingStateBytes 16 MiB":     c.Limits.MaxPagingStateBytes == 16<<20,
			"WithDialer net.Dialer":                     c.Dialer == nil,
			"WithResolver net.DefaultResolver":          c.DNSResolver == nil,
			"WithSocket LocalAddress any":               !c.LocalAddress.IsValid(),
			"WithConnectTimeout 5s":                     c.ConnectTimeout == 5*time.Second,
			"WithDNSTimeout 5s":                         c.DNSTimeout == 5*time.Second,
			"WithSocket Nagle off best-effort":          c.NoDelay && c.ChosenSocketOptions == 0,
			"WithSocket Keepalive off":                  c.SocketKeepalive == 0,
			"WithSocket ReceiveBuffer the OS's":         c.ReceiveBuffer == 0,
			"WithSocket SendBuffer the OS's":            c.SendBuffer == 0,
			"WithSocket Linger the OS's":                !c.Linger.Set,
			"WithReadStallTimeout none":                 c.ReadTimeout == 0,
			"WithWriteStallTimeout none":                c.WriteTimeout == 0,
			"WithHeartbeat 30s and 30s":                 c.KeepaliveInterval == 30*time.Second && c.KeepaliveTimeout == 30*time.Second,
			"WithPool PerShard 1":                       c.Pool.ConnectionsPerShard == 1 && c.Pool.ConnectionsPerHost == 0,
			"WithPool PerShard MaxExcess 2":             c.Pool.MaxExcessPerShard == 2,
			"WithLimits MaxRequestsPerConnection 32768": c.Pool.MaxRequestsPerConnection == 32768,
			"WithLimits MaxOrphanedStreams 1024":        c.Pool.MaxOrphanedStreams == 1024,
			"WithPool PerShard ShardAwarePort true":     c.Pool.AdvancedShardAwareness.Enabled,
			"WithPool PerShard SourcePorts 49152-65535": c.Pool.AdvancedShardAwareness.SourcePortStart == 49152 && c.Pool.AdvancedShardAwareness.SourcePortEnd == 65535,
			"WithDiscovery true":                        c.Metadata.InitialDiscovery,
			"WithHostFilter all nodes":                  c.HostFilter == nil,
			"WithAddressTranslator identity":            c.AddressTranslator == nil,
			"WithClientRoutes none":                     c.ClientRoutes == nil,
			"WithReconnect jittered backoff":            c.Reconnect == endpoint.Backoff{},
			"WithConviction SimpleConvictionPolicy":     c.Conviction == nil,
			"WithMetadata Mode ModeFull":                c.Metadata.Mode == metadata.ModeFull,
			"WithMetadata Keyspaces all":                len(c.Metadata.Keyspaces) == 0,
			"WithPartitioner built-ins only":            len(c.Partitioners) == 4,
			"WithMetadata Refresh 60s":                  c.Metadata.PeriodicRefresh == 60*time.Second,
			"WithMetadata Timeout 31s":                  c.Metadata.RequestTimeout == 31*time.Second,
			"WithMetadata ServerTimeout not chosen (30s on ScyllaDB, none on Cassandra)": !c.Metadata.ServerTimeout.Set,
			"WithMetadata IgnoreEvents none ignored":                                     c.Metadata.TopologyEvents && c.Metadata.StatusEvents && c.Metadata.SchemaEvents && c.Metadata.ClientRouteEvents,
			"WithSchemaChange Poll 200ms and Timeout 60s":                                c.Metadata.AgreementTimeout == 60*time.Second && c.Metadata.AgreementPoll == 200*time.Millisecond,
			"WithSchemaChange Wait refresh":                                              c.Metadata.AutomaticAgreement && c.Metadata.RefreshAfterAgreement,
			"WithSchemaChange Hosts up":                                                  !c.Metadata.AgreementAllHosts,
			"WithPreparedCacheSize 1000":                                                 c.PreparedCacheSize == 1000,
			"WithTimestampGenerator driver stamps":                                       c.Timestamps.Mode() == implSettings.DriverTimestampMode,
			"WithStartup no application":                                                 c.Identity.ApplicationName == "" && c.Identity.ApplicationVersion == "",
			"WithStartup no ClientID":                                                    c.Identity.ClientID == "",
			"WithLogger slog.Default":                                                    c.Logger == nil,
			"WithLogRateLimit 10s":                                                       c.LogRateLimit == 10*time.Second,
			"WithHooks none":                                                             c.Hooks.IsZero(),
			"WithConfigReport true":                                                      c.ReportConfiguration,
			"WithErrorStatementText off":                                                 c.ErrorStatementBytes == 0,
			"WithDefaults Consistency LOCAL_QUORUM":                                      p.Consistency == cql.ConsistencyLocalQuorum,
			"WithDefaults SerialConsistency LOCAL_SERIAL":                                p.SerialConsistency == cql.Some(cql.ConsistencyLocalSerial),
			"WithDefaults ExecutionTimeout none":                                         p.ExecutionTimeout == 0,
			"WithDefaults PageTimeout 30s":                                               p.PageTimeout == 30*time.Second,
			"WithDefaults PageSize 5000":                                                 p.PageSize == 5000,
			"WithDefaults Prefetch one":                                                  p.Prefetch == 1,
			"WithDefaults Retry retry.Safe{MaxAttempts: 3}":                              p.Retry == retry.Safe{MaxAttempts: 3},
			"WithDefaults RoutingPolicy token-aware":                                     p.Routing != nil,
			"WithDefaults Speculation none":                                              p.Speculation == nil,
		} {
			if !ok {
				t.Errorf("%s: the built default differs from the documented one", name)
			}
		}
	})

	t.Run("DefaultsClear", func(t *testing.T) {
		c := mustBuildConfig(t, New(ScyllaV4, "h").WithDefaults(execopt.Options{ExecutionTimeout: cql.Some(time.Second), Prefetch: cql.Some(false), SerialConsistency: cql.Some(cql.ConsistencySerial)})).settings
		if p := c.DefaultProfile; p.ExecutionTimeout != time.Second || p.Prefetch != 0 || p.SerialConsistency != cql.Some(cql.ConsistencySerial) {
			t.Fatalf("defaults = %+v", *p)
		}
		c = mustBuildConfig(t, New(ScyllaV4, "h").WithDefaults(execopt.Options{PageTimeout: cql.Some[time.Duration](0), Prefetch: cql.Some(true)})).settings
		if p := c.DefaultProfile; p.PageTimeout != 0 || p.Prefetch != 1 {
			t.Fatalf("a set zero did not turn the page timeout off: %+v", *p)
		}
	})

	t.Run("ClientRoutesRejectAddressTranslator", func(t *testing.T) {
		routes := ClientRoute{ConnectionID: "c1"}
		translator := endpoint.TranslatorFunc(func(_ context.Context, _ endpoint.Peer, addr netip.AddrPort, _ endpoint.PortKind) (endpoint.Address, error) {
			return endpoint.AddressOf(addr), nil
		})
		for name, b := range map[string]*Builder{
			"RoutesFirst":     New(ScyllaV4, "h").WithClientRoutes(routes).WithAddressTranslator(translator),
			"TranslatorFirst": New(ScyllaV4, "h").WithAddressTranslator(translator).WithClientRoutes(routes),
		} {
			t.Run(name, func(t *testing.T) {
				if _, err := b.Build(); err == nil {
					t.Fatal("Build accepted client routes with an address translator")
				} else if v, ok := errors.AsType[*cql.ValidationError](err); !ok || v.Field != "WithClientRoutes" {
					t.Fatalf("Build = %v, want a WithClientRoutes ValidationError", err)
				}
				mustBuildConfig(t, b.WithClientRoutes())
			})
		}
	})

	t.Run("InvalidLastValueReplacesPreviousValue", func(t *testing.T) {
		b := New(ScyllaV4, "h").WithPool(PerShard{Connections: 3}).WithPool(PerShard{Connections: -1})
		if _, err := b.Build(); err == nil {
			t.Fatal("Build accepted the invalid last value")
		}
		b.WithPool(PerHost{Connections: 4})
		mustBuildConfig(t, b)
	})

	t.Run("CorrectionsAndResets", func(t *testing.T) {
		b := New(ScyllaV4).WithContactPoints("h").
			WithHeartbeat(Heartbeat{Interval: cql.Some(-time.Second), Timeout: -time.Second}).WithHeartbeat(Heartbeat{}).
			WithMetadata(Metadata{IgnoreEvents: []event.Kind{event.KindOverflow}, Keyspaces: []string{""}}).WithMetadata(Metadata{IgnoreEvents: []event.Kind{event.KindStatus}}).
			WithTLS(TLS{Source: staticTLS{}}).WithTLS(TLS{}).
			WithClientRoutes(ClientRoute{ConnectionID: "c1", Hostname: "a"}).WithClientRoutes().
			WithDiscovery(false).WithDiscovery(true).
			WithConfigReport(false).WithConfigReport(true).
			WithSchemaChange(SchemaChange{Wait: SchemaChangeWaitNone}).WithSchemaChange(SchemaChange{Wait: SchemaChangeWaitRefresh}).
			WithDefaults(execopt.Options{PageSize: cql.Some(41), Prefetch: cql.Some(false)}).WithDefaults(execopt.Options{PageSize: cql.Some(42)})
		c := mustBuildConfig(t, b).settings
		if c.KeepaliveInterval != 30*time.Second || c.KeepaliveTimeout != 30*time.Second || c.TLS != nil || c.ClientRoutes != nil || !c.Metadata.InitialDiscovery || !c.ReportConfiguration ||
			!c.Metadata.AutomaticAgreement || !c.Metadata.RefreshAfterAgreement ||
			!c.Metadata.SchemaEvents || c.Metadata.StatusEvents || c.DefaultProfile.PageSize != 42 || c.DefaultProfile.Prefetch != 1 {
			t.Fatalf("later settings did not replace previous choices: %+v", c)
		}
		b.WithMetadata(Metadata{}).WithDefaults(execopt.Options{})
		reset := mustBuildConfig(t, b).settings
		if !reset.Metadata.StatusEvents || reset.DefaultProfile.PageSize != 5000 {
			t.Fatal("reset did not restore defaults")
		}
		// Already-built configurations are snapshots, including event choices.
		if c.Metadata.StatusEvents || c.DefaultProfile.PageSize != 42 {
			t.Fatal("later builder changes reached a built configuration")
		}
	})

	t.Run("TLSCopiedOnSet", func(t *testing.T) {
		config := &tls.Config{ServerName: "before"}
		b := New(ScyllaV4, "h").WithTLS(TLS{Config: config})
		config.ServerName = "after"
		if got := mustBuildConfig(t, b).settings.TLS.ServerName; got != "before" {
			t.Fatalf("ServerName = %q, want the value at WithTLS()", got)
		}
	})

	t.Run("TLS", func(t *testing.T) {
		source := staticTLS{config: &tls.Config{ServerName: "node"}}
		c := mustBuildConfig(t, New(ScyllaV4, "h").WithTLS(TLS{Config: &tls.Config{ServerName: "first"}, Port: 9142}).WithTLS(TLS{Source: source})).settings
		if c.TLSSource != source || c.TLS == nil || c.TLS.ServerName != "node" || c.TLSPort != 0 {
			t.Fatal("the last WithTLS did not replace the whole setting or its source's config was not validated")
		}
		c = mustBuildConfig(t, New(ScyllaV4, "h").WithTLS(TLS{Source: source}).WithTLS(TLS{Config: &tls.Config{ServerName: "last"}})).settings
		if c.TLS == nil || c.TLS.ServerName != "last" {
			t.Fatal("TLS.Config did not replace TLS.Source")
		}
		c = mustBuildConfig(t, New(ScyllaV4, "h").WithTLS(TLS{Config: &tls.Config{}, Port: 9142, Fallback: true,
			Identity: func(endpoint.DialTarget) endpoint.TLSIdentity { return endpoint.TLSIdentity{ChainOnly: true} }})).settings
		if conn := c.Connectivity(); conn.TLSPort != 9142 || !conn.TLSFallback || conn.TLSIdentity == nil || !conn.TLSIdentity(endpoint.DialTarget{}).ChainOnly {
			t.Fatal("TLS identity, port and fallback did not reach the connectivity settings")
		}
		c = mustBuildConfig(t, New(ScyllaV4, "h").WithTLS(TLS{Config: &tls.Config{}, Port: 9142}).WithTLS(TLS{})).settings
		if c.TLS != nil || c.TLSSource != nil || c.TLSPort != 0 {
			t.Fatal("the zero TLS did not turn TLS off")
		}
		for name, tc := range map[string]struct {
			b    *Builder
			want string
		}{
			"NoConfig":             {New(ScyllaV4, "h").WithTLS(TLS{Source: staticTLS{}}), "returned no config"},
			"ConfigAndSource":      {New(ScyllaV4, "h").WithTLS(TLS{Config: &tls.Config{}, Source: source}), "not both"},
			"UnixSocket":           {New(ScyllaV4, "/var/lib/scylla/cql.m").WithTLS(TLS{Source: source}), "WithTLS"},
			"IdentityWithoutTLS":   {New(ScyllaV4, "h").WithTLS(TLS{Identity: func(endpoint.DialTarget) endpoint.TLSIdentity { return endpoint.TLSIdentity{} }}), "TLS.Identity requires"},
			"PortWithoutTLS":       {New(ScyllaV4, "h").WithTLS(TLS{Port: 9142}), "TLS.Port requires"},
			"FallbackWithoutTLS":   {New(ScyllaV4, "h").WithTLS(TLS{Fallback: true}), "TLS.Fallback requires"},
			"PortWithClientRoutes": {New(ScyllaV4, "h").WithTLS(TLS{Config: &tls.Config{}, Port: 9142}).WithClientRoutes(ClientRoute{ConnectionID: "c1", Hostname: "a"}), "client routes"},
		} {
			t.Run(name, func(t *testing.T) {
				if _, err := tc.b.Build(); err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("Build = %v, want an error containing %q", err, tc.want)
				}
			})
		}
	})

	t.Run("UnixSocketInfersNoDiscovery", func(t *testing.T) {
		c := mustBuildConfig(t, New(ScyllaV4, "/var/lib/scylla/cql.m")).settings
		if c.Metadata.InitialDiscovery {
			t.Fatal("a Unix socket kept host discovery")
		}
		if _, err := New(ScyllaV4, "/var/lib/scylla/cql.m").WithTLS(TLS{Config: &tls.Config{}}).Build(); err == nil {
			t.Fatal("TLS on a Unix socket was accepted")
		}
	})

	t.Run("ClientRoutes", func(t *testing.T) {
		routes := []ClientRoute{{ConnectionID: "c1", Hostname: "a"}, {ConnectionID: "c2"}}
		b := New(ScyllaV4, "h").WithClientRoutes(routes...)
		routes[0].Hostname = "changed"
		r := mustBuildConfig(t, b).settings.ClientRoutes
		if !reflect.DeepEqual(r.ConnectionIDs, []string{"c1", "c2"}) || !reflect.DeepEqual(r.HostnameOverrides, map[string]string{"c1": "a"}) {
			t.Fatalf("client routes settings = %+v, want the routes at WithClientRoutes", *r)
		}
		if c := mustBuildConfig(t, New(ScyllaV4, "h").WithClientRoutes()).settings; c.ClientRoutes != nil {
			t.Fatal("WithClientRoutes() kept client routes")
		}
		for name, b := range map[string]*Builder{
			"EmptyID":    New(ScyllaV4, "h").WithClientRoutes(ClientRoute{Hostname: "a"}),
			"RepeatedID": New(ScyllaV4, "h").WithClientRoutes(ClientRoute{ConnectionID: "c1"}, ClientRoute{ConnectionID: "c1", Hostname: "b"}),
		} {
			t.Run(name, func(t *testing.T) {
				if _, err := b.Build(); err == nil {
					t.Fatal("Build accepted the routes")
				} else if v, ok := errors.AsType[*cql.ValidationError](err); !ok || v.Field != "WithClientRoutes" {
					t.Fatalf("Build = %v, want a WithClientRoutes ValidationError", err)
				}
			})
		}
		if _, err := New(CassandraV4, "h").WithClientRoutes(ClientRoute{ConnectionID: "c1"}).Build(); err == nil {
			t.Fatal("Build accepted client routes on Cassandra")
		}
	})

	t.Run("ClientRoutesShardAwarePort", func(t *testing.T) {
		route := ClientRoute{ConnectionID: "c1"}
		if c := mustBuildConfig(t, New(ScyllaV4, "h").WithClientRoutes(route)).settings; c.Pool.AdvancedShardAwareness.Enabled {
			t.Fatal("the shard-aware port stayed on under client routes")
		}
		c := mustBuildConfig(t, New(ScyllaV4, "h").WithPool(PerShard{ShardAwarePort: cql.Some(true), SourcePorts: PortRange{First: 50000, Last: 60000}}).WithClientRoutes(route)).settings
		if !c.Pool.AdvancedShardAwareness.Enabled || c.Pool.AdvancedShardAwareness.SourcePortStart != 50000 || c.Pool.AdvancedShardAwareness.SourcePortEnd != 60000 {
			t.Fatalf("explicit shard-aware port under client routes: %+v", c.Pool)
		}
		if c := mustBuildConfig(t, New(ScyllaV4, "h").WithPool(PerShard{ShardAwarePort: cql.Some(true)}).WithPool(PerShard{}).WithClientRoutes(route)).settings; c.Pool.AdvancedShardAwareness.Enabled {
			t.Fatal("the last WithPool did not win")
		}
	})

	t.Run("PoolSourcePorts", func(t *testing.T) {
		route := ClientRoute{ConnectionID: "c1"}
		c := mustBuildConfig(t, New(ScyllaV4, "h").WithPool(&PerShard{SourcePorts: PortRange{First: 50000, Last: 60000}})).settings
		if sa := c.Pool.AdvancedShardAwareness; !sa.Enabled || sa.SourcePortStart != 50000 || sa.SourcePortEnd != 60000 {
			t.Fatalf("source ports: %+v", sa)
		}
		for name, b := range map[string]*Builder{
			"BelowPrivileged": New(ScyllaV4, "h").WithPool(PerShard{SourcePorts: PortRange{First: 80, Last: 60000}}),
			"Reversed":        New(ScyllaV4, "h").WithPool(PerShard{SourcePorts: PortRange{First: 60000, Last: 50000}}),
			"PortOff":         New(ScyllaV4, "h").WithPool(PerShard{ShardAwarePort: cql.Some(false), SourcePorts: PortRange{First: 50000, Last: 60000}}),
			"ClientRoutes":    New(ScyllaV4, "h").WithClientRoutes(route).WithPool(PerShard{SourcePorts: PortRange{First: 50000, Last: 60000}}),
		} {
			t.Run(name, func(t *testing.T) {
				if _, err := b.Build(); err == nil {
					t.Fatal("Build accepted the source ports")
				} else if v, ok := errors.AsType[*cql.ValidationError](err); !ok || v.Field != "WithPool" || !strings.Contains(err.Error(), "PerShard.SourcePorts") {
					t.Fatalf("Build = %v, want a WithPool ValidationError naming PerShard.SourcePorts", err)
				}
			})
		}
	})

	t.Run("IgnoredSettings", func(t *testing.T) {
		for name, tc := range map[string]struct {
			b     *Builder
			field string
		}{
			"MetadataKeyspacesModeNone": {New(ScyllaV4, "h").WithMetadata(Metadata{Mode: metadata.ModeNone, Keyspaces: []string{"ks"}}), "WithMetadata"},
			"ServerTimeoutAtClient":     {New(ScyllaV4, "h").WithMetadata(Metadata{Timeout: 10 * time.Second, ServerTimeout: cql.Some(10 * time.Second)}), "WithMetadata"},
			"ServerTimeoutAboveDefault": {New(ScyllaV4, "h").WithMetadata(Metadata{ServerTimeout: cql.Some(time.Minute)}), "WithMetadata"},
		} {
			t.Run(name, func(t *testing.T) {
				_, err := tc.b.Build()
				if v, ok := errors.AsType[*cql.ValidationError](err); !ok || v.Field != tc.field {
					t.Fatalf("Build = %v, want a %s ValidationError", err, tc.field)
				}
			})
		}
		// Accepted: a server timeout below the client's.
		mustBuildConfig(t, New(ScyllaV4, "h").WithMetadata(Metadata{Timeout: 10 * time.Second, ServerTimeout: cql.Some(9 * time.Second)}))
		mustBuildConfig(t, New(ScyllaV4, "h").WithMetadata(Metadata{Mode: metadata.ModeReplication, Keyspaces: []string{"ks"}}))
		// A zero Timeout is the default, 31s, not a rejected zero.
		if c := mustBuildConfig(t, New(ScyllaV4, "h").WithMetadata(Metadata{Mode: metadata.ModeNone})).settings; c.Metadata.RequestTimeout != 31*time.Second || c.Metadata.Mode != metadata.ModeNone {
			t.Fatalf("metadata = %+v", c.Metadata)
		}
	})

	t.Run("PoolSize", func(t *testing.T) {
		c := mustBuildConfig(t, New(ScyllaV4, "h").WithPool(PerHost{Connections: 3})).settings
		if c.Pool.ConnectionsPerHost != 3 || c.Pool.ConnectionsPerShard != 0 || c.Pool.AdvancedShardAwareness.Enabled || c.Pool.MaxExcessPerShard != 0 {
			t.Fatalf("PerHost{3} pool = %+v, want 3 per host without the shard-aware port", c.Pool)
		}
		if c = mustBuildConfig(t, New(ScyllaV4, "h").WithPool(PerHost{})).settings; c.Pool.ConnectionsPerHost != 1 {
			t.Fatalf("PerHost{} pool = %+v, want 1 per host", c.Pool)
		}
		c = mustBuildConfig(t, New(ScyllaV4, "h").WithPool(PerHost{Connections: 3}).WithPool(PerShard{Connections: 2, MaxExcess: cql.Some(0)})).settings
		if c.Pool.ConnectionsPerShard != 2 || c.Pool.ConnectionsPerHost != 0 || !c.Pool.AdvancedShardAwareness.Enabled || c.Pool.MaxExcessPerShard != 0 {
			t.Fatalf("PerShard after PerHost: %+v", c.Pool)
		}
		c = mustBuildConfig(t, New(ScyllaV4, "h").WithPool(PerHost{Connections: 3}).WithPool(nil)).settings
		if c.Pool.ConnectionsPerShard != 1 || c.Pool.ConnectionsPerHost != 0 || !c.Pool.AdvancedShardAwareness.Enabled || c.Pool.MaxExcessPerShard != 2 {
			t.Fatalf("WithPool(nil): %+v, want the default", c.Pool)
		}
		for name, b := range map[string]*Builder{
			"PerHostNegative":   New(ScyllaV4, "h").WithPool(PerHost{Connections: -1}),
			"MaxExcessNegative": New(ScyllaV4, "h").WithPool(PerShard{MaxExcess: cql.Some(-2)}),
		} {
			t.Run(name, func(t *testing.T) {
				if _, err := b.Build(); err == nil {
					t.Fatal("Build accepted the pool size")
				} else if _, ok := errors.AsType[*cql.ValidationError](err); !ok {
					t.Fatalf("Build = %v, want a ValidationError", err)
				}
			})
		}
	})

	t.Run("BuildSnapshotsBuilder", func(t *testing.T) {
		keyspaces := []string{"a"}
		b := New(ScyllaV4, "h").WithMetadata(Metadata{Keyspaces: keyspaces})
		keyspaces[0] = "changed"
		first := mustBuildConfig(t, b)
		if first.settings.Metadata.Keyspaces[0] != "a" {
			t.Fatal("WithMetadata did not copy its keyspaces")
		}
		b.WithMetadata(Metadata{Keyspaces: []string{"b", "c"}}).WithPartitioner("X", routing.Murmur3Partitioner())
		second := mustBuildConfig(t, b)
		if len(first.settings.Metadata.Keyspaces) != 1 || first.settings.Partitioners["X"] != nil {
			t.Fatal("changing the builder changed an already built Config")
		}
		if len(second.settings.Metadata.Keyspaces) != 2 || second.settings.Partitioners["X"] == nil {
			t.Fatal("changes missing from the second Build")
		}
	})

	// A session keyspace left out of a non-empty Metadata.Keyspaces is
	// added, so its schema loads and its tables route.
	t.Run("MetadataKeyspacesAddSessionKeyspace", func(t *testing.T) {
		for _, tc := range []struct {
			keyspace string
			given    []string
			want     []string
		}{
			{"app", []string{"audit"}, []string{"audit", "app"}},
			{"app", []string{"app", "audit"}, []string{"app", "audit"}},
			{"app", nil, nil},
			{"", []string{"audit"}, []string{"audit"}},
		} {
			b := New(ScyllaV4, "h").WithKeyspace(tc.keyspace).WithMetadata(Metadata{Keyspaces: tc.given})
			got := mustBuildConfig(t, b).settings.Metadata.Keyspaces
			if !slices.Equal(got, tc.want) {
				t.Errorf("keyspace %q, Metadata.Keyspaces %v: built %v, want %v", tc.keyspace, tc.given, got, tc.want)
			}
		}
	})

	t.Run("DefaultsSnapshotAndReplace", func(t *testing.T) {
		defaults := execopt.Options{Consistency: cql.Some(cql.ConsistencyQuorum), PageSize: cql.Some(7), PageTimeout: cql.Some[time.Duration](0)}
		b := New(ScyllaV4, "h").WithDefaults(defaults)
		first := mustBuildConfig(t, b).settings
		if first.DefaultProfile.PageSize != 7 || first.DefaultProfile.PageTimeout != 0 || first.DefaultProfile.Consistency != cql.ConsistencyQuorum {
			t.Fatal("WithDefaults did not apply every field")
		}
		defaults.PageSize = cql.Some(8)
		if got := mustBuildConfig(t, b).settings.DefaultProfile.PageSize; got != 7 {
			t.Fatalf("a change to the passed options reached the builder: page size %d", got)
		}
		replaced := mustBuildConfig(t, b.WithDefaults(execopt.Options{Consistency: cql.Some(cql.ConsistencyOne)})).settings.DefaultProfile
		if replaced.Consistency != cql.ConsistencyOne || replaced.PageSize != 5000 || replaced.PageTimeout == 0 {
			t.Fatalf("WithDefaults merged instead of replacing: %+v", replaced)
		}
		if first.DefaultProfile.PageSize != 7 {
			t.Fatal("later changes reached the built configuration")
		}
		if got := mustBuildConfig(t, b.WithDefaults(execopt.Options{})).settings.DefaultProfile.PageSize; got != 5000 {
			t.Fatalf("WithDefaults of the zero Options page size %d, want the default 5000", got)
		}
	})

	t.Run("DefaultsPerExecutionFields", func(t *testing.T) {
		for field, o := range map[string]execopt.Options{
			"Now":           {Now: func(routing.NowInfo) time.Time { return time.Unix(1, 0) }},
			"Target":        {Target: cql.Some(metadata.Target{HostID: cql.UUID{1}})},
			"Partition":     {Partition: cql.Some(routing.Partition{Table: "t"})},
			"Idempotent":    {Idempotent: cql.Some(false)},
			"CQLTrace":      {CQLTrace: cql.Some(false)},
			"CustomPayload": {CustomPayload: []cql.PayloadEntry{{Key: "k"}}},
			"Hooks": {Hooks: observe.Hooks{Request: func(ctx context.Context, _ observe.RequestStart) context.Context {
				return ctx
			}}},
			"SessionHooks": {SessionHooks: cql.Some(true)},
		} {
			_, err := New(ScyllaV4, "h").WithDefaults(o).Build()
			if v, ok := errors.AsType[*cql.ValidationError](err); !ok || v.Field != "WithDefaults."+field || !strings.Contains(err.Error(), "per execution") {
				t.Errorf("WithDefaults with %s = %v, want a ValidationError for WithDefaults.%s", field, err, field)
			}
		}
	})

	t.Run("PartitionerAddsToBuiltins", func(t *testing.T) {
		c := mustBuildConfig(t, New(ScyllaV4, "h").WithPartitioner("Custom", routing.Murmur3Partitioner())).settings
		if c.Partitioners["Custom"] == nil || c.Partitioners["Murmur3Partitioner"] == nil {
			t.Fatalf("partitioners = %v", c.Partitioners)
		}
	})

	t.Run("IgnoreEvents", func(t *testing.T) {
		m := mustBuildConfig(t, New(ScyllaV4, "h").WithMetadata(Metadata{IgnoreEvents: []event.Kind{event.KindSchema, event.KindStatus}})).settings.Metadata
		if m.SchemaEvents || m.StatusEvents || !m.TopologyEvents || !m.ClientRouteEvents {
			t.Fatalf("events = %+v", m)
		}
		if _, err := New(ScyllaV4, "h").WithMetadata(Metadata{IgnoreEvents: []event.Kind{event.KindOverflow}}).Build(); err == nil || !strings.Contains(err.Error(), "Metadata.IgnoreEvents") {
			t.Fatalf("IgnoreEvents of a client-side event = %v, want an error naming Metadata.IgnoreEvents", err)
		}
	})

	// ZeroBoundIsDefault checks the zero-duration rule: a bound the driver
	// always applies takes its default from zero, as a value left unset in a
	// flag or file would pass it.
	t.Run("ZeroBoundIsDefault", func(t *testing.T) {
		c := mustBuildConfig(t, New(ScyllaV4, "h").WithConnectTimeout(time.Second).WithConnectTimeout(0).
			WithDNSTimeout(time.Second).WithDNSTimeout(0).WithHeartbeat(Heartbeat{Interval: cql.Some(10 * time.Second)}).
			WithMetadata(Metadata{}).WithSchemaChange(SchemaChange{})).settings
		if c.ConnectTimeout != 5*time.Second || c.DNSTimeout != 5*time.Second || c.KeepaliveInterval != 10*time.Second || c.KeepaliveTimeout != 30*time.Second ||
			c.Metadata.RequestTimeout != 31*time.Second || c.Metadata.AgreementTimeout != 60*time.Second || c.Metadata.AgreementPoll != 200*time.Millisecond {
			t.Fatalf("a zero bound did not take its default: %+v", c)
		}
		if cql.Some[time.Duration](0) != cql.Some(time.Duration(0)) {
			t.Fatalf("cql.Some[time.Duration](0) = %+v, want a set zero", cql.Some[time.Duration](0))
		}
		if c := mustBuildConfig(t, New(ScyllaV4, "h").WithHeartbeat(Heartbeat{Interval: cql.Some[time.Duration](0)})).settings; c.KeepaliveInterval != 0 {
			t.Fatalf("a set zero Heartbeat.Interval left heartbeats on: interval %v", c.KeepaliveInterval)
		}
		if c := mustBuildConfig(t, New(ScyllaV4, "h").WithHeartbeat(Heartbeat{})).settings; c.KeepaliveInterval != 30*time.Second || c.KeepaliveTimeout != 30*time.Second {
			t.Fatalf("the zero Heartbeat is not the default: interval %v, timeout %v", c.KeepaliveInterval, c.KeepaliveTimeout)
		}
		for name, b := range map[string]*Builder{
			"ConnectTimeout":    New(ScyllaV4, "h").WithConnectTimeout(-time.Second),
			"DNSTimeout":        New(ScyllaV4, "h").WithDNSTimeout(-time.Second),
			"HeartbeatTimeout":  New(ScyllaV4, "h").WithHeartbeat(Heartbeat{Timeout: -time.Second}),
			"HeartbeatInterval": New(ScyllaV4, "h").WithHeartbeat(Heartbeat{Interval: cql.Some(-time.Second)}),
		} {
			if _, err := b.Build(); err == nil {
				t.Errorf("%s: Build accepted a negative duration", name)
			} else if want := strings.Replace(name, "Heartbeat", "Heartbeat.", 1); strings.HasPrefix(name, "Heartbeat") && !strings.Contains(err.Error(), want) {
				t.Errorf("%s: Build error %q does not name %s", name, err, want)
			}
		}
	})

	// PoolPointerCopied checks that WithPool copies a *PerShard or *PerHost,
	// so a later change to the caller's value does not reach the builder.
	t.Run("PoolPointerCopied", func(t *testing.T) {
		shard := &PerShard{Connections: 2}
		b := New(ScyllaV4, "h").WithPool(shard)
		shard.Connections = 8
		if c := mustBuildConfig(t, b).settings; c.Pool.ConnectionsPerShard != 2 {
			t.Fatalf("PerShard connections = %d, want 2", c.Pool.ConnectionsPerShard)
		}
		host := &PerHost{Connections: 3}
		b = New(ScyllaV4, "h").WithPool(host)
		host.Connections = 8
		if c := mustBuildConfig(t, b).settings; c.Pool.ConnectionsPerHost != 3 {
			t.Fatalf("PerHost connections = %d, want 3", c.Pool.ConnectionsPerHost)
		}
		if c := mustBuildConfig(t, New(ScyllaV4, "h").WithPool((*PerHost)(nil))).settings; c.Pool.ConnectionsPerShard != 1 || c.Pool.ConnectionsPerHost != 0 {
			t.Fatalf("a nil *PerHost did not restore the default pool: %+v", c.Pool)
		}
	})

	t.Run("DisableMethods", func(t *testing.T) {
		c := mustBuildConfig(t, New(ScyllaV4, "h").WithHeartbeat(Heartbeat{Interval: cql.Some[time.Duration](0)}).WithMetadata(Metadata{Refresh: cql.Some[time.Duration](0)}).WithPreparedCacheSize(cql.Some(0)).WithTimestampGenerator(ServerTimestamps).
			WithConfigReport(false).WithDiscovery(false).WithSchemaChange(SchemaChange{Wait: SchemaChangeWaitNone}).WithPool(PerShard{ShardAwarePort: cql.Some(false)}).WithSocket(Socket{Nagle: true})).settings
		if c.KeepaliveInterval != 0 || c.Metadata.PeriodicRefresh != 0 || c.PreparedCacheSize != 0 || c.Timestamps.Mode() != implSettings.GeneratedTimestampMode ||
			c.ReportConfiguration || c.Metadata.InitialDiscovery || c.Metadata.AutomaticAgreement || c.Metadata.RefreshAfterAgreement || c.Pool.AdvancedShardAwareness.Enabled || c.NoDelay {
			t.Fatalf("a disabling setting left its feature on: %+v", c)
		}
		if c := mustBuildConfig(t, New(ScyllaV4, "h").WithSocket(Socket{Nagle: true}).WithSocket(Socket{Nagle: false})).settings; !c.NoDelay || c.ChosenSocketOptions != 0 {
			t.Fatal("Socket.Nagle false did not reset to the TCP_NODELAY default")
		}
	})

	t.Run("StringShowsConnectionSettings", func(t *testing.T) {
		s := mustBuildConfig(t, New(ScyllaV4, "h").WithTLS(TLS{Config: &tls.Config{}, Port: 9142, Fallback: true}).
			WithReadStallTimeout(3*time.Second).WithWriteStallTimeout(4*time.Second).WithAddressTranslator(secretTranslator("x"))).String()
		for _, want := range []string{"tls=true tls port=9142 tls fallback=true", "address translator=true client routes=0",
			"connect timeout=5s dns timeout=5s read stall timeout=3s write stall timeout=4s", "heartbeat=30s/30s metadata timeout=31s",
			"pool=PerShard{Connections:1 MaxExcess:2 SourcePorts:49152-65535 ShardAwarePort:true}"} {
			if !strings.Contains(s, want) {
				t.Errorf("String() = %q, want it to contain %q", s, want)
			}
		}
		s = mustBuildConfig(t, New(ScyllaV4, "h").WithClientRoutes(ClientRoute{ConnectionID: "a"}, ClientRoute{ConnectionID: "b"})).String()
		if !strings.Contains(s, "address translator=false client routes=2") {
			t.Errorf("String() = %q, want two client routes", s)
		}
		s = mustBuildConfig(t, New(ScyllaV4, "h").WithPool(PerHost{Connections: 3})).String()
		if !strings.Contains(s, "pool=PerHost{Connections:3}") || strings.Contains(s, "per shard") {
			t.Errorf("String() = %q, want pool=PerHost{Connections:3}", s)
		}
		s = mustBuildConfig(t, New(ScyllaV4, "h")).String()
		for _, want := range []string{"connect retry=none reconnect=Backoff{Min:1s Max:32s jitter}", "dialer=default resolver=default host filter=false",
			"read stall timeout=none write stall timeout=none", "execution timeout=none", "attempt timeout=none", "prepared cache=1000", "retry=retry.Safe speculation=none routing=built-in"} {
			if !strings.Contains(s, want) || strings.Contains(s, "socket=") {
				t.Errorf("String() = %q, want it to contain %q and no socket", s, want)
			}
		}
		s = mustBuildConfig(t, New(ScyllaV4, "h").WithConnectRetry(endpoint.Backoff{MaxAttempts: 3}).
			WithReconnect(endpoint.ReconnectFunc(func(endpoint.Reconnect) (time.Duration, bool) { return time.Second, true })).
			WithDialer(secretDialer{token: "t"}).WithResolver(net.DefaultResolver).WithHostFilter(func(metadata.HostSnapshot) bool { return true }).
			WithSocket(Socket{LocalAddress: netip.MustParseAddr("10.0.0.1"), Nagle: true, Keepalive: 15 * time.Second, ResetOnClose: true, ReceiveBuffer: 1024, SendBuffer: 2048})).String()
		for _, want := range []string{"connect retry=Backoff{Min:1s Max:32s MaxAttempts:3 jitter} reconnect=endpoint.ReconnectFunc",
			"dialer=config.secretDialer resolver=*net.Resolver host filter=true",
			"socket=Socket{LocalAddress:10.0.0.1 Nagle:true Keepalive:15s ResetOnClose:true ReceiveBuffer:1024 SendBuffer:2048}"} {
			if !strings.Contains(s, want) {
				t.Errorf("String() = %q, want it to contain %q", s, want)
			}
		}
		// Zeros that mean off print as such, and a Backoff prints the delays
		// it waits.
		s = mustBuildConfig(t, New(ScyllaV4, "h").WithHeartbeat(Heartbeat{Interval: cql.Some[time.Duration](0)}).WithPreparedCacheSize(cql.Some(0)).
			WithReconnect(endpoint.Backoff{Min: 2 * time.Second, Max: time.Second, NoJitter: true}).
			WithSocket(Socket{Keepalive: 30 * time.Second, Linger: 1500 * time.Millisecond}).
			WithReadStallTimeout(time.Second)).String()
		for _, want := range []string{"heartbeat=off", "prepared cache=off", "reconnect=Backoff{Min:2s Max:2s no jitter}",
			"socket=Socket{Keepalive:30s Linger:2s}", "read stall timeout=1s write stall timeout=none"} {
			if !strings.Contains(s, want) {
				t.Errorf("String() = %q, want it to contain %q", s, want)
			}
		}
		// The settings printed only when they differ from the defaults: none
		// by default, each one that is set, and no client ID.
		s = mustBuildConfig(t, New(ScyllaV4, "h")).String()
		for _, absent := range []string{"metadata options=", "schema change=", "limits=", "startup=", "log rate limit=", "error statement text=", "config report=", "timestamps=", "hooks="} {
			if strings.Contains(s, absent) {
				t.Errorf("default String() = %q, want no %q", s, absent)
			}
		}
		s = mustBuildConfig(t, New(ScyllaV4, "h").
			WithMetadata(Metadata{Keyspaces: []string{"app"}, IgnoreEvents: []event.Kind{event.KindSchema}, Refresh: cql.Some[time.Duration](0), ServerTimeout: cql.Some[time.Duration](0)}).
			WithSchemaChange(SchemaChange{Wait: SchemaChangeWaitNone, Hosts: SchemaAgreementAllHosts, Poll: time.Second, Timeout: 10 * time.Second}).
			WithLimits(Limits{MaxFrameBytes: 1 << 20, MaxOrphanedStreams: 7}).
			WithStartup(Startup{ApplicationName: "shop", ApplicationVersion: "1.2", ClientID: "secret-id", CQLVersion: "3.4.0"}).
			WithLogRateLimit(cql.Some[time.Duration](0)).WithErrorStatementText(100).WithConfigReport(false).
			WithTimestampGenerator(ServerTimestamps).
			WithHooks(observe.Hooks{RequestEnd: func(context.Context, observe.RequestEvent) {}})).String()
		for _, want := range []string{
			"metadata options=Metadata{Keyspaces:[app] IgnoreEvents:[schema] Refresh:off ServerTimeout:off}",
			"schema change=SchemaChange{Wait:none Hosts:all Poll:1s Timeout:10s}",
			"limits=Limits{MaxFrameBytes:1048576 MaxOrphanedStreams:7}",
			`startup=Startup{ApplicationName:"shop" ApplicationVersion:"1.2" ClientID:set CQLVersion:"3.4.0"}`,
			"log rate limit=off error statement text=100 config report=false timestamps=custom hooks=true",
		} {
			if !strings.Contains(s, want) || strings.Contains(s, "secret-id") {
				t.Errorf("String() = %q, want it to contain %q and no client ID", s, want)
			}
		}
		if s := mustBuildConfig(t, New(ScyllaV4, "h").WithSchemaChange(SchemaChange{Wait: SchemaChangeWaitAgreement})).String(); !strings.Contains(s, "schema change=SchemaChange{Wait:agreement}") {
			t.Errorf("String() = %q, want the agreement wait", s)
		}
		if s := mustBuildConfig(t, New(ScyllaV4, "h").WithDialer(endpoint.DefaultDialer{})).String(); !strings.Contains(s, "dialer=default") {
			t.Errorf("String() = %q, want dialer=default for DefaultDialer", s)
		}
		s = mustBuildConfig(t, New(CassandraV4, "h")).String()
		if !strings.Contains(s, "pool=PerShard{Connections:1 MaxExcess:2 ShardAwarePort:n/a}") || strings.Contains(s, "SourcePorts") {
			t.Errorf("String() = %q, want ShardAwarePort:n/a and no SourcePorts for Cassandra", s)
		}
	})

	t.Run("StringHidesCredentials", func(t *testing.T) {
		s := mustBuildConfig(t, New(ScyllaV4, "h").WithAuth(auth.Password("user", "secret-password"))).String()
		if strings.Contains(s, "secret-password") || !strings.Contains(s, "auth=true") {
			t.Fatalf("String() = %q", s)
		}
		secrets := []string{"secret-password", "secret-user", "secret-cert-bytes", "secret-key", "secret-server-name", "secret-route-id", "secret-proxy", "secret-dialer-token", "secret-translator"}
		tlsConfig := &tls.Config{ServerName: "secret-server-name", Certificates: []tls.Certificate{{Certificate: [][]byte{[]byte("secret-cert-bytes")}, PrivateKey: "secret-key"}}}
		dialer := secretDialer{token: "secret-dialer-token"}
		for name, b := range map[string]*Builder{
			"TLS":       New(ScyllaV4, "h").WithTLS(TLS{Config: tlsConfig}),
			"TLSSource": New(ScyllaV4, "h").WithTLS(TLS{Source: staticTLS{config: tlsConfig}}),
			"Everything": New(ScyllaV4, "h").WithAuth(auth.Password("secret-user", "secret-password")).WithTLS(TLS{Config: tlsConfig}).WithDialer(dialer).
				WithClientRoutes(ClientRoute{ConnectionID: "secret-route-id", Hostname: "secret-proxy"}).WithStartup(Startup{ApplicationName: "app", ApplicationVersion: "1"}),
			"Translator": New(ScyllaV4, "h").WithDialer(dialer).WithAddressTranslator(secretTranslator("secret-translator")),
		} {
			t.Run(name, func(t *testing.T) {
				c := mustBuildConfig(t, b)
				for _, out := range []string{c.String(), fmt.Sprint(c), fmt.Sprintf("%v %+v %#v %s", c, c, c, c)} {
					for _, secret := range secrets {
						if strings.Contains(out, secret) {
							t.Errorf("formatted Config leaks %q: %s", secret, out)
						}
					}
				}
				if s := c.String(); name != "Translator" && !strings.Contains(s, "tls=true") {
					t.Errorf("String() = %q, want tls=true", s)
				}
			})
		}
		if (Config{}).String() != "config.Config{}" {
			t.Fatal("zero Config String")
		}
	})

	t.Run("SettersStoreValues", func(t *testing.T) {
		addr := netip.MustParseAddr("192.0.2.7")
		c := mustBuildConfig(t, New(ScyllaV4, "h").
			WithLimits(Limits{MaxFrameBytes: 1 << 20, MaxDecompressedBytes: 2 << 20, MaxMetadataDepth: 32, MaxPagingStates: 100, MaxPagingStateBytes: 4096, MaxRequestsPerConnection: 128, MaxOrphanedStreams: 3}).
			WithSocket(Socket{LocalAddress: addr, Keepalive: 15 * time.Second, ReceiveBuffer: 1024, SendBuffer: 2048, Linger: 2 * time.Second}).
			WithDNSTimeout(3*time.Second)).settings
		for name, ok := range map[string]bool{
			"WithLimits MaxFrameBytes":        c.Limits.MaxFrameBytes == 1<<20,
			"WithLimits MaxDecompressedBytes": c.Limits.MaxDecompressedBytes == 2<<20,
			"WithLimits MaxMetadataDepth":     c.Limits.MaxMetadataDepth == 32,
			"WithLimits MaxPagingStates":      c.Limits.MaxPagingStates == 100,
			"WithLimits MaxPagingStateBytes":  c.Limits.MaxPagingStateBytes == 4096,
			"WithSocket LocalAddress":         c.LocalAddress == addr,
			"WithDNSTimeout":                  c.DNSTimeout == 3*time.Second,
			"WithSocket Keepalive":            c.SocketKeepalive == 15*time.Second && c.ChosenSocketOptions == implSettings.SocketKeepalive,
			"WithSocket ReceiveBuffer":        c.ReceiveBuffer == 1024,
			"WithSocket SendBuffer":           c.SendBuffer == 2048,
			"WithSocket Linger":               c.Linger == cql.Some(2*time.Second),
			"WithLimits MaxRequests":          c.Pool.MaxRequestsPerConnection == 128,
			"WithLimits MaxOrphanedStreams":   c.Pool.MaxOrphanedStreams == 3,
		} {
			if !ok {
				t.Errorf("%s: the built configuration does not carry the chosen value", name)
			}
		}
		// A zero field keeps the default, and each call replaces the whole
		// setting.
		c = mustBuildConfig(t, New(ScyllaV4, "h").WithLimits(Limits{MaxFrameBytes: 1 << 20, MaxPagingStates: 3}).WithLimits(Limits{MaxMetadataDepth: 8})).settings
		if want := (implSettings.ProtocolLimits{MaxFrameBytes: 256 << 20, MaxDecompressedBytes: 256 << 20, MaxMetadataDepth: 8, MaxPagingStates: 65536, MaxPagingStateBytes: 16 << 20}); c.Limits != want {
			t.Errorf("WithLimits with zero fields = %+v, want %+v", c.Limits, want)
		}
		if c.Pool.MaxRequestsPerConnection != 32768 || c.Pool.MaxOrphanedStreams != 1024 {
			t.Errorf("WithLimits with zero per-connection fields = %d, %d; want the defaults", c.Pool.MaxRequestsPerConnection, c.Pool.MaxOrphanedStreams)
		}
		if c := mustBuildConfig(t, New(ScyllaV4, "h").WithSocket(Socket{ResetOnClose: true})).settings; c.Linger != cql.Some(time.Duration(0)) {
			t.Errorf("Socket.ResetOnClose = %+v, want a chosen zero linger", c.Linger)
		}
		// Each WithSocket replaces the whole setting.
		if c := mustBuildConfig(t, New(ScyllaV4, "h").WithSocket(Socket{Keepalive: time.Second, ReceiveBuffer: 9}).WithSocket(Socket{})).settings; c.SocketKeepalive != 0 || c.ReceiveBuffer != 0 || c.ChosenSocketOptions != 0 {
			t.Errorf("the zero Socket kept earlier choices: %+v", c)
		}
		// Units the server or the socket count in round up.
		c = mustBuildConfig(t, New(ScyllaV4, "h").WithSocket(Socket{Linger: 1500 * time.Millisecond}).WithMetadata(Metadata{ServerTimeout: cql.Some(1500 * time.Microsecond)})).settings
		if c.Linger != cql.Some(2*time.Second) || c.Metadata.ServerTimeout != cql.Some(2*time.Millisecond) {
			t.Errorf("Socket.Linger 1.5s, Metadata.ServerTimeout 1.5ms = %v, %v; want 2s and 2ms", c.Linger, c.Metadata.ServerTimeout)
		}
		retryPolicy := endpoint.ReconnectFunc(func(endpoint.Reconnect) (time.Duration, bool) { return 0, false })
		if c := mustBuildConfig(t, New(ScyllaV4, "h").WithConnectRetry(retryPolicy)).settings; c.ConnectRetry == nil {
			t.Error("WithConnectRetry did not reach the settings")
		}
		if c := mustBuildConfig(t, New(ScyllaV4, "h")).settings; c.ConnectRetry != nil {
			t.Error("Connect retries by default")
		}
	})

	// SettersRejectInvalidValues checks that Build names the setter that
	// chose an invalid value, and the limit it broke.
	t.Run("SettersRejectInvalidValues", func(t *testing.T) {
		for name, tc := range map[string]struct {
			b      *Builder
			setter string
			limit  string
		}{
			"MaxFrameBytesNegative":              {New(ScyllaV4, "h").WithLimits(Limits{MaxFrameBytes: -1}), "WithLimits", "MaxFrameBytes must be 0 (the default) or 1 to 2147483647 bytes"},
			"MaxFrameBytesOver2GiB":              {New(ScyllaV4, "h").WithLimits(Limits{MaxFrameBytes: 1 << 31}), "WithLimits", "MaxFrameBytes must be 0 (the default) or 1 to 2147483647 bytes"},
			"MaxDecompressedBytesNegative":       {New(ScyllaV4, "h").WithLimits(Limits{MaxDecompressedBytes: -1}), "WithLimits", "MaxDecompressedBytes must be 0 (the default) or 1 to 2147483647 bytes"},
			"MaxDecompressedBytesOver2GiB":       {New(ScyllaV4, "h").WithLimits(Limits{MaxDecompressedBytes: 1 << 31}), "WithLimits", "MaxDecompressedBytes must be 0 (the default) or 1 to 2147483647 bytes"},
			"MaxMetadataDepthNegative":           {New(ScyllaV4, "h").WithLimits(Limits{MaxMetadataDepth: -1}), "WithLimits", "MaxMetadataDepth must be 0 (the default) or 1 to 128"},
			"MaxMetadataDepthOver128":            {New(ScyllaV4, "h").WithLimits(Limits{MaxMetadataDepth: 129}), "WithLimits", "MaxMetadataDepth must be 0 (the default) or 1 to 128"},
			"MaxPagingStatesNegative":            {New(ScyllaV4, "h").WithLimits(Limits{MaxPagingStates: -1}), "WithLimits", "MaxPagingStates must not be negative"},
			"MaxPagingStateBytesNegative":        {New(ScyllaV4, "h").WithLimits(Limits{MaxPagingStateBytes: -1}), "WithLimits", "MaxPagingStateBytes must not be negative"},
			"DNSTimeoutNegative":                 {New(ScyllaV4, "h").WithDNSTimeout(-time.Second), "WithDNSTimeout", "negative"},
			"ConnectTimeoutNegative":             {New(ScyllaV4, "h").WithConnectTimeout(-time.Second), "WithConnectTimeout", "negative"},
			"TCPKeepaliveNegative":               {New(ScyllaV4, "h").WithSocket(Socket{Keepalive: -time.Second}), "WithSocket", "Socket.Keepalive must not be negative"},
			"ReceiveBufferNegative":              {New(ScyllaV4, "h").WithSocket(Socket{ReceiveBuffer: -1}), "WithSocket", "Socket.ReceiveBuffer must not be negative"},
			"SendBufferNegative":                 {New(ScyllaV4, "h").WithSocket(Socket{SendBuffer: -1}), "WithSocket", "Socket.SendBuffer must not be negative"},
			"LingerNegative":                     {New(ScyllaV4, "h").WithSocket(Socket{Linger: -time.Second}), "WithSocket", "Socket.Linger must be from 0 to"},
			"ServerTimeoutNegative":              {New(ScyllaV4, "h").WithMetadata(Metadata{ServerTimeout: cql.Some(-time.Millisecond)}), "WithMetadata", "Metadata.ServerTimeout must not be negative"},
			"MetadataRefreshNegative":            {New(ScyllaV4, "h").WithMetadata(Metadata{Refresh: cql.Some(-time.Second)}), "WithMetadata", "Metadata.Refresh"},
			"MetadataTimeoutNegative":            {New(ScyllaV4, "h").WithMetadata(Metadata{Timeout: -time.Second}), "WithMetadata", "Metadata.Timeout"},
			"MetadataModeUnknown":                {New(ScyllaV4, "h").WithMetadata(Metadata{Mode: metadata.Mode(9)}), "WithMetadata", "Metadata.Mode"},
			"ContactPointsCommaSeparated":        {New(ScyllaV4, "h1,h2"), "New", "own argument"},
			"ContactPointsCommaSeparatedLater":   {New(ScyllaV4).WithContactPoints("h1,h2"), "WithContactPoints", "own argument"},
			"ContactPointWithSpace":              {New(ScyllaV4).WithContactPoints("h1 "), "WithContactPoints", "whitespace"},
			"LocalDatacenterWithSpace":           {New(ScyllaV4, "h").WithLocalDatacenter(" dc1 "), "WithLocalDatacenter", "surrounding whitespace"},
			"LocalRackWithSpace":                 {New(ScyllaV4, "h").WithLocalRack("r1\t"), "WithLocalRack", "surrounding whitespace"},
			"SchemaChangePollOverTimeout":        {New(ScyllaV4, "h").WithSchemaChange(SchemaChange{Poll: time.Hour, Timeout: time.Second}), "WithSchemaChange", "longer than SchemaChange.Timeout"},
			"SchemaChangeDefaultPollOverTimeout": {New(ScyllaV4, "h").WithSchemaChange(SchemaChange{Timeout: time.Millisecond}), "WithSchemaChange", "longer than SchemaChange.Timeout"},
			"PasswordWithNUL":                    {New(ScyllaV4, "h").WithAuth(auth.Password("user\x00", "pass")), "WithAuth", "NUL"},
			"ProviderValidateError":              {New(ScyllaV4, "h").WithAuth(invalidProvider{}), "WithAuth", "no credentials"},
			"ConnectionsPerShardNegative":        {New(ScyllaV4, "h").WithPool(PerShard{Connections: -1}), "WithPool", "PerShard.Connections"},
			"ConnectionsPerHostNegative":         {New(ScyllaV4, "h").WithPool(PerHost{Connections: -1}), "WithPool", "PerHost.Connections"},
			"MaxExcessPerShardNegative":          {New(ScyllaV4, "h").WithPool(PerShard{MaxExcess: cql.Some(-1)}), "WithPool", "PerShard.MaxExcess"},
			"MaxRequestsPerConnectionNegative":   {New(ScyllaV4, "h").WithLimits(Limits{MaxRequestsPerConnection: -1}), "WithLimits", "MaxRequestsPerConnection must be 0 (the default) or 1 to 32768"},
			"MaxRequestsPerConnectionOver32Ki":   {New(ScyllaV4, "h").WithLimits(Limits{MaxRequestsPerConnection: 32769}), "WithLimits", "MaxRequestsPerConnection must be 0 (the default) or 1 to 32768"},
			"MaxOrphanedStreamsNegative":         {New(ScyllaV4, "h").WithLimits(Limits{MaxOrphanedStreams: -1}), "WithLimits", "MaxOrphanedStreams must not be negative"},
			"PreparedCacheSizeNegative":          {New(ScyllaV4, "h").WithPreparedCacheSize(cql.Some(-1)), "WithPreparedCacheSize", "negative"},
			"MetadataKeyspacesRepeated":          {New(ScyllaV4, "h").WithMetadata(Metadata{Keyspaces: []string{"ks", "ks"}}), "WithMetadata", "Metadata.Keyspaces holds an empty or repeated"},
			"MetadataKeyspacesQuoted":            {New(ScyllaV4, "h").WithMetadata(Metadata{Keyspaces: []string{`"App"`}}), "WithMetadata", "is not a keyspace name"},
			"SchemaChangePollNegative":           {New(ScyllaV4, "h").WithSchemaChange(SchemaChange{Poll: -time.Second}), "WithSchemaChange", "SchemaChange.Poll"},
			"SchemaChangeTimeoutNegative":        {New(ScyllaV4, "h").WithSchemaChange(SchemaChange{Timeout: -time.Second}), "WithSchemaChange", "SchemaChange.Timeout"},
			"StartupVersionWithoutName":          {New(ScyllaV4, "h").WithStartup(Startup{ApplicationVersion: "1"}), "WithStartup", "requires Startup.ApplicationName"},
			"TLSConfigAndSource":                 {New(ScyllaV4, "h").WithTLS(TLS{Config: &tls.Config{}, Source: staticTLS{config: &tls.Config{}}}), "WithTLS", "not both"},
			"DefaultsPageSize":                   {New(ScyllaV4, "h").WithDefaults(execopt.Options{PageSize: cql.Some(-1)}), "WithDefaults.PageSize", "must be 1 to"},
			"DefaultsExecutionTimeout":           {New(ScyllaV4, "h").WithDefaults(execopt.Options{ExecutionTimeout: cql.Some(time.Duration(-1))}), "WithDefaults.ExecutionTimeout", "negative"},
			"DefaultsPageTimeout":                {New(ScyllaV4, "h").WithDefaults(execopt.Options{PageTimeout: cql.Some(-time.Second)}), "WithDefaults.PageTimeout", "negative"},
			"DefaultsPageSizeOverInt32":          {New(ScyllaV4, "h").WithDefaults(execopt.Options{PageSize: cql.Some(pageSizeOverInt32())}), "WithDefaults.PageSize", "got"},
			"DefaultsConsistency":                {New(ScyllaV4, "h").WithDefaults(execopt.Options{Consistency: cql.Some(cql.Consistency(99))}), "WithDefaults.Consistency", "unknown"},
			"DefaultsRetryBackoffMin":            {New(ScyllaV4, "h").WithDefaults(execopt.Options{RetryPolicy: retry.Backoff{Min: -time.Second}}), "WithDefaults.RetryPolicy", "Backoff.Min must not be negative"},
			"DefaultsRetryBackoffMax":            {New(ScyllaV4, "h").WithDefaults(execopt.Options{RetryPolicy: &retry.Backoff{Max: -time.Second}}), "WithDefaults.RetryPolicy", "Backoff.Max must not be negative"},
			"ReconnectBackoffMax":                {New(ScyllaV4, "h").WithReconnect(endpoint.Backoff{Max: -time.Second}), "WithReconnect", "Backoff.Max must not be negative"},
			"ConnectRetryBackoffMin":             {New(ScyllaV4, "h").WithConnectRetry(endpoint.Backoff{Min: -time.Second}), "WithConnectRetry", "Backoff.Min must not be negative"},
			"DefaultsSerialConsistency":          {New(ScyllaV4, "h").WithDefaults(execopt.Options{SerialConsistency: cql.Some(cql.ConsistencyQuorum)}), "WithDefaults.SerialConsistency", "SERIAL"},
		} {
			t.Run(name, func(t *testing.T) {
				_, err := tc.b.Build()
				if v, ok := errors.AsType[*cql.ValidationError](err); !ok || v.Field != tc.setter || !strings.Contains(err.Error(), tc.limit) {
					t.Fatalf("Build = %v, want a ValidationError for %s saying %q", err, tc.setter, tc.limit)
				}
			})
		}
		mustBuildConfig(t, New(ScyllaV4, "h").WithLimits(Limits{MaxFrameBytes: 1<<31 - 1, MaxDecompressedBytes: 1<<31 - 1, MaxMetadataDepth: 128, MaxRequestsPerConnection: 32768}))
	})

	// NilRestoresDefault checks that a nil policy means the driver's default
	// in every setter but WithTimestampGenerator.
	t.Run("NilRestoresDefault", func(t *testing.T) {
		c := mustBuildConfig(t, New(ScyllaV4, "h").WithReconnect(declineReconnect{}).WithReconnect(nil).
			WithConviction(endpoint.SimpleConvictionPolicy{}).WithConviction(nil).
			WithDialer(secretDialer{}).WithDialer(nil).
			WithDefaults(execopt.Options{RetryPolicy: retry.NeverRetry{}, RoutingPolicy: routing.SingleTarget(metadata.Target{})}).WithDefaults(execopt.Options{})).settings
		if !implSettings.IsDefaultReconnect(c.Reconnect) || c.Conviction != nil || c.Dialer != nil {
			t.Fatalf("nil did not restore the default: reconnect %T, conviction %T, dialer %T", c.Reconnect, c.Conviction, c.Dialer)
		}
		if p := c.DefaultProfile; p.Retry != (retry.Safe{MaxAttempts: 3}) || p.Routing == nil {
			t.Fatalf("nil did not restore the default profile policies: retry %v, routing %v", p.Retry, p.Routing)
		}
	})

	t.Run("InvalidRoutingOptions", func(t *testing.T) {
		for _, test := range []struct {
			field   string
			options routing.Options
		}{
			{"Options.Remote.MaxHostsPerDC", routing.Options{Remote: routing.RemoteOptions{MaxHostsPerDC: -1}}},
			{"Options.Remote.Fallback", routing.Options{Remote: routing.RemoteOptions{MaxHostsPerDC: 1}}},
			{"Options.Remote.Fallback", routing.Options{Remote: routing.RemoteOptions{Fallback: routing.RemoteAll + 1}}},
			{"Options.Latency.ExclusionThreshold", routing.Options{Latency: routing.LatencyOptions{Enabled: true, ExclusionThreshold: 0.5}}},
			{"Options.Latency.RetryPeriod", routing.Options{Latency: routing.LatencyOptions{Enabled: true, RetryPeriod: -1}}},
		} {
			field, options := test.field, test.options
			policy := routing.NewPolicy(options)
			var invalid *cql.ValidationError
			if _, err := New(ScyllaV4, "h").WithDefaults(execopt.Options{RoutingPolicy: policy}).Build(); !errors.As(err, &invalid) || invalid.Field != field {
				t.Errorf("Builder.Build with %+v = %v, want a cql.ValidationError of %s", options, err, field)
			}
			if err := policy.Validate(nil); !errors.As(err, &invalid) || invalid.Field != field {
				t.Errorf("Validate with %+v = %v, want a cql.ValidationError of %s", options, err, field)
			}
		}
		for _, options := range []routing.Options{
			{Latency: routing.LatencyOptions{Enabled: true}},
			{Remote: routing.RemoteOptions{Fallback: routing.RemoteAll, MaxHostsPerDC: 1}},
			{Latency: routing.LatencyOptions{Enabled: true, ExclusionThreshold: 3, RetryPeriod: time.Second}},
		} {
			if _, err := New(ScyllaV4, "h").WithDefaults(execopt.Options{RoutingPolicy: routing.NewPolicy(options)}).Build(); err != nil {
				t.Errorf("valid options %+v: %v", options, err)
			}
		}
	})

	// A combinator given a nil policy or function would panic on the first
	// request; Build rejects it, and invalid options of a built-in policy
	// that a combinator or a Forward wraps.
	t.Run("NilCombinatorArguments", func(t *testing.T) {
		builtin := routing.NewPolicy(routing.Options{})
		bad := routing.NewPolicy(routing.Options{Remote: routing.RemoteOptions{MaxHostsPerDC: -1}})
		keep := func(*metadata.Snapshot, metadata.HostSnapshot) bool { return true }
		for _, test := range []struct {
			field  string
			policy routing.Policy
		}{
			{"FilterHosts", routing.FilterHosts(builtin, nil)},
			{"Prefer", routing.Concat(builtin, routing.Prefer(nil, metadata.Route.Usable))},
			{"Concat", routing.Concat(builtin, nil)},
			{"Options.Remote.MaxHostsPerDC", routing.FilterHosts(bad, keep)},
			{"Options.Remote.MaxHostsPerDC", routing.Concat(bad, builtin)},
			{"Options.Remote.MaxHostsPerDC", forwardingPolicy{routing.Forward{Policy: bad}}},
			{"Options.Remote.MaxHostsPerDC", embeddedBuiltin{bad}},
			{"Forward.Policy", forwardingPolicy{}},
			{"Forward.Policy", routing.Forward{}},
			{"Funcs.FallbackFunc", routing.Funcs{}},
		} {
			var invalid *cql.ValidationError
			if _, err := New(ScyllaV4, "h").WithDefaults(execopt.Options{RoutingPolicy: test.policy}).Build(); !errors.As(err, &invalid) || invalid.Field != test.field {
				t.Errorf("Builder.Build with %T = %v, want a cql.ValidationError of %s", test.policy, err, test.field)
			}
		}
	})

	// A FixedSpeculation without a positive After would start every
	// attempt at once; the profile refuses it.
	t.Run("FixedSpeculationAfter", func(t *testing.T) {
		for _, policy := range []retry.SpeculationPolicy{
			retry.FixedSpeculation{MaxAttempts: 3},
			retry.FixedSpeculation{After: -time.Millisecond},
			&retry.FixedSpeculation{},
		} {
			var invalid *cql.ValidationError
			if _, err := New(ScyllaV4, "h").WithDefaults(execopt.Options{SpeculationPolicy: policy}).Build(); !errors.As(err, &invalid) || invalid.Field != "WithDefaults.SpeculationPolicy" {
				t.Errorf("Builder.Build with %#v = %v, want a cql.ValidationError of WithDefaults.SpeculationPolicy", policy, err)
			}
		}
		if _, err := New(ScyllaV4, "h").WithDefaults(execopt.Options{SpeculationPolicy: retry.FixedSpeculation{After: time.Nanosecond}}).Build(); err != nil {
			t.Errorf("a positive After: %v", err)
		}
		var nilPolicy *retry.FixedSpeculation
		if _, err := New(ScyllaV4, "h").WithDefaults(execopt.Options{SpeculationPolicy: nilPolicy}).Build(); err != nil {
			t.Errorf("a nil *FixedSpeculation: %v", err)
		}
		var invalid *cql.ValidationError
		if _, err := New(ScyllaV4, "h").WithDefaults(execopt.Options{SpeculationPolicy: invalidSpeculation{}}).Build(); !errors.As(err, &invalid) || invalid.Field != "WithDefaults.SpeculationPolicy" {
			t.Errorf("a validating SpeculationPolicy = %v, want a cql.ValidationError of WithDefaults.SpeculationPolicy", err)
		}
	})

	t.Run("ReconnectProbedOnceInBuild", func(t *testing.T) {
		policy := &countingReconnect{delay: 2 * time.Second, again: true}
		c := mustBuildConfig(t, New(ScyllaV4, "h").WithReconnect(policy)).settings
		if policy.calls != 1 || c.ReconnectFirst != (implSettings.ReconnectProbe{Delay: 2 * time.Second, Again: true, Set: true}) {
			t.Fatalf("Delay calls %d, probe %+v; want one call and its answer kept", policy.calls, c.ReconnectFirst)
		}
		if c := mustBuildConfig(t, New(ScyllaV4, "h").WithReconnect(declineReconnect{})).settings; c.ReconnectFirst.Again {
			t.Fatal("a declining reconnect policy reconnects")
		}
		_, err := New(ScyllaV4, "h").WithReconnect(&countingReconnect{delay: -time.Second}).Build()
		if v, ok := errors.AsType[*cql.ValidationError](err); !ok || v.Field != "WithReconnect" {
			t.Fatalf("Build with a negative first delay = %v, want a WithReconnect ValidationError", err)
		}
	})

	t.Run("ContactPoints", func(t *testing.T) {
		for name, b := range map[string]*Builder{
			"HostNames":          New(ScyllaV4, "a.example", "b.example:9042"),
			"IPv6":               New(ScyllaV4, "::1", "[::2]:9042", "fe80::1%eth0"),
			"MixedPorts":         New(ScyllaV4, "a:19042", "b:19043"),
			"SomeNamePorts":      New(ScyllaV4, "a:19042", "b"),
			"PortMatches":        New(ScyllaV4, "a:19042", "b:19042").WithPort(19042),
			"NoDiscovery":        New(ScyllaV4, "a:19042").WithDiscovery(false),
			"ClientRoutes":       New(ScyllaV4, "a:19042").WithClientRoutes(ClientRoute{ConnectionID: "c1"}),
			"UnixSocket":         New(ScyllaV4, "unix:/var/lib/scylla/cql.m"),
			"DefaultPortMatches": New(ScyllaV4, "a:9042"),
		} {
			t.Run(name, func(t *testing.T) { mustBuildConfig(t, b) })
		}
		for name, tc := range map[string]struct {
			b      *Builder
			setter string
		}{
			"PortNotNumber":   {New(ScyllaV4, "h:abc"), "New"},
			"PortZero":        {New(ScyllaV4, "h:0"), "New"},
			"PortTooLarge":    {New(ScyllaV4, "h:65536"), "New"},
			"NoHost":          {New(ScyllaV4, ":9042"), "New"},
			"Empty":           {New(ScyllaV4, ""), "New"},
			"BracketsNoPort":  {New(ScyllaV4, "[::1]"), "New"},
			"ReplacedByLater": {New(ScyllaV4, "h:9042").WithContactPoints("h:0"), "WithContactPoints"},
			"OtherCommonPort": {New(ScyllaV4, "a:19042", "b:19042").WithPort(9042), "WithPort"},
			"OtherPortOnce":   {New(ScyllaV4).WithPort(9042).WithContactPoints("a:19042"), "WithPort"},
		} {
			t.Run(name, func(t *testing.T) {
				_, err := tc.b.Build()
				if v, ok := errors.AsType[*cql.ValidationError](err); !ok || v.Field != tc.setter {
					t.Fatalf("Build = %v, want a %s ValidationError", err, tc.setter)
				}
			})
		}
	})

	t.Run("PortInference", func(t *testing.T) {
		for name, tc := range map[string]struct {
			b    *Builder
			port uint16
		}{
			"CommonPort":      {New(ScyllaV4, "a:19042", "[::1]:19042"), 19042},
			"SignedPort":      {New(ScyllaV4, "a:+19042", "b:19042"), 19042},
			"BareIPv6":        {New(ScyllaV4, "[::1]:19042", "::1"), 9042},
			"OnePoint":        {New(ScyllaV4, "127.0.0.1:1"), 1},
			"MixedPorts":      {New(ScyllaV4, "a:19042", "b:19043"), 9042},
			"SomeNamePorts":   {New(ScyllaV4, "a:19042", "b"), 9042},
			"NoPorts":         {New(ScyllaV4, "a", "b"), 9042},
			"ChosenPortKept":  {New(ScyllaV4, "a:19042", "b:19042").WithPort(19042), 19042},
			"ChosenOverMixed": {New(ScyllaV4, "a:19042", "b:19043").WithPort(9142), 9142},
			// WithPort(0) clears a chosen port: it is inferred again.
			"ZeroClearsChosen":  {New(ScyllaV4, "a:19042", "b:19042").WithPort(9142).WithPort(0), 19042},
			"ZeroDefaultsToCQL": {New(ScyllaV4, "a", "b").WithPort(9142).WithPort(0), 9042},
			"UnixSocket":        {New(ScyllaV4, "unix:/var/lib/scylla/cql.m"), 9042},
		} {
			t.Run(name, func(t *testing.T) {
				cfg := mustBuildConfig(t, tc.b)
				if cfg.settings.Port != tc.port {
					t.Fatalf("Port = %d, want %d", cfg.settings.Port, tc.port)
				}
				if want := fmt.Sprintf("port=%d ", tc.port); !strings.Contains(cfg.String(), want) {
					t.Fatalf("String() = %q, want it to contain %q", cfg.String(), want)
				}
			})
		}
	})

	t.Run("DefaultsStoreValues", func(t *testing.T) {
		speculation := fixedSpeculation{delay: 50 * time.Millisecond}
		cfg := mustBuildConfig(t, New(ScyllaV4, "h").WithDefaults(execopt.Options{PageTimeout: cql.Some(2 * time.Second), SpeculationPolicy: speculation}))
		d := cfg.Defaults()
		if d.PageTimeout != cql.Some(2*time.Second) || d.SpeculationPolicy != retry.SpeculationPolicy(speculation) {
			t.Fatalf("defaults = %+v", d)
		}
		if delay, ok := d.SpeculationPolicy.Delay(retry.Speculation{AttemptsStarted: 1}); !ok || delay != 50*time.Millisecond {
			t.Fatalf("Speculation.Delay = %v, %v", delay, ok)
		}
		off := mustBuildConfig(t, New(ScyllaV4, "h").WithDefaults(execopt.Options{SpeculationPolicy: retry.NoSpeculation{}}))
		if off.settings.DefaultProfile.Speculation != nil || off.Defaults().SpeculationPolicy != (retry.NoSpeculation{}) {
			t.Fatalf("retry.NoSpeculation{} kept %v", off.settings.DefaultProfile.Speculation)
		}
		plain := mustBuildConfig(t, New(ScyllaV4, "h"))
		if plain.settings.DefaultProfile.Idempotent || plain.Defaults().Idempotent.Set || !strings.Contains(plain.String(), "default idempotence=false") {
			t.Fatal("the defaults are idempotent, or Defaults sets Idempotent")
		}
		idempotent := mustBuildConfig(t, New(ScyllaV4, "h").WithDefaultIdempotence(true))
		if !idempotent.settings.DefaultProfile.Idempotent || idempotent.Defaults().Idempotent.Set || !strings.Contains(idempotent.String(), "default idempotence=true") {
			t.Fatal("WithDefaultIdempotence(true) was not kept, or Defaults sets Idempotent")
		}
		// DefaultIdempotence reads it back, so a derived configuration
		// carries it across as the connecting guide shows.
		if !idempotent.DefaultIdempotence() || plain.DefaultIdempotence() || (Config{}).DefaultIdempotence() {
			t.Fatal("DefaultIdempotence does not report WithDefaultIdempotence")
		}
		derived := mustBuildConfig(t, New(ScyllaV4, "h").WithDefaults(idempotent.Defaults()).WithDefaultIdempotence(idempotent.DefaultIdempotence()))
		if !derived.DefaultIdempotence() || !strings.Contains(derived.String(), "default idempotence=true") {
			t.Fatal("the derived configuration lost the default idempotence")
		}
		if mustBuildConfig(t, New(ScyllaV4, "h").WithDefaultIdempotence(true).WithDefaultIdempotence(false)).settings.DefaultProfile.Idempotent {
			t.Fatal("WithDefaultIdempotence(false) did not replace true")
		}
		c := mustBuildConfig(t, New(ScyllaV4, "h").WithDefaults(execopt.Options{Consistency: cql.Some(cql.ConsistencyOne), SerialConsistency: cql.Some(cql.ConsistencySerial), Prefetch: cql.Some(false)})).Defaults()
		if c.Consistency != cql.Some(cql.ConsistencyOne) || c.SerialConsistency != cql.Some(cql.ConsistencySerial) || c.Prefetch != cql.Some(false) || c.RoutingPolicy == nil {
			t.Fatalf("defaults = %+v", c)
		}
	})
}

type secretDialer struct{ token string }

func (secretDialer) DialContext(context.Context, endpoint.DialTarget) (net.Conn, error) {
	return nil, errors.New("not dialed")
}

func secretTranslator(secret string) endpoint.Translator {
	return endpoint.TranslatorFunc(func(_ context.Context, _ endpoint.Peer, addr netip.AddrPort, _ endpoint.PortKind) (endpoint.Address, error) {
		_ = secret
		return endpoint.AddressOf(addr), nil
	})
}

type countingReconnect struct {
	calls int
	delay time.Duration
	again bool
}

func (p *countingReconnect) Delay(endpoint.Reconnect) (time.Duration, bool) {
	p.calls++
	return p.delay, p.again
}

// declineReconnect never reconnects, the documented way to turn
// reconnection off.
type declineReconnect struct{}

func (declineReconnect) Delay(endpoint.Reconnect) (time.Duration, bool) { return 0, false }

type fixedSpeculation struct{ delay time.Duration }

func (s fixedSpeculation) Delay(retry.Speculation) (time.Duration, bool) { return s.delay, true }

func codecTestMust[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

// TestBuilderClone specializes a clone and checks that neither the
// clone nor the base sees the other's later settings, slices and maps
// included.
func TestBuilderClone(t *testing.T) {
	base := New(ScyllaV4, "a", "b").WithKeyspace("ks").WithMetadata(Metadata{Keyspaces: []string{"ks"}, IgnoreEvents: []event.Kind{event.KindStatus}}).
		WithClientRoutes(ClientRoute{ConnectionID: "c1"}).
		WithDefaults(execopt.Options{PageSize: cql.Some(7)})
	clone := base.Clone().WithKeyspace("other").WithContactPoints("c").WithMetadata(Metadata{Keyspaces: []string{"other"}}).
		WithClientRoutes(ClientRoute{ConnectionID: "c2"}).
		WithPartitioner("custom", routing.Murmur3Partitioner())
	base.WithPartitioner("base", routing.Murmur3Partitioner())
	b, c := mustBuildConfig(t, base).settings, mustBuildConfig(t, clone).settings
	if b.Keyspace != "ks" || !slices.Equal(b.ContactPoints, []string{"a", "b"}) || !slices.Equal(b.Metadata.Keyspaces, []string{"ks"}) ||
		b.Metadata.StatusEvents || b.ClientRoutes.ConnectionIDs[0] != "c1" || b.Partitioners["custom"] != nil || b.Partitioners["base"] == nil {
		t.Fatalf("the clone's settings reached the base: %+v", b)
	}
	if c.Keyspace != "other" || !slices.Equal(c.ContactPoints, []string{"c"}) || !c.Metadata.StatusEvents ||
		c.ClientRoutes.ConnectionIDs[0] != "c2" || c.Partitioners["custom"] == nil || c.Partitioners["base"] != nil {
		t.Fatalf("the clone lost or shared settings: %+v", c)
	}
	if b.DefaultProfile.PageSize != 7 || c.DefaultProfile.PageSize != 7 {
		t.Fatalf("page sizes %d and %d, want the base's 7 in both", b.DefaultProfile.PageSize, c.DefaultProfile.PageSize)
	}
	if _, err := new(Builder).Clone().Build(); err == nil {
		t.Fatal("Build accepted the clone of a zero Builder")
	}
}

// TestReconnectFunc installs a function as the reconnect policy; Build
// probes it once.
func TestReconnectFunc(t *testing.T) {
	var calls []int
	policy := endpoint.ReconnectFunc(func(r endpoint.Reconnect) (time.Duration, bool) {
		attempt := r.Attempt
		calls = append(calls, attempt)
		return time.Duration(attempt) * time.Second, true
	})
	c := mustBuildConfig(t, New(ScyllaV4, "h").WithReconnect(policy)).settings
	if !slices.Equal(calls, []int{1}) || c.ReconnectFirst != (implSettings.ReconnectProbe{Delay: time.Second, Again: true, Set: true}) {
		t.Fatalf("calls %v, probe %+v; want one call for attempt 1", calls, c.ReconnectFirst)
	}
	if d, ok := c.Reconnect.Delay(endpoint.Reconnect{Attempt: 3}); d != 3*time.Second || !ok {
		t.Fatalf("Delay(3) = %v, %v", d, ok)
	}
	// Build's probes name the setter whose policy they ask, with no host
	// and no error.
	var probes []endpoint.Reconnect
	probe := endpoint.ReconnectFunc(func(r endpoint.Reconnect) (time.Duration, bool) {
		probes = append(probes, r)
		return time.Second, true
	})
	mustBuildConfig(t, New(ScyllaV4, "h").WithReconnect(probe).WithConnectRetry(probe))
	want := []endpoint.Reconnect{{Attempt: 1, Source: endpoint.ReconnectHost}, {Attempt: 1, Source: endpoint.ReconnectConnect}}
	if !slices.Equal(probes, want) {
		t.Fatalf("probes %+v, want %+v", probes, want)
	}
	for s, name := range map[endpoint.ReconnectSource]string{endpoint.ReconnectHost: "host", endpoint.ReconnectConnect: "connect", 9: "ReconnectSource(9)"} {
		if s.String() != name {
			t.Errorf("%d.String() = %q, want %q", uint8(s), s.String(), name)
		}
	}
}

// TestSchemaChangeWait maps each wait to the two internal switches and
// rejects a value it does not define.
func TestSchemaChangeWait(t *testing.T) {
	for _, tc := range []struct {
		wait             SchemaChangeWait
		name             string
		agree, refreshes bool
	}{
		{SchemaChangeWaitNone, "none", false, false},
		{SchemaChangeWaitAgreement, "agreement", true, false},
		{SchemaChangeWaitRefresh, "refresh", true, true},
	} {
		c := mustBuildConfig(t, New(ScyllaV4, "h").WithSchemaChange(SchemaChange{Wait: tc.wait})).settings
		if c.Metadata.AutomaticAgreement != tc.agree || c.Metadata.RefreshAfterAgreement != tc.refreshes || tc.wait.String() != tc.name {
			t.Fatalf("%v: agreement %v, refresh %v", tc.wait, c.Metadata.AutomaticAgreement, c.Metadata.RefreshAfterAgreement)
		}
	}
	_, err := New(ScyllaV4, "h").WithSchemaChange(SchemaChange{Wait: SchemaChangeWait(3)}).Build()
	if v, ok := errors.AsType[*cql.ValidationError](err); !ok || v.Field != "WithSchemaChange" || !strings.Contains(err.Error(), "SchemaChangeWait(3)") {
		t.Fatalf("Build = %v, want a WithSchemaChange ValidationError", err)
	}
	// The zero SchemaChangeWait is the default, SchemaChangeWaitRefresh.
	if SchemaChangeWait(0) != SchemaChangeWaitRefresh || (SchemaChange{}).Wait != SchemaChangeWaitRefresh {
		t.Fatalf("the zero SchemaChangeWait is %v, want refresh", SchemaChangeWait(0))
	}
	// Poll and Timeout reach the settings; zero keeps the defaults, and the
	// zero Wait refreshes.
	c := mustBuildConfig(t, New(ScyllaV4, "h").WithSchemaChange(SchemaChange{Poll: time.Second, Timeout: time.Minute * 2})).settings
	if c.Metadata.AgreementPoll != time.Second || c.Metadata.AgreementTimeout != 2*time.Minute || !c.Metadata.RefreshAfterAgreement {
		t.Fatalf("schema change = %+v", c.Metadata)
	}
	c = mustBuildConfig(t, New(ScyllaV4, "h").WithSchemaChange(SchemaChange{Poll: time.Second}).WithSchemaChange(SchemaChange{})).settings
	if c.Metadata.AgreementPoll != 200*time.Millisecond || c.Metadata.AgreementTimeout != time.Minute {
		t.Fatalf("the zero SchemaChange kept earlier choices: %+v", c.Metadata)
	}
}

// TestSchemaAgreementHosts maps each choice of hosts to the internal
// switch, and rejects a value it does not define.
func TestSchemaAgreementHosts(t *testing.T) {
	for _, tc := range []struct {
		hosts SchemaAgreementHosts
		name  string
		all   bool
	}{
		{SchemaAgreementUpHosts, "up", false},
		{SchemaAgreementAllHosts, "all", true},
	} {
		c := mustBuildConfig(t, New(ScyllaV4, "h").WithSchemaChange(SchemaChange{Hosts: tc.hosts})).settings
		if c.Metadata.AgreementAllHosts != tc.all || tc.hosts.String() != tc.name {
			t.Fatalf("%v: all hosts %v", tc.hosts, c.Metadata.AgreementAllHosts)
		}
	}
	_, err := New(ScyllaV4, "h").WithSchemaChange(SchemaChange{Hosts: SchemaAgreementHosts(2)}).Build()
	if v, ok := errors.AsType[*cql.ValidationError](err); !ok || v.Field != "WithSchemaChange" || !strings.Contains(err.Error(), "SchemaAgreementHosts(2)") {
		t.Fatalf("Build = %v, want a WithSchemaChange ValidationError", err)
	}
}

// TestUnixSocketSettingErrors checks that a setting a Unix socket contact
// point cannot honor fails Build with an UnsupportedSettingError naming the
// setter to drop.
func TestUnixSocketSettingErrors(t *testing.T) {
	for setter, b := range map[string]*Builder{
		"WithDiscovery": New(ScyllaV4, "unix:/var/lib/scylla/cql.m").WithDiscovery(true),
		"WithTLS":       New(ScyllaV4, "unix:/var/lib/scylla/cql.m").WithTLS(TLS{Config: &tls.Config{ServerName: "node"}}),
		"WithSocket":    New(ScyllaV4, "unix:/var/lib/scylla/cql.m").WithSocket(Socket{LocalAddress: netip.MustParseAddr("127.0.0.1")}),
	} {
		_, err := b.Build()
		if unsupported, ok := errors.AsType[*cqlerr.UnsupportedSettingError](err); !ok || unsupported.Setting != setter {
			t.Errorf("Build = %v, want an UnsupportedSettingError naming %s", err, setter)
		}
	}
}

// pageSizeOverInt32 is one row more than cql.Unpaged, which an int32 cannot
// carry where int is wider.
func pageSizeOverInt32() int {
	n := cql.Unpaged
	n++
	return n
}

func TestDefaultsCQLTraceSampler(t *testing.T) {
	sampled := false
	d := mustBuildConfig(t, New(ScyllaV4, "h").WithDefaults(execopt.Options{CQLTraceSampler: func(context.Context, routing.Info) bool { sampled = true; return true }})).Defaults()
	if d.CQLTraceSampler == nil || !d.CQLTraceSampler(context.Background(), routing.Info{}) || !sampled {
		t.Fatal("WithDefaults did not set the sampler")
	}
	if mustBuildConfig(t, New(ScyllaV4, "h")).Defaults().CQLTraceSampler != nil {
		t.Fatal("the driver's defaults have a sampler")
	}
}

// invalidProvider is an auth.Provider whose Validate fails.
type invalidProvider struct{ auth.Provider }

func (invalidProvider) Validate() error { return errors.New("no credentials") }

// forwardingPolicy wraps a policy with routing.Forward and overrides
// Validate, which does not hide the wrapped policy's configuration error.
type forwardingPolicy struct{ routing.Forward }

func (forwardingPolicy) Validate(*metadata.Snapshot) error { return nil }

// embeddedBuiltin wraps a built-in policy by embedding it.
type embeddedBuiltin struct{ *routing.Builtin }

// invalidSpeculation is a SpeculationPolicy that rejects itself.
type invalidSpeculation struct{}

func (invalidSpeculation) Delay(retry.Speculation) (time.Duration, bool) { return 0, false }
func (invalidSpeculation) Validate() error                               { return errors.New("invalid") }

// TestNilBackoffPointerIsValidationError checks that a nil *endpoint.Backoff,
// whose value-receiver methods would panic, fails Build under both setters.
func TestNilBackoffPointerIsValidationError(t *testing.T) {
	var nilBackoff *endpoint.Backoff
	_, err := New(ScyllaV4, "h").WithReconnect(nilBackoff).Build()
	wantField(t, "WithReconnect", err, "WithReconnect", "nil *endpoint.Backoff")
	_, err = New(ScyllaV4, "h").WithConnectRetry(nilBackoff).Build()
	wantField(t, "WithConnectRetry", err, "WithConnectRetry", "nil *endpoint.Backoff")
}

// TestStringNamesCustomPolicies checks that Config.String names a custom
// default retry, speculation or routing policy by its type, .

func TestStringNamesCustomPolicies(t *testing.T) {
	s := mustBuildConfig(t, New(ScyllaV4, "h").WithDefaults(execopt.Options{
		RetryPolicy:       retry.Backoff{Min: time.Millisecond},
		SpeculationPolicy: retry.FixedSpeculation{After: time.Millisecond},
		RoutingPolicy:     forwardingPolicy{routing.Forward{Policy: routing.NewPolicy(routing.Options{})}},
	})).String()
	for _, want := range []string{"retry=retry.Backoff", "speculation=retry.FixedSpeculation", "routing=*routing."} {
		if !strings.Contains(s, want) {
			t.Errorf("String() = %q, want it to contain %q", s, want)
		}
	}
}

// TestHeartbeatNegativeTimeoutMessage checks the Field and message of a
// negative timeout.
func TestHeartbeatNegativeTimeoutMessage(t *testing.T) {
	var invalid *cql.ValidationError
	_, err := New(ScyllaV4, "h").WithHeartbeat(Heartbeat{Interval: cql.Some(time.Second), Timeout: -time.Second}).Build()
	if !errors.As(err, &invalid) || invalid.Field != "WithHeartbeat" || !strings.Contains(err.Error(), "Heartbeat.Timeout must not be negative") {
		t.Errorf("a negative Timeout = %v, want a WithHeartbeat error naming Heartbeat.Timeout", err)
	}
}

// ownDelaySpeculation embeds FixedSpeculation and replaces Delay, so it has
// the promoted Validate; withOwnValidate also replaces Validate.
type ownDelaySpeculation struct{ retry.FixedSpeculation }

func (ownDelaySpeculation) Delay(retry.Speculation) (time.Duration, bool) { return time.Second, true }

type withOwnValidate struct{ ownDelaySpeculation }

func (withOwnValidate) Validate() error { return nil }

// TestEmbeddedFixedSpeculationValidation checks the documented rule: a type
// embedding FixedSpeculation is validated against the embedded After through
// the promoted Validate until it defines its own.
func TestEmbeddedFixedSpeculationValidation(t *testing.T) {
	_, err := New(ScyllaV4, "h").WithDefaults(execopt.Options{SpeculationPolicy: ownDelaySpeculation{}}).Build()
	wantField(t, "promoted Validate", err, "WithDefaults.SpeculationPolicy", "After must be positive")
	if _, err := New(ScyllaV4, "h").WithDefaults(execopt.Options{SpeculationPolicy: withOwnValidate{}}).Build(); err != nil {
		t.Errorf("its own Validate = %v, want nil", err)
	}
}
