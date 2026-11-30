// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package config

import (
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/scylladb/gocql/v2/auth"
	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/endpoint"
	implRouting "github.com/scylladb/gocql/v2/internal/routing"
	implSettings "github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/observe"
	"github.com/scylladb/gocql/v2/retry"
	"github.com/scylladb/gocql/v2/routing"
)

// Config is a validated, immutable session configuration. Build one with
// New and ConfigBuilder.Build; gocql.Connect rejects the zero Config with a
// cql.ValidationError.
// Build snapshots configuration values. Callbacks and provider objects remain
// shared and must support concurrent use. A Config can be reused for many sessions.
type Config struct {
	settings *implSettings.Config
}

// ConfigBuilder assembles a Config. Settings that are not chosen keep the
// driver's behavior; when a setting is chosen again, the last call wins.
// Setters only store values; Build validates the final configuration, and a
// cql.ValidationError it returns names the setter to fix in its Field.
// A zero duration or size follows one rule. A bound the driver always
// applies treats zero as its default: the connect and DNS timeouts, the
// heartbeat timeout, Metadata.Timeout and SchemaChange's Timeout and Poll.
// An optional feature treats zero as off: the read and write stall
// timeouts, the log rate limit, the prepared statement cache, error
// statement text and the profile's timeouts. A cql.Option field, such as
// Metadata.Refresh or Heartbeat.Interval, keeps its default while unset, and
// a set zero turns it off. So a value left unset in a flag, an environment
// variable or a file can be passed as is. Build rejects a negative
// duration. A nil
// provider or policy restores the driver's default; the one exception is
// WithTimestampGenerator, where nil sends no client timestamp.
// The timeouts set here bound connections, lookups and metadata requests; a
// request's own time limit is an execution default, ProfileBuilder.WithExecutionTimeout
// on the profile WithDefaultProfile sets.
// A ConfigBuilder is not safe for concurrent use. Start one with New: Build
// rejects a zero ConfigBuilder with a cql.ValidationError.
type ConfigBuilder struct {
	profile         *ProfileBuilder
	pool            Pool
	startup         Startup
	tls             TLS
	routes          []ClientRoute
	socket          Socket
	metadata        Metadata
	settings        implSettings.Config
	schemaChange    SchemaChange
	discoveryChosen bool
	portChosen      bool
	dialect         Dialect
	// started reports that New made the builder.
	started bool
}

// New starts a configuration that connects to contactPoints, which speak
// dialect. A contact point is host[:port], or a single absolute Unix socket
// path (optionally prefixed with "unix:"); for a socket, no host discovery is
// filled in unless chosen. Build rejects the zero Dialect, and contact points
// it cannot parse, such as a comma-separated list passed as one string, with
// a cql.ValidationError whose Field is "New" (or "WithContactPoints" once
// that replaced them).
func New(dialect Dialect, contactPoints ...string) *ConfigBuilder {
	return &ConfigBuilder{settings: implSettings.DefaultConfig(contactPoints...), profile: NewProfile(), dialect: dialect, started: true}
}

// Clone returns an independent copy of the builder, so a shared base can be
// specialized without changing it: settings chosen on the copy do not reach
// b, and those chosen on b later do not reach the copy. Providers, policies
// and callbacks stay shared, as in a Config. The clone of a zero
// ConfigBuilder is zero too, and Build rejects it.
func (b *ConfigBuilder) Clone() *ConfigBuilder {
	c := *b
	c.settings = b.settings.Snapshot()
	if b.profile != nil {
		profile := *b.profile
		c.profile = &profile
	}
	c.metadata.Keyspaces = slices.Clone(b.metadata.Keyspaces)
	c.metadata.IgnoreEvents = slices.Clone(b.metadata.IgnoreEvents)
	c.routes = slices.Clone(b.routes)
	return &c
}

// Build validates the final settings and returns the Config or the first
// validation error. A setting the dialect does not support fails with a
// cqlerr.UnsupportedSettingError. Later calls on the builder do not affect
// the returned Config.
func (b *ConfigBuilder) Build() (Config, error) {
	if !b.started {
		return Config{}, &cql.ValidationError{Field: "config", Err: errors.New("zero ConfigBuilder; start one with config.New")}
	}
	server, protocol, ok := implSettings.DialectSpec(uint8(b.dialect))
	if !ok {
		return Config{}, &cql.ValidationError{Field: "New", Err: fmt.Errorf("dialect %v is not ScyllaV4, CassandraV4 or CassandraV5", b.dialect)}
	}
	settings := b.settings
	settings.Server, settings.Protocol = server, protocol
	if !b.portChosen {
		if port, ok := implSettings.CommonContactPort(settings.ContactPoints); ok {
			settings.Port = port
		}
	}
	if b.profile == nil || !b.profile.started {
		return Config{}, &cql.ValidationError{Field: "WithDefaultProfile", Err: errors.New("zero ProfileBuilder; start one with config.NewProfile")}
	}
	profile := b.profile.profile
	settings.DefaultProfile = &profile
	settings.ClientRoutes = clientRoutesOptions(b.routes)
	if path, _ := implSettings.InternalUnixSocketPath(settings.ContactPoints); path != "" {
		if !b.discoveryChosen {
			settings.Metadata.InitialDiscovery = false
		}
	}
	if v, ok := settings.Auth.(auth.Validator); ok {
		if err := v.Validate(); err != nil {
			if _, ok := errors.AsType[*cql.ValidationError](err); !ok {
				err = &cql.ValidationError{Field: "WithAuth", Err: err}
			}
			return Config{}, err
		}
	}
	for _, apply := range []func(*implSettings.Config) error{
		func(s *implSettings.Config) error { return applyStartup(s, b.startup) },
		func(s *implSettings.Config) error { return applyTLS(s, b.tls) },
		func(s *implSettings.Config) error { return applySocket(s, b.socket) },
		func(s *implSettings.Config) error { return applyPool(s, b.pool) },
		func(s *implSettings.Config) error { return applyMetadata(s, b.metadata) },
		func(s *implSettings.Config) error { return applySchemaChange(s, b.schemaChange) },
	} {
		if err := apply(&settings); err != nil {
			return Config{}, err
		}
	}
	if err := settings.Validate(); err != nil {
		return Config{}, err
	}
	if err := settings.ProbeReconnect(); err != nil {
		return Config{}, err
	}
	resolved := settings.Snapshot()
	return Config{settings: &resolved}, nil
}

// WithPort sets the CQL port of contact points that name none and of
// discovered nodes whose metadata reports no native port, as ScyllaDB's
// system.peers does not. Without WithPort, the port is the one every TCP
// contact point names, when they all name the same one, and 9042 otherwise;
// Config.String shows the port in effect. With WithPort, contact points that
// all name one other port would have the driver dial the nodes it discovers
// on the wrong port, so Build rejects them unless WithDiscovery(false) or
// WithClientRoutes is set; name no port in them, or set WithPort to theirs.
func (b *ConfigBuilder) WithPort(port uint16) *ConfigBuilder {
	b.settings.Port = port
	b.portChosen = true
	return b
}

// WithContactPoints replaces all contact points, using the same address syntax
// as New. Build requires at least one and rejects one it cannot parse, such
// as a port that is not a number from 1 to 65535.
func (b *ConfigBuilder) WithContactPoints(contactPoints ...string) *ConfigBuilder {
	b.settings.ContactPoints = append([]string(nil), contactPoints...)
	b.settings.ContactPointsSetter = "WithContactPoints"
	return b
}

// WithKeyspace sets the keyspace every connection uses. Default none.
func (b *ConfigBuilder) WithKeyspace(name string) *ConfigBuilder {
	b.settings.Keyspace = name
	return b
}

// WithAuth sets the authenticator. Default none.
func (b *ConfigBuilder) WithAuth(provider auth.Provider) *ConfigBuilder {
	b.settings.Auth = provider
	return b
}

// WithTLS encrypts connections as tls says: with a fixed tls.Config
// (TLS.Config, copied now) or with the configuration a source returns on
// each dial (TLS.Source), each node's identity, port and plaintext fallback
// chosen in the same value:
//
//	b.WithTLS(config.TLS{Config: &tls.Config{RootCAs: pool}})
//
// Each call replaces the whole setting, and the zero TLS selects plaintext.
// Build rejects a TLS that sets both Config and Source, or sets another
// field without either, and the field that is wrong is named in the
// cql.ValidationError's message, its Field being "WithTLS". Default
// plaintext.
func (b *ConfigBuilder) WithTLS(tls TLS) *ConfigBuilder {
	if tls.Config != nil {
		tls.Config = implSettings.InternalCloneV2TLSConfig(tls.Config)
	}
	b.tls = tls
	return b
}

// WithCompression sets frame compression. Default none.
func (b *ConfigBuilder) WithCompression(compression Compression) *ConfigBuilder {
	b.settings.Compression = uint8(compression)
	return b
}

// WithLimits caps what the session accepts from servers and keeps for paging.
// A zero field keeps the driver's default for that limit; Build rejects a
// negative one, or one above its maximum. Each call replaces the complete
// limits setting. Default the zero Limits.
func (b *ConfigBuilder) WithLimits(limits Limits) *ConfigBuilder {
	all := implSettings.DefaultConfig()
	defaults := all.Limits
	pick := func(set, def int64) int64 {
		if set == 0 {
			return def
		}
		return set
	}
	b.settings.Limits = implSettings.ProtocolLimits{
		MaxFrameBytes:        pick(limits.MaxFrameBytes, defaults.MaxFrameBytes),
		MaxDecompressedBytes: pick(limits.MaxDecompressedBytes, defaults.MaxDecompressedBytes),
		MaxMetadataDepth:     int(pick(int64(limits.MaxMetadataDepth), int64(defaults.MaxMetadataDepth))),
		MaxPagingStates:      int(pick(int64(limits.MaxPagingStates), int64(defaults.MaxPagingStates))),
		MaxPagingStateBytes:  pick(limits.MaxPagingStateBytes, defaults.MaxPagingStateBytes),
	}
	b.settings.Pool.MaxRequestsPerConnection = int(pick(int64(limits.MaxRequestsPerConnection), int64(all.Pool.MaxRequestsPerConnection)))
	b.settings.Pool.MaxOrphanedStreams = int(pick(int64(limits.MaxOrphanedStreams), int64(all.Pool.MaxOrphanedStreams)))
	return b
}

// WithDialer opens raw connections; TLS is applied afterward. Use
// endpoint.DialerFunc to adapt a function. A nil dialer restores the default,
// endpoint.DefaultDialer.
//
// The other connection settings still apply to a custom dialer. The dial
// context carries the WithConnectTimeout deadline. The source address chosen
// by Socket.LocalAddress or advanced shard awareness is in
// endpoint.DialTarget.LocalAddress, and a connection from another source is
// rejected. The other WithSocket options are set on the returned TCP
// connection afterwards; a wrapper that hides the control of an option that
// is set fails the connection with a cqlerr.UnsupportedSettingError. A custom dialer may wrap
// endpoint.DefaultDialer.
func (b *ConfigBuilder) WithDialer(dialer endpoint.Dialer) *ConfigBuilder {
	b.settings.Dialer = dialer
	return b
}

// WithResolver resolves every host name the driver dials: contact point and
// client route host names, and the DNS names an address translator returns
// in an endpoint.Address. Each lookup is bounded by the DNS timeout through
// its context, which the resolver must honour. Default net.DefaultResolver.
func (b *ConfigBuilder) WithResolver(resolver endpoint.Resolver) *ConfigBuilder {
	b.settings.DNSResolver = resolver
	return b
}

// WithSocket sets the TCP socket options of every connection: its source
// address, Nagle's algorithm, keepalive, linger and buffer sizes. An option
// left unset keeps its default best-effort, and one that is set is required
// of a WithDialer connection; see Socket. Each call replaces the whole
// setting, and the zero Socket restores the defaults: any source address,
// TCP_NODELAY, no keepalive, and the OS's linger and buffers. Build rejects a
// negative field, and the field that is wrong is named in the
// cql.ValidationError's message, its Field being "WithSocket".
func (b *ConfigBuilder) WithSocket(socket Socket) *ConfigBuilder {
	b.socket = socket
	return b
}

// WithConnectTimeout bounds opening one connection. Zero is the default.
// Default 5s.
func (b *ConfigBuilder) WithConnectTimeout(d time.Duration) *ConfigBuilder {
	if d == 0 {
		d = implSettings.DefaultConfig().ConnectTimeout
	}
	b.settings.ConnectTimeout = d
	return b
}

// WithDNSTimeout bounds one name lookup. Zero is the default. Default 5s.
func (b *ConfigBuilder) WithDNSTimeout(d time.Duration) *ConfigBuilder {
	if d == 0 {
		d = implSettings.DefaultConfig().DNSTimeout
	}
	b.settings.DNSTimeout = d
	return b
}

// WithReadStallTimeout drops a connection that delivers no bytes for d, so
// the requests waiting on a node that stopped answering fail and can retry
// elsewhere. It bounds a stalled socket, not a request: a request's time
// limit is the profile's ProfileBuilder.WithPageTimeout and WithExecutionTimeout.
// Default none.
func (b *ConfigBuilder) WithReadStallTimeout(d time.Duration) *ConfigBuilder {
	b.settings.ReadTimeout = d
	return b
}

// WithWriteStallTimeout drops a connection that accepts no bytes for d. It
// bounds a stalled socket, not a request: a request's time limit is the
// profile's ProfileBuilder.WithPageTimeout and WithExecutionTimeout. Default none.
func (b *ConfigBuilder) WithWriteStallTimeout(d time.Duration) *ConfigBuilder {
	b.settings.WriteTimeout = d
	return b
}

// WithHeartbeat sets the heartbeats that check idle connections, as
// Heartbeat describes. Each call replaces the whole setting, and the zero
// Heartbeat is the default: an OPTIONS request every 30s, answered within
// 30s. WithHeartbeat(config.Heartbeat{Interval: config.Off()}) turns
// heartbeats off.
func (b *ConfigBuilder) WithHeartbeat(h Heartbeat) *ConfigBuilder {
	defaults := implSettings.DefaultConfig()
	b.settings.KeepaliveInterval = defaults.KeepaliveInterval
	if h.Interval.Set {
		b.settings.KeepaliveInterval = h.Interval.Value
	}
	b.settings.KeepaliveTimeout = h.Timeout
	if h.Timeout == 0 {
		b.settings.KeepaliveTimeout = defaults.KeepaliveTimeout
	}
	return b
}

// WithPool sets how many connections the session keeps to each node:
// PerShard, connections to every shard, or PerHost, connections to each node
// whatever its shards. Each call replaces the whole setting, and nil
// restores the default, the zero PerShard: one connection per shard, at most
// two excess, dialing ScyllaDB's shard-aware port except under
// WithClientRoutes. A *PerShard or *PerHost is copied now, so later changes
// to it do not reach the builder. Build rejects a negative field, and the
// field that is wrong is named in the cql.ValidationError's message, its
// Field being "WithPool".
func (b *ConfigBuilder) WithPool(pool Pool) *ConfigBuilder {
	switch p := pool.(type) {
	case *PerShard:
		if p == nil {
			pool = nil
		} else {
			pool = *p
		}
	case *PerHost:
		if p == nil {
			pool = nil
		} else {
			pool = *p
		}
	}
	b.pool = pool
	return b
}

// WithDiscovery chooses whether the session discovers and connects to the
// cluster's nodes (true) or connects only to the contact points (false).
// Default true, except for a Unix socket, where it is false unless chosen.
func (b *ConfigBuilder) WithDiscovery(on bool) *ConfigBuilder {
	b.discoveryChosen = true
	b.settings.Metadata.InitialDiscovery = on
	return b
}

// WithLocalDatacenter sets the session's local datacenter. Every built-in
// routing policy whose routing.Options name no datacenter of their own, the
// default profile's and every other profile's alike, prefers replicas there
// and, unless routing.RemoteOptions.Allow is set, routes only there. Connect
// fails when the cluster has no eligible host in dc. Set it on a cluster with more than one
// datacenter: the default LOCAL_QUORUM consistency is local to the
// coordinator's datacenter. Default none: every datacenter is local, and
// Connect logs a warning when the cluster has more than one.
func (b *ConfigBuilder) WithLocalDatacenter(dc string) *ConfigBuilder {
	b.settings.LocalDatacenter = dc
	return b
}

// WithLocalRack sets the session's local rack within WithLocalDatacenter,
// which the same built-in policies prefer within the local datacenter.
// Connect fails when the datacenter has no eligible host in rack; Build
// rejects a rack without a datacenter. Default none: every rack of the local
// datacenter is local.
func (b *ConfigBuilder) WithLocalRack(rack string) *ConfigBuilder {
	b.settings.LocalRack = rack
	return b
}

// WithHostFilter skips nodes for which keep returns false. To connect to
// one node only, by its host ID as Session.Metadata reports it, keep that
// node; the contact points still serve discovery:
//
//	b.WithHostFilter(func(host metadata.HostSnapshot) bool { return host.HostID == id })
//
// Default all nodes.
func (b *ConfigBuilder) WithHostFilter(keep func(metadata.HostSnapshot) bool) *ConfigBuilder {
	b.settings.HostFilter = keep
	return b
}

// WithAddressTranslator rewrites node addresses before dialing. Each dial
// asks it for the one endpoint it opens, with the node's endpoint.Peer and the
// endpoint's endpoint.PortKind; see endpoint.Translator for errors. Build
// rejects it together with WithClientRoutes, which translates addresses
// itself. Default identity.
func (b *ConfigBuilder) WithAddressTranslator(translator endpoint.Translator) *ConfigBuilder {
	b.settings.AddressTranslator = translator
	return b
}

// WithClientRoutes connects through ScyllaDB client routes, one per client
// connection, in order. Each call replaces the complete client routes
// setting; no routes removes them. Build rejects an empty or repeated
// connection ID, and client routes together with WithAddressTranslator. Only
// ScyllaDB has client routes: Build with a Cassandra dialect fails with a
// cqlerr.UnsupportedSettingError. Default none.
func (b *ConfigBuilder) WithClientRoutes(routes ...ClientRoute) *ConfigBuilder {
	b.routes = append([]ClientRoute(nil), routes...)
	return b
}

// WithReconnect sets the delay between attempts to reopen a node's
// connections; see endpoint.ReconnectPolicy for how the driver calls it.
// Build calls Delay(1) once and rejects a negative delay. A nil policy
// restores the default. endpoint.ReconnectFunc adapts a function; to never
// reconnect, pass one that declines:
//
//	endpoint.ReconnectFunc(func(int) (time.Duration, bool) { return 0, false })
//
// Default endpoint.Backoff{}: jittered backoff from 1s to 32s, without an
// attempt limit.
func (b *ConfigBuilder) WithReconnect(policy endpoint.ReconnectPolicy) *ConfigBuilder {
	if policy == nil {
		policy = implSettings.DefaultReconnect()
	}
	b.settings.Reconnect = policy
	return b
}

// WithConnectRetry retries opening the session's first connection, the
// control connection gocql.Connect opens to a contact point, when every
// contact point failed: after the nth failed round, Connect waits
// policy.Delay(n) and tries again, until Delay declines or Connect's context
// ends. A failure no retry can fix ends Connect at once: rejected
// credentials, or an authenticator class auth.Password does not allow
// (cqlerr.KindUnauthorized), an invalid request or protocol
// violation (cqlerr.KindInvalid, cqlerr.KindProtocol), a closed session
// (cqlerr.KindClosed), a canceled or expired context (cqlerr.KindCanceled),
// including an auth.Provider's own context.DeadlineExceeded, and a
// cqlerr.ServerMismatchError. A negative delay gives up, as false does. nil, the
// default, tries once; WithReconnect, which reopens the connections of a
// session that is running, does not apply to Connect.
func (b *ConfigBuilder) WithConnectRetry(policy endpoint.ReconnectPolicy) *ConfigBuilder {
	b.settings.ConnectRetry = policy
	return b
}

// WithConviction decides when connection errors mark a node down. A nil
// policy restores the default, endpoint.SimpleConvictionPolicy: a node is
// down once opening its connections leaves it with none, or the control
// connection fails to dial it.
func (b *ConfigBuilder) WithConviction(policy endpoint.ConvictionPolicy) *ConfigBuilder {
	b.settings.Conviction = policy
	return b
}

// WithMetadata chooses what cluster metadata the session loads and how: the
// schema mode and keyspaces, the periodic refresh, the request timeouts and
// the server events it ignores; see Metadata. Each call replaces the whole
// setting, and the zero Metadata restores the defaults: metadata.ModeFull
// for every keyspace, refreshed every 60s, 31s per request, every event.
// Build rejects a value it cannot use, and the field that is wrong is named
// in the cql.ValidationError's message, its Field being "WithMetadata".
// Discovery is WithDiscovery's.
func (b *ConfigBuilder) WithMetadata(metadata Metadata) *ConfigBuilder {
	metadata.Keyspaces = slices.Clone(metadata.Keyspaces)
	metadata.IgnoreEvents = slices.Clone(metadata.IgnoreEvents)
	b.metadata = metadata
	return b
}

// WithSchemaChange chooses what a statement that changes the schema waits
// for before it returns, and how schema agreement is polled; see
// SchemaChange. Each call replaces the whole setting, and the zero
// SchemaChange restores the defaults: SchemaChangeWaitRefresh, polling every
// 200ms for up to 60s. Build rejects a value it cannot use, and the field that
// is wrong is named in the cql.ValidationError's message, its Field being
// "WithSchemaChange".
func (b *ConfigBuilder) WithSchemaChange(change SchemaChange) *ConfigBuilder {
	b.schemaChange = change
	return b
}

// WithPartitioner sets the token partitioner for the partitioner class name,
// next to the built-in Murmur3 and CDC partitioners; a built-in name is
// replaced. A table's partitioner class picks the partitioner, so one that no
// table names, such as the CDC partitioner on Cassandra, is never used.
// Build rejects an empty name or a nil partitioner. Default the built-in
// partitioners only.
func (b *ConfigBuilder) WithPartitioner(name string, partitioner routing.TokenPartitioner) *ConfigBuilder {
	if b.settings.Partitioners == nil {
		b.settings.Partitioners = make(map[string]routing.TokenPartitioner)
	}
	b.settings.Partitioners[name] = partitioner
	return b
}

// WithDefaultProfile replaces the complete execution defaults, which every
// execution starts from and its execopt.Options override, with the ones
// profile has chosen so far:
//
//	config.New(config.ScyllaV4, "10.0.0.1").
//		WithDefaultProfile(config.NewProfile().WithConsistency(cql.ConsistencyOne))
//
// The builder is copied now, so later calls on it do not reach this
// configuration; policy objects stay shared. Build validates the profile as
// ProfileBuilder.Validate does, and the cql.ValidationError it returns names
// the profile's setter, such as "WithPageSize", in its Field; a zero
// ProfileBuilder fails with Field "WithDefaultProfile". To change a few
// settings of a built configuration's profile, derive the builder with
// Config.DefaultProfile and Profile.Builder. A nil profile restores the
// default, the profile NewProfile starts.
func (b *ConfigBuilder) WithDefaultProfile(profile *ProfileBuilder) *ConfigBuilder {
	if profile == nil {
		b.profile = NewProfile()
		return b
	}
	copied := *profile
	b.profile = &copied
	return b
}

// WithPreparedCacheSize keeps up to n prepared statements, so preparing the
// same CQL again reuses the cached statement. Zero turns the cache off: every
// Session.Prepare prepares anew. Default 1000.
func (b *ConfigBuilder) WithPreparedCacheSize(n int) *ConfigBuilder {
	b.settings.PreparedCacheSize = n
	return b
}

// WithTimestampGenerator supplies client timestamps: the driver calls next
// once per stamped request and sends the time it returns, truncated to the
// microsecond, as CQL's write timestamps are. Return strictly increasing
// times when two writes of one session to a cell must keep their order. A
// nil next sends no client timestamp, so the server assigns one: unlike
// every other setter, nil does not restore the default. By default the
// driver stamps each request with the time it was admitted, strictly
// increasing per session. Only ordinary statements, and batches of them, are
// stamped: a conditional one, declared or inferred (cql.UnknownStatement),
// and a counter write take no generated timestamp. A statement that names
// its own timestamp with USING TIMESTAMP keeps it.
func (b *ConfigBuilder) WithTimestampGenerator(next func() time.Time) *ConfigBuilder {
	if next == nil {
		b.settings.Timestamps = implSettings.GeneratedTimestamps(nil)
		return b
	}
	b.settings.Timestamps = implSettings.GeneratedTimestamps(func() int64 { return next().UnixMicro() })
	return b
}

// WithStartup sets what each connection reports in STARTUP: the
// application's name and version, a client ID and the CQL version; see
// Startup. Each call replaces the whole setting, and the zero Startup
// restores the defaults: no application or client ID, CQL "3.0.0". Build
// rejects an application version without a name, with a cql.ValidationError
// whose Field is "WithStartup".
func (b *ConfigBuilder) WithStartup(startup Startup) *ConfigBuilder {
	b.startup = startup
	return b
}

// WithLogger receives the driver's structured log records. Default:
// slog.Default() as of Connect; a later slog.SetDefault doesn't apply to the
// session. Use slog.New(slog.DiscardHandler) to silence the driver, or a Debug-level handler for
// per-connection detail. To log through a *log.Logger l at level lvl, pass
//
//	slog.New(slog.NewTextHandler(l.Writer(), &slog.HandlerOptions{Level: lvl}))
//
// Records at Info and above are rate-limited per message and host (see
// WithLogRateLimit); handler panics are contained.
func (b *ConfigBuilder) WithLogger(logger *slog.Logger) *ConfigBuilder {
	b.settings.Logger = logger
	return b
}

// WithLogRateLimit collapses log records of Info and above that repeat the
// same level, message and host within window into the first one; the next
// one after the window carries a suppressed count of those dropped. Debug
// records are never limited. Zero turns the limit off, so every record
// reaches the logger; Build rejects a negative window. Default 10s.
func (b *ConfigBuilder) WithLogRateLimit(window time.Duration) *ConfigBuilder {
	b.settings.LogRateLimit = window
	return b
}

// WithObserver installs hooks that observe every request, attempt, retry
// and PREPARE of the session. Each call replaces the hooks an earlier one
// installed; to install several, combine them with observe.Join. An
// execution's execopt.Options.Observer runs with them, except for PREPAREs,
// which only these hooks see. The zero Hooks observes nothing. Default none.
func (b *ConfigBuilder) WithObserver(hooks observe.Hooks) *ConfigBuilder {
	b.settings.Observer = hooks
	return b
}

// WithConfigReport chooses whether the driver configuration is sent to the
// server, as JSON in the DRIVER_CONFIG STARTUP option of the control
// connection, following docs/driver-config-schema.json. The report carries no
// credentials, TLS material, addresses or host names, and its version field
// changes only on an incompatible change. Default true.
func (b *ConfigBuilder) WithConfigReport(on bool) *ConfigBuilder {
	b.settings.ReportConfiguration = on
	return b
}

// WithErrorStatementText makes request errors carry the statement they ran:
// cqlerr.ExecutionError's Statement and BatchSize, and its message. A
// batch is described by its statement count and its first statement; a
// prepared statement by the CQL text it was prepared from. Text longer than
// maxBytes is cut at a character boundary to at most maxBytes bytes and "..."
// is appended. Bound values are never included, but literals written into the
// CQL text are, which is why it is off by default: error messages end up in
// logs and reports that may not be cleared for application data. Zero turns
// it off; a few hundred bytes identify most statements. Default 0.
func (b *ConfigBuilder) WithErrorStatementText(maxBytes int) *ConfigBuilder {
	b.settings.ErrorStatementBytes = maxBytes
	return b
}

// String lists the effective settings. Credentials and TLS material are not
// printed.
func (c Config) String() string {
	if c.settings == nil {
		return "config.Config{}"
	}
	s := c.settings
	var w strings.Builder
	fmt.Fprintf(&w, "dialect=%v contact points=%v port=%d keyspace=%q compression=%v", Dialect(implSettings.DialectOf(s.Server, s.Protocol)), s.ContactPoints, s.Port, s.Keyspace, Compression(s.Compression))
	fmt.Fprintf(&w, " local datacenter=%q local rack=%q", s.LocalDatacenter, s.LocalRack)
	fmt.Fprintf(&w, " tls=%t tls port=%d tls fallback=%t auth=%t", s.TLS != nil, s.TLSPort, s.TLSFallback, s.Auth != nil)
	fmt.Fprintf(&w, " address translator=%t client routes=%d", s.AddressTranslator != nil, clientRouteCount(s.ClientRoutes))
	fmt.Fprintf(&w, " connect timeout=%v dns timeout=%v read stall timeout=%v write stall timeout=%v", s.ConnectTimeout, s.DNSTimeout, s.ReadTimeout, s.WriteTimeout)
	fmt.Fprintf(&w, " heartbeat=%v/%v metadata timeout=%v", s.KeepaliveInterval, s.KeepaliveTimeout, s.Metadata.RequestTimeout)
	if p := s.Pool; p.ConnectionsPerHost > 0 {
		fmt.Fprintf(&w, " pool=PerHost{Connections:%d}", p.ConnectionsPerHost)
	} else {
		sa := p.AdvancedShardAwareness
		fmt.Fprintf(&w, " pool=PerShard{Connections:%d MaxExcess:%d SourcePorts:%d-%d ShardAwarePort:%t}", p.ConnectionsPerShard, p.MaxExcessPerShard, sa.SourcePortStart, sa.SourcePortEnd, sa.Enabled)
	}
	fmt.Fprintf(&w, " discovery=%t metadata=%v prepared cache=%d", s.Metadata.InitialDiscovery, s.Metadata.Mode, s.PreparedCacheSize)
	if p := s.DefaultProfile; p != nil {
		fmt.Fprintf(&w, " consistency=%v page timeout=%v execution timeout=%v page size=%d", p.Consistency, p.PageTimeout, p.ExecutionTimeout, p.PageSize)
	}
	return w.String()
}

// DefaultProfile returns the execution defaults every statement starts
// from: the profile WithDefaultProfile chose, or the driver's. Derive
// another profile from it with Profile.Builder. The zero Config returns the
// zero Profile, which is not built.
func (c Config) DefaultProfile() Profile {
	if c.settings == nil || c.settings.DefaultProfile == nil {
		return Profile{}
	}
	return publicProfile(*c.settings.DefaultProfile)
}

// Observer returns the hooks WithObserver chose, which every execution of a
// session connected with c calls unless its execopt.Options.SessionObserver
// is cql.Some(false); the zero Hooks without them or for the zero Config.
func (c Config) Observer() observe.Hooks {
	if c.settings == nil {
		return observe.Hooks{}
	}
	return c.settings.Observer
}

// resolved returns the settings to connect with, or an error for the zero
// Config.
func (c Config) resolved() (implSettings.Config, error) {
	if c.settings == nil {
		return implSettings.Config{}, &cql.ValidationError{Field: "Config", Err: errors.New("zero Config; build one with config.New")}
	}
	return *c.settings, nil
}

// ProfileBuilder assembles execution defaults. Settings that are not chosen
// keep the driver's defaults: LOCAL_QUORUM, LOCAL_SERIAL, 30s for each page
// and no limit on the whole execution, 5000-row pages,
// one page prefetched, token-aware routing and safe retries. The last call
// for a setting wins. Start one with NewProfile, or derive one from a Profile
// with Profile.Builder: a zero ProfileBuilder has none of those defaults, and
// Validate rejects it with a cql.ValidationError. Setters change the builder
// they are called on, so to derive several profiles from one base, Clone the
// base for each:
//
//	base := config.NewProfile().WithConsistency(cql.ConsistencyLocalQuorum)
//	reads := base.Clone().WithPageSize(1000)
//	writes := base.Clone().WithIdempotent(true)
type ProfileBuilder struct {
	profile implSettings.Profile
	// started reports that NewProfile or ConfigBuilder made the builder.
	started bool
}

// NewProfile starts a profile from the driver's defaults, which
// ProfileBuilder lists, not from any session's: to change a few settings of
// the profile a session runs with, start from
// gocql.Session.DefaultProfile().Builder() or Config.DefaultProfile().Builder()
// instead. To change settings for some executions only, set the matching
// execopt.Options fields.
func NewProfile() *ProfileBuilder {
	return &ProfileBuilder{profile: *implSettings.DefaultConfig().DefaultProfile, started: true}
}

// Clone returns an independent copy of the builder: settings chosen on the
// copy do not reach p, and those chosen on p later do not reach the copy.
// Policies and the trace sampler stay shared. The clone of a nil or zero
// ProfileBuilder is a zero ProfileBuilder, which Validate rejects.
func (p *ProfileBuilder) Clone() *ProfileBuilder {
	if p == nil {
		return &ProfileBuilder{}
	}
	c := *p
	return &c
}

// Validate checks the profile as ConfigBuilder.WithDefaultProfile does when
// it takes the builder, so a package-level
// profile can be checked early, such as in a test. The
// cql.ValidationError of a setting names its setter in Field, such as
// "WithPageSize"; a nil or zero ProfileBuilder, or one derived from a
// Profile the driver did not return, fails with Field "Profile".
func (p *ProfileBuilder) Validate() error {
	_, err := p.engineProfile()
	return err
}

// engineProfile validates p, as Validate describes, and returns its
// profile.
func (p *ProfileBuilder) engineProfile() (implSettings.Profile, error) {
	if p == nil || !p.started {
		return implSettings.Profile{}, &cql.ValidationError{Field: "Profile", Err: errors.New("zero ProfileBuilder; start one with config.NewProfile")}
	}
	if err := p.profile.ValidateProfile(); err != nil {
		return implSettings.Profile{}, err
	}
	return p.profile, nil
}

// WithConsistency sets the consistency level. Default LOCAL_QUORUM.
func (p *ProfileBuilder) WithConsistency(c cql.Consistency) *ProfileBuilder {
	p.profile.Consistency = c
	return p
}

// WithSerialConsistency sets the serial consistency of conditional statements:
// SERIAL or LOCAL_SERIAL. Default LOCAL_SERIAL. Every request carries one:
// v1's option to send none is gone, since a conditional statement needs one
// and other statements ignore it.
func (p *ProfileBuilder) WithSerialConsistency(c cql.Consistency) *ProfileBuilder {
	p.profile.SerialConsistency = cql.Some(c)
	return p
}

// WithExecutionTimeout bounds one execution, including retries, every page Rows
// fetches and the time the caller spends on rows between pages, such as a
// slow loop body over All. A set execopt.Options.ExecutionTimeout replaces it for one
// execution, and the call's context can end the execution sooner. Zero
// leaves executions bounded only by their context and WithPageTimeout.
// Default none: a long scan is bounded per page, not as a whole.
func (p *ProfileBuilder) WithExecutionTimeout(d time.Duration) *ProfileBuilder {
	p.profile.ExecutionTimeout = d
	return p
}

// WithPageTimeout bounds fetching one page, retries included, so it also
// bounds a statement with one page, such as an Exec, One or batch. Time spent
// on rows between pages does not count. A set execopt.Options.PageTimeout
// replaces it for one execution; zero means no limit. Default 30s.
func (p *ProfileBuilder) WithPageTimeout(d time.Duration) *ProfileBuilder {
	p.profile.PageTimeout = d
	return p
}

// WithPageSize sets the rows per page, 1 to cql.Unpaged; cql.Unpaged requests
// the whole result in one response. Validate rejects any other value. Default
// 5000.
func (p *ProfileBuilder) WithPageSize(rows int) *ProfileBuilder {
	p.profile.InternalSetPageSize(rows)
	return p
}

// WithPrefetch chooses whether Rows request the next page as soon as a page
// arrives (true), so they hold at most two response pages, or only when the
// current one is consumed (false). Each, All, One, RunPage and streams never
// prefetch. Default true.
func (p *ProfileBuilder) WithPrefetch(on bool) *ProfileBuilder {
	p.profile.Prefetch = prefetchPages(on)
	return p
}

// WithRetry sets the retry policy. A nil policy restores the default;
// retry.NeverRetry{} disables retries. Default retry.Safe{MaxAttempts: 3}.
func (p *ProfileBuilder) WithRetry(policy retry.Policy) *ProfileBuilder {
	if policy == nil {
		policy = implSettings.InternalDefaultProfile().Retry
	}
	p.profile.Retry = policy
	return p
}

// WithRouting sets the routing policy. A nil policy restores the default:
// routing.NewPolicy(routing.Options{}), token-aware with shuffled replicas
// and leader-aware for strongly consistent tables, preferring the session's
// WithLocalDatacenter.
func (p *ProfileBuilder) WithRouting(policy routing.Policy) *ProfileBuilder {
	if policy == nil {
		p.profile.Routing = implSettings.DefaultRouting()
		return p
	}
	p.profile.Routing = implRouting.EngineOf(policy)
	return p
}

// WithIdempotent chooses whether every statement the profile runs is safe to
// run more than once, as cql.Statement.Idempotent marks one statement: with
// true, retry.Safe retries and speculation applies to all of them. With
// false, each statement's own Idempotent decides. execopt.Options.Idempotent
// overrides both for one execution. It is v1's ClusterConfig
// DefaultIdempotence. Default false.
func (p *ProfileBuilder) WithIdempotent(on bool) *ProfileBuilder {
	p.profile.Idempotent = on
	return p
}

// WithCQLTraceSampler sets a function the driver asks, once per request as
// it is admitted, whether to record a server-side CQL trace session of the
// request's attempts, so that a sample of production traffic can be traced
// without setting execopt.Options.CQLTrace on chosen calls. It receives the
// request's routing.Info: its keyspace, table, token, consistency and kind.
// A request whose options set CQLTrace is not asked: cql.Some(true) traces
// it and cql.Some(false) does not. The
// function is shared by every request of the profile and must be safe for
// concurrent use and fast: it runs on every request. Tracing writes to
// system_traces on the cluster, so sample sparingly, such as one request in
// a thousand. Default nil, which traces only what CQLTrace asks for.
//
//	var n atomic.Uint64
//	profile := session.DefaultProfile().Builder().
//		WithCQLTraceSampler(func(routing.Info) bool { return n.Add(1)%1000 == 0 })
func (p *ProfileBuilder) WithCQLTraceSampler(sample func(routing.Info) bool) *ProfileBuilder {
	p.profile.CQLTraceSampler = sample
	return p
}

// WithSpeculation sets the speculative execution policy; nil disables it.
// Default none. Only an idempotent execution of ordinary statements
// speculates; see retry.SpeculationPolicy.
func (p *ProfileBuilder) WithSpeculation(policy retry.SpeculationPolicy) *ProfileBuilder {
	p.profile.Speculation = policy
	return p
}
