// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package config

import (
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/scylladb/gocql/v2/auth"
	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/endpoint"
	"github.com/scylladb/gocql/v2/execopt"
	implRouting "github.com/scylladb/gocql/v2/internal/routing"
	implSettings "github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/observe"
	"github.com/scylladb/gocql/v2/routing"
)

// Config is a validated, immutable session configuration. Build one with
// New and Builder.Build; gocql.Connect rejects the zero Config with a
// cql.ValidationError.
//
// Build snapshots configuration values. Callbacks and provider objects remain
// shared and must support concurrent use. A Config can be reused for many sessions.
type Config struct {
	settings *implSettings.Config
}

// Builder assembles a Config. Settings that are not chosen keep the
// driver's behavior; when a setting is chosen again, the last call wins.
// Each setter changes b and returns b, so calls chain; it does not copy. To
// derive several configurations from one base, Clone it first, or every
// derived one changes the base and the others:
//
//	base := config.New(config.ScyllaV4, "10.0.0.1").WithKeyspace("app")
//	a, err := base.Clone().WithKeyspace("tenant_a").Build()
//	b, err := base.Clone().WithKeyspace("tenant_b").Build()
//
// Setters only store values; Build validates the final configuration, and a
// cql.ValidationError it returns names the setter to fix in its Field.
// A zero duration or size follows one rule. A bound the driver always
// applies treats zero as its default: the connect and DNS timeouts, the
// heartbeat timeout, Metadata.Timeout and SchemaChange's Timeout and Poll.
// An optional feature that is off by default treats zero as off: the read
// and write stall timeouts and error statement text. A feature that is on by
// default takes a cql.Option, which keeps its default while unset, and a set
// zero turns it off: Metadata.Refresh, Metadata.ServerTimeout,
// Heartbeat.Interval, the execution defaults' timeouts, WithLogRateLimit and
// WithPreparedCacheSize. So a value left unset in a flag, an environment
// variable or a file can be passed as is. Build rejects a negative duration.
//
// A set zero is written with the value's type spelled out, because a bare
// cql.Some(0) is an Option[int]: cql.Some[time.Duration](0) for a duration,
// as in WithHeartbeat(config.Heartbeat{Interval: cql.Some[time.Duration](0)})
// to send no heartbeats, and cql.Some(0) for an int, as in
// WithPreparedCacheSize(cql.Some(0)) to cache no prepared statements.
// A nil provider, policy or generator restores the driver's default.
// The timeouts set here bound connections, lookups and metadata requests; a
// request's own time limits are execution defaults, the ExecutionTimeout and
// PageTimeout of the execopt.Options WithDefaults sets.
// A Builder is not safe for concurrent use. Start one with New: Build
// rejects a zero Builder with a cql.ValidationError.
type Builder struct {
	defaults        execopt.Options
	pool            Pool
	startup         Startup
	tls             TLS
	routes          []ClientRoute
	socket          Socket
	metadata        Metadata
	settings        implSettings.Config
	schemaChange    SchemaChange
	discoveryChosen bool
	// idempotent is the session's default idempotence,
	// WithDefaultIdempotence.
	idempotent bool
	portChosen bool
	dialect    Dialect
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
func New(dialect Dialect, contactPoints ...string) *Builder {
	return &Builder{settings: implSettings.DefaultConfig(contactPoints...), dialect: dialect, started: true}
}

// Clone returns an independent copy of the builder, so a shared base can be
// specialized without changing it: settings chosen on the copy do not reach
// b, and those chosen on b later do not reach the copy. Providers, policies
// and callbacks stay shared, as in a Config. The clone of a zero
// Builder is zero too, and Build rejects it.
func (b *Builder) Clone() *Builder {
	c := *b
	c.settings = b.settings.Snapshot()
	c.defaults.CustomPayload = slices.Clone(b.defaults.CustomPayload)
	c.metadata.Keyspaces = slices.Clone(b.metadata.Keyspaces)
	c.metadata.IgnoreEvents = slices.Clone(b.metadata.IgnoreEvents)
	c.routes = slices.Clone(b.routes)
	return &c
}

// Build validates the final settings and returns the Config or the first
// validation error, a cql.ValidationError whose Field names the setter. A
// setting the dialect does not support wraps a cqlerr.UnsupportedSettingError
// in it. Later calls on the builder do not affect
// the returned Config.
func (b *Builder) Build() (Config, error) {
	if !b.started {
		return Config{}, &cql.ValidationError{Field: "config", Err: errors.New("zero Builder; start one with config.New")}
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
	profile, err := defaultsProfile(b.defaults)
	if err != nil {
		return Config{}, err
	}
	profile.Idempotent = b.idempotent
	if err := localityConflict(&settings, &profile); err != nil {
		return Config{}, err
	}
	settings.DefaultProfile = &profile
	settings.ClientRoutes = clientRoutesOptions(b.routes)
	if path, _ := implSettings.InternalUnixSocketPath(settings.ContactPoints); path != "" {
		if !b.discoveryChosen {
			settings.Metadata.InitialDiscovery = false
		}
	}
	if err := validatePlugins(&settings, b.tls.Source); err != nil {
		return Config{}, err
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
	if ks := settings.Keyspace; ks != "" && len(settings.Metadata.Keyspaces) > 0 && !slices.Contains(settings.Metadata.Keyspaces, ks) {
		// The session keyspace's schema and replication are loaded too,
		// so its tables route to their replicas.
		settings.Metadata.Keyspaces = append(settings.Metadata.Keyspaces, ks)
	}
	if err := settings.ProbeReconnect(); err != nil {
		return Config{}, err
	}
	resolved := settings.Snapshot()
	return Config{settings: &resolved}, nil
}

// localityConflict returns the cql.ValidationError, Field
// "WithDefaults.RoutingPolicy", of a default routing policy whose own
// routing.Options.Datacenter or Rack, as a routing.NewPolicy given as is or
// wrapped names them, differs from the session's WithLocalDatacenter or
// WithLocalRack: the session would open its pools in one datacenter and
// route per-call policies to another.
func localityConflict(settings *implSettings.Config, profile *implSettings.Profile) error {
	dc, rack := implRouting.PolicyLocality(profile.Routing)
	if dc != "" && settings.LocalDatacenter != "" && dc != settings.LocalDatacenter {
		return &cql.ValidationError{Field: "WithDefaults.RoutingPolicy", Err: fmt.Errorf("the policy's Options.Datacenter %q differs from WithLocalDatacenter %q; set the local datacenter in one place", dc, settings.LocalDatacenter)}
	}
	if rack != "" && settings.LocalRack != "" && rack != settings.LocalRack {
		return &cql.ValidationError{Field: "WithDefaults.RoutingPolicy", Err: fmt.Errorf("the policy's Options.Rack %q differs from WithLocalRack %q; set the local rack in one place", rack, settings.LocalRack)}
	}
	return nil
}

// validatePlugins calls Validate on each plugged-in value that implements
// cql.Validator, once, and returns its error as a cql.ValidationError whose
// Field names the setter, unless it is one already.
func validatePlugins(settings *implSettings.Config, tlsSource endpoint.TLSSource) error {
	for _, plugin := range []struct {
		value  any
		setter string
	}{
		{settings.Auth, "WithAuth"},
		{settings.AddressTranslator, "WithAddressTranslator"},
		{settings.Dialer, "WithDialer"},
		{settings.DNSResolver, "WithResolver"},
		{settings.Reconnect, "WithReconnect"},
		{settings.ConnectRetry, "WithConnectRetry"},
		{settings.Conviction, "WithConviction"},
		{tlsSource, "WithTLS"},
	} {
		if b, ok := plugin.value.(*endpoint.Backoff); ok && b == nil {
			// Its value-receiver Validate and Delay would panic.
			return &cql.ValidationError{Field: plugin.setter, Err: errors.New("a nil *endpoint.Backoff; pass endpoint.Backoff{} or nil")}
		}
		v, ok := plugin.value.(cql.Validator)
		if !ok {
			continue
		}
		if err := v.Validate(); err != nil {
			if _, ok := errors.AsType[*cql.ValidationError](err); !ok {
				err = &cql.ValidationError{Field: plugin.setter, Err: err}
			}
			return err
		}
	}
	return nil
}

// WithPort sets the CQL port of contact points that name none and of
// discovered nodes whose metadata reports no native port, as ScyllaDB's
// system.peers does not. Without WithPort, the port is the one every TCP
// contact point names, when they all name the same one, and 9042 otherwise;
// Config.String shows the port in effect. With WithPort, contact points that
// all name one other port would have the driver dial the nodes it discovers
// on the wrong port, so Build rejects them unless WithDiscovery(false) or
// WithClientRoutes is set; name no port in them, or set WithPort to theirs.
// WithPort(0) clears the chosen port: Build infers it again from the contact
// points, as without WithPort. Default 0, inferred.
func (b *Builder) WithPort(port uint16) *Builder {
	if port == 0 {
		b.settings.Port = 9042 // the default, which Build replaces by the contact points' common port
	} else {
		b.settings.Port = port
	}
	b.portChosen = port != 0
	return b
}

// WithContactPoints replaces all contact points, using the same address syntax
// as New. Build requires at least one and rejects one it cannot parse, such
// as a port that is not a number from 1 to 65535.
func (b *Builder) WithContactPoints(contactPoints ...string) *Builder {
	b.settings.ContactPoints = append([]string(nil), contactPoints...)
	b.settings.ContactPointsSetter = "WithContactPoints"
	return b
}

// WithKeyspace sets the keyspace every connection uses. The name is exact
// and case-sensitive, as stored in system_schema: the driver sends it quoted,
// USE "<name>", so a keyspace created as MyApp without quotes, which the
// server stores as myapp, is "myapp"; metadata.Name converts a CQL
// identifier. Build rejects a name no keyspace has, anything but ASCII
// letters, digits and underscores, such as "My App" or a quoted identifier,
// as it does in Metadata.Keyspaces, with a cql.ValidationError whose Field is
// "WithKeyspace". When WithMetadata limits the schema to Metadata.Keyspaces,
// Build adds this keyspace to them. Default none.
func (b *Builder) WithKeyspace(name string) *Builder {
	b.settings.Keyspace = name
	return b
}

// WithAuth sets the authenticator. Build calls its Validate once when it
// implements cql.Validator, as auth.Password does. Without it, a server that
// asks a connection to authenticate fails it with an error wrapping
// auth.ErrNoProvider, which WithConnectRetry does not retry. Default none.
func (b *Builder) WithAuth(provider auth.Provider) *Builder {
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
func (b *Builder) WithTLS(tls TLS) *Builder {
	if tls.Config != nil {
		tls.Config = implSettings.InternalCloneV2TLSConfig(tls.Config)
	}
	b.tls = tls
	return b
}

// WithCompression sets the frame compression every connection asks for in
// STARTUP: LZ4Compression or SnappyCompression, which ScyllaV4 and
// CassandraV4 both support. CassandraV5's protocol v5 compresses with LZ4
// only, so Build rejects SnappyCompression there with a cql.ValidationError
// wrapping a cqlerr.UnsupportedSettingError. Default NoCompression.
func (b *Builder) WithCompression(compression Compression) *Builder {
	b.settings.Compression = uint8(compression)
	return b
}

// WithLimits caps what the session accepts from servers and keeps for paging.
// A zero field keeps the driver's default for that limit; Build rejects a
// negative one, or one above its maximum. Each call replaces the complete
// limits setting. Default the zero Limits.
func (b *Builder) WithLimits(limits Limits) *Builder {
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
// endpoint.DefaultDialer. Build calls its Validate once when it implements
// cql.Validator, and fails with a cql.ValidationError whose Field is
// "WithDialer".
//
// The other connection settings still apply to a custom dialer. The dial
// context carries the WithConnectTimeout deadline. The source address chosen
// by Socket.LocalAddress, or the source port a shard-aware port dial picks
// to reach a shard, is in endpoint.DialTarget.LocalAddress, and a connection
// from another source is rejected. A dialer that cannot honor it, such as a
// SOCKS, SSH or other tunnel, makes shard-aware port dials fail: the first
// such failure logs a warning once, and the session stops dialing
// shard-aware ports and uses the CQL port. To skip them from the start, set
// WithPool(config.PerShard{ShardAwarePort: cql.Some(false)}). The other WithSocket options are set on the returned TCP
// connection afterwards; a wrapper that hides the control of an option that
// is set fails the connection with a cqlerr.UnsupportedSettingError. A custom dialer may wrap
// endpoint.DefaultDialer.
func (b *Builder) WithDialer(dialer endpoint.Dialer) *Builder {
	b.settings.Dialer = dialer
	return b
}

// WithResolver resolves every host name the driver dials: contact point and
// client route host names, and the DNS names an address translator returns
// in an endpoint.Address. Each lookup is bounded by the DNS timeout through
// its context, which the resolver must honour. Build calls its Validate once
// when it implements cql.Validator, and fails with a cql.ValidationError
// whose Field is "WithResolver". Default net.DefaultResolver.
func (b *Builder) WithResolver(resolver endpoint.Resolver) *Builder {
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
func (b *Builder) WithSocket(socket Socket) *Builder {
	b.socket = socket
	return b
}

// WithConnectTimeout bounds opening one connection. Zero is the default.
// Default 5s.
func (b *Builder) WithConnectTimeout(d time.Duration) *Builder {
	if d == 0 {
		d = implSettings.DefaultConfig().ConnectTimeout
	}
	b.settings.ConnectTimeout = d
	return b
}

// WithDNSTimeout bounds one name lookup. Zero is the default. Default 5s.
func (b *Builder) WithDNSTimeout(d time.Duration) *Builder {
	if d == 0 {
		d = implSettings.DefaultConfig().DNSTimeout
	}
	b.settings.DNSTimeout = d
	return b
}

// WithReadStallTimeout drops a connection that delivers no bytes for d, so
// the requests waiting on a node that stopped answering fail and can retry
// elsewhere. It bounds a stalled socket, not a request: a request's time
// limit is the PageTimeout and ExecutionTimeout of the execution defaults
// (WithDefaults) and of its execopt.Options.
// Default none.
func (b *Builder) WithReadStallTimeout(d time.Duration) *Builder {
	b.settings.ReadTimeout = d
	return b
}

// WithWriteStallTimeout drops a connection that accepts no bytes for d. It
// bounds a stalled socket, not a request: a request's time limit is the
// PageTimeout and ExecutionTimeout of the execution defaults (WithDefaults)
// and of its execopt.Options. Default none.
func (b *Builder) WithWriteStallTimeout(d time.Duration) *Builder {
	b.settings.WriteTimeout = d
	return b
}

// WithHeartbeat sets the heartbeats that check idle connections, as
// Heartbeat describes. Each call replaces the whole setting, and the zero
// Heartbeat is the default: an OPTIONS request every 30s, answered within
// 30s. A set zero Interval, cql.Some[time.Duration](0), turns heartbeats off.
func (b *Builder) WithHeartbeat(h Heartbeat) *Builder {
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
func (b *Builder) WithPool(pool Pool) *Builder {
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
func (b *Builder) WithDiscovery(on bool) *Builder {
	b.discoveryChosen = true
	b.settings.Metadata.InitialDiscovery = on
	return b
}

// WithLocalDatacenter sets the session's local datacenter. Every built-in
// routing policy whose routing.Options name no datacenter of their own, the
// session's default and any an execution sets alike, prefers replicas there
// and, unless routing.RemoteOptions.Fallback lets a request fall back,
// routes only there. Connect fails when the cluster has no eligible host in
// dc.
//
// Set the session's locality here rather than in the default policy's
// routing.Options. A default policy (WithDefaults) whose own
// routing.Options.Datacenter, as a routing.NewPolicy given as is or wrapped
// in routing.Forward, FilterHosts, Prefer or as Concat's first policy names
// it, differs from dc fails Build with a cql.ValidationError whose Field is
// "WithDefaults.RoutingPolicy"; without WithLocalDatacenter, that datacenter, and
// its Options.Rack unless WithLocalRack is set, becomes the session's
// locality, which per-call policies and metadata.Snapshot.Locality see.
//
// Without either, whatever the shape of the default routing policy, Connect
// infers the local datacenter: the one all the contact points it
// discovered are in, or the cluster's only one, and logs it at Info. On a
// cluster whose nodes the host filter accepts span several datacenters, with
// contact points in more than one, Connect fails with a cql.ValidationError
// whose Field is "WithLocalDatacenter" and whose message lists the
// datacenters, since the default LOCAL_QUORUM consistency would be local to
// whichever coordinator served a request. Build rejects a name with
// surrounding whitespace, which no datacenter has, with a
// cql.ValidationError whose Field is "WithLocalDatacenter". Default none:
// inferred.
func (b *Builder) WithLocalDatacenter(dc string) *Builder {
	b.settings.LocalDatacenter = dc
	return b
}

// WithLocalRack sets the session's local rack within the local datacenter,
// which the same built-in policies prefer within it. Without
// WithLocalDatacenter, the rack is in the datacenter Connect infers. Connect
// fails with a cql.ValidationError whose Field is "WithLocalRack" when the
// local datacenter has no eligible host in rack, or when there is no local
// datacenter. Build rejects a name with surrounding whitespace, as
// WithLocalDatacenter does. A default policy whose own routing.Options.Rack
// differs from rack fails Build with a cql.ValidationError whose Field is
// "WithDefaults.RoutingPolicy", as WithLocalDatacenter describes. Default none:
// every rack of the local datacenter is local.
func (b *Builder) WithLocalRack(rack string) *Builder {
	b.settings.LocalRack = rack
	return b
}

// WithHostFilter skips nodes for which keep returns false. To connect to
// one node only, by its host ID as Session.Metadata reports it, keep that
// node; the contact points still serve discovery:
//
//	b.WithHostFilter(func(host metadata.HostSnapshot) bool { return host.HostID == id })
//
// keep sees a node's identity and locality, as its HostSnapshot fields
// Address, AddrPort, RPCAddress, BroadcastAddress, HostID, Datacenter, Rack,
// ReleaseVersion and Shards report them. Its state is not meaningful there:
// Enabled is always true, Connected always false, and Up whatever it was
// when the driver last saw the node.
//
// A node the filter rejects gets no connection at all: not for requests,
// not for the control connection, and not for schema agreement, and no
// routing policy's Validate counts it as eligible. To keep the session
// connected to a node but leave it out of the routes and pools of one
// policy, wrap that policy in routing.FilterHosts instead; the control
// connection, discovery and other policies, such as an
// execopt.Options.RoutingPolicy, still use the node.
//
// Default all nodes.
func (b *Builder) WithHostFilter(keep func(metadata.HostSnapshot) bool) *Builder {
	b.settings.HostFilter = keep
	return b
}

// WithAddressTranslator rewrites node addresses before dialing. Each dial
// asks it for the one endpoint it opens, with the node's endpoint.Peer and the
// endpoint's endpoint.PortKind; see endpoint.Translator for errors. Build
// rejects it together with WithClientRoutes, which translates addresses
// itself, and calls its Validate once when it implements cql.Validator, as
// endpoint.MapTranslator and MapAddrPortTranslator do, failing with a
// cql.ValidationError whose Field is "WithAddressTranslator". Default
// identity.
func (b *Builder) WithAddressTranslator(translator endpoint.Translator) *Builder {
	b.settings.AddressTranslator = translator
	return b
}

// WithClientRoutes connects through ScyllaDB client routes, one per client
// connection, in order. Each call replaces the complete client routes
// setting; no routes removes them. Build rejects an empty or repeated
// connection ID, and client routes together with WithAddressTranslator. Only
// ScyllaDB has client routes: Build with a Cassandra dialect fails with a
// cql.ValidationError wrapping a cqlerr.UnsupportedSettingError. Default
// none.
func (b *Builder) WithClientRoutes(routes ...ClientRoute) *Builder {
	b.routes = append([]ClientRoute(nil), routes...)
	return b
}

// WithReconnect sets the delay between attempts to reopen a node's
// connections; see endpoint.ReconnectPolicy for how the driver calls it.
// The policy is asked with endpoint.ReconnectHost, the node and the
// failure that led to the attempt. Build asks it once for attempt 1 and
// rejects a negative delay, and calls the policy's Validate once when it
// implements cql.Validator. A nil policy restores the default; a nil
// *endpoint.Backoff fails Build with a cql.ValidationError, as for
// WithConnectRetry. endpoint.ReconnectFunc adapts a function; to never
// reconnect, pass one that declines:
//
//	endpoint.ReconnectFunc(func(endpoint.Reconnect) (time.Duration, bool) { return 0, false })
//
// Default endpoint.Backoff{}: jittered backoff from 1s to 32s, without an
// attempt limit.
func (b *Builder) WithReconnect(policy endpoint.ReconnectPolicy) *Builder {
	if policy == nil {
		policy = implSettings.DefaultReconnect()
	}
	b.settings.Reconnect = policy
	return b
}

// WithConnectRetry retries opening the session's first connection, the
// control connection gocql.Connect opens to a contact point, when every
// contact point failed: after the nth failed round, Connect waits the delay
// policy.Delay returns for endpoint.Reconnect{Attempt: n, Err: the round's
// error, Source: endpoint.ReconnectConnect} and tries again, until Delay
// declines or Connect's context ends; a policy can give up on an error it
// knows will not pass, such as a host name that does not exist. The first
// retry waits the answer Build got, with no Err. Each round resolves the contact points again, so a host name that
// did not resolve, or now resolves to other addresses, is looked up afresh,
// and a round where none resolves is retried like one where none answers.
// A failure no retry can fix ends Connect at once: rejected
// credentials, an authenticator class auth.Password does not allow, or a
// server that asks for authentication without WithAuth
// (cqlerr.KindUnauthorized), an invalid request or protocol
// violation (cqlerr.KindInvalid, cqlerr.KindProtocol), a closed session
// (cqlerr.KindClosed), a canceled or expired context (cqlerr.KindCanceled),
// including an auth.Provider's own context.DeadlineExceeded, and a
// cqlerr.ServerMismatchError. Build asks the policy once for attempt 1, as
// for WithReconnect, and rejects a negative delay with a cql.ValidationError
// whose Field is "WithConnectRetry"; Connect's first retry waits that answer.
// A negative delay later gives up, as false does. A nil *endpoint.Backoff
// fails Build with a cql.ValidationError. nil, the default, tries once;
// WithReconnect, which reopens the connections of a session that is running,
// does not apply to Connect.
//
// Bound the retries with an attempt limit or a Connect deadline:
//
//	b.WithConnectRetry(endpoint.Backoff{Max: 10 * time.Second, MaxAttempts: 10})
//
// The zero endpoint.Backoff has no attempt limit, so with
// context.Background a cluster that never answers keeps Connect waiting
// forever.
func (b *Builder) WithConnectRetry(policy endpoint.ReconnectPolicy) *Builder {
	b.settings.ConnectRetry = policy
	return b
}

// WithConviction decides when connection errors mark a node down. A nil
// policy restores the default, endpoint.SimpleConvictionPolicy: a node is
// down once opening its connections leaves it with none, or the control
// connection fails to dial it. Build calls its Validate once when it
// implements cql.Validator, and fails with a cql.ValidationError whose Field
// is "WithConviction".
func (b *Builder) WithConviction(policy endpoint.ConvictionPolicy) *Builder {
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
func (b *Builder) WithMetadata(metadata Metadata) *Builder {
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
func (b *Builder) WithSchemaChange(change SchemaChange) *Builder {
	b.schemaChange = change
	return b
}

// WithPartitioner sets the token partitioner for the partitioner class name,
// next to the built-in Murmur3 and CDC partitioners; a built-in name is
// replaced. The name is a class name as the server reports it, in
// system.local's partitioner column and in a table's partitioner option,
// such as "com.example.CustomPartitioner"; a class whose full name is not
// registered also matches the last dot-separated segment of its name, so
// "CustomPartitioner" serves it too. A table's partitioner class picks the
// partitioner, so one that no table names, such as the CDC partitioner on
// Cassandra, is never used.
// Build rejects an empty name or a nil partitioner. Default the built-in
// partitioners only.
func (b *Builder) WithPartitioner(name string, partitioner routing.TokenPartitioner) *Builder {
	if b.settings.Partitioners == nil {
		b.settings.Partitioners = make(map[string]routing.TokenPartitioner)
	}
	b.settings.Partitioners[name] = partitioner
	return b
}

// WithPreparedCacheSize keeps up to n prepared statements, so preparing the
// same CQL again reuses the cached statement. Unset n keeps the default, and
// a set zero, cql.Some(0), turns the cache off: every Session.Prepare
// prepares anew. Build rejects a negative n. Default 1000. n is a cql.Option
// so that a value left unset, in a flag or a configuration file, can be passed
// as it is and keep the default: a plain zero would turn the cache off.
func (b *Builder) WithPreparedCacheSize(n cql.Option[int]) *Builder {
	b.settings.PreparedCacheSize = n.Or(implSettings.DefaultConfig().PreparedCacheSize)
	return b
}

// WithTimestampGenerator supplies client timestamps: the driver calls next
// once per stamped request and sends the time it returns, truncated to the
// microsecond, as CQL's write timestamps are. A call that returns the zero
// time.Time sends no client timestamp for that request, so the server
// assigns one; ServerTimestamps is the generator that always does. Return
// strictly increasing times when two writes of one session to a cell must
// keep their order. A nil next restores the default: the driver stamps each
// request with the time it was admitted, strictly increasing per session.
// Only ordinary statements, and batches of them, are stamped: a conditional
// one, declared or inferred (cql.UnknownStatement), and a counter write take
// no generated timestamp. A statement that names its own timestamp with
// USING TIMESTAMP keeps it.
func (b *Builder) WithTimestampGenerator(next func() time.Time) *Builder {
	if next == nil {
		b.settings.Timestamps = implSettings.DriverTimestamps()
		return b
	}
	b.settings.Timestamps = implSettings.GeneratedTimestamps(func() (int64, bool) {
		t := next()
		if t.IsZero() {
			return 0, false
		}
		return t.UnixMicro(), true
	})
	return b
}

// ServerTimestamps returns the zero time.Time on every call, so, passed to
// Builder.WithTimestampGenerator, it sends no client timestamp and the
// server assigns each write's timestamp when it applies it.
func ServerTimestamps() time.Time { return time.Time{} }

// WithStartup sets what each connection reports in STARTUP: the
// application's name and version, a client ID and the CQL version; see
// Startup. Each call replaces the whole setting, and the zero Startup
// restores the defaults: no application or client ID, CQL "3.0.0". Build
// rejects an application version without a name, with a cql.ValidationError
// whose Field is "WithStartup".
func (b *Builder) WithStartup(startup Startup) *Builder {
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
// The handler writes to l's writer itself, so l's prefix and flags do not
// apply: each line carries the handler's own time, level and key=value
// attributes.
//
// Records at Info and above are rate-limited per message and host (see
// WithLogRateLimit); handler panics are contained.
func (b *Builder) WithLogger(logger *slog.Logger) *Builder {
	b.settings.Logger = logger
	return b
}

// WithLogRateLimit collapses log records of Info and above that repeat the
// same level, message and host within window into the first one; the next
// one after the window carries a suppressed count of those dropped. Debug
// records are never limited. Unset window keeps the default, and a set zero,
// cql.Some[time.Duration](0), turns the limit off, so every record reaches the logger; Build
// rejects a negative window. Default 10s. window is a cql.Option so that a
// value left unset, in a flag or a configuration file, can be passed as it is
// and keep the default: a plain zero would turn the limit off.
func (b *Builder) WithLogRateLimit(window cql.Option[time.Duration]) *Builder {
	b.settings.LogRateLimit = window.Or(implSettings.DefaultConfig().LogRateLimit)
	return b
}

// WithHooks installs hooks that observe every request, attempt, retry
// and PREPARE of the session. Each call replaces the hooks an earlier one
// installed; to install several, combine them with observe.Join. An
// execution's execopt.Options.Hooks runs with them, the PREPAREs its
// request sends included. The zero Hooks observes nothing. Default none.
func (b *Builder) WithHooks(hooks observe.Hooks) *Builder {
	b.settings.Hooks = hooks
	return b
}

// WithConfigReport chooses whether the driver configuration is sent to the
// server, as JSON in the DRIVER_CONFIG STARTUP option of the control
// connection, following docs/driver-config-schema.json. The report carries no
// credentials, TLS material, addresses or host names, and its version field
// changes only on an incompatible change. Default true.
func (b *Builder) WithConfigReport(on bool) *Builder {
	b.settings.ReportConfiguration = on
	return b
}

// WithErrorStatementText makes request errors carry the statement they ran:
// cqlerr.ExecutionError's Statement, and its message. A batch is described
// by its first statement, with its statement count, which BatchSize holds
// whatever this setting says; a prepared statement by the CQL text it was
// prepared from. Text longer than
// maxBytes is cut at a character boundary to at most maxBytes bytes and "..."
// is appended. Bound values are never included, but literals written into the
// CQL text are, which is why it is off by default: error messages end up in
// logs and reports that may not be cleared for application data. Zero turns
// it off; a few hundred bytes identify most statements. Default 0.
func (b *Builder) WithErrorStatementText(maxBytes int) *Builder {
	b.settings.ErrorStatementBytes = maxBytes
	return b
}

// String lists the effective settings. It always prints the connection,
// pool and execution settings; the socket options, the rest of Metadata,
// SchemaChange, Limits, Startup, the log rate limit, error statement text,
// the configuration report, a custom timestamp generator and hooks only when
// they differ from the defaults. Credentials, TLS material and the startup
// client ID are not printed, and a custom dialer, resolver, reconnect
// policy or default retry, speculation or routing policy is named by its
// type only: "retry=retry.Safe", "speculation=none" when there is none and
// "routing=built-in" for the driver's own, as routing.NewPolicy builds.
func (c Config) String() string {
	if c.settings == nil {
		return "config.Config{}"
	}
	s := c.settings
	var w strings.Builder
	fmt.Fprintf(&w, "dialect=%v contact points=%v port=%d keyspace=%q compression=%v", c.Dialect(), s.ContactPoints, s.Port, s.Keyspace, Compression(s.Compression))
	fmt.Fprintf(&w, " local datacenter=%q local rack=%q", s.LocalDatacenter, s.LocalRack)
	fmt.Fprintf(&w, " tls=%t tls port=%d tls fallback=%t auth=%t", s.TLS != nil, s.TLSPort, s.TLSFallback, s.Auth != nil)
	fmt.Fprintf(&w, " address translator=%t client routes=%d", s.AddressTranslator != nil, clientRouteCount(s.ClientRoutes))
	fmt.Fprintf(&w, " connect timeout=%v dns timeout=%v read stall timeout=%s write stall timeout=%s", s.ConnectTimeout, s.DNSTimeout, durationOr(s.ReadTimeout, "none"), durationOr(s.WriteTimeout, "none"))
	if s.KeepaliveInterval > 0 {
		fmt.Fprintf(&w, " heartbeat=%v/%v", s.KeepaliveInterval, s.KeepaliveTimeout)
	} else {
		fmt.Fprintf(&w, " heartbeat=off")
	}
	fmt.Fprintf(&w, " metadata timeout=%v", s.Metadata.RequestTimeout)
	fmt.Fprintf(&w, " connect retry=%s reconnect=%s", describeReconnect(s.ConnectRetry), describeReconnect(s.Reconnect))
	fmt.Fprintf(&w, " dialer=%s resolver=%s host filter=%t", describeHook(s.Dialer, endpoint.DefaultDialer{}), describeHook(s.DNSResolver, nil), s.HostFilter != nil)
	if socket := describeSocket(s); socket != "" {
		fmt.Fprintf(&w, " socket=%s", socket)
	}
	if p := s.Pool; p.ConnectionsPerHost > 0 {
		fmt.Fprintf(&w, " pool=PerHost{Connections:%d}", p.ConnectionsPerHost)
	} else if s.Server != implSettings.ServerScylla {
		fmt.Fprintf(&w, " pool=PerShard{Connections:%d MaxExcess:%d ShardAwarePort:n/a}", p.ConnectionsPerShard, p.MaxExcessPerShard)
	} else {
		sa := p.AdvancedShardAwareness
		fmt.Fprintf(&w, " pool=PerShard{Connections:%d MaxExcess:%d SourcePorts:%d-%d ShardAwarePort:%t}", p.ConnectionsPerShard, p.MaxExcessPerShard, sa.SourcePortStart, sa.SourcePortEnd, sa.Enabled)
	}
	preparedCache := "off"
	if s.PreparedCacheSize > 0 {
		preparedCache = strconv.Itoa(s.PreparedCacheSize)
	}
	fmt.Fprintf(&w, " discovery=%t metadata=%v prepared cache=%s", s.Metadata.InitialDiscovery, s.Metadata.Mode, preparedCache)
	if p := s.DefaultProfile; p != nil {
		fmt.Fprintf(&w, " consistency=%v page timeout=%s execution timeout=%s attempt timeout=%s page size=%d default idempotence=%t", p.Consistency, durationOr(p.PageTimeout, "none"), durationOr(p.ExecutionTimeout, "none"), durationOr(p.AttemptTimeout, "none"), p.PageSize, p.Idempotent)
		speculation := "none"
		if p.Speculation != nil {
			speculation = describeHook(p.Speculation, nil)
		}
		routingPolicy := describeHook(p.Routing, nil)
		if p.Routing != nil {
			if _, ok := p.Routing.(*implRouting.InternalRoutingPolicy); ok {
				routingPolicy = "built-in"
			}
		}
		fmt.Fprintf(&w, " retry=%s speculation=%s routing=%s", describeHook(p.Retry, nil), speculation, routingPolicy)
	}
	w.WriteString(describeOptions(s))
	return w.String()
}

// describeReconnect prints a reconnect policy without calling its methods:
// "none" for nil, an endpoint.Backoff with the delays it waits, its zero
// fields filled with their defaults, such as Backoff{Min:1s Max:32s jitter},
// or else its type.
func describeReconnect(p endpoint.ReconnectPolicy) string {
	switch p := p.(type) {
	case nil:
		return "none"
	case endpoint.Backoff:
		lo, hi := p.Min, p.Max
		if lo == 0 {
			lo = implSettings.DefaultReconnectBase
		}
		if hi == 0 {
			hi = implSettings.DefaultReconnectMax
		}
		out := fmt.Sprintf("Backoff{Min:%v Max:%v", lo, max(lo, hi))
		if p.MaxAttempts > 0 {
			out += fmt.Sprintf(" MaxAttempts:%d", p.MaxAttempts)
		}
		if p.NoJitter {
			return out + " no jitter}"
		}
		return out + " jitter}"
	}
	return fmt.Sprintf("%T", p)
}

// durationOr prints d, or zero when d is zero, for a setting whose zero
// means none or off.
func durationOr(d time.Duration, zero string) string {
	if d == 0 {
		return zero
	}
	return d.String()
}

// describeHook prints a hook as "default" when it is nil or def, or else as
// its type, so a hook's own String cannot print what it holds.
func describeHook(hook, def any) string {
	if hook == nil || (def != nil && hook == def) {
		return "default"
	}
	return fmt.Sprintf("%T", hook)
}

// describeSocket prints the socket options WithSocket set, as a Socket
// literal, or "" when it set none.
func describeSocket(s *implSettings.Config) string {
	var fields []string
	if s.LocalAddress.IsValid() {
		fields = append(fields, "LocalAddress:"+s.LocalAddress.String())
	}
	if s.ChosenSocketOptions&implSettings.SocketNoDelay != 0 {
		fields = append(fields, fmt.Sprintf("Nagle:%t", !s.NoDelay))
	}
	if s.ChosenSocketOptions&implSettings.SocketKeepalive != 0 {
		fields = append(fields, "Keepalive:"+s.SocketKeepalive.String())
	}
	if s.Linger.Set && s.Linger.Value > 0 {
		fields = append(fields, fmt.Sprintf("Linger:%v", s.Linger.Value))
	} else if s.Linger.Set {
		fields = append(fields, "ResetOnClose:true")
	}
	if s.ReceiveBuffer != 0 {
		fields = append(fields, fmt.Sprintf("ReceiveBuffer:%d", s.ReceiveBuffer))
	}
	if s.SendBuffer != 0 {
		fields = append(fields, fmt.Sprintf("SendBuffer:%d", s.SendBuffer))
	}
	if len(fields) == 0 {
		return ""
	}
	return "Socket{" + strings.Join(fields, " ") + "}"
}

// Dialect returns the dialect the Config was built for, the one passed to
// New, or the zero Dialect for the zero Config. Session.Dialect reports the
// same for the session the Config opened.
func (c Config) Dialect() Dialect {
	if c.settings == nil {
		return 0
	}
	return Dialect(implSettings.DialectOf(c.settings.Server, c.settings.Protocol))
}

// Keyspace returns the session keyspace the Config was built with
// (Builder.WithKeyspace), or "" when none was set and for the zero
// Config. Session.Keyspace reports the same for the session the Config
// opened.
func (c Config) Keyspace() string {
	if c.settings == nil {
		return ""
	}
	return c.settings.Keyspace
}

// resolved returns the settings to connect with, or an error for the zero
// Config.
func (c Config) resolved() (implSettings.Config, error) {
	if c.settings == nil {
		return implSettings.Config{}, &cql.ValidationError{Field: "Config", Err: errors.New("zero Config; build one with config.New")}
	}
	return *c.settings, nil
}
