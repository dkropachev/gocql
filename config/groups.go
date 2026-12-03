// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package config

import (
	"crypto/tls"
	"errors"
	"fmt"
	"math"
	"net/netip"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/endpoint"
	"github.com/scylladb/gocql/v2/event"
	implSettings "github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/metadata"
)

// TLS is how a session encrypts its connections, as Builder.WithTLS
// sets. Set exactly one of Config and Source to turn TLS on; the zero TLS
// turns it off, and Build rejects a TLS that sets other fields without
// either, or both.
type TLS struct {
	// Config encrypts every connection with a copy of it, taken when
	// WithTLS is called. Unless it skips verification or names a server,
	// each connection verifies the node's IP address; Identity changes the
	// names per node.
	Config *tls.Config
	// Source encrypts every connection with the configuration it returns
	// when the connection is dialed, for one that changes while the session
	// runs: NewTLSFileSource or your own endpoint.TLSSource. Build validates
	// the configuration it returns at that time. Verification is as for
	// Config.
	Source endpoint.TLSSource
	// Identity, when set, chooses each TLS connection's identity: the SNI
	// it sends, the name the node's certificate must match, a chain-only
	// check, and a check of its own. The driver calls it once per dial, with
	// the target being dialed, on the dialing goroutine, so it must not
	// block. Target.Host.HostID is zero for a contact point dialed before
	// the driver has learned the node's identity: return an identity that
	// needs only its address then. The certificates, CAs and cipher
	// settings stay those of the session's single TLS configuration. Nil
	// keeps the defaults, which Config describes.
	Identity func(target endpoint.DialTarget) endpoint.TLSIdentity
	// Port, when not zero, dials TLS connections on that port of every node
	// instead of its CQL port: ScyllaDB's and Cassandra's
	// native_transport_port_ssl, which serves TLS beside the plaintext
	// port. The address translator is asked for it as endpoint.PortTLS.
	// Shard-aware TLS connections keep the port each node advertises.
	// Client routes choose their own ports, so Build rejects it under
	// WithClientRoutes. Zero dials the CQL port.
	Port uint16
	// Fallback lets a session reach a cluster while TLS is being enabled on
	// it, node by node. Each dial tries TLS first, on Port when set. When
	// the node does not speak TLS there (it answers with something other
	// than TLS, closes the connection during the handshake, or refuses the
	// TLS port), the dial falls back to plaintext on the CQL port. A
	// certificate that fails verification never falls back. The fallback is
	// one-way: once a node has answered TLS it is never dialed in plaintext
	// again, and once every node of the cluster has, the session stops
	// falling back at all. Plaintext connections opened earlier stay until
	// they close. An attacker on the network can still downgrade a node
	// that has not yet answered TLS, so turn it off once the rollout is
	// done. Everything a downgraded connection sends travels in cleartext,
	// statements and their values included; credentials too, from a custom
	// auth.Provider that sends them on such a connection, which
	// auth.StartInfo.Downgraded marks. auth.Password and auth.PasswordFunc
	// refuse it, so with them a node still on plaintext stays unreachable
	// until it answers TLS. False: a TLS session never dials in plaintext.
	Fallback bool
}

// applyTLS sets the TLS settings from t. A cql.ValidationError names
// WithTLS and the field.
func applyTLS(settings *implSettings.Config, t TLS) error {
	invalid := func(format string, args ...any) error {
		return &cql.ValidationError{Field: "WithTLS", Err: fmt.Errorf(format, args...)}
	}
	settings.TLS, settings.TLSSource = nil, nil
	settings.TLSIdentity, settings.TLSPort, settings.TLSFallback = t.Identity, t.Port, t.Fallback
	switch {
	case t.Config != nil && t.Source != nil:
		return invalid("set TLS.Config or TLS.Source, not both")
	case t.Config == nil && t.Source == nil:
		for _, set := range []struct {
			name string
			on   bool
		}{{"Identity", t.Identity != nil}, {"Port", t.Port != 0}, {"Fallback", t.Fallback}} {
			if set.on {
				return invalid("TLS.%s requires TLS.Config or TLS.Source", set.name)
			}
		}
		return nil
	case t.Config != nil:
		settings.TLSSource = staticTLS{config: t.Config}
	default:
		settings.TLSSource = t.Source
	}
	settings.TLS = settings.TLSSource.TLSConfig()
	if settings.TLS == nil {
		return invalid("TLS.Source returned no config")
	}
	if t.Port != 0 && settings.ClientRoutes != nil {
		return invalid("TLS.Port has no effect: client routes choose their own ports")
	}
	return nil
}

// Off is a set zero duration, cql.Some(time.Duration(0)), for a
// cql.Option[time.Duration] whose set zero turns something off while unset
// keeps a default: Heartbeat.Interval (no heartbeats), Metadata.Refresh (no
// periodic reloads), Metadata.ServerTimeout (no USING TIMEOUT),
// Builder.WithLogRateLimit
// (no collapsing of repeated log records), and execopt.Options
// ExecutionTimeout and PageTimeout (no limit):
//
//	config.New(config.ScyllaV4, hosts).
//		WithHeartbeat(config.Heartbeat{Interval: config.Off()}).
//		WithMetadata(config.Metadata{Refresh: config.Off()})
func Off() cql.Option[time.Duration] { return cql.Some(time.Duration(0)) }

// Socket is the TCP socket options of every connection, as
// Builder.WithSocket sets. The zero Socket is the default.
//
// An option that differs from its default (a positive Keepalive, Nagle
// true) is required: a connection from WithDialer that does not expose its
// control, directly or through an Unwrap() net.Conn method, fails to open
// with a cqlerr.UnsupportedSettingError. An option at its default
// (Keepalive zero, Nagle false) is applied best-effort: such a connection
// keeps the OS's setting.
type Socket struct {
	// LocalAddress is the source address of every connection. The zero
	// Addr means any. It requires TCP: endpoint.DefaultDialer fails a
	// dial on another network with a cqlerr.UnsupportedSettingError.
	LocalAddress netip.Addr
	// Keepalive, when positive, enables TCP keepalive probes with its
	// period. Zero is the driver's default, off, applied best-effort. Build
	// rejects a negative Keepalive: there is no value that forces the
	// probes off.
	Keepalive time.Duration
	// Linger, when positive, sets SO_LINGER, so closing a connection waits
	// up to that long for unsent data to go out. SO_LINGER counts whole
	// seconds: a fraction of a second rounds up, so 1500ms lingers for 2s.
	// Zero keeps the OS's setting. Build rejects a negative Linger, and one
	// set together with ResetOnClose.
	Linger time.Duration
	// ReceiveBuffer and SendBuffer set SO_RCVBUF and SO_SNDBUF in bytes;
	// zero keeps the OS's.
	ReceiveBuffer, SendBuffer int
	// Nagle, when true, leaves Nagle's algorithm on. False, the default,
	// sets TCP_NODELAY, best-effort.
	Nagle bool
	// ResetOnClose sets SO_LINGER to zero, so closing a connection resets
	// it, sending RST and dropping unsent data, instead of closing it
	// normally. False keeps the OS's behavior, or Linger's.
	ResetOnClose bool
}

// applySocket sets the socket settings from s. A cql.ValidationError names
// WithSocket and the field.
func applySocket(settings *implSettings.Config, s Socket) error {
	invalid := func(format string, args ...any) error {
		return &cql.ValidationError{Field: "WithSocket", Err: fmt.Errorf(format, args...)}
	}
	if s.Keepalive < 0 {
		return invalid("Socket.Keepalive must not be negative, got %v", s.Keepalive)
	}
	linger := implSettings.CeilDuration(s.Linger, time.Second)
	switch {
	case s.Linger < 0 || linger/time.Second > math.MaxInt32:
		return invalid("Socket.Linger must be from 0 to %d seconds, got %v", math.MaxInt32, s.Linger)
	case s.Linger > 0 && s.ResetOnClose:
		return invalid("Socket.Linger and Socket.ResetOnClose both set SO_LINGER; set one")
	}
	if s.ReceiveBuffer < 0 {
		return invalid("Socket.ReceiveBuffer must not be negative, got %d", s.ReceiveBuffer)
	}
	if s.SendBuffer < 0 {
		return invalid("Socket.SendBuffer must not be negative, got %d", s.SendBuffer)
	}
	settings.LocalAddress = s.LocalAddress
	settings.NoDelay = !s.Nagle
	settings.SocketKeepalive = s.Keepalive
	settings.Linger = cql.Option[time.Duration]{}
	if s.Linger > 0 {
		settings.Linger = cql.Some(linger)
	} else if s.ResetOnClose {
		settings.Linger = cql.Some(time.Duration(0))
	}
	settings.ReceiveBuffer, settings.SendBuffer = s.ReceiveBuffer, s.SendBuffer
	settings.ChosenSocketOptions = 0
	if s.Nagle {
		settings.ChosenSocketOptions |= implSettings.SocketNoDelay
	}
	if s.Keepalive > 0 {
		settings.ChosenSocketOptions |= implSettings.SocketKeepalive
	}
	return nil
}

// Heartbeat is how a session checks its idle connections, as
// Builder.WithHeartbeat sets. The zero Heartbeat is the default.
// Build rejects a negative duration.
type Heartbeat struct {
	// Interval is how often an idle connection sends a CQL OPTIONS request.
	// A set zero (Off) sends none, turning heartbeats off. Unset is 30s.
	Interval cql.Option[time.Duration]
	// Timeout drops a connection whose heartbeat takes longer. Zero is 30s.
	Timeout time.Duration
}

// Metadata is what cluster metadata a session loads and how, as
// Builder.WithMetadata sets. The zero Metadata is the default.
type Metadata struct {
	// Keyspaces limits schema metadata to these keyspaces. A name is exact
	// and case-sensitive, as stored in system_schema: a keyspace created as
	// MyApp without quotes is "myapp"; metadata.Name converts a CQL
	// identifier. Build rejects an empty or repeated name, one with a
	// character no keyspace name has, anything but ASCII letters, digits and
	// underscores, such as a quoted identifier, and any name under
	// metadata.ModeNone, which loads no schema. Build adds the session
	// keyspace (Builder.WithKeyspace) when it is not among them, so its
	// tables route to their replicas. Empty means all.
	Keyspaces []string
	// IgnoreEvents stops listening for these server events:
	// event.KindTopology, event.KindStatus, event.KindSchema or
	// event.KindClientRoute. Empty listens for all. The session then no
	// longer acts on them: a status change waits for the session's own
	// connections to notice it, and a topology or schema change for the
	// next periodic refresh (Refresh) or a RefreshMetadata or RefreshSchema
	// call. Those refreshes still deliver the Topology, Schema and
	// ClientRoute events of what they find, so gocql.Session.Subscribe
	// still takes those kinds; it rejects only event.KindStatus once it is
	// ignored, since the driver raises no Status event of its own.
	IgnoreEvents []event.Kind
	// Refresh reloads metadata at this interval. A set zero (Off) turns periodic
	// reloads off; events and schema agreement still refresh it. Unset is
	// 60s.
	Refresh cql.Option[time.Duration]
	// ServerTimeout asks ScyllaDB to bound metadata queries with USING
	// TIMEOUT, which counts whole milliseconds: a fraction of a millisecond
	// rounds up. A set zero (Off) sends none. It must be below Timeout, so that
	// the server gives up first and answers with its own error. Cassandra
	// has no USING TIMEOUT, so Build with a Cassandra dialect fails on a
	// positive value with a cql.ValidationError wrapping a
	// cqlerr.UnsupportedSettingError. Unset is one
	// second below Timeout (half of it at 2s or less) on ScyllaDB, none on
	// Cassandra.
	ServerTimeout cql.Option[time.Duration]
	// Timeout bounds one metadata request. Zero is 31s: one second above
	// the 30s USING TIMEOUT that ServerTimeout derives from it by default,
	// so that on ScyllaDB a slow metadata query ends with the server's own
	// error, which names the cause, before the driver gives up on it.
	Timeout time.Duration
	// Mode selects how much schema metadata is loaded. Loading less costs
	// routing: the metadata.Mode values say what each mode keeps. The zero
	// Mode is metadata.ModeFull, the default.
	Mode metadata.Mode
}

// applyMetadata sets the metadata settings from m, keeping
// InitialDiscovery and the schema-change settings. A cql.ValidationError
// names WithMetadata and the field.
func applyMetadata(settings *implSettings.Config, m Metadata) error {
	invalid := func(format string, args ...any) error {
		return &cql.ValidationError{Field: "WithMetadata", Err: fmt.Errorf(format, args...)}
	}
	defaults := implSettings.DefaultConfig().Metadata
	options := &settings.Metadata
	options.Mode = m.Mode
	if options.Mode > metadata.ModeNone {
		return invalid("Metadata.Mode is unknown, %d", options.Mode)
	}
	keys := make(map[string]bool, len(m.Keyspaces))
	for _, keyspace := range m.Keyspaces {
		if keyspace == "" || keys[keyspace] {
			return invalid("Metadata.Keyspaces holds an empty or repeated keyspace %q", keyspace)
		}
		if !implSettings.IsKeyspaceName(keyspace) {
			return invalid("Metadata.Keyspaces holds %q, which is not a keyspace name: it takes the internal name, as metadata.Name returns it", keyspace)
		}
		keys[keyspace] = true
	}
	if options.Mode == metadata.ModeNone && len(m.Keyspaces) > 0 {
		return invalid("Metadata.Keyspaces has no effect under metadata.ModeNone, which loads no schema")
	}
	options.Keyspaces = append([]string(nil), m.Keyspaces...)
	options.PeriodicRefresh = defaults.PeriodicRefresh
	if m.Refresh.Set {
		if m.Refresh.Value < 0 {
			return invalid("Metadata.Refresh must not be negative, got %v", m.Refresh.Value)
		}
		options.PeriodicRefresh = m.Refresh.Value
	}
	if m.Timeout < 0 {
		return invalid("Metadata.Timeout must not be negative, got %v", m.Timeout)
	}
	options.RequestTimeout = defaults.RequestTimeout
	if m.Timeout > 0 {
		options.RequestTimeout = m.Timeout
	}
	options.ServerTimeout = cql.Option[time.Duration]{}
	if timeout := m.ServerTimeout; timeout.Set {
		timeout.Value = implSettings.CeilDuration(timeout.Value, time.Millisecond)
		switch {
		case timeout.Value < 0:
			return invalid("Metadata.ServerTimeout must not be negative, got %v", timeout.Value)
		case timeout.Value > 0 && timeout.Value >= options.RequestTimeout:
			return invalid("Metadata.ServerTimeout must be below Metadata.Timeout (%v), so the server gives up first, got %v", options.RequestTimeout, timeout.Value)
		case timeout.Value > 0 && settings.Server == implSettings.ServerCassandra:
			return implSettings.UnsupportedSetting("WithMetadata", "Metadata.ServerTimeout needs USING TIMEOUT, which only the ScyllaV4 dialect supports, and the session's dialect is "+implSettings.DialectName(settings.Server, settings.Protocol))
		}
		options.ServerTimeout = timeout
	}
	options.TopologyEvents, options.StatusEvents, options.SchemaEvents, options.ClientRouteEvents = true, true, true, true
	for _, kind := range m.IgnoreEvents {
		switch kind {
		case event.KindTopology:
			options.TopologyEvents = false
		case event.KindStatus:
			options.StatusEvents = false
		case event.KindSchema:
			options.SchemaEvents = false
		case event.KindClientRoute:
			options.ClientRouteEvents = false
		default:
			return invalid("Metadata.IgnoreEvents holds %v, which is not a server event", kind)
		}
	}
	return nil
}

// SchemaChange is what a statement that changes the schema waits for
// before it returns, as Builder.WithSchemaChange sets. The zero
// SchemaChange is the default.
type SchemaChange struct {
	// Wait chooses what such a statement waits for: agreement and then a
	// reload of the changed keyspace's metadata, so Session.Metadata shows
	// the change, schema agreement among the nodes alone, or nothing.
	// Build rejects a value SchemaChangeWait does not define. The zero
	// value is SchemaChangeWaitRefresh.
	Wait SchemaChangeWait
	// Hosts chooses which hosts agreement waits for, here and in
	// gocql.Session.AwaitSchemaAgreement: the zero value,
	// SchemaAgreementUpHosts, skips hosts that are down. Build rejects a
	// value SchemaAgreementHosts does not define.
	Hosts SchemaAgreementHosts
	// Poll is how often the driver asks the nodes for their schema version
	// while it waits for agreement, here and in
	// gocql.Session.AwaitSchemaAgreement. Zero is 200ms. Build rejects a
	// Poll, set or default, longer than Timeout, set or default, under
	// which the wait would ask only once.
	Poll time.Duration
	// Timeout bounds the wait for agreement. Zero is 60s.
	Timeout time.Duration
}

// applySchemaChange sets the schema-change settings from s. A
// cql.ValidationError names WithSchemaChange and the field.
func applySchemaChange(settings *implSettings.Config, s SchemaChange) error {
	invalid := func(format string, args ...any) error {
		return &cql.ValidationError{Field: "WithSchemaChange", Err: fmt.Errorf(format, args...)}
	}
	defaults := implSettings.DefaultConfig().Metadata
	wait := s.Wait
	switch wait {
	case SchemaChangeWaitRefresh, SchemaChangeWaitAgreement, SchemaChangeWaitNone:
	default:
		return invalid("SchemaChange.Wait is %v, not SchemaChangeWaitRefresh, SchemaChangeWaitAgreement or SchemaChangeWaitNone", wait)
	}
	switch s.Hosts {
	case SchemaAgreementUpHosts, SchemaAgreementAllHosts:
	default:
		return invalid("SchemaChange.Hosts is %v, not SchemaAgreementUpHosts or SchemaAgreementAllHosts", s.Hosts)
	}
	if s.Poll < 0 {
		return invalid("SchemaChange.Poll must not be negative, got %v", s.Poll)
	}
	if s.Timeout < 0 {
		return invalid("SchemaChange.Timeout must not be negative, got %v", s.Timeout)
	}
	options := &settings.Metadata
	options.AutomaticAgreement = wait != SchemaChangeWaitNone
	options.RefreshAfterAgreement = wait == SchemaChangeWaitRefresh
	options.AgreementAllHosts = s.Hosts == SchemaAgreementAllHosts
	options.AgreementPoll, options.AgreementTimeout = defaults.AgreementPoll, defaults.AgreementTimeout
	if s.Poll > 0 {
		options.AgreementPoll = s.Poll
	}
	if s.Timeout > 0 {
		options.AgreementTimeout = s.Timeout
	}
	if options.AgreementPoll > options.AgreementTimeout {
		return invalid("SchemaChange.Poll, %v, is longer than SchemaChange.Timeout, %v, so agreement would be asked for only once", options.AgreementPoll, options.AgreementTimeout)
	}
	return nil
}

// Startup is what a session reports about itself in each connection's
// STARTUP message, as Builder.WithStartup sets. The zero Startup is
// the default.
type Startup struct {
	// ApplicationName and ApplicationVersion name the application. Build
	// rejects a version without a name; empty reports neither.
	ApplicationName, ApplicationVersion string
	// ClientID identifies this client instance. Empty reports none.
	ClientID string
	// CQLVersion is the CQL version requested. Empty is "3.0.0".
	CQLVersion string
}

// applyStartup sets the STARTUP settings from s. A cql.ValidationError
// names WithStartup and the field.
func applyStartup(settings *implSettings.Config, s Startup) error {
	if s.ApplicationVersion != "" && s.ApplicationName == "" {
		return &cql.ValidationError{Field: "WithStartup", Err: errors.New("Startup.ApplicationVersion requires Startup.ApplicationName")}
	}
	settings.Identity.ApplicationName, settings.Identity.ApplicationVersion = s.ApplicationName, s.ApplicationVersion
	settings.Identity.ClientID = s.ClientID
	settings.CQLVersion = implSettings.DefaultConfig().CQLVersion
	if s.CQLVersion != "" {
		settings.CQLVersion = s.CQLVersion
	}
	return nil
}
