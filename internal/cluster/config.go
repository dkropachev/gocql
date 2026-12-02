// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cluster

import (
	"context"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/cqltype"
	implEndpoint "github.com/scylladb/gocql/v2/internal/endpoint"
	logging "github.com/scylladb/gocql/v2/internal/logging"
	"github.com/scylladb/gocql/v2/internal/pool"
	implSettings "github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/internal/transport"
	"github.com/scylladb/gocql/v2/internal/wirecompress"
)

func InternalConnectCluster(ctx context.Context, config implSettings.Config, initialize func(*Core, implSettings.Config) *implSettings.Config) (*Core, error) {
	if ctx == nil {
		return nil, cqltype.TypeValidation("context", "nil context")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := config.Validate(); err != nil {
		return nil, err
	}
	config = config.Snapshot()
	config.Logger = logging.Wrap(config.Logger, config.LogRateLimit)
	contacts := config.ContactPoints
	if path, _ := config.UnixContact(); path != "" {
		contacts = []string{"127.0.0.1"}
	}
	legacy := InternalNewClusterSettings(contacts...)
	profile := *config.DefaultProfile
	legacy.privateStorage.defaultProfile = profile
	legacy.Port = int(config.Port)
	legacy.ProtoVersion = config.Protocol
	legacy.Server = config.Server
	legacy.Keyspace = config.Keyspace
	legacy.CQLVersion = config.CQLVersion
	legacy.ConnectTimeout = config.ConnectTimeout
	legacy.WriteTimeout = config.WriteTimeout
	legacy.ReadTimeout = config.ReadTimeout
	legacy.SocketKeepalive = config.SocketKeepalive
	// Typed connections batch queued requests in their own writer and never
	// use the timed write coalescer.
	legacy.WriteCoalesceWaitTime = 0
	legacy.Timeout = profile.OnePageTimeout()
	legacy.Consistency = profile.Consistency
	legacy.PageSize = int(profile.PageSize)
	legacy.MaxPreparedStmts = config.PreparedCacheSize
	legacy.MaxRequestsPerConn = config.Pool.MaxRequestsPerConnection
	legacy.MaxExcessShardConnectionsRate = float32(config.Pool.MaxExcessPerShard)
	legacy.NumConns = config.Pool.ConnectionsPerHost
	if legacy.NumConns == 0 {
		legacy.NumConns = config.Pool.ConnectionsPerShard
	}
	legacy.DisableInitialHostLookup = !config.Metadata.InitialDiscovery
	legacy.MetadataSchemaRequestTimeout = config.Metadata.RequestTimeout
	legacy.MaxWaitSchemaAgreement = config.Metadata.AgreementTimeout
	legacy.NoSchemaChangeWait = !config.Metadata.AutomaticAgreement
	legacy.Events.DisableNodeStatusEvents = !config.Metadata.StatusEvents
	legacy.Events.DisableTopologyEvents = !config.Metadata.TopologyEvents
	legacy.Events.DisableSchemaEvents = !config.Metadata.SchemaEvents
	legacy.privateStorage.InternalDisableClientRouteEvents = !config.Metadata.ClientRouteEvents
	legacy.DisableDriverConfigReporting = !config.ReportConfiguration
	legacy.AddressTranslator = config.AddressTranslator
	legacy.Logger = config.Logger
	if config.Conviction != nil {
		legacy.ConvictionPolicy = config.Conviction
	}
	legacy.ReconnectionPolicy = &pool.NoReconnectionPolicy{}
	legacy.ConnectRetry = config.ConnectRetry
	// config.Build asked the policies for their first delay; settings made
	// without it are asked here, once.
	if err := config.ProbeReconnect(); err != nil {
		return nil, err
	}
	legacy.ConnectRetryFirst = config.ConnectRetryFirst
	legacy.DriverName = config.Identity.DriverName
	legacy.DriverVersion = config.Identity.DriverVersion
	legacy.ApplicationInfo = transport.NewStaticApplicationInfo(config.Identity.ApplicationName, config.Identity.ApplicationVersion, config.Identity.ClientID)
	if config.TLS != nil {
		legacy.SslOpts = &transport.SslOptions{Config: config.TLS, EnableHostVerification: !config.TLS.InsecureSkipVerify}
	}
	switch config.Compression {
	case implSettings.CompressionLZ4:
		legacy.Compressor = wirecompress.LZ4Compressor{}
	case implSettings.CompressionSnappy:
		legacy.Compressor = SnappyCompressor{}
	}
	if config.HostFilter != nil {
		legacy.HostFilter = HostFilterFunc(func(host *implEndpoint.HostInfo) bool {
			snapshot, err := snapshotV2Host(nil, host)
			return err == nil && config.HostFilter(snapshot)
		})
	}
	hostDialer := &transport.InternalV2TLSHostDialer{InternalConfig: config.Connectivity(), InternalLogger: config.Logger}
	legacy.HostDialer = hostDialer
	var typedSession *Core
	if config.TLSFallback {
		hostDialer.InternalKnownHosts = func() []cql.UUID {
			if typedSession == nil || typedSession.privateStorage.InternalHostSource == nil {
				return nil
			}
			hosts := typedSession.privateStorage.InternalHostSource.InternalGetHostsList()
			ids := make([]cql.UUID, 0, len(hosts))
			for _, host := range hosts {
				if id := implEndpoint.InternalHostInfoHostUUID(host); !id.IsZero() {
					ids = append(ids, id)
				}
			}
			return ids
		}
	}
	if path, _ := config.UnixContact(); path != "" {
		hostDialer.InternalUnixHostID = func() cql.UUID {
			if typedSession != nil && typedSession.privateStorage.InternalControl != nil {
				if current := typedSession.privateStorage.InternalControl.InternalGetConn(); current != nil && current.InternalHost != nil {
					return implEndpoint.InternalHostInfoHostUUID(current.InternalHost)
				}
			}
			return cql.UUID{}
		}
		previous := legacy.HostFilter
		legacy.HostFilter = HostFilterFunc(func(host *implEndpoint.HostInfo) bool {
			if local := hostDialer.InternalUnixHostID(); !local.IsZero() && !implEndpoint.InternalHostInfoHostUUID(host).IsZero() && implEndpoint.InternalHostInfoHostUUID(host) != local {
				return false
			}
			return previous == nil || previous.Accept(host)
		})
	}
	resolver := &implEndpoint.InternalV2DNSResolver{InternalBase: config.DNSResolver, InternalTimeout: config.DNSTimeout, InternalSetupTimeout: config.ConnectTimeout}
	resolver.InternalStartup.Store(&implEndpoint.InternalContextBox{InternalCtx: ctx})
	legacy.DNSResolver = resolver
	if config.ClientRoutes != nil {
		endpoints := make(ClientRoutesEndpointList, 0, len(config.ClientRoutes.ConnectionIDs))
		for _, id := range config.ClientRoutes.ConnectionIDs {
			endpoints = append(endpoints, ClientRoutesEndpoint{ConnectionID: id, ConnectionAddr: config.ClientRoutes.HostnameOverrides[id]})
		}
		legacy.ClientRoutesConfig = &ClientRoutesConfig{Endpoints: endpoints}
	}
	s, err := newSessionCommonWithRuntime(*legacy, &config, initialize)
	if err != nil {
		return nil, err
	}
	typedSession = s

	stop := context.AfterFunc(ctx, s.privateStorage.InternalCancel)
	err = s.init()
	stopped := stop()
	resolver.InternalClearStartup()
	if !stopped || ctx.Err() != nil {
		if err == nil {
			err = ctx.Err()
		}
	}
	if err != nil {
		_ = s.Close()
		return nil, err
	}
	// init may have chosen the local datacenter and rack the configuration
	// left unset; keep them.
	p := s.Peripheral()
	p.InternalMu.RLock()
	config.LocalDatacenter, config.LocalRack = p.InternalConfig.LocalDatacenter, p.InternalConfig.LocalRack
	p.InternalMu.RUnlock()
	if err = s.initV2Peripheral(config); err != nil {
		_ = s.Close()
		return nil, err
	}
	s.privateStorage.readyCh <- struct{}{}
	close(s.privateStorage.readyCh)
	return s, nil
}
