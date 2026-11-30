// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package settings

import "github.com/scylladb/gocql/v2/internal/connectivity"

// Connectivity projects the validated immutable configuration.
// It transfers only settings/descriptors; request/result payloads are absent.
func (c Config) Connectivity() connectivity.Config {
	return connectivity.Config{
		ContactPoints:       c.ContactPoints,
		ContactSetter:       c.ContactSetter(),
		Protocol:            c.Protocol,
		ConnectTimeout:      c.ConnectTimeout,
		DNSTimeout:          c.DNSTimeout,
		KeepaliveInterval:   c.KeepaliveInterval,
		KeepaliveTimeout:    c.KeepaliveTimeout,
		SocketKeepalive:     c.SocketKeepalive,
		NoDelay:             c.NoDelay,
		ChosenSocketOptions: c.ChosenSocketOptions,
		ReceiveBuffer:       c.ReceiveBuffer,
		SendBuffer:          c.SendBuffer,
		Linger:              c.Linger,
		LocalAddress:        c.LocalAddress,
		DialHost:            c.DialHost,
		Dialer:              c.Dialer,
		DNSResolver:         c.DNSResolver,
		TLS:                 c.TLS,
		TLSSource:           c.TLSSource,
		TLSIdentity:         c.TLSIdentity,
		TLSPort:             c.TLSPort,
		TLSFallback:         c.TLSFallback,
		Pool:                c.Pool,
		ClientRoutes:        c.ClientRoutes,
		Metadata: connectivity.MetadataIO{
			InitialDiscovery: c.Metadata.InitialDiscovery,
			RequestTimeout:   c.Metadata.RequestTimeout,
			ServerTimeout:    c.Metadata.ServerTimeout,
		},
		Reconnect: c.Reconnect,
	}
}
func (c Config) ConnectivityPointer() *connectivity.Config {
	v := c.Connectivity()
	return &v
}
