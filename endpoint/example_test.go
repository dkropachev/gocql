// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package endpoint_test

import (
	"context"
	"crypto/tls"
	"fmt"
	"log"
	"net"
	"net/netip"

	"github.com/scylladb/gocql/v2/config"
	"github.com/scylladb/gocql/v2/endpoint"
)

// preferIPv4 returns only the IPv4 addresses of a name when it has any, and
// all of its addresses otherwise. Pass "ip4" as the network to the wrapped
// resolver instead when IPv6 addresses must never be used.
type preferIPv4 struct{ *net.Resolver }

func (r preferIPv4) LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error) {
	addrs, err := r.Resolver.LookupNetIP(ctx, network, host)
	if err != nil {
		return nil, err
	}
	var v4 []netip.Addr
	for _, addr := range addrs {
		if addr = addr.Unmap(); addr.Is4() {
			v4 = append(v4, addr)
		}
	}
	if len(v4) == 0 {
		return addrs, nil
	}
	return v4, nil
}

// ExampleResolver wraps net.DefaultResolver to prefer IPv4 addresses for
// every host name the driver dials: contact points, client route host names
// and the DNS names an address translator returns.
func ExampleResolver() {
	cfg, err := config.New(config.ScyllaV4, "db.example.com:9042").
		WithResolver(preferIPv4{net.DefaultResolver}).
		Build()
	if err != nil {
		log.Fatal(err)
	}
	_ = cfg
}

// ExampleMapTranslator dials nodes through their private addresses or DNS
// names, kept in a table keyed by the address each node advertises. Ports
// are preserved, so CQL and shard-aware endpoints stay distinct, and a node
// the table does not list is dialed as it advertises itself. A node mapped
// to a name is resolved on every dial and, over TLS, verified against the
// name.
func ExampleMapTranslator() {
	translator := endpoint.MapTranslator(map[netip.Addr]string{
		netip.MustParseAddr("203.0.113.10"): "10.0.0.10",
		netip.MustParseAddr("203.0.113.11"): "node2.db.example.com",
	})
	addr, err := translator.Translate(context.Background(), endpoint.Peer{}, netip.MustParseAddrPort("203.0.113.10:19042"), endpoint.PortShardAware)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(addr)
	addr, _ = translator.Translate(context.Background(), endpoint.Peer{}, netip.MustParseAddrPort("203.0.113.11:9042"), endpoint.PortCQL)
	fmt.Println(addr)
	addr, _ = translator.Translate(context.Background(), endpoint.Peer{}, netip.MustParseAddrPort("203.0.113.12:9042"), endpoint.PortCQL)
	fmt.Println(addr)
	cfg, err := config.New(config.ScyllaV4, "10.0.0.10:9042").
		WithAddressTranslator(translator).
		Build()
	if err != nil {
		log.Fatal(err)
	}
	_ = cfg
	// Output:
	// 10.0.0.10:19042
	// node2.db.example.com:9042
	// 203.0.113.12:9042
}

// ExampleMapAddrPortTranslator reaches a Docker Compose cluster from the
// host, where each node's CQL and shard-aware ports are published on ports
// of localhost: the table is keyed by the address and port each node
// advertises inside the Compose network.
func ExampleMapAddrPortTranslator() {
	translator := endpoint.MapAddrPortTranslator(map[netip.AddrPort]endpoint.Address{
		netip.MustParseAddrPort("172.18.0.2:9042"):  {Host: "localhost", Port: 19042},
		netip.MustParseAddrPort("172.18.0.2:19042"): {Host: "localhost", Port: 19142},
		netip.MustParseAddrPort("172.18.0.3:9042"):  {Host: "localhost", Port: 29042},
		netip.MustParseAddrPort("172.18.0.3:19042"): {Host: "localhost", Port: 29142},
	})
	addr, err := translator.Translate(context.Background(), endpoint.Peer{}, netip.MustParseAddrPort("172.18.0.3:19042"), endpoint.PortShardAware)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(addr)
	cfg, err := config.New(config.ScyllaV4, "localhost:19042").
		WithAddressTranslator(translator).
		Build()
	if err != nil {
		log.Fatal(err)
	}
	_ = cfg
	// Output:
	// localhost:29142
}

// ExampleAddress dials every node through a per-node DNS name, such as one
// a Kubernetes service or a load balancer publishes. The driver resolves the
// name on every dial and, over TLS, verifies the node's certificate against
// the name instead of the node's IP address.
func ExampleAddress() {
	translator := endpoint.TranslatorFunc(func(_ context.Context, peer endpoint.Peer, addr netip.AddrPort, _ endpoint.PortKind) (endpoint.Address, error) {
		if peer.HostID.IsZero() {
			return endpoint.AddressOf(addr), nil // a contact point, dialed as configured
		}
		return endpoint.Address{Host: peer.HostID.String() + ".nodes.example.com", Port: addr.Port()}, nil
	})
	cfg, err := config.New(config.ScyllaV4, "db.example.com:9042").
		WithTLS(config.TLS{Config: &tls.Config{MinVersion: tls.VersionTLS13}}).
		WithAddressTranslator(translator).
		Build()
	if err != nil {
		log.Fatal(err)
	}
	_ = cfg
}
