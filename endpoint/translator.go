// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package endpoint

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"unicode"

	"github.com/scylladb/gocql/v2/cql"
)

// Translator translates node addresses (and ports) that are discovered
// or received as a node event, for example public IPs to private IPs in EC2,
// or every node to the DNS name of a load balancer in front of it.
type Translator interface {
	// Translate returns the address to dial for addr, the kind endpoint of
	// peer. Return AddressOf(addr) when no translation applies. ctx bounds
	// the connection setup.
	//
	// addr's IP is the address the node advertises to clients, untranslated:
	// for a discovered node, the first valid one of its rpc_address,
	// preferred_ip and broadcast_address (Peer.RPCAddress's IP, PreferredIP and
	// BroadcastAddress), else the peer column of system.peers; for a contact
	// point, the address it resolved to, or, once the control connection
	// reads it from system.local, the address that connection dialed. addr's
	// port is the endpoint kind names.
	//
	// The driver calls it on every dial, for the one endpoint that dial
	// opens: the CQL port, the TLS port (config.TLS.Port), or a shard-aware port
	// when the connection picks its shard by port. An error fails the dial of
	// a CQL or TLS port like a dial error; an error for a shard-aware port
	// makes the dial fall back to the node's CQL or TLS port, as a refused
	// shard-aware port does.
	//
	// Contact points are translated too, before they are discovered: their
	// peer.HostID is the zero UUID. A
	// translator that builds per-node names from the host ID returns
	// AddressOf(addr) for them, as ExampleAddress does.
	Translate(ctx context.Context, peer Peer, addr netip.AddrPort, kind PortKind) (Address, error)
}

// TranslatorFunc adapts a function to Translator.
type TranslatorFunc func(ctx context.Context, peer Peer, addr netip.AddrPort, kind PortKind) (Address, error)

// Translate calls fn.
func (fn TranslatorFunc) Translate(ctx context.Context, peer Peer, addr netip.AddrPort, kind PortKind) (Address, error) {
	return fn(ctx, peer, addr, kind)
}

// MapTranslator returns a Translator that dials the host addrs maps a node's
// IP to, keeping the port, so every endpoint of the node, CQL, TLS and
// shard-aware, moves to the mapped host. Each value is an IP address, such
// as "10.0.0.10", or a DNS name, such as "node1.db.example.com"; a name is
// resolved on every dial and, as for any Address, is the name a TLS
// connection to the node sends and verifies in place of its IP address. A
// value names no port, which stays the node's: config.ConfigBuilder.Build
// rejects an empty value and one with a port, such as "10.0.0.10:9043",
// through the translator's Validate, a cql.Validator method; use
// MapAddrPortTranslator to change ports. An IP addrs does not map is dialed
// unchanged. IPv4-mapped IPv6 keys and values are taken as IPv4. The map is
// copied, so later changes to addrs do not reach the translator.
func MapTranslator(addrs map[netip.Addr]string) Translator {
	m := make(map[netip.Addr]string, len(addrs))
	for from, to := range addrs {
		if ip, err := netip.ParseAddr(to); err == nil {
			to = ip.Unmap().String()
		}
		m[from.Unmap()] = to
	}
	return mapTranslator(m)
}

// mapTranslator is the Translator MapTranslator returns.
type mapTranslator map[netip.Addr]string

// Validate rejects an empty host and a host with a port.
func (m mapTranslator) Validate() error {
	for from, to := range m {
		if reason := mappedHostProblem(to); reason != "" {
			return fmt.Errorf("endpoint: MapTranslator maps %v to %q, %s; the port is the node's, so map to a bare host name or IP address, or use MapAddrPortTranslator", from, to, reason)
		}
	}
	return nil
}

// mappedHostProblem says why host cannot be an Address's host, or returns
// "".
func mappedHostProblem(host string) string {
	if host == "" {
		return "an empty host"
	}
	if _, err := netip.ParseAddr(strings.TrimSuffix(strings.TrimPrefix(host, "["), "]")); err == nil {
		return ""
	}
	if strings.ContainsFunc(host, func(r rune) bool { return r == '/' || r == ',' || unicode.IsSpace(r) || unicode.IsControl(r) }) {
		return "which is not a host name"
	}
	if strings.Contains(host, ":") {
		return "a host with a port"
	}
	return ""
}

// Translate dials the mapped host of addr with addr's port, or addr when it
// is not mapped.
func (m mapTranslator) Translate(_ context.Context, _ Peer, addr netip.AddrPort, _ PortKind) (Address, error) {
	host, ok := m[addr.Addr().Unmap()]
	if !ok {
		return AddressOf(addr), nil
	}
	if host == "" {
		return Address{}, fmt.Errorf("endpoint: MapTranslator maps %v to an empty host", addr.Addr())
	}
	return Address{Host: host, Port: addr.Port()}, nil
}

// MapAddrPortTranslator returns a Translator that dials the Address addrs
// maps a node's address and port to, as in front of a cluster where every
// node's port is published on its own port of one host, such as Docker
// Compose's. Each endpoint is looked up by its own address and port, so a
// node's CQL, TLS and shard-aware endpoints each need an entry; an endpoint
// addrs does not map is dialed unchanged. A shard-aware endpoint left
// unmapped that cannot be reached costs each connection a failed dial
// before it falls back to the CQL port; map it too, or turn the
// shard-aware port off with config.PerShard's ShardAwarePort.
// config.ConfigBuilder.Build rejects a value with an empty host, a host with
// a port, or port 0 through the translator's Validate, a cql.Validator
// method. IPv4-mapped IPv6 keys are taken as IPv4. The map is copied, so
// later changes to addrs do not reach the translator.
func MapAddrPortTranslator(addrs map[netip.AddrPort]Address) Translator {
	m := make(map[netip.AddrPort]Address, len(addrs))
	for from, to := range addrs {
		m[netip.AddrPortFrom(from.Addr().Unmap(), from.Port())] = to
	}
	return addrPortTranslator(m)
}

// addrPortTranslator is the Translator MapAddrPortTranslator returns.
type addrPortTranslator map[netip.AddrPort]Address

// Validate rejects an Address with an empty host, a host with a port, or
// port 0.
func (m addrPortTranslator) Validate() error {
	for from, to := range m {
		if reason := mappedHostProblem(to.Host); reason != "" {
			return fmt.Errorf("endpoint: MapAddrPortTranslator maps %v to %v, %s; set the port in Address.Port", from, to, reason)
		}
		if to.Port == 0 {
			return fmt.Errorf("endpoint: MapAddrPortTranslator maps %v to %v, with port 0; set Address.Port", from, to)
		}
	}
	return nil
}

// Translate dials the Address mapped for addr, or addr when it is not mapped.
func (m addrPortTranslator) Translate(_ context.Context, _ Peer, addr netip.AddrPort, _ PortKind) (Address, error) {
	if to, ok := m[netip.AddrPortFrom(addr.Addr().Unmap(), addr.Port())]; ok {
		return to, nil
	}
	return AddressOf(addr), nil
}

// PortKind is which of a node's endpoints a Translator is asked for, or a
// DialTarget dials. The zero PortKind is PortUnix.
type PortKind uint8

const (
	// PortUnix is a Unix socket contact point, which has no port and is
	// never translated: the Kind of its DialTarget.
	PortUnix PortKind = 0
	// PortCQL is the node's CQL port, Peer.Port, dialed in plaintext or,
	// without config.TLS.Port, over TLS.
	PortCQL PortKind = iota
	// PortTLS is the session's TLS port, config.TLS.Port: Translate's addr
	// carries it.
	PortTLS
	// PortShardAware is the node's plaintext ScyllaDB shard-aware port,
	// Peer.ShardAwarePort.
	PortShardAware
	// PortShardAwareTLS is the node's TLS ScyllaDB shard-aware port,
	// Peer.ShardAwarePortTLS.
	PortShardAwareTLS
)

// String returns the kind's name, such as "cql", "shard-aware-tls" or
// "unix".
func (k PortKind) String() string {
	switch k {
	case PortUnix:
		return "unix"
	case PortCQL:
		return "cql"
	case PortTLS:
		return "tls"
	case PortShardAware:
		return "shard-aware"
	case PortShardAwareTLS:
		return "shard-aware-tls"
	}
	return "PortKind(" + strconv.Itoa(int(k)) + ")"
}

// Address is where a Translator sends a connection: a host, which is an IP
// address or a DNS name, and a port.
//
// The driver resolves a DNS name once on every dial, through the session's
// resolver (config.ConfigBuilder.WithResolver) and within its DNS timeout
// (WithDNSTimeout), as it resolves client route host names, and dials the
// first address it gets; while the name still resolves to the address a
// node's connections were dialed on, new connections keep that address. A
// DNS name returned for the endpoint a TLS connection dials is also the
// default name it sends and verifies, in place of the node's IP address, as
// a contact point's name is.
//
// The zero Address has no host, and the driver fails the connection attempt
// that a Translator returns it for.
type Address struct {
	// Host is an IP address, such as "10.0.0.1" or "fd00::1", or a DNS name.
	// An IPv4-mapped IPv6 address is dialed as IPv4.
	Host string
	// Port is the port to dial, 1 to 65535.
	Port uint16
}

// AddressOf returns addr as an Address, for a Translator that leaves an
// address unchanged.
func AddressOf(addr netip.AddrPort) Address {
	return Address{Host: addr.Addr().String(), Port: addr.Port()}
}

// String returns host:port, with an IPv6 host in brackets.
func (a Address) String() string {
	return net.JoinHostPort(a.Host, strconv.Itoa(int(a.Port)))
}

// Peer is what a node advertises about itself in system.local or
// system.peers, as known when its address is translated. Zero fields are
// unknown; a contact point that has not been discovered yet has no HostID.
type Peer struct {
	// RPCAddress is the address the node advertises for CQL clients, the
	// rpc_address column, with its CQL port, Port, as
	// metadata.HostSnapshot.RPCAddress has it; the zero AddrPort when the
	// node advertises none.
	RPCAddress netip.AddrPort
	// BroadcastAddress, ListenAddress and PreferredIP are the other
	// addresses the node advertises.
	BroadcastAddress, ListenAddress, PreferredIP netip.Addr
	// Datacenter and Rack are the node's location.
	Datacenter, Rack string
	// HostID is the node's host ID, or the zero UUID when not yet known.
	HostID cql.UUID
	// Port is the node's CQL port. ShardAwarePort and ShardAwarePortTLS are
	// the node's ScyllaDB shard-aware ports, zero when not advertised.
	// Translate's PortKind says which one it is asked for. PortTLS has no
	// field here: its port is the session's config.TLS.Port, which
	// Translate's addr carries.
	Port, ShardAwarePort, ShardAwarePortTLS uint16
}
