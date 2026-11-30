// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package endpoint

import (
	"net"
	"net/netip"
	"testing"
)

// TestPeerRPCAddress checks that a translator's Peer carries rpc_address
// with the node's CQL port, as metadata.HostSnapshot.RPCAddress does, and
// the zero AddrPort for a node that advertises no valid rpc_address.
func TestPeerRPCAddress(t *testing.T) {
	host := HostInfoBuilder{ConnectAddress: net.ParseIP("10.0.0.1"), RpcAddress: net.ParseIP("::ffff:10.0.1.1"), Port: 19042}.Build()
	if got, want := InternalPeerOf(&host).RPCAddress, netip.MustParseAddrPort("10.0.1.1:19042"); got != want {
		t.Fatalf("RPCAddress = %v, want %v", got, want)
	}
	for _, rpc := range []net.IP{nil, net.IPv4zero} {
		host := HostInfoBuilder{ConnectAddress: net.ParseIP("10.0.0.1"), RpcAddress: rpc, Port: 9042}.Build()
		if got := InternalPeerOf(&host).RPCAddress; got.IsValid() {
			t.Fatalf("rpc_address %v: RPCAddress = %v, want the zero AddrPort", rpc, got)
		}
	}
}
