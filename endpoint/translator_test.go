// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package endpoint

import (
	"context"
	"net/netip"
	"testing"
)

// TestMapTranslator checks that MapTranslator keeps the port, leaves an
// unmapped address unchanged, unmaps IPv4-in-IPv6 and copies its map.
func TestMapTranslator(t *testing.T) {
	addrs := map[netip.Addr]netip.Addr{
		netip.MustParseAddr("203.0.113.10"):        netip.MustParseAddr("10.0.0.10"),
		netip.MustParseAddr("::ffff:203.0.113.11"): netip.MustParseAddr("::ffff:10.0.0.11"),
	}
	tr := MapTranslator(addrs)
	addrs[netip.MustParseAddr("203.0.113.12")] = netip.MustParseAddr("10.0.0.12")
	for in, want := range map[string]Address{
		"203.0.113.10:19042":         {Host: "10.0.0.10", Port: 19042},
		"[::ffff:203.0.113.10]:9042": {Host: "10.0.0.10", Port: 9042},
		"203.0.113.11:9142":          {Host: "10.0.0.11", Port: 9142},
		"203.0.113.12:9042":          {Host: "203.0.113.12", Port: 9042},
		"[2001:db8::1]:9042":         {Host: "2001:db8::1", Port: 9042},
	} {
		got, err := tr.Translate(context.Background(), Peer{}, netip.MustParseAddrPort(in), PortCQL)
		if err != nil || got != want {
			t.Errorf("Translate(%s) = %v, %v; want %v", in, got, err, want)
		}
	}
}
