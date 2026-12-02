// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package endpoint

import (
	"context"
	"net/netip"
	"strings"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
)

// TestMapTranslatorsValidate checks that the map translators' Validate, a
// cql.Validator method config.ConfigBuilder.Build calls, rejects values
// that cannot be dialed and accepts bare hosts.
func TestMapTranslatorsValidate(t *testing.T) {
	ip := netip.MustParseAddr("192.0.2.1")
	ap := netip.MustParseAddrPort("192.0.2.1:9042")
	for name, test := range map[string]struct {
		tr   Translator
		want string
	}{
		"host with port":    {MapTranslator(map[netip.Addr]string{ip: "10.0.0.10:9043"}), "a host with a port"},
		"empty host":        {MapTranslator(map[netip.Addr]string{ip: ""}), "an empty host"},
		"not a host":        {MapTranslator(map[netip.Addr]string{ip: "a/b"}), "not a host name"},
		"ok IP":             {MapTranslator(map[netip.Addr]string{ip: "::ffff:10.0.0.1"}), ""},
		"ok name":           {MapTranslator(map[netip.Addr]string{ip: "node1.example.com"}), ""},
		"Address port 0":    {MapAddrPortTranslator(map[netip.AddrPort]Address{ap: {Host: "lb"}}), "port 0"},
		"Address no host":   {MapAddrPortTranslator(map[netip.AddrPort]Address{ap: {Port: 1}}), "an empty host"},
		"Address host:port": {MapAddrPortTranslator(map[netip.AddrPort]Address{ap: {Host: "lb:1", Port: 1}}), "a host with a port"},
		"ok Address":        {MapAddrPortTranslator(map[netip.AddrPort]Address{ap: {Host: "lb", Port: 19042}}), ""},
		"ok Address IPv6":   {MapAddrPortTranslator(map[netip.AddrPort]Address{ap: {Host: "[fd00::1]", Port: 19042}}), ""},
	} {
		err := test.tr.(cql.Validator).Validate()
		switch {
		case test.want == "" && err != nil:
			t.Errorf("%s: Validate = %v, want nil", name, err)
		case test.want != "" && (err == nil || !strings.Contains(err.Error(), test.want)):
			t.Errorf("%s: Validate = %v, want an error containing %q", name, err, test.want)
		}
	}
}

// TestMapTranslator checks that MapTranslator keeps the port, maps to an IP
// or a DNS name, leaves an unmapped address unchanged, fails an empty host,
// unmaps IPv4-in-IPv6 and copies its map.
func TestMapTranslator(t *testing.T) {
	addrs := map[netip.Addr]string{
		netip.MustParseAddr("203.0.113.10"):        "10.0.0.10",
		netip.MustParseAddr("::ffff:203.0.113.11"): "::ffff:10.0.0.11",
		netip.MustParseAddr("203.0.113.13"):        "node3.db.example.com",
		netip.MustParseAddr("203.0.113.14"):        "",
	}
	tr := MapTranslator(addrs)
	addrs[netip.MustParseAddr("203.0.113.12")] = "10.0.0.12"
	for in, want := range map[string]Address{
		"203.0.113.10:19042":         {Host: "10.0.0.10", Port: 19042},
		"[::ffff:203.0.113.10]:9042": {Host: "10.0.0.10", Port: 9042},
		"203.0.113.11:9142":          {Host: "10.0.0.11", Port: 9142},
		"203.0.113.13:19142":         {Host: "node3.db.example.com", Port: 19142},
		"203.0.113.12:9042":          {Host: "203.0.113.12", Port: 9042},
		"[2001:db8::1]:9042":         {Host: "2001:db8::1", Port: 9042},
	} {
		got, err := tr.Translate(context.Background(), Peer{}, netip.MustParseAddrPort(in), PortCQL)
		if err != nil || got != want {
			t.Errorf("Translate(%s) = %v, %v; want %v", in, got, err, want)
		}
	}
	if got, err := tr.Translate(context.Background(), Peer{}, netip.MustParseAddrPort("203.0.113.14:9042"), PortCQL); err == nil || got != (Address{}) {
		t.Errorf("Translate of an IP mapped to \"\" = %v, %v; want an error", got, err)
	}
}

// TestMapAddrPortTranslator checks that MapAddrPortTranslator maps each
// address and port on its own, leaves an unmapped one unchanged, unmaps
// IPv4-in-IPv6 keys and lookups, and copies its map.
func TestMapAddrPortTranslator(t *testing.T) {
	addrs := map[netip.AddrPort]Address{
		netip.MustParseAddrPort("172.18.0.2:9042"):          {Host: "localhost", Port: 19042},
		netip.MustParseAddrPort("172.18.0.2:19042"):         {Host: "localhost", Port: 19043},
		netip.MustParseAddrPort("[::ffff:172.18.0.3]:9042"): {Host: "127.0.0.1", Port: 29042},
	}
	tr := MapAddrPortTranslator(addrs)
	addrs[netip.MustParseAddrPort("172.18.0.4:9042")] = Address{Host: "localhost", Port: 39042}
	for in, want := range map[string]Address{
		"172.18.0.2:9042":          {Host: "localhost", Port: 19042},
		"172.18.0.2:19042":         {Host: "localhost", Port: 19043},
		"[::ffff:172.18.0.2]:9042": {Host: "localhost", Port: 19042},
		"172.18.0.3:9042":          {Host: "127.0.0.1", Port: 29042},
		"172.18.0.2:9142":          {Host: "172.18.0.2", Port: 9142},
		"172.18.0.4:9042":          {Host: "172.18.0.4", Port: 9042},
	} {
		got, err := tr.Translate(context.Background(), Peer{}, netip.MustParseAddrPort(in), PortCQL)
		if err != nil || got != want {
			t.Errorf("Translate(%s) = %v, %v; want %v", in, got, err, want)
		}
	}
}
