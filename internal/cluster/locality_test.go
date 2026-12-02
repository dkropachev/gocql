// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cluster

import (
	"errors"
	"net"
	"strings"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	implEndpoint "github.com/scylladb/gocql/v2/internal/endpoint"
	"github.com/scylladb/gocql/v2/internal/routing"
	"github.com/scylladb/gocql/v2/internal/settings"
	publicRouting "github.com/scylladb/gocql/v2/routing"
)

// TestLocalityUnset checks when the session's configuration leaves the local
// datacenter to Connect to infer.
func TestLocalityUnset(t *testing.T) {
	withPolicy := func(p routing.RoutingPolicy) settings.Config {
		c := settings.DefaultConfig("h")
		profile := *c.DefaultProfile
		profile.Routing = p
		c.DefaultProfile = &profile
		return c
	}
	if !localityUnset(settings.DefaultConfig("h")) {
		t.Fatal("the default config sets a locality")
	}
	local := settings.DefaultConfig("h")
	local.LocalDatacenter = "a"
	own := codecMustPolicy(t, publicRouting.Options{Datacenter: "a"})
	for name, c := range map[string]settings.Config{
		"session locality": local,
		"policy locality":  withPolicy(own),
		"custom policy":    withPolicy(routing.EngineOf(fakeRoutingPolicy{})),
		"no profile":       {},
	} {
		if localityUnset(c) {
			t.Errorf("%s: locality unset", name)
		}
	}
}

// TestInferLocalDatacenter checks that Connect takes the local datacenter
// from the contact points, or from a single-datacenter cluster, and fails a
// multi-datacenter cluster whose contact points span datacenters.
func TestInferLocalDatacenter(t *testing.T) {
	host := func(ip string, dc string, id byte) *implEndpoint.HostInfo {
		h := new(implEndpoint.HostInfo)
		implEndpoint.HostInfoData(h).InternalConnectAddress = net.ParseIP(ip)
		implEndpoint.HostInfoData(h).InternalPort = 9042
		implEndpoint.HostInfoData(h).InternalDataCenter = dc
		if id != 0 {
			implEndpoint.HostInfoData(h).InternalHostId = cql.UUID{15: id}
		}
		return h
	}
	cluster := func(hosts ...*implEndpoint.HostInfo) map[string]*implEndpoint.HostInfo {
		m := make(map[string]*implEndpoint.HostInfo, len(hosts))
		for _, h := range hosts {
			m[h.HostID()] = h
		}
		return m
	}
	twoDCs := cluster(host("10.0.0.1", "dc1", 1), host("10.0.0.2", "dc1", 2), host("10.0.1.1", "dc2", 3))
	core := func(config settings.Config) *Core {
		s := new(Core)
		s.ConfigureV2Peripheral(config)
		return s
	}
	localDC := func(s *Core) string {
		p := s.Peripheral()
		p.InternalMu.RLock()
		defer p.InternalMu.RUnlock()
		return p.InternalConfig.LocalDatacenter
	}
	for _, tc := range []struct {
		name     string
		contacts []*implEndpoint.HostInfo
		control  *implEndpoint.HostInfo
		hosts    map[string]*implEndpoint.HostInfo
		want     string
	}{
		{name: "ContactPointsOfOneDC", contacts: []*implEndpoint.HostInfo{host("10.0.0.1", "", 0), host("10.0.0.2", "", 0)}, hosts: twoDCs, want: "dc1"},
		{name: "ContactPointOfTheOtherDC", contacts: []*implEndpoint.HostInfo{host("10.0.1.1", "", 0)}, hosts: twoDCs, want: "dc2"},
		// A contact point whose address the cluster does not advertise, as
		// behind NAT, still names the control connection's host by its ID.
		{name: "ControlHostByID", contacts: []*implEndpoint.HostInfo{host("192.0.2.1", "", 0)}, control: host("192.0.2.1", "", 3), hosts: twoDCs, want: "dc2"},
		{name: "SingleDC", contacts: []*implEndpoint.HostInfo{host("192.0.2.1", "", 0)}, hosts: cluster(host("10.0.0.1", "dc1", 1), host("10.0.0.2", "dc1", 2)), want: "dc1"},
		{name: "NoDatacenters", contacts: []*implEndpoint.HostInfo{host("10.0.0.1", "", 0)}, hosts: cluster(host("10.0.0.1", "", 1)), want: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := core(settings.DefaultConfig("h"))
			if err := s.inferLocalDatacenter(tc.contacts, tc.control, tc.hosts); err != nil {
				t.Fatal(err)
			}
			if got := localDC(s); got != tc.want {
				t.Fatalf("local datacenter %q, want %q", got, tc.want)
			}
		})
	}
	for name, contacts := range map[string][]*implEndpoint.HostInfo{
		"ContactPointsOfTwoDCs": {host("10.0.0.1", "", 0), host("10.0.1.1", "", 0)},
		"UnknownContactPoints":  {host("192.0.2.1", "", 0)},
	} {
		t.Run(name, func(t *testing.T) {
			s := core(settings.DefaultConfig("h"))
			err := s.inferLocalDatacenter(contacts, nil, twoDCs)
			v, ok := errors.AsType[*cql.ValidationError](err)
			if !ok || v.Field != "WithLocalDatacenter" || !strings.Contains(err.Error(), "[dc1 dc2]") {
				t.Fatalf("inferLocalDatacenter = %v, want a WithLocalDatacenter ValidationError listing dc1 and dc2", err)
			}
			if got := localDC(s); got != "" {
				t.Fatalf("local datacenter %q after the error", got)
			}
		})
	}
	// A host filter that accepts one datacenter leaves one to infer, and a
	// configured locality is kept.
	t.Run("HostFilter", func(t *testing.T) {
		s := core(settings.DefaultConfig("h"))
		s.privateStorage.InternalCfg.HostFilter = HostFilterFunc(func(h *implEndpoint.HostInfo) bool { return h.DataCenter() == "dc2" })
		if err := s.inferLocalDatacenter([]*implEndpoint.HostInfo{host("10.0.0.1", "", 0)}, nil, twoDCs); err != nil || localDC(s) != "dc2" {
			t.Fatalf("inferLocalDatacenter = %v, local datacenter %q; want dc2", err, localDC(s))
		}
	})
	// WithLocalRack alone leaves the datacenter to infer, and the rack
	// applies inside it.
	t.Run("RackWithoutDatacenter", func(t *testing.T) {
		c := settings.DefaultConfig("h")
		c.LocalRack = "r1"
		s := core(c)
		if err := s.inferLocalDatacenter([]*implEndpoint.HostInfo{host("10.0.1.1", "", 0)}, nil, twoDCs); err != nil || localDC(s) != "dc2" {
			t.Fatalf("inferLocalDatacenter = %v, local datacenter %q; want dc2", err, localDC(s))
		}
		p := s.Peripheral()
		p.InternalMu.RLock()
		rack := p.InternalConfig.LocalRack
		p.InternalMu.RUnlock()
		if rack != "r1" {
			t.Fatalf("local rack %q, want r1", rack)
		}
	})
	t.Run("Configured", func(t *testing.T) {
		c := settings.DefaultConfig("h")
		c.LocalDatacenter = "dc2"
		s := core(c)
		if err := s.inferLocalDatacenter([]*implEndpoint.HostInfo{host("10.0.0.1", "", 0)}, nil, twoDCs); err != nil || localDC(s) != "dc2" {
			t.Fatalf("inferLocalDatacenter = %v, local datacenter %q; want the configured dc2", err, localDC(s))
		}
	})
}

func codecMustPolicy(t *testing.T, o publicRouting.Options) routing.RoutingPolicy {
	t.Helper()
	p, err := routing.NewRoutingPolicy(o)
	if err != nil {
		t.Fatal(err)
	}
	return p
}
