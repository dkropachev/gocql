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
	"github.com/scylladb/gocql/v2/metadata"
	publicRouting "github.com/scylladb/gocql/v2/routing"
)

// TestPolicyLocality checks that the default policy's own datacenter and
// rack are found whatever wraps the built-in policy, and that Connect takes
// them as the session's locality instead of inferring one.
func TestPolicyLocality(t *testing.T) {
	withPolicy := func(p routing.RoutingPolicy) settings.Config {
		c := settings.DefaultConfig("h")
		profile := *c.DefaultProfile
		profile.Routing = p
		c.DefaultProfile = &profile
		return c
	}
	own := publicRouting.NewPolicy(publicRouting.Options{Datacenter: "dc2", Rack: "r2"})
	keep := func(*metadata.Snapshot, metadata.HostSnapshot) bool { return true }
	for name, tc := range map[string]struct {
		config   settings.Config
		dc, rack string
	}{
		"default":        {config: settings.DefaultConfig("h")},
		"no profile":     {},
		"builtin":        {config: withPolicy(codecMustPolicy(t, publicRouting.Options{Datacenter: "dc2", Rack: "r2"})), dc: "dc2", rack: "r2"},
		"FilterHosts":    {config: withPolicy(routing.EngineOf(publicRouting.FilterHosts(own, keep))), dc: "dc2", rack: "r2"},
		"Prefer":         {config: withPolicy(routing.EngineOf(publicRouting.Prefer(own, func(metadata.Route) bool { return true }))), dc: "dc2", rack: "r2"},
		"Concat first":   {config: withPolicy(routing.EngineOf(publicRouting.Concat(own, publicRouting.NewPolicy(publicRouting.Options{Datacenter: "dc1"})))), dc: "dc2", rack: "r2"},
		"Concat second":  {config: withPolicy(routing.EngineOf(publicRouting.Concat(publicRouting.NewPolicy(publicRouting.Options{}), own)))},
		"Forward":        {config: withPolicy(routing.EngineOf(fakeForward{publicRouting.Forward{Policy: own}})), dc: "dc2", rack: "r2"},
		"SingleTarget":   {config: withPolicy(routing.EngineOf(publicRouting.SingleTarget(metadata.Target{HostID: cql.UUID{15: 1}})))},
		"custom policy":  {config: withPolicy(routing.EngineOf(fakeRoutingPolicy{}))},
		"embedded alone": {config: withPolicy(routing.EngineOf(struct{ *publicRouting.Builtin }{own})), dc: "dc2", rack: "r2"},
	} {
		if dc, rack := policyLocality(tc.config); dc != tc.dc || rack != tc.rack {
			t.Errorf("%s: policy locality %q/%q, want %q/%q", name, dc, rack, tc.dc, tc.rack)
		}
	}
	// Connect takes a wrapped policy's datacenter and rack without
	// inferring one, even on an ambiguous multi-datacenter cluster.
	s := new(Core)
	s.ConfigureV2Peripheral(withPolicy(routing.EngineOf(publicRouting.FilterHosts(own, keep))))
	if err := s.inferLocalDatacenter(nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	p := s.Peripheral()
	p.InternalMu.RLock()
	dc, rack := p.InternalConfig.LocalDatacenter, p.InternalConfig.LocalRack
	p.InternalMu.RUnlock()
	if dc != "dc2" || rack != "r2" {
		t.Fatalf("session locality %q/%q, want dc2/r2", dc, rack)
	}
}

// fakeForward is an application's policy that wraps another through
// routing.Forward.
type fakeForward struct{ publicRouting.Forward }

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
	// A wrapped default policy without a datacenter of its own still has
	// the local datacenter inferred, and an ambiguous cluster fails.
	t.Run("WrappedDefault", func(t *testing.T) {
		c := settings.DefaultConfig("h")
		profile := *c.DefaultProfile
		profile.Routing = routing.EngineOf(publicRouting.FilterHosts(publicRouting.NewPolicy(publicRouting.Options{}), func(*metadata.Snapshot, metadata.HostSnapshot) bool { return true }))
		c.DefaultProfile = &profile
		s := core(c)
		if err := s.inferLocalDatacenter([]*implEndpoint.HostInfo{host("10.0.1.1", "", 0)}, nil, twoDCs); err != nil || localDC(s) != "dc2" {
			t.Fatalf("inferLocalDatacenter = %v, local datacenter %q; want dc2", err, localDC(s))
		}
		s = core(c)
		err := s.inferLocalDatacenter([]*implEndpoint.HostInfo{host("10.0.0.1", "", 0), host("10.0.1.1", "", 0)}, nil, twoDCs)
		if v, ok := errors.AsType[*cql.ValidationError](err); !ok || v.Field != "WithLocalDatacenter" {
			t.Fatalf("inferLocalDatacenter = %v, want a WithLocalDatacenter ValidationError", err)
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
