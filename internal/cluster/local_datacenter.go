// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cluster

import (
	"net/netip"
	"slices"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/cqltype"
	implEndpoint "github.com/scylladb/gocql/v2/internal/endpoint"
	routing "github.com/scylladb/gocql/v2/internal/routing"
	"github.com/scylladb/gocql/v2/internal/settings"
)

// localityUnset reports whether config chooses no local datacenter: none of
// its own, and a default routing policy that is built in and names none
// either. Only then does the session's local datacenter decide locality.
func localityUnset(config settings.Config) bool {
	if config.LocalDatacenter != "" || config.DefaultProfile == nil {
		return false
	}
	p, ok := config.DefaultProfile.Routing.(*routing.InternalRoutingPolicy)
	return ok && p.InternalOptions.Datacenter == ""
}

// inferLocalDatacenter chooses the session's local datacenter when its
// configuration sets none (localityUnset), before any pool opens, from the
// hosts that init discovered: the one datacenter every contact point the
// discovered hosts match is in, or the cluster's only datacenter. When the
// accepted hosts span several datacenters and the contact points do not
// name one, it fails with a cql.ValidationError naming WithLocalDatacenter
// and the datacenters seen, since LOCAL_* consistency would otherwise be
// local to whichever coordinator serves a request. contacts are the hosts
// the contact points resolved to, and control the control connection's
// host, which is one of them; hosts are the discovered hosts, keyed by host
// ID. The inferred datacenter is set in the peripheral configuration, which
// the pools, the metadata snapshots and Connect's initV2Peripheral read.
func (s *Core) inferLocalDatacenter(contacts []*implEndpoint.HostInfo, control *implEndpoint.HostInfo, hosts map[string]*implEndpoint.HostInfo) error {
	p := s.Peripheral()
	p.InternalMu.RLock()
	config := p.InternalConfig
	p.InternalMu.RUnlock()
	if !localityUnset(config) {
		return nil
	}
	contactAddrs := make(map[netip.AddrPort]bool, len(contacts))
	contactIDs := make(map[cql.UUID]bool, len(contacts)+1)
	for _, c := range append(slices.Clip(contacts), control) {
		if c == nil {
			continue
		}
		if a := c.ConnectAddrPort(); a.IsValid() {
			contactAddrs[a] = true
		}
		if id := implEndpoint.InternalHostInfoHostUUID(c); !id.IsZero() {
			contactIDs[id] = true
		}
	}
	var clusterDCs, contactDCs []string
	for _, h := range hosts {
		dc := h.DataCenter()
		if dc == "" || s.privateStorage.InternalCfg.FilterHost(h) {
			continue
		}
		if !slices.Contains(clusterDCs, dc) {
			clusterDCs = append(clusterDCs, dc)
		}
		a := h.ConnectAddrPort()
		contact := a.IsValid() && contactAddrs[a] || contactIDs[implEndpoint.InternalHostInfoHostUUID(h)]
		if contact && !slices.Contains(contactDCs, dc) {
			contactDCs = append(contactDCs, dc)
		}
	}
	slices.Sort(clusterDCs)
	slices.Sort(contactDCs)
	var dc string
	switch {
	case len(contactDCs) == 1:
		dc = contactDCs[0]
	case len(clusterDCs) == 1:
		dc = clusterDCs[0]
	case len(clusterDCs) == 0:
		return nil
	default:
		return cqltype.TypeValidation("WithLocalDatacenter", "the cluster has datacenters %v and the contact points are in %v, so the local datacenter cannot be inferred; set it, or name contact points of one datacenter", clusterDCs, contactDCs)
	}
	p.InternalMu.Lock()
	p.InternalConfig.LocalDatacenter = dc
	p.InternalMu.Unlock()
	s.logger().Info("inferred the local datacenter from the contact points; set config.ConfigBuilder.WithLocalDatacenter to choose it", "datacenter", dc)
	return nil
}
