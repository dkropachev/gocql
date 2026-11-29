/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
/*
 * Content before git sha 34fdeebefcbf183ed7f916f931aa0586fdaa1b40
 * Copyright (c) 2016, The Gocql authors,
 * provided under the BSD-3-Clause License.
 * See the NOTICE file distributed with this work for additional information.
 */

package cluster

import (
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/scylladb/gocql/v2/internal/endpoint"
	logging "github.com/scylladb/gocql/v2/internal/logging"
	metadata2 "github.com/scylladb/gocql/v2/metadata"
)

type hostTokens struct {
	// token is end (inclusive) of token range these hosts belong to
	token endpoint.Token
	hosts []*endpoint.HostInfo
}

// tokenRingReplicas maps token ranges to list of replicas.
// The elements in tokenRingReplicas are sorted by token ascending.
// The range for a given item in tokenRingReplicas starts after preceding range and ends with the token specified in
// token. The end token is part of the range.
// The lowest (i.e. index 0) range wraps around the ring (its preceding range is the one with largest index).
type tokenRingReplicas []hostTokens

func (h tokenRingReplicas) Less(i, j int) bool {
	return h[i].token.Less(h[j].token)
}
func (h tokenRingReplicas) Len() int      { return len(h) }
func (h tokenRingReplicas) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

func (h tokenRingReplicas) replicasFor(t endpoint.Token) *hostTokens {
	if len(h) == 0 {
		return nil
	}

	p := sort.Search(len(h), func(i int) bool {
		return !h[i].token.Less(t)
	})

	if p >= len(h) {
		// rollover
		p = 0
	}

	return &h[p]
}

// replicasForInt64 is replicasFor specialized for an already-unboxed int64Token,
// avoiding a Token-interface comparison on every token-aware routing decision.
func (h tokenRingReplicas) replicasForInt64(t endpoint.InternalInt64Token) *hostTokens {
	if len(h) == 0 {
		return nil
	}

	p := sort.Search(len(h), func(i int) bool {
		if ht, ok := h[i].token.(endpoint.InternalInt64Token); ok {
			return ht >= t
		}
		// Ring token type differs from int64Token (mismatched partitioner) —
		// fall back to the boxed comparison, matching replicasFor's panic-or-not parity.
		return !h[i].token.Less(t)
	})

	if p >= len(h) {
		// rollover
		p = 0
	}

	return &h[p]
}

type placementStrategy interface {
	InternalReplicaMap(tokenRing *InternalTokenRing) tokenRingReplicas
	InternalReplicationFactor(dc string) int
}

func getReplicationFactorFromOpts(val string) (int, error) {
	n, err := strconv.Atoi(val)
	if err != nil {
		return 0, fmt.Errorf("invalid replication_factor %q: %w", val, err)
	}
	if n < 0 {
		return 0, fmt.Errorf("invalid replication_factor %d", n)
	}
	return n, nil
}

func getStrategy(ks *metadata2.Keyspace, logger *slog.Logger) placementStrategy {
	logger = logging.Or(logger)
	switch {
	case strings.Contains(ks.Replication.Class, "SimpleStrategy"):
		rf, err := getReplicationFactorFromOpts(ks.Replication.Options["replication_factor"])
		if err != nil {
			logger.Warn("unparsable replication factor; keyspace not token-aware", logging.KeyKeyspace, ks.Name, logging.Err(err))
			return nil
		}
		return &simpleStrategy{rf: rf}
	case strings.Contains(ks.Replication.Class, "NetworkTopologyStrategy"):
		dcs := make(map[string]int)
		for dc, rf := range ks.Replication.Options {
			if dc == "class" {
				continue
			}

			rf, err := getReplicationFactorFromOpts(rf)
			if err != nil {
				logger.Warn("unparsable replication factor; skipping DC", logging.KeyKeyspace, ks.Name, logging.KeyDC, dc, logging.Err(err))
				// skip DC if the rf is invalid/unsupported, so that we can at least work with other working DCs.
				continue
			}

			dcs[dc] = rf
		}
		return &networkTopology{dcs: dcs}
	case strings.Contains(ks.Replication.Class, "LocalStrategy"):
		return nil
	default:
		logger.Debug("unsupported replication strategy; keyspace not token-aware", logging.KeyKeyspace, ks.Name, "strategy", ks.Replication.Class)
		return nil
	}
}

type simpleStrategy struct {
	rf int
}

func (s *simpleStrategy) InternalReplicationFactor(dc string) int {
	return s.rf
}

func (s *simpleStrategy) InternalReplicaMap(tokenRing *InternalTokenRing) tokenRingReplicas {
	tokens := tokenRing.InternalTokens
	ring := make(tokenRingReplicas, len(tokens))

	for i, th := range tokens {
		// The RF comes from the server and has no upper bound; a token
		// never has more replicas than the ring has tokens.
		replicas := make([]*endpoint.HostInfo, 0, min(s.rf, len(tokens)))
		seen := make(map[*endpoint.HostInfo]bool)

		for j := 0; j < len(tokens) && len(replicas) < s.rf; j++ {
			h := tokens[(i+j)%len(tokens)]
			if !seen[h.InternalHost] {
				replicas = append(replicas, h.InternalHost)
				seen[h.InternalHost] = true
			}
		}

		ring[i] = hostTokens{token: th.InternalToken, hosts: replicas}
	}

	sort.Sort(ring)

	return ring
}

type networkTopology struct {
	dcs map[string]int
}

func (n *networkTopology) InternalReplicationFactor(dc string) int {
	return n.dcs[dc]
}

func (n *networkTopology) haveRF(replicaCounts map[string]int) bool {
	if len(replicaCounts) != len(n.dcs) {
		return false
	}

	for dc, rf := range n.dcs {
		if rf != replicaCounts[dc] {
			return false
		}
	}

	return true
}

func (n *networkTopology) InternalReplicaMap(tokenRing *InternalTokenRing) tokenRingReplicas {
	dcRacks := make(map[string]map[string]struct{}, len(n.dcs))
	// skipped hosts in a dc
	skipped := make(map[string][]*endpoint.HostInfo, len(n.dcs))
	// number of replicas per dc
	replicasInDC := make(map[string]int, len(n.dcs))
	// dc -> racks
	seenDCRacks := make(map[string]map[string]struct{}, len(n.dcs))

	for _, h := range tokenRing.InternalHosts {
		dc := h.DataCenter()
		rack := h.Rack()

		racks, ok := dcRacks[dc]
		if !ok {
			racks = make(map[string]struct{})
			dcRacks[dc] = racks
		}
		racks[rack] = struct{}{}
	}

	for dc, racks := range dcRacks {
		replicasInDC[dc] = 0
		seenDCRacks[dc] = make(map[string]struct{}, len(racks))
	}

	tokens := tokenRing.InternalTokens
	replicaRing := make(tokenRingReplicas, 0, len(tokens))

	// The RFs come from the server and have no upper bound, so their sum
	// is capped at the token count, more replicas than a token can have
	// (they are distinct hosts); the cap also keeps the sum from
	// overflowing.
	var totalRF int
	for _, rf := range n.dcs {
		totalRF = min(totalRF+min(rf, len(tokens)), len(tokens))
	}

	for i, th := range tokenRing.InternalTokens {
		if rf := n.dcs[th.InternalHost.DataCenter()]; rf == 0 {
			// skip this token since no replica in this datacenter.
			continue
		}

		for k, v := range skipped {
			skipped[k] = v[:0]
		}

		for dc := range n.dcs {
			replicasInDC[dc] = 0
			for rack := range seenDCRacks[dc] {
				delete(seenDCRacks[dc], rack)
			}
		}

		replicas := make([]*endpoint.HostInfo, 0, totalRF)
		for j := 0; j < len(tokens) && (len(replicas) < totalRF && !n.haveRF(replicasInDC)); j++ {
			p := i + j
			if p >= len(tokens) {
				p -= len(tokens)
			}
			h := tokens[p].InternalHost
			// The walk meets a host once per token it owns, so with an RF above
			// the DC's host count it comes back to hosts it has already taken or
			// set aside.
			if slices.Contains(replicas, h) || slices.Contains(skipped[h.DataCenter()], h) {
				continue
			}

			dc := h.DataCenter()
			rack := h.Rack()

			rf := n.dcs[dc]
			if rf == 0 {
				// skip this DC, dont know about it or replication factor is zero
				continue
			} else if replicasInDC[dc] >= rf {
				if replicasInDC[dc] > rf {
					// Invariant: every append is guarded by rf.
					panic(fmt.Sprintf("replica overflow. rf=%d have=%d in dc %q", rf, replicasInDC[dc], dc))
				}

				// have enough replicas in this DC
				continue
			} else if _, ok := dcRacks[dc][rack]; !ok {
				// dont know about this rack
				continue
			}

			racks := seenDCRacks[dc]
			if _, ok := racks[rack]; ok && len(racks) == len(dcRacks[dc]) {
				// we have been through all the racks and dont have RF yet, add this
				replicas = append(replicas, h)
				replicasInDC[dc]++
			} else if !ok {
				if racks == nil {
					racks = make(map[string]struct{}, 1)
					seenDCRacks[dc] = racks
				}

				// new rack
				racks[rack] = struct{}{}
				replicas = append(replicas, h)
				r := replicasInDC[dc] + 1

				if len(racks) == len(dcRacks[dc]) {
					// if we have been through all the racks, drain the rest of the skipped
					// hosts until we have RF. The next iteration will skip in the block
					// above
					skippedHosts := skipped[dc]
					var k int
					for ; k < len(skippedHosts) && r+k < rf; k++ {
						sh := skippedHosts[k]
						replicas = append(replicas, sh)
					}
					r += k
					skipped[dc] = skippedHosts[k:]
				}
				replicasInDC[dc] = r
			} else {
				// already seen this rack, keep hold of this host incase
				// we dont get enough for rf
				skipped[dc] = append(skipped[dc], h)
			}
		}

		// Invariant, not server data: the walk starts at th's own host,
		// whose datacenter has a positive RF and whose rack is in dcRacks,
		// so the first step always takes it.
		if len(replicas) == 0 {
			panic(fmt.Sprintf("no replicas for token: %v", th.InternalToken))
		} else if !replicas[0].Equal(th.InternalHost) {
			panic(fmt.Sprintf("first replica is not the primary replica for the token: expected %v got %v", replicas[0].ConnectAddress(), th.InternalHost.ConnectAddress()))
		}

		replicaRing = append(replicaRing, hostTokens{token: th.InternalToken, hosts: replicas})
	}

	// Tokens of a datacenter the keyspace does not replicate to have no
	// entry. The replication comes from the server and may name
	// datacenters the ring lacks, so counting datacenters cannot tell
	// whether every token should have one.
	return replicaRing
}
