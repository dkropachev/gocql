// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package routing

import (
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/scylladb/gocql/v2/cql"
	metadata2 "github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/routing"
)

func compactFixture(n int) (*MetadataSnapshot, routing.Info) {
	hosts := make([]HostSnapshot, n+320)
	for i := range hosts {
		binary.BigEndian.PutUint64(hosts[i].HostID[8:], uint64(i+1000))
		hosts[i].Datacenter, hosts[i].Rack = "local", "rack"
		hosts[i].Enabled, hosts[i].Connected, hosts[i].Up, hosts[i].Shards = true, true, true, 4
	}
	replicas := make([]Target, n)
	for i := range replicas {
		// Even small replica sets refer to global host positions above 255.
		replicas[i] = Target{HostID: hosts[len(hosts)-1-i].HostID, ShardID: cql.Option[uint32]{Value: uint32(i % 4), Set: true}}
	}
	m := NewMetadataSnapshot(SnapshotState{
		InternalHosts: hosts, InternalHostIndex: InternalBuildRoutingHostIndex(hosts),
		InternalKeyspaces: map[string]*metadata2.Keyspace{"ks": {Tables: map[string]*metadata2.Table{"table": {Name: "table"}}}},
		InternalRanges:    map[string][]Span{"ks": {{Replicas: replicas}}},
	})
	return m, routing.Info{Keyspace: "ks", Table: "table", Token: cql.Option[int64]{Set: true}, Consistency: cql.ConsistencyQuorum, StatementKind: cql.OrdinaryStatement}
}

func compactDrain(t *testing.T, plan QueryPlan, limit int) []Target {
	t.Helper()
	var targets []Target
	for i := 0; i <= limit; i++ {
		target, ok := InternalNextTarget(plan)
		if !ok {
			return targets
		}
		targets = append(targets, target)
	}
	t.Fatal("routing plan did not terminate")
	return nil
}

// Retain the pre-compaction algorithm as an order oracle. This verifies the
// same PCG draws, rejection threshold and Fisher-Yates order in both modes.
func originalPermutation(n int, seed uint64, conditional bool) []int {
	result := make([]int, n)
	for i := range result {
		result[i] = i
	}
	if conditional {
		return result
	}
	rng := rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)
	for i := n - 1; i > 0; i-- {
		bound := uint64(i + 1)
		threshold := -bound % bound
		v := rng.Uint64()
		for v < threshold {
			v = rng.Uint64()
		}
		j := int(v % bound)
		result[i], result[j] = result[j], result[i]
	}
	return result
}

func codecMust[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func TestCompactPermutation(t *testing.T) {
	t.Run("Plan", func(t *testing.T) {
		t.Run("BoundariesAndOrder", func(t *testing.T) {
			for _, n := range []int{0, 1, 2, 3, 15, 16, 17, 255, 256, 257, 300} {
				for _, seed := range []uint64{0, 1, ^uint64(0)} {
					for _, consistency := range []cql.Consistency{cql.ConsistencyQuorum, cql.ConsistencySerial, cql.ConsistencyLocalSerial} {
						t.Run(fmt.Sprintf("replicas%d/seed%d/consistency%d", n, seed, consistency), func(t *testing.T) {
							m, info := compactFixture(n)
							info.Consistency = consistency
							policy := &InternalRoutingPolicy{InternalOptions: routing.Options{FixedReplicaOrder: true, NoLeaderAware: true}, seed: seed}
							replicas := slices.Clone(SnapshotData(m).InternalRanges["ks"][0].Replicas)
							plan := NewPlan(policy, info, m).(*InternalLazyRoutingPlan)
							if (plan.permutation != nil) != (n > 16) {
								t.Fatal("wrong permutation storage mode", n)
							}
							got := compactDrain(t, plan, len(SnapshotData(m).InternalHosts)+n)
							if len(got) != len(SnapshotData(m).InternalHosts) {
								t.Fatal("host traversal incomplete", len(got))
							}
							wantOrder := originalPermutation(n, seed, consistency == cql.ConsistencySerial || consistency == cql.ConsistencyLocalSerial)
							for i, index := range wantOrder {
								// A replica's route may fall back to any shard, which
								// the snapshot's replicas do not say.
								got[i].AnyShardFallback = false
								if got[i] != replicas[index] {
									t.Fatalf("replica %d: got %+v want %+v", i, got[i], replicas[index])
								}
							}
							seen := make(map[cql.UUID]bool)
							for _, target := range got {
								if seen[target.HostID] {
									t.Fatal("duplicate host", target)
								}
								seen[target.HostID] = true
							}
							if !reflect.DeepEqual(SnapshotData(m).InternalRanges["ks"][0].Replicas, replicas) {
								t.Fatal("mutated published replicas")
							}
						})
					}
				}
			}
		})

		t.Run("LocalityLeaderLatencyAndFallback", func(t *testing.T) {
			for _, n := range []int{16, 17} {
				for _, leader := range []bool{false, true} {
					for _, slow := range []bool{false, true} {
						for _, fallback := range []routing.RemoteFallback{routing.RemoteNone, routing.RemoteNonLocal} {
							remote := fallback != routing.RemoteNone
							t.Run(fmt.Sprintf("replicas%d/leader%t/slow%t/remote%t", n, leader, slow, remote), func(t *testing.T) {
								m, info := compactFixture(0)
								hosts := SnapshotData(m).InternalHosts[:8]
								hosts[1].Rack = "other"
								hosts[2].Datacenter, hosts[2].Rack = "remote", "other"
								hosts[4].Connected = false
								hosts[5].Datacenter, hosts[5].Connected = "remote", false
								hosts[6].Enabled = false
								hosts[7].Up = false
								SnapshotData(m).InternalHosts = hosts
								SnapshotData(m).InternalHostIndex = InternalBuildRoutingHostIndex(hosts)
								target := func(i int, shard uint32) Target {
									return Target{HostID: hosts[i].HostID, ShardID: cql.Option[uint32]{Value: shard, Set: true}}
								}
								replicas := []Target{target(2, 0), target(1, 1), target(0, 0), target(0, 1), target(6, 0), target(4, 0), target(7, 0)}
								for len(replicas) < n {
									replicas = append(replicas, Target{HostID: cql.UUID{0: 255, 15: byte(len(replicas))}})
								}
								SnapshotData(m).InternalKeyspaces["ks"].Replication.Consistency = cql.Some(metadata2.ConsistencyGlobal)
								var root *InternalTabletRangeTree
								root = root.Put(1, &InternalTabletRange{InternalSpan: Span{Start: -1, End: 1, Replicas: replicas}, InternalVersion: cql.Option[uint64]{Set: true}})
								var placements *tabletPlacementTree
								SnapshotData(m).InternalPlacements = placements.Put(InternalMetadataTable{InternalKeyspace: "ks", InternalTable: "table"}, InternalTabletPlacement{InternalRanges: root})
								policy := &InternalRoutingPolicy{InternalOptions: routing.Options{NoLeaderAware: !leader, Datacenter: "local", Rack: "rack", Remote: routing.RemoteOptions{Fallback: fallback}, FixedReplicaOrder: true}}
								if slow {
									policy.InternalDecisions.Store(&InternalRoutingDecisions{InternalSlow: map[cql.UUID]time.Time{hosts[2].HostID: time.Now().Add(time.Hour)}})
								}
								info.StatementKind = cql.ConditionalStatement
								got := compactDrain(t, NewPlan(policy, info, m), len(hosts)+n)
								want := []Target{target(0, 0), target(0, 1), target(1, 1)}
								if remote && !slow && !leader {
									want = append(want, target(2, 0))
								}
								for _, i := range []int{3, 4, 7} {
									want = append(want, Target{HostID: hosts[i].HostID})
								}
								if remote {
									want = append(want, Target{HostID: hosts[5].HostID})
								}
								if remote && leader && !slow {
									want = append([]Target{target(2, 0)}, want...)
								}
								if remote && slow {
									want = append(want, target(2, 0))
								}
								// A conditional plan does not fall back from a shard:
								// no target has AnyShardFallback.
								if !reflect.DeepEqual(got, want) {
									t.Fatalf("got %+v\nwant %+v", got, want)
								}
							})
						}
					}
				}
			}
		})

		t.Run("PlacementInvalidation", func(t *testing.T) {
			for _, n := range []int{16, 17, 257} {
				for _, consumed := range []int{0, 1} {
					t.Run(fmt.Sprintf("replicas%d/consumed%d", n, consumed), func(t *testing.T) {
						m, info := compactFixture(n)
						signal := new(atomic.Uint64)
						SnapshotData(m).InternalPlacementSignal = signal
						policy := &InternalRoutingPolicy{InternalOptions: routing.Options{FixedReplicaOrder: true, NoLeaderAware: true}}
						// A second pass must also remain clear of stale inline and int indexes.
						policy.InternalDecisions.Store(&InternalRoutingDecisions{InternalSlow: map[cql.UUID]time.Time{SnapshotData(m).InternalHosts[0].HostID: time.Now().Add(time.Hour)}})
						plan := NewPlan(policy, info, m).(*InternalLazyRoutingPlan)
						seen := make(map[cql.UUID]bool)
						if consumed != 0 {
							target, ok := InternalNextTarget(plan)
							if !ok || !target.ShardID.Set {
								t.Fatal("missing initial replica")
							}
							seen[target.HostID] = true
						}
						signal.Add(1)
						for _, target := range compactDrain(t, plan, len(SnapshotData(m).InternalHosts)) {
							if target.ShardID.Set {
								t.Fatal("stale replica shard after invalidation", target)
							}
							if seen[target.HostID] {
								t.Fatal("duplicate invalidated destination", target)
							}
							seen[target.HostID] = true
						}
						if len(seen) != len(SnapshotData(m).InternalHosts) {
							t.Fatal("invalidated plan omitted hosts", len(seen))
						}
						if plan.replicas != nil || plan.permutation != nil || plan.leader.Set {
							t.Fatal("retained invalid placement")
						}
					})
				}
			}
		})

		t.Run("ConcurrentIndependent", func(t *testing.T) {
			for _, n := range []int{16, 17, 257} {
				m, info := compactFixture(n)
				policy := &InternalRoutingPolicy{InternalOptions: routing.Options{NoLeaderAware: true}}
				var wg sync.WaitGroup
				for range 16 {
					wg.Add(1)
					go func() {
						defer wg.Done()
						for range 4 {
							plan := NewPlan(policy, info, m)
							seen := make(map[cql.UUID]bool)
							for _, target := range compactDrain(t, plan, len(SnapshotData(m).InternalHosts)) {
								if seen[target.HostID] {
									t.Error("plans shared mutable permutation")
								}
								seen[target.HostID] = true
							}
							if len(seen) != len(SnapshotData(m).InternalHosts) {
								t.Error("concurrent plan incomplete")
							}
						}
					}()
				}
				wg.Wait()
			}
		})
	})

	t.Run("Layout", func(t *testing.T) {
		t.Logf("pointer_bytes=%d target_bytes=%d plan_bytes=%d", unsafe.Sizeof(uintptr(0)), unsafe.Sizeof(Target{}), unsafe.Sizeof(InternalLazyRoutingPlan{}))
		if unsafe.Sizeof(uintptr(0)) == 8 && unsafe.Sizeof(InternalLazyRoutingPlan{}) != 448 {
			t.Fatal("unexpected compact plan layout")
		}
	})

	t.Run("Permutation", func(t *testing.T) {
		// A policy that does not shuffle per request applies, for each replica
		// count, the permutation it computed once when it was made.
		t.Run("FixedMatchesShuffle", func(t *testing.T) {
			p := codecMust(NewRoutingPolicy(routing.Options{FixedReplicaOrder: true, NoLeaderAware: true})).(*InternalRoutingPolicy)
			for n := 0; n <= 16; n++ {
				want := originalPermutation(n, p.seed, false)
				for i, v := range want {
					if int(p.fixed[n][i]) != v {
						t.Fatalf("replicas %d: fixed %v, want %v", n, p.fixed[n][:n], want)
					}
				}
			}
			if shuffled := codecMust(NewRoutingPolicy(routing.Options{NoLeaderAware: true})).(*InternalRoutingPolicy); shuffled.fixed != nil {
				t.Fatal("per-request shuffle kept a fixed permutation")
			}
		})
	})
}
