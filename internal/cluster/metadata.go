// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cluster

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/internal/binding"
	"github.com/scylladb/gocql/v2/internal/codec"
	connectivity "github.com/scylladb/gocql/v2/internal/connectivity"
	"github.com/scylladb/gocql/v2/internal/cqltype"
	implEndpoint "github.com/scylladb/gocql/v2/internal/endpoint"
	logging "github.com/scylladb/gocql/v2/internal/logging"
	implMetadata "github.com/scylladb/gocql/v2/internal/metadata"
	model "github.com/scylladb/gocql/v2/internal/model"
	implPool "github.com/scylladb/gocql/v2/internal/pool"
	routing "github.com/scylladb/gocql/v2/internal/routing"
	"github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/internal/tablets"
	"github.com/scylladb/gocql/v2/internal/transport"
	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/metrics"
	routing2 "github.com/scylladb/gocql/v2/routing"
)

type v2LatencySummary struct{ p50, p95, p99 time.Duration }

type InternalV2PeripheralState struct {
	routeDiagnostic  error
	vnodeRanges      vnodeRangeCache
	InternalSnapshot atomic.Pointer[routing.MetadataSnapshot]
	// published is closed, and replaced, by every storeSnapshot: a waiter
	// that takes it before reading InternalSnapshot wakes at the next
	// publication.
	published           atomic.Pointer[chan struct{}]
	InternalSubscribers map[*Subscription]struct{}
	partitioners        atomic.Pointer[map[string]routing2.TokenPartitioner] // InternalConfig.Partitioners, for lock-free reads
	schemaEpoch         map[string]uint64
	schemaRevision      map[string]uint64
	tableRevision       map[routing.InternalMetadataTable]uint64
	// schemaEpochs and tableRevisions are copies of InternalSchemaEpoch and
	// InternalTableRevision, replaced whole on every change, that a request
	// reads without the lock when it captures its tablet feedback stamp.
	schemaEpochs   atomic.Pointer[map[string]uint64]
	tableRevisions atomic.Pointer[map[routing.InternalMetadataTable]uint64]
	schemaDropped  map[string]bool
	// incompleteKeyspaces holds the keyspaces of the Schema events the
	// session delivered marked Incomplete, whose refresh failed; the schema
	// retry that next publishes the whole schema delivers a
	// ChangeSchemaComplete for each. incompleteMu guards it.
	incompleteKeyspaces map[string]bool
	// topology holds the hosts the session reported to subscribers, so
	// that each ring refresh delivers a Topology event of each host it
	// added or removed, once.
	topology                      topologyReport
	InternalPreparedRefreshScopes map[string]uint64
	InternalFeedback              map[InternalV2TabletFeedbackKey]InternalV2PendingTabletFeedback
	feedbackWake                  chan struct{}
	InternalDone                  chan struct{}
	latencySummary                atomic.Pointer[v2LatencySummary]
	schemaStale                   map[string]bool
	knownTabletTables             map[routing.InternalMetadataTable]bool
	refreshDiagnostics            []error
	// latencyBatches and latencyTick belong to publishLatencySummary:
	// latencyBatches[i] holds the samples one call took from latency.
	latencyBatches              [10][]time.Duration
	InternalConfig              settings.Config
	_                           [64]byte
	latency                     [v2LatencySlots]atomic.Int64 // latency+1 per slot; 0 is empty
	_                           [64]byte
	workers                     sync.WaitGroup
	InternalPublicationRevision uint64
	preparedRefreshVersion      uint64
	InternalSchemaReconciled    atomic.Uint64
	schemaGeneration            atomic.Uint64
	InternalPlacementEpoch      atomic.Uint64
	// latencyTick indexes the oldest of latencyBatches.
	latencyTick int
	orphans     atomic.Uint64
	// InternalMu guards pending scopes and feedback captures. A prepared
	// conflict reads InternalSchemaReconciled atomically first and takes this
	// lock only once that counter shows a reconcile may have cleared its scope.
	InternalMu             sync.RWMutex
	metricsOnce            sync.Once
	periodicOnce           sync.Once
	InternalFeedbackOnce   sync.Once
	publishMu              sync.Mutex
	hostMu                 sync.Mutex
	InternalFeedbackMu     sync.Mutex
	InternalRetryScheduled atomic.Bool
	schemaRetryNeeded      atomic.Bool
	// incompleteTopology reports that the session delivered a Topology
	// event marked Incomplete, whose ring refresh failed; the ring refresh
	// that next succeeds delivers a ChangeTopologyComplete.
	incompleteTopology atomic.Bool
	// incompleteMu guards incompleteKeyspaces.
	incompleteMu           sync.Mutex
	closed                 bool
	InternalFeedbackResync bool
}

// errNoAgreementHosts is the SchemaAgreementError.Err of an agreement that
// found no host the host filter accepts to wait for, so that an empty set of
// hosts is not mistaken for hosts that agree. It wraps
// cqlerr.ErrNoConnections.
var errNoAgreementHosts error = noAgreementHostsError{}

type noAgreementHostsError struct{}

func (noAgreementHostsError) Error() string { return "gocql: no eligible hosts" }
func (noAgreementHostsError) Unwrap() error { return cqlerr.ErrNoConnections }

func (s *Core) Peripheral() *InternalV2PeripheralState {
	if s == nil {
		return nil
	}
	if p := s.privateStorage.v2Peripheral.Load(); p != nil {
		return p
	}
	p := &InternalV2PeripheralState{InternalSubscribers: make(map[*Subscription]struct{}), schemaEpoch: make(map[string]uint64), schemaRevision: make(map[string]uint64), tableRevision: make(map[routing.InternalMetadataTable]uint64), schemaDropped: make(map[string]bool), schemaStale: make(map[string]bool), InternalFeedback: make(map[InternalV2TabletFeedbackKey]InternalV2PendingTabletFeedback), feedbackWake: make(chan struct{}, 1), knownTabletTables: make(map[routing.InternalMetadataTable]bool), InternalDone: make(chan struct{})}
	p.schemaEpochs.Store(&map[string]uint64{})
	p.tableRevisions.Store(&map[routing.InternalMetadataTable]uint64{})
	published := make(chan struct{})
	p.published.Store(&published)
	if s.privateStorage.v2Peripheral.CompareAndSwap(nil, p) {
		return p
	}
	return s.privateStorage.v2Peripheral.Load()
}
func (s *Core) initV2Peripheral(config settings.Config) error {
	s.ConfigureV2Peripheral(config)
	p := s.Peripheral()
	p.InternalFeedbackOnce.Do(func() { p.InternalStartWorker(func() { sessionRunV2TabletFeedback(s, p) }) })
	p.metricsOnce.Do(func() {
		p.InternalStartWorker(func() {
			ticker := time.NewTicker(time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-p.InternalDone:
					return
				case <-ticker.C:
					p.publishLatencySummary()
				}
			}
		})
	})
	if !s.PublishV2Metadata() {
		return s.v2MetadataPublicationError()
	}
	if config.DefaultProfile != nil {
		if policy := config.DefaultProfile.Routing; policy != nil {
			m := s.Metadata()
			if err := policy.Validate(m); err != nil {
				return err
			}
			if err := usesNoHost(policy, m); err != nil {
				return err
			}
			if c := config.DefaultProfile.Consistency; routing.FallbackNeverApplies(policy, c) {
				s.logger().Warn("the default routing policy's Remote.Fallback is RemoteNonLocal, which applies to no request at the default consistency; use RemoteAll or a non-LOCAL_* consistency for datacenter failover", "consistency", c.String())
			}
		}
	}
	if config.Metadata.PeriodicRefresh > 0 {
		s.Peripheral().periodicOnce.Do(func() {
			s.Peripheral().InternalStartWorker(func() { s.runV2PeriodicRefresh(config.Metadata) })
		})
	}
	return nil
}

// usesNoHost fails when m has hosts the host filter accepts and policy, the
// session's default, validates but uses none of them: Connect then pooled
// every accepted host, so that a failing Validate could report its error,
// and the policy would route nowhere.
func usesNoHost(policy routing.RoutingPolicy, m *routing.MetadataSnapshot) error {
	public := m.Public()
	enabled := 0
	for _, h := range public.Hosts() {
		if !h.Enabled {
			continue
		}
		if routing.UsesHost(policy, public, h) {
			return nil
		}
		enabled++
	}
	if enabled == 0 {
		return nil
	}
	return cqltype.TypeValidation("WithDefaults.RoutingPolicy", "the default routing policy validates but uses none of the %d hosts the host filter accepts", enabled)
}

func (s *Core) ConfigureV2Peripheral(config settings.Config) {
	p := s.Peripheral()
	p.InternalMu.Lock()
	p.InternalConfig = config
	partitioners := config.Partitioners
	p.partitioners.Store(&partitioners)
	p.InternalMu.Unlock()
}
func (s *Core) Metadata() *routing.MetadataSnapshot {
	p := s.Peripheral()
	if p == nil {
		return routing.NewMetadataSnapshot(routing.SnapshotState{InternalMode: metadata.ModeNone})
	}
	if snapshot := p.InternalSnapshot.Load(); snapshot != nil {
		return snapshot
	}
	for {
		s.PublishV2Metadata()
		if snapshot := p.InternalSnapshot.Load(); snapshot != nil {
			return snapshot
		}
	}
}

// LatencyPercentiles returns the session's latency percentiles, zero until
// it has measured enough requests. It only loads the cached summary.
func (s *Core) LatencyPercentiles() (p50, p95, p99 time.Duration) {
	if s == nil {
		return 0, 0, 0
	}
	if summary := s.Peripheral().latencySummary.Load(); summary != nil {
		return summary.p50, summary.p95, summary.p99
	}
	return 0, 0, 0
}

func (s *Core) Metrics() metrics.Snapshot {
	if s == nil {
		return metrics.Snapshot{}
	}
	var result metrics.Snapshot
	if owner := s.CurrentExecution(); owner != nil {
		result = owner.MetricsSnapshot()
	}
	p := s.Peripheral()
	result.Orphans = p.orphans.Load()
	result.Connections = s.privateStorage.InternalPool.Connections()
	if summary := p.latencySummary.Load(); summary != nil {
		result.LatencyP50 = summary.p50
		result.LatencyP95 = summary.p95
		result.LatencyP99 = summary.p99
	}
	return result
}

// InternalSessionPublishV2Metadata publishes a snapshot of the current
// metadata sources. A build loses when a source changes while it runs, and
// every schema event in the cluster changes one, so under concurrent DDL a
// few immediate rebuilds can all lose. That is transient: each change
// publishes again itself. After four immediate attempts it backs off, 1 ms
// doubling up to 100 ms, for about 0.7s in all before reporting failure. It
// reports failure at once when the backoff finds the session closing.
func (s *Core) PublishV2Metadata() bool {
	delay := time.Millisecond
	for attempt := 0; attempt < 16; attempt++ {
		if s.tryPublishV2Metadata() {
			return true
		}
		if attempt >= 3 {
			// Close joins the workers that publish; stop backing off
			// once it has started.
			if s.Closed() {
				return false
			}
			time.Sleep(delay)
			delay = min(2*delay, 100*time.Millisecond)
		}
	}
	return false
}
func (s *Core) tryPublishV2Metadata() bool {
	p := s.Peripheral()
	if p == nil {
		return false
	}
	old := p.InternalSnapshot.Load()
	p.InternalMu.Lock()
	revision := p.InternalPublicationRevision
	stale := maps.Clone(p.schemaStale)
	config := p.InternalConfig
	diagnostics := append([]error(nil), p.refreshDiagnostics...)
	if p.routeDiagnostic != nil {
		diagnostics = append(diagnostics, p.routeDiagnostic)
	}
	p.InternalMu.Unlock()
	m := routing.NewMetadataSnapshot(routing.SnapshotState{InternalGeneration: 1, InternalKeyspaces: make(map[string]*metadata.Keyspace), InternalRanges: make(map[string][]routing.Span), InternalTablets: make(map[routing.InternalMetadataTable][]routing.Span)})
	routing.SnapshotData(m).InternalDiagnostics = diagnostics
	routing.SnapshotData(m).InternalPartitioners = config.Partitioners
	routing.SnapshotData(m).InternalMode = config.Metadata.Mode
	routing.SnapshotData(m).InternalKeyspaceFilter = config.Metadata.Keyspaces
	if old != nil {
		routing.SnapshotData(m).InternalGeneration = routing.SnapshotData(old).InternalGeneration + 1
	}
	var hosts []*implEndpoint.HostInfo
	var topologyRevision uint64
	if s.privateStorage.InternalHostSource != nil {
		s.privateStorage.InternalHostSource.mu.RLock()
		topologyRevision = s.privateStorage.InternalHostSource.revision
		routing.SnapshotData(m).InternalDiagnostics = append(routing.SnapshotData(m).InternalDiagnostics, s.privateStorage.InternalHostSource.diagnostics...)
		for _, h := range s.privateStorage.InternalHostSource.InternalHosts {
			hosts = append(hosts, h)
		}
		s.privateStorage.InternalHostSource.mu.RUnlock()
	}
	var schemaSource *map[string]*metadata.Keyspace
	if s.privateStorage.InternalMetadataDescriber != nil && s.privateStorage.InternalMetadataDescriber.InternalMetadata != nil {
		schemaSource = s.privateStorage.InternalMetadataDescriber.InternalMetadata.privateStorage.InternalKeyspaceMetadata.InternalKeyspaceMap.Load()
	}

	replicaHosts := make([]*implEndpoint.HostInfo, 0, len(hosts))
	validTokens := true
	for _, h := range hosts {
		snapshot, tokens, err := snapshotV2HostTokens(s, h)
		if err != nil {
			routing.SnapshotData(m).InternalDiagnostics = append(routing.SnapshotData(m).InternalDiagnostics, err)
			validTokens = false
		}
		routing.SnapshotData(m).InternalHosts = append(routing.SnapshotData(m).InternalHosts, snapshot)
		if len(tokens) > 0 {
			if routing.SnapshotData(m).InternalHostTokens == nil {
				routing.SnapshotData(m).InternalHostTokens = make(map[cql.UUID][]int64, len(hosts))
			}
			slices.Sort(tokens)
			routing.SnapshotData(m).InternalHostTokens[snapshot.HostID] = tokens
		}
		if routing.SnapshotData(m).InternalPartitioner == "" {
			routing.SnapshotData(m).InternalPartitioner = h.Partitioner()
		}
		if routing.SnapshotData(m).InternalClusterName == "" {
			routing.SnapshotData(m).InternalClusterName = h.ClusterName()
		}
		replicaHosts = append(replicaHosts, func() *implEndpoint.HostInfo {
			opaqueStorageValue := new(implEndpoint.HostInfo)
			implEndpoint.HostInfoData(opaqueStorageValue).InternalHostId = snapshot.HostID
			implEndpoint.HostInfoData(opaqueStorageValue).InternalDataCenter = snapshot.Datacenter
			implEndpoint.HostInfoData(opaqueStorageValue).InternalRack = snapshot.Rack
			implEndpoint.HostInfoData(opaqueStorageValue).InternalTokens = append([]string(nil), h.Tokens()...)
			return opaqueStorageValue
		}())
	}
	sort.Slice(routing.SnapshotData(m).InternalHosts, func(i, j int) bool {
		return routing.SnapshotData(m).InternalHosts[i].HostID.String() < routing.SnapshotData(m).InternalHosts[j].HostID.String()
	})
	if len(hosts) > 0 && len(routing.SnapshotData(m).InternalHosts) == 0 && old != nil {
		return false
	}
	if s.privateStorage.InternalMetadataDescriber != nil && s.privateStorage.InternalMetadataDescriber.InternalMetadata != nil {
		md := s.privateStorage.InternalMetadataDescriber.InternalMetadata
		if schemaSource != nil {
			routing.SnapshotData(m).InternalSchemaSources = *schemaSource
			for name, ks := range *schemaSource {
				if ks != nil {
					if old != nil && routing.SnapshotData(old).InternalSchemaSources[name] == ks && len(implMetadata.KeyspaceData(ks).InternalTablesInvalidated) == 0 {
						routing.SnapshotData(m).InternalKeyspaces[name] = routing.SnapshotData(old).InternalKeyspaces[name]
					} else {
						routing.SnapshotData(m).InternalKeyspaces[name] = implMetadata.InternalCloneV2Keyspace(ks)
					}
				}
			}
		}
		if md.privateStorage.InternalTabletsMetadata != nil && (old == nil || routing.SnapshotData(old).InternalPlacements == nil) {
			md.privateStorage.InternalTabletsMetadata.ForEach(func(ks, table string, entries tablets.TabletEntryList) bool {
				r := make([]routing.Span, len(entries))
				for i, e := range entries {
					r[i] = routing.Span{Start: e.FirstToken(), End: e.LastToken()}
					for _, replica := range e.ReplicasUnsafe() {
						r[i].Replicas = append(r[i].Replicas, metadata.Target{HostID: cql.UUID(replica.HostUUIDValue()), ShardID: cql.Option[uint32]{Value: uint32(replica.ShardID()), Set: replica.ShardID() >= 0}})
					}
				}
				routing.SnapshotData(m).InternalTablets[routing.InternalMetadataTable{InternalKeyspace: ks, InternalTable: table}] = r
				return true
			})
		}
	}
	if old != nil {
		for name, prior := range routing.SnapshotData(old).InternalKeyspaces {
			if routing.SnapshotData(m).InternalKeyspaces[name] == nil && stale[name] {
				routing.SnapshotData(m).InternalKeyspaces[name] = implMetadata.InternalCloneV2Keyspace(prior)
			}
			if current := routing.SnapshotData(m).InternalKeyspaces[name]; current != nil {
				for table := range implMetadata.KeyspaceData(current).InternalTablesInvalidated {
					if priorTable := prior.Tables[table]; priorTable != nil {
						copyKS := implMetadata.InternalCloneV2Keyspace(prior)
						current.Tables[table] = copyKS.Tables[table]
						for name, view := range copyKS.Views {
							if view.BaseTable == table {
								current.Views[name] = view
							}
						}
						for name, index := range copyKS.Indexes {
							if index.Table == table {
								current.Indexes[name] = index
							}
						}
					}
				}
			}
		}
		for table := range routing.SnapshotData(old).InternalTablets {
			if ks := routing.SnapshotData(m).InternalKeyspaces[table.InternalKeyspace]; ks != nil {
				if _, ok := ks.Tables[table.InternalTable]; ok {
					if _, known := routing.SnapshotData(m).InternalTablets[table]; !known {
						routing.SnapshotData(m).InternalTablets[table] = nil
					}
				}
			}
		}
	}
	p.InternalFeedbackMu.Lock()
	for table := range p.knownTabletTables {
		if _, _, err := routing.InternalMetadataSnapshotLookupRanges(m, table.InternalKeyspace, table.InternalTable); err != nil {
			delete(p.knownTabletTables, table)
			continue
		}
		if ks := routing.SnapshotData(m).InternalKeyspaces[table.InternalKeyspace]; ks != nil {
			if _, exists := ks.Tables[table.InternalTable]; exists {
				if _, known := routing.SnapshotData(m).InternalTablets[table]; !known {
					routing.SnapshotData(m).InternalTablets[table] = nil
				}
			}
		}
	}
	p.InternalFeedbackMu.Unlock()
	// Reuse the established replication-strategy placement on private cold-path
	// descriptors. Invalid tokens were rejected before ring construction.
	if routing.SnapshotData(m).InternalPartitioner != "" && validTokens {
		partitioner := routing.SnapshotData(m).InternalPartitioner
		if routing.LookupPartitioner(config.Partitioners, routing.SnapshotData(m).InternalPartitioner) != nil {
			partitioner = "Murmur3Partitioner"
		}
		ring, err := InternalNewTokenRing(partitioner, replicaHosts)
		if err != nil {
			routing.SnapshotData(m).InternalDiagnostics = append(routing.SnapshotData(m).InternalDiagnostics, err)
		} else if _, ok := ring.InternalPartitioner.(InternalMurmur3Partitioner); ok {
			ranges, errs := p.vnodeRanges.build(ring, routing.SnapshotData(m).InternalKeyspaces)
			routing.SnapshotData(m).InternalRanges = ranges
			routing.SnapshotData(m).InternalDiagnostics = append(routing.SnapshotData(m).InternalDiagnostics, errs...)
		} else {
			routing.SnapshotData(m).InternalDiagnostics = append(routing.SnapshotData(m).InternalDiagnostics, cqltype.TypeValidation("partitioner", "no configured int64 partitioner for %q", routing.SnapshotData(m).InternalPartitioner))
		}
	}
	routing.SnapshotData(m).InternalPlacementEpoch = p.InternalPlacementEpoch.Load()
	routing.SnapshotData(m).InternalPlacementSignal = &p.InternalPlacementEpoch
	routing.SnapshotData(m).InternalPlacements = routing.InternalReconcileTabletPlacement(old, m)
	routing.SnapshotData(m).InternalHostIndex = sessionRoutingHostIndex(s, routing.SnapshotData(m).InternalHosts)
	routing.SnapshotData(m).InternalHostIndex.InternalSetLocal(config.LocalDatacenter, config.LocalRack)
	if config.Metadata.Mode != metadata.ModeFull {
		routing.SnapshotData(m).InternalDiagnostics = append(routing.SnapshotData(m).InternalDiagnostics, cqltype.TypeValidation("partitioner", "table partitioners outside loaded metadata disable token routing"))
	}
	for keyspace, ks := range routing.SnapshotData(m).InternalKeyspaces {
		for table, t := range ks.Tables {
			if t != nil && t.Options.Partitioner != "" && routing.LookupPartitioner(config.Partitioners, t.Options.Partitioner) == nil {
				routing.SnapshotData(m).InternalDiagnostics = append(routing.SnapshotData(m).InternalDiagnostics, cqltype.TypeValidation("partitioner", "unknown partitioner %q for %s.%s; token routing disabled", t.Options.Partitioner, keyspace, table))
			}
		}
	}

	if config.DefaultProfile != nil {
		if policy := config.DefaultProfile.Routing; policy != nil {
			if err := policy.Validate(m); err != nil {
				routing.SnapshotData(m).InternalDiagnostics = append(routing.SnapshotData(m).InternalDiagnostics, err)
			}
		}
	}
	// All potentially user-provided hooks above run before the publication gate.
	// A concurrent tombstone/source replacement rejects this entire stale build.
	p.publishMu.Lock()
	defer p.publishMu.Unlock()
	p.InternalMu.Lock()
	defer p.InternalMu.Unlock()
	if p.InternalPublicationRevision != revision || p.InternalSnapshot.Load() != old {
		return false
	}
	if s.privateStorage.InternalHostSource != nil {
		s.privateStorage.InternalHostSource.mu.RLock()
		defer s.privateStorage.InternalHostSource.mu.RUnlock()
		if s.privateStorage.InternalHostSource.revision != topologyRevision {
			return false
		}
	}
	if s.privateStorage.InternalMetadataDescriber != nil && s.privateStorage.InternalMetadataDescriber.InternalMetadata != nil && s.privateStorage.InternalMetadataDescriber.InternalMetadata.privateStorage.InternalKeyspaceMetadata.InternalKeyspaceMap.Load() != schemaSource {
		return false
	}
	s.UpdatePreparedSchemaSnapshot(old, m)
	p.storeSnapshot(m)
	return true
}

// storeSnapshot publishes m and wakes the waiters of MetadataSignal.
func (p *InternalV2PeripheralState) storeSnapshot(m *routing.MetadataSnapshot) {
	p.InternalSnapshot.Store(m)
	next := make(chan struct{})
	close(*p.published.Swap(&next))
}

// MetadataSignal returns a channel closed at the next publication of a
// metadata snapshot, whatever it changes, and one closed when the session
// closes. A caller takes them before it reads Metadata, so that no
// publication falls between the read and the wait.
func (s *Core) MetadataSignal() (published, done <-chan struct{}) {
	p := s.Peripheral()
	return *p.published.Load(), p.InternalDone
}
func snapshotV2Host(s *Core, h *implEndpoint.HostInfo) (metadata.HostSnapshot, error) {
	out, _, err := snapshotV2HostTokens(s, h)
	return out, err
}

// snapshotV2HostTokens is snapshotV2Host with the host's tokens.
func snapshotV2HostTokens(s *Core, h *implEndpoint.HostInfo) (metadata.HostSnapshot, []int64, error) {
	out, tokens, tokenErr := implEndpoint.SnapshotHostTokens(h)
	if h == nil {
		return out, tokens, tokenErr
	}
	if s != nil {
		if cfg, ok := s.v2PoolConfig(); ok {
			if path, _ := connectivity.UnixContact(*cfg); path != "" {
				out.Address, out.AddrPort = path, netip.AddrPort{}
			}
		}
	}
	if s != nil {
		out.Enabled = !s.privateStorage.InternalCfg.FilterHost(h)
		if s.privateStorage.InternalPool != nil {
			pool, ok := s.privateStorage.InternalPool.InternalGetPool(h)
			out.Connected = ok && pool.Size() > 0
		}
	}
	return out, tokens, tokenErr
}

// RefreshMetadata waits for the shared topology refresh under the caller's
// context. Metadata queries themselves use the session metadata timeout.
func (s *Core) RefreshMetadata(ctx context.Context) error {
	if ctx == nil {
		return cqltype.TypeValidation("context", "nil context")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if s == nil || s.Closed() {
		return cqlerr.ErrClosed
	}
	if s.privateStorage.InternalRingRefresher == nil {
		return implMetadata.InternalErrNoControl
	}
	p := s.Peripheral()
	if !p.admitMetadataWork() {
		return cqlerr.ErrClosed
	}
	defer p.workers.Done()
	prev := s.Metadata()
	defer func() { s.publishV2RefreshEvents(prev, "") }()
	var topologyErr error
	select {
	case <-ctx.Done():
		return ctx.Err()
	case err, ok := <-s.privateStorage.InternalRingRefresher.RefreshNow():
		if !ok {
			return cqlerr.ErrClosed
		}
		topologyErr = err
	}
	var routeErr error
	if s.privateStorage.InternalClientRoutesHandler != nil {
		routeErr = s.privateStorage.InternalClientRoutesHandler.refreshContext(ctx)
	}
	schemaErr := s.RefreshV2AllSchema(ctx)
	if topologyErr != nil || routeErr != nil {
		return errors.Join(&cqlerr.PartialRefreshError{Generation: s.Metadata().Generation(), Topology: topologyErr, ClientRoutes: routeErr}, schemaErr)
	}
	return schemaErr
}

// RefreshSchema reloads the schema of one keyspace under the caller's
// context and publishes it. A keyspace the server does not hold is dropped
// from the metadata and reported as an error that wraps
// cqlerr.ErrNoKeyspace; the internal sentinel does not escape.
func (s *Core) RefreshSchema(ctx context.Context, keyspace string) error {
	if ctx == nil {
		return cqltype.TypeValidation("context", "nil context")
	}
	if keyspace == "" {
		return &cql.ValidationError{Field: "keyspace", Err: fmt.Errorf("empty keyspace name: %w", cqlerr.ErrNoKeyspace)}
	}
	if !settings.IsKeyspaceName(keyspace) {
		return &cql.ValidationError{Field: "keyspace", Err: fmt.Errorf("%q is not a keyspace name: RefreshSchema takes the internal name, as metadata.Name returns it: %w", keyspace, cqlerr.ErrNoKeyspace)}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if s == nil || s.Closed() {
		return cqlerr.ErrClosed
	}
	if s.privateStorage.InternalControl == nil {
		return implMetadata.InternalErrNoControl
	}
	prev := s.Metadata()
	err := s.RefreshV2Keyspace(ctx, keyspace)
	s.publishV2RefreshEvents(prev, keyspace)
	if errors.Is(err, implMetadata.InternalErrKeyspaceDoesNotExist) {
		return fmt.Errorf("keyspace %s: %w", keyspace, cqlerr.ErrNoKeyspace)
	}
	return err
}

// readV2SystemRows is the context-bound typed control-query seam. It detaches
// metadata values before releasing each page and never invokes legacy Scan.
func InternalReadV2SystemRows[P, R any](ctx context.Context, conn *transport.Conn, statement binding.Statement[P, R], columns cql.Columns, value P) ([]R, error) {
	if conn == nil {
		return nil, cqltype.TypeValidation("system query", "nil connection")
	}
	return readV2SystemRowsVia(ctx, conn.InternalVersion, conn.InternalGetSystemRequestState().InternalTimeout, conn.InternalExecuteV2System, statement, columns, value)
}
func readV2SystemRowsVia[P, R any](ctx context.Context, version byte, timeout time.Duration, execute func(context.Context, *model.AttemptRequest) (*transport.InternalResponsePage, error), statement binding.Statement[P, R], columns cql.Columns, value P) ([]R, error) {
	if ctx == nil || execute == nil {
		return nil, cqltype.TypeValidation("system query", "nil context or connection")
	}
	if err := binding.ValidateStatement(&statement); err != nil {
		return nil, err
	}
	return implMetadata.ReadRows(ctx, version, timeout, func(ctx context.Context, request *model.AttemptRequest) (*model.ResponseData, error) {
		response, err := execute(ctx, request)
		if response == nil {
			return nil, err
		}
		return &response.ResponseData, err
	}, implMetadata.Query[P, R]{CQL: statement.CQL, Params: statement.Params, Rows: statement.Rows}, columns, value)
}

type agreementPeer struct {
	id      cql.Nullable[cql.UUID]
	version cql.Nullable[cql.UUID]
}

func (s *Core) awaitV2SchemaAgreement(ctx context.Context) (cql.UUID, error) {
	if ctx == nil {
		return cql.UUID{}, cqltype.TypeValidation("schema agreement context", "nil context")
	}
	if s == nil || s.Closed() {
		return cql.UUID{}, cqlerr.ErrClosed
	}
	return s.awaitV2SchemaAgreementUsing(ctx, nil, cql.UUID{})
}
func (s *Core) AwaitV2SchemaAgreementOn(ctx context.Context, conn *transport.Conn) error {
	if ctx == nil || conn == nil || conn.InternalHost == nil {
		return cqltype.TypeValidation("schema agreement", "nil context or coordinator")
	}
	if s == nil || s.Closed() {
		return cqlerr.ErrClosed
	}
	_, err := s.awaitV2SchemaAgreementUsing(ctx, conn, implEndpoint.InternalHostInfoHostUUID(conn.InternalHost))
	return err
}

// awaitV2SchemaAgreementUsing waits for agreement and returns the schema
// version the hosts agreed on.
func (s *Core) awaitV2SchemaAgreementUsing(ctx context.Context, coordinator *transport.Conn, required cql.UUID) (cql.UUID, error) {
	p := s.Peripheral()
	if !p.admitMetadataWork() {
		return cql.UUID{}, cqlerr.ErrClosed
	}
	defer p.workers.Done()
	p.InternalMu.Lock()
	options := p.InternalConfig.Metadata
	p.InternalMu.Unlock()
	timeout := options.AgreementTimeout
	if timeout == 0 {
		timeout = s.privateStorage.InternalCfg.MaxWaitSchemaAgreement
	}
	if timeout <= 0 {
		timeout = time.Minute
	}
	// The agreement's own timeout ends it with ErrRequestTimeout, a
	// driver timeout, unlike the caller's deadline.
	ctx, cancel := context.WithTimeoutCause(ctx, timeout, cqlerr.ErrRequestTimeout)
	defer cancel()
	interval := options.AgreementPoll
	if interval <= 0 {
		interval = 200 * time.Millisecond
	}
	// failure reports the last check's versions and unreachable hosts
	// with the cause.
	var last *cqlerr.SchemaAgreementError
	failure := func(cause error) (cql.UUID, error) {
		if last == nil {
			return cql.UUID{}, &cqlerr.SchemaAgreementError{Err: cause}
		}
		last.Err = cause
		return cql.UUID{}, last
	}
	for {
		if ctx.Err() != nil {
			return failure(context.Cause(ctx))
		}
		if s.Closed() {
			return cql.UUID{}, cqlerr.ErrClosed
		}
		// Retain one immutable scope for this check. A missing enabled host
		// prevents agreement, and so does a down one under AgreementAllHosts;
		// otherwise a down host other than the coordinator is skipped. Each
		// retry takes a fresh snapshot.
		scope := make(map[cql.UUID][]*transport.Conn)
		var skipped []cql.UUID
		for _, h := range routing.SnapshotData(s.Metadata()).InternalHosts {
			if !h.Enabled {
				continue
			}
			if !h.Up && !options.AgreementAllHosts && (coordinator == nil || h.HostID != required) {
				skipped = append(skipped, h.HostID)
				continue
			}
			scope[h.HostID] = s.v2AgreementConnections(h.HostID)
		}
		if coordinator != nil {
			scope[required] = append([]*transport.Conn{coordinator}, scope[required]...)
		}
		if len(scope) == 0 {
			if last == nil && len(skipped) > 0 {
				last = &cqlerr.SchemaAgreementError{Skipped: skipped}
			}
			return failure(errNoAgreementHosts)
		}
		type observation struct {
			err     error
			id      cql.UUID
			version cql.UUID
		}
		results := make(chan observation, len(scope))
		// Fixed worker count bounds goroutines even with large topologies.
		jobs := make(chan struct {
			conns []*transport.Conn
			id    cql.UUID
		}, len(scope))
		for id, conns := range scope {
			jobs <- struct {
				conns []*transport.Conn
				id    cql.UUID
			}{conns: conns, id: id}
		}
		close(jobs)
		var workers sync.WaitGroup
		for i := 0; i < min(16, len(scope)); i++ {
			workers.Add(1)
			go func() {
				defer workers.Done()
				for job := range jobs {
					v, err := readV2AgreementHost(ctx, job.id, job.conns)
					results <- observation{err: err, id: job.id, version: v}
				}
			}()
		}
		workers.Wait()
		close(results)
		check := &cqlerr.SchemaAgreementError{Versions: make(map[cql.UUID]cql.UUID, len(scope)), Skipped: skipped}
		versions := make(map[cql.UUID]bool)
		var terminal error
		for result := range results {
			if result.err != nil {
				check.Unreachable = append(check.Unreachable, result.id)
				if terminalV2AgreementError(result.err) {
					terminal = result.err
				}
			} else {
				check.Versions[result.id] = result.version
				versions[result.version] = true
			}
		}
		slices.SortFunc(check.Unreachable, func(a, b cql.UUID) int { return bytes.Compare(a[:], b[:]) })
		// A check the deadline cut short reports its in-flight reads as
		// unreachable, so the error keeps the last complete check.
		if ctx.Err() != nil && last != nil {
			return failure(context.Cause(ctx))
		}
		last = check
		if terminal != nil {
			return failure(terminal)
		}
		if len(check.Unreachable) == 0 && len(versions) == 1 {
			for version := range versions {
				return version, nil
			}
		}
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return failure(context.Cause(ctx))
		case <-timer.C:
		}
	}
}
func readV2AgreementHost(ctx context.Context, id cql.UUID, conns []*transport.Conn) (cql.UUID, error) {
	stmt := binding.Statement[cql.EmptyParams, agreementPeer]{CQL: "SELECT host_id, schema_version FROM system.local WHERE key = 'local'", Params: cql.NoParams, Rows: cql.Row(cql.Column("host_id", cql.NullableCodec(codec.UUID), func(r *agreementPeer) *cql.Nullable[cql.UUID] { return &r.id }), cql.Column("schema_version", cql.NullableCodec(codec.UUID), func(r *agreementPeer) *cql.Nullable[cql.UUID] { return &r.version }))}
	var last error = cqlerr.ErrNoConnections
	for _, conn := range conns {
		if conn == nil || conn.Closed() {
			continue
		}
		timeout := time.Duration(0)
		if conn.InternalCfg != nil && conn.InternalCfg.TypedConfig != nil {
			timeout = conn.InternalCfg.TypedConfig.Metadata.RequestTimeout
		}
		rows, err := readV2SystemRowsVia(ctx, conn.InternalVersion, timeout, conn.InternalExecuteV2System, stmt, cql.NewColumns(), cql.NoParams)
		if err != nil {
			if terminalV2AgreementError(err) {
				return cql.UUID{}, err
			}
			last = err
			continue
		}
		if len(rows) != 1 || !rows[0].id.Valid || !rows[0].version.Valid || rows[0].id.Value != id || rows[0].version.Value.IsZero() {
			return cql.UUID{}, cqltype.TypeValidation("schema agreement", "missing/mismatched host identity or version")
		}
		return rows[0].version.Value, nil
	}
	return cql.UUID{}, last
}
func terminalV2AgreementError(err error) bool {
	if _, ok := errors.AsType[*cql.ProtocolError](err); ok {
		return true
	}
	if _, ok := errors.AsType[*cql.ValidationError](err); ok {
		return true
	}
	if server, ok := errors.AsType[cqlerr.ServerError](err); ok {
		switch cqlerr.KindOf(server) {
		case cqlerr.KindOverloaded, cqlerr.KindTimeout:
			return false
		}
		return server.Code() != cqlerr.CodeUnprepared
	}
	return false
}
func (s *Core) v2AgreementConnections(id cql.UUID) []*transport.Conn {
	if s.privateStorage.InternalPool == nil {
		return nil
	}
	s.privateStorage.InternalPool.InternalMu.RLock()
	pool := s.privateStorage.InternalPool.InternalHostConnPools[id]
	s.privateStorage.InternalPool.InternalMu.RUnlock()
	if pool == nil {
		return nil
	}
	pool.InternalMu.RLock()
	defer pool.InternalMu.RUnlock()
	if pool.InternalClosed {
		return nil
	}
	var out []*transport.Conn
	switch picker := pool.InternalConnPicker.(type) {
	case *implPool.InternalTypedConnPicker:
		picker.InternalMu.RLock()
		for _, cs := range picker.InternalConns {
			out = append(out, cs...)
		}
		out = append(out, picker.InternalExcess...)
		picker.InternalMu.RUnlock()
	case *implPool.InternalDefaultConnPicker:
		picker.InternalMu.RLock()
		out = append(out, picker.InternalConns...)
		picker.InternalMu.RUnlock()
	case *implPool.InternalScyllaConnPicker:
		picker.InternalMu.RLock()
		out = append(out, picker.InternalConns...)
		out = append(out, picker.InternalExcessConns...)
		picker.InternalMu.RUnlock()
	}
	return out
}

type v2SystemQueryer interface {
	InternalQueryV2System(context.Context, *model.AttemptRequest) (*transport.InternalResponsePage, error)
}

func (c *InternalControlConn) InternalQueryV2System(ctx context.Context, request *model.AttemptRequest) (*transport.InternalResponsePage, error) {
	h := c.InternalGetConn()
	if h == nil || h.InternalConn == nil {
		return nil, cqlerr.ErrNoConnections
	}
	conn, ok := h.InternalConn.(*transport.Conn)
	if !ok {
		return nil, cqltype.TypeValidation("system query", "connection does not support typed requests")
	}
	return conn.InternalExecuteV2System(ctx, request)
}

func (s *Core) RefreshV2AllSchema(ctx context.Context) error {
	p := s.Peripheral()
	if !p.admitMetadataWork() {
		return cqlerr.ErrClosed
	}
	defer p.workers.Done()
	if err := ctx.Err(); err != nil {
		return err
	}
	p.InternalMu.Lock()
	config := p.InternalConfig
	epochs := maps.Clone(p.schemaEpoch)
	revisions := maps.Clone(p.schemaRevision)
	p.InternalMu.Unlock()
	if config.DefaultProfile != nil && config.Metadata.Mode == metadata.ModeNone {
		if !s.PublishV2Metadata() {
			return s.v2MetadataPublicationError()
		}
		return nil
	}
	rows, err := implMetadata.InternalQueryV2SchemaRows(ctx, s.NewSchemaSource(), `SELECT keyspace_name, durable_writes, replication FROM system_schema.keyspaces`, nil, implMetadata.InternalV2DecodeKeyspace())
	if err != nil {
		return err
	}
	keyspaces := make(map[string]*metadata.Keyspace, len(rows))
	allowed := make(map[string]bool, len(config.Metadata.Keyspaces))
	for _, name := range config.Metadata.Keyspaces {
		allowed[name] = true
	}
	for _, row := range rows {
		if row.InternalName == "" {
			return cqltype.TypeValidation("keyspace schema", "missing keyspace identity")
		}
		if _, ok := keyspaces[row.InternalName]; ok {
			return cqltype.TypeValidation("keyspace schema", "duplicate identity %q", row.InternalName)
		}
		if len(allowed) > 0 && !allowed[row.InternalName] {
			continue
		}
		keyspaces[row.InternalName] = implMetadata.InternalV2KeyspaceFromRow(row.InternalName, row)
	}
	if err := implMetadata.InternalReadV2ScyllaKeyspaces(ctx, s.NewSchemaSource(), keyspaces, ""); err != nil {
		return err
	}

	failures := make(map[string]error)

	for name, base := range keyspaces {
		for attempt := 0; attempt < 8; attempt++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			p.InternalMu.Lock()
			epoch := p.schemaEpoch[name]
			revision := p.schemaRevision[name]
			tables := p.captureTableRevisionsLocked(name)
			p.InternalMu.Unlock()
			if attempt > 0 {
				base, err = implMetadata.InternalGetV2KeyspaceMetadata(ctx, s.NewSchemaSource(), name)
				if errors.Is(err, implMetadata.InternalErrKeyspaceDoesNotExist) {
					if s.dropV2KeyspaceIfCurrent(name, epoch, revision) {
						delete(failures, name)
						break
					}
					continue
				}
				if err != nil {
					failures[name] = err
					break
				}
			}
			var ks *metadata.Keyspace
			if config.DefaultProfile != nil && config.Metadata.Mode == metadata.ModeReplication {
				ks = base
				ks.Tables = make(map[string]*metadata.Table)
			} else {
				ks, err = implMetadata.InternalFetchV2Keyspace(ctx, s.NewSchemaSource(), base)
			}
			if err != nil {
				// A DROP can occur after the keyspace enumeration but before its
				// schema reads. Confirm absence before treating it as stale data.
				dropped, probeErr := s.confirmV2DroppedKeyspace(ctx, name)
				if dropped {
					delete(failures, name)
					break
				}
				if probeErr != nil && ctx.Err() != nil {
					return ctx.Err()
				}
			} else {
				// Empty table/type result sets are legal, so they cannot by
				// themselves reveal a keyspace dropped during this fetch.
				current, checkErr := implMetadata.InternalGetV2KeyspaceMetadata(ctx, s.NewSchemaSource(), name)
				if errors.Is(checkErr, implMetadata.InternalErrKeyspaceDoesNotExist) {
					if s.dropV2KeyspaceIfCurrent(name, epoch, revision) {
						delete(failures, name)
						break
					}
					continue
				}
				if checkErr != nil {
					failures[name] = checkErr
					break
				}
				if current.Replication.Class != base.Replication.Class || !maps.Equal(current.Replication.Options, base.Replication.Options) {
					failures[name] = cqltype.TypeValidation("schema refresh", "replication changed during refresh")
					continue
				}
			}
			p.InternalMu.Lock()
			changed := p.schemaEpoch[name] != epoch || p.schemaRevision[name] != revision || !p.tableRevisionsCurrentLocked(name, tables)
			if changed {
				p.InternalMu.Unlock()
				failures[name] = fmt.Errorf("schema changed during refresh")
				continue
			}
			if err != nil {
				p.InternalMu.Unlock()
				failures[name] = err
				// A concurrent DDL can make one schema read fail while the
				// keyspace is still listed: DESCRIBE no longer finds a keyspace
				// being dropped, or a table being created has no columns yet.
				// Read the keyspace again once that change has landed.
				if attempt < 7 && waitV2SchemaRetry(ctx, attempt) {
					continue
				}
				break
			}
			if s.privateStorage.InternalMetadataDescriber != nil {
				s.invalidateV2ChangedTablets(name, ks)
				s.privateStorage.InternalMetadataDescriber.InternalMetadata.privateStorage.InternalKeyspaceMetadata.InternalSet(name, ks)
				p.schemaRevision[name]++
				delete(p.schemaStale, name)
				delete(p.schemaDropped, name)
			}
			p.InternalMu.Unlock()
			delete(failures, name)
			break
		}
	}

	if s.privateStorage.InternalMetadataDescriber != nil {
		for name := range s.privateStorage.InternalMetadataDescriber.InternalMetadata.privateStorage.InternalKeyspaceMetadata.InternalGet() {
			if len(allowed) > 0 && !allowed[name] {
				continue
			}
			if _, exists := keyspaces[name]; exists {
				continue
			}
			p.InternalMu.Lock()
			if p.schemaEpoch[name] == epochs[name] && p.schemaRevision[name] == revisions[name] {
				p.schemaRevision[name]++
				s.privateStorage.InternalMetadataDescriber.InternalMetadata.privateStorage.InternalKeyspaceMetadata.InternalRemoveKeyspace(name)
				delete(p.schemaStale, name)
				s.privateStorage.InternalMetadataDescriber.RemoveTabletsWithKeyspace(name)
			}
			p.InternalMu.Unlock()
		}
	}
	p.InternalMu.Lock()
	p.refreshDiagnostics = nil
	for name, cause := range failures {
		p.refreshDiagnostics = append(p.refreshDiagnostics, fmt.Errorf("keyspace %s: %w", name, cause))
	}
	p.InternalMu.Unlock()
	p.schemaGeneration.Add(1)
	if !s.PublishV2Metadata() {
		return s.v2MetadataPublicationError()
	}
	if len(failures) > 0 {
		s.scheduleV2SchemaRetry()
		return &cqlerr.PartialRefreshError{Generation: s.Metadata().Generation(), Keyspaces: failures}
	}
	return nil
}
func (s *Core) RefreshV2Keyspace(ctx context.Context, name string) error {
	p := s.Peripheral()
	if !p.admitMetadataWork() {
		return cqlerr.ErrClosed
	}
	defer p.workers.Done()
	return s.refreshV2KeyspaceAttempt(ctx, name, 0)
}
func (s *Core) refreshV2KeyspaceAttempt(ctx context.Context, name string, attempt int) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	p := s.Peripheral()
	p.InternalMu.Lock()
	epoch := p.schemaEpoch[name]
	revision := p.schemaRevision[name]
	tables := p.captureTableRevisionsLocked(name)
	config := p.InternalConfig
	p.InternalMu.Unlock()
	if config.DefaultProfile != nil && (config.Metadata.Mode == metadata.ModeNone || len(config.Metadata.Keyspaces) > 0 && !slices.Contains(config.Metadata.Keyspaces, name)) {
		if !s.PublishV2Metadata() {
			return s.v2MetadataPublicationError()
		}
		return nil
	}
	base, err := implMetadata.InternalGetV2KeyspaceMetadata(ctx, s.NewSchemaSource(), name)
	if errors.Is(err, implMetadata.InternalErrKeyspaceDoesNotExist) {
		p.InternalMu.Lock()
		if p.schemaEpoch[name] == epoch && p.schemaRevision[name] == revision {
			p.schemaRevision[name]++
			s.privateStorage.InternalMetadataDescriber.InternalMetadata.privateStorage.InternalKeyspaceMetadata.InternalRemoveKeyspace(name)
			delete(p.schemaStale, name)
			s.privateStorage.InternalMetadataDescriber.RemoveTabletsWithKeyspace(name)
		}
		p.InternalMu.Unlock()
		if !s.PublishV2Metadata() {
			return s.v2MetadataPublicationError()
		}
		return err
	}
	if err != nil {
		return s.v2SchemaRefreshFailure(name, err)
	}
	var ks *metadata.Keyspace
	if config.DefaultProfile != nil && config.Metadata.Mode == metadata.ModeReplication {
		ks = base
		ks.Tables = make(map[string]*metadata.Table)
	} else {
		ks, err = implMetadata.InternalFetchV2Keyspace(ctx, s.NewSchemaSource(), base)
	}
	if err != nil {
		// As in a full refresh, a concurrent DDL can fail one schema read;
		// confirm a drop, or read the keyspace again once the change landed.
		if dropped, _ := s.confirmV2DroppedKeyspace(ctx, name); dropped {
			if !s.PublishV2Metadata() {
				return s.v2MetadataPublicationError()
			}
			return implMetadata.InternalErrKeyspaceDoesNotExist
		}
		if attempt < 7 && waitV2SchemaRetry(ctx, attempt) {
			return s.refreshV2KeyspaceAttempt(ctx, name, attempt+1)
		}
		return s.v2SchemaRefreshFailure(name, err)
	}
	p.InternalMu.Lock()
	if p.schemaEpoch[name] != epoch || p.schemaRevision[name] != revision || !p.tableRevisionsCurrentLocked(name, tables) {
		p.InternalMu.Unlock()
		if attempt < 7 {
			return s.refreshV2KeyspaceAttempt(ctx, name, attempt+1)
		}
		return &cqlerr.PartialRefreshError{Generation: s.Metadata().Generation(), Keyspaces: map[string]error{name: fmt.Errorf("schema changed during refresh")}}
	}
	s.invalidateV2ChangedTablets(name, ks)
	s.privateStorage.InternalMetadataDescriber.InternalMetadata.privateStorage.InternalKeyspaceMetadata.InternalSet(name, ks)
	p.schemaRevision[name]++
	delete(p.schemaStale, name)
	delete(p.schemaDropped, name)
	p.schemaGeneration.Add(1)
	p.InternalMu.Unlock()
	if !s.PublishV2Metadata() {
		return s.v2MetadataPublicationError()
	}
	return nil
}

// waitV2SchemaRetry waits before reading a keyspace's schema again after a
// failed read, 25 ms doubling per attempt up to 400 ms, and reports whether
// ctx still allows the retry.
func waitV2SchemaRetry(ctx context.Context, attempt int) bool {
	timer := time.NewTimer(min(25*time.Millisecond<<attempt, 400*time.Millisecond))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// markIncompleteKeyspaces records keyspaces whose Schema events were
// delivered Incomplete.
func (p *InternalV2PeripheralState) markIncompleteKeyspaces(keyspaces []string) {
	if len(keyspaces) == 0 {
		return
	}
	p.incompleteMu.Lock()
	defer p.incompleteMu.Unlock()
	if p.incompleteKeyspaces == nil {
		p.incompleteKeyspaces = make(map[string]bool, len(keyspaces))
	}
	for _, ks := range keyspaces {
		p.incompleteKeyspaces[ks] = true
	}
}

// takeIncompleteKeyspaces returns the keyspaces markIncompleteKeyspaces
// recorded, sorted, and forgets them.
func (p *InternalV2PeripheralState) takeIncompleteKeyspaces() []string {
	p.incompleteMu.Lock()
	defer p.incompleteMu.Unlock()
	keyspaces := slices.Sorted(maps.Keys(p.incompleteKeyspaces))
	p.incompleteKeyspaces = nil
	return keyspaces
}

func (s *Core) scheduleV2SchemaRetry() {
	s.Peripheral().schemaRetryNeeded.Store(true)
	s.StartV2SchemaRetry()
}
func (s *Core) StartV2SchemaRetry() {
	p := s.Peripheral()
	if !p.InternalRetryScheduled.CompareAndSwap(false, true) {
		return
	}
	if !p.InternalStartWorker(func() {
		ctx := implMetadata.InternalV2SchemaContext(s.NewSchemaSource())
		timer := time.NewTimer(time.Second)
		defer timer.Stop()
		select {
		case <-p.InternalDone:
			p.InternalRetryScheduled.Store(false)
			return
		case <-ctx.Done():
			p.InternalRetryScheduled.Store(false)
			return
		case <-timer.C:
		}
		p.InternalMu.Lock()
		closed := p.closed
		timeout := p.InternalConfig.Metadata.RequestTimeout
		scopes := maps.Clone(p.InternalPreparedRefreshScopes)
		p.InternalMu.Unlock()
		if closed {
			p.InternalRetryScheduled.Store(false)
			return
		}
		ctx, cancel := InternalExecutionContext(ctx, timeout)
		if p.schemaRetryNeeded.Swap(false) {
			incomplete := p.takeIncompleteKeyspaces()
			if err := s.RefreshV2AllSchema(ctx); err != nil {
				p.schemaRetryNeeded.Store(true)
				p.markIncompleteKeyspaces(incomplete)
			} else {
				// The schema the Incomplete events lacked is published now.
				s.publishV2SchemaComplete(incomplete)
			}
		}
		for keyspace, version := range scopes {
			if err := s.reconcileV2PreparedScope(ctx, keyspace); err == nil {
				p.InternalMu.Lock()
				if p.InternalPreparedRefreshScopes[keyspace] == version {
					delete(p.InternalPreparedRefreshScopes, keyspace)
				}
				p.InternalMu.Unlock()
				p.InternalSchemaReconciled.Add(1)
			}
		}
		cancel()
		p.InternalRetryScheduled.Store(false)
		p.InternalMu.Lock()
		pending := len(p.InternalPreparedRefreshScopes) > 0
		p.InternalMu.Unlock()
		if (pending || p.schemaRetryNeeded.Load()) && !s.Closed() {
			s.StartV2SchemaRetry()
		}
	}) {
		p.InternalRetryScheduled.Store(false)
	}
}

// typedSchemaGeneration deliberately excludes topology and tablet-cache updates.
// Those changes must not invalidate every prepared statement.
//
// It stays out of line so that TypedGeneration, which every execution calls,
// inlines into its callers.
//
// HostMetrics appends a metrics.Host for each host of the session's
// metadata, and for each host pool of a host it does not hold yet, to dst
// and returns the extended slice.
//
//go:noinline
func (s *Core) HostMetrics(dst []metrics.Host) []metrics.Host {
	if s == nil {
		return dst
	}
	return s.privateStorage.InternalPool.AppendHostMetrics(dst, routing.SnapshotData(s.Metadata()).InternalHosts)
}

func sessionTypedSchemaGeneration(s *Core) uint64 {
	p := s.Peripheral()
	if p == nil {
		return 0
	}
	return p.schemaGeneration.Load() + 1
}

// v2LatencySlots is the size of the latency ring.
const v2LatencySlots = 1024

// v2LatencySlot is the ring slot of the request with this id. Consecutive ids
// land at least 8 slots (64 bytes) apart, so concurrent requests write
// different cache lines, and every slot is used once in 1024 consecutive ids.
func v2LatencySlot(id uint64) uint64 {
	return (id%128)*8 + id/128%8
}

// RecordV2Latency records the latency of the request with this id, an
// execution that succeeded. It writes no shared counter: the slot follows
// from the id.
func (s *Core) RecordV2Latency(id uint64, latency time.Duration) {
	if s == nil || latency < 0 {
		return
	}
	s.Peripheral().latency[v2LatencySlot(id)].Store(int64(latency) + 1)
}

// InternalLatencySample returns the latency recorded for the request with
// this id and not yet read by the metrics worker, or false; tests read it.
func (s *Core) InternalLatencySample(id uint64) (time.Duration, bool) {
	v := s.Peripheral().latency[v2LatencySlot(id)].Load()
	return time.Duration(v - 1), v != 0
}

// publishLatencySummary recomputes the percentiles from the samples recorded
// in the last len(latencyBatches) calls, at most len(latency) of them,
// preferring newer calls' samples. Bounding the window by time as well as by
// count keeps the figures current when executions are rare. Each call takes
// the samples out of latency, so a sample is read once, whenever its store
// lands. A slot holds only the latest successful finish among the ids that
// map to it (v2LatencySlot: one id in every 1024), so between two calls the
// ring keeps at most one sample per 1024 consecutive ids, not the last 1024
// finishes. When no sample was stored since the previous call, the previous
// figures stay. Only the metrics worker calls it, once a second.
func (p *InternalV2PeripheralState) publishLatencySummary() {
	batch := p.latencyBatches[p.latencyTick][:0]
	for i := range p.latency {
		if v := p.latency[i].Swap(0); v != 0 {
			batch = append(batch, time.Duration(v-1))
		}
	}
	p.latencyBatches[p.latencyTick] = batch
	p.latencyTick = (p.latencyTick + 1) % len(p.latencyBatches)
	if len(batch) == 0 {
		return
	}
	samples := make([]time.Duration, 0, len(p.latency))
	for k := 1; k <= len(p.latencyBatches) && len(samples) < len(p.latency); k++ {
		b := p.latencyBatches[(p.latencyTick-k+len(p.latencyBatches))%len(p.latencyBatches)]
		samples = append(samples, b[:min(len(b), len(p.latency)-len(samples))]...)
	}
	slices.Sort(samples)
	percentile := func(percent int) time.Duration { return samples[(len(samples)*percent+99)/100-1] }
	p.latencySummary.Store(&v2LatencySummary{p50: percentile(50), p95: percentile(95), p99: percentile(99)})
}

// OrphanCounter is the counter the session's connections add abandoned
// streams to, and Metrics reports as Orphans.
func (s *Core) OrphanCounter() *atomic.Uint64 { return &s.Peripheral().orphans }

func (s *Core) MarkV2SchemaStale(keyspace string, dropped bool) {
	p := s.Peripheral()
	p.InternalMu.Lock()
	if dropped {
		delete(p.schemaStale, keyspace)
	} else {
		p.schemaStale[keyspace] = true
	}
	p.InternalMu.Unlock()
}
func (s *Core) invalidateV2ChangedTablets(keyspace string, current *metadata.Keyspace) {
	if s.privateStorage.InternalMetadataDescriber == nil {
		return
	}
	previous, _ := s.privateStorage.InternalMetadataDescriber.InternalMetadata.privateStorage.InternalKeyspaceMetadata.InternalGetKeyspace(keyspace)
	if previous == nil {
		if m := s.Peripheral().InternalSnapshot.Load(); m != nil {
			previous = routing.SnapshotData(m).InternalKeyspaces[keyspace]
		}
	}
	if previous == nil {
		return
	}
	if !maps.Equal(previous.Replication.Options, current.Replication.Options) || previous.Replication.Class != current.Replication.Class {
		s.privateStorage.InternalMetadataDescriber.RemoveTabletsWithKeyspace(keyspace)
		return
	}
	for name, table := range previous.Tables {
		next := current.Tables[name]
		if next == nil || !table.Equal(next) {
			s.privateStorage.InternalMetadataDescriber.RemoveTabletsWithTable(keyspace, name)
		}
	}
}

func (s *Core) dropV2KeyspaceIfCurrent(name string, epoch uint64, revision ...uint64) bool {
	p := s.Peripheral()
	p.InternalMu.Lock()
	defer p.InternalMu.Unlock()
	if p.schemaEpoch[name] != epoch || len(revision) > 0 && p.schemaRevision[name] != revision[0] {
		return false
	}
	p.schemaRevision[name]++
	if s.privateStorage.InternalMetadataDescriber != nil {
		s.privateStorage.InternalMetadataDescriber.InternalMetadata.privateStorage.InternalKeyspaceMetadata.InternalRemoveKeyspace(name)
		s.privateStorage.InternalMetadataDescriber.RemoveTabletsWithKeyspace(name)
	}
	delete(p.schemaStale, name)
	p.schemaDropped[name] = true
	return true
}
func (s *Core) confirmV2DroppedKeyspace(ctx context.Context, name string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	p := s.Peripheral()
	p.InternalMu.Lock()
	epoch := p.schemaEpoch[name]
	revision := p.schemaRevision[name]
	p.InternalMu.Unlock()
	_, err := implMetadata.InternalGetV2KeyspaceMetadata(ctx, s.NewSchemaSource(), name)
	if errors.Is(err, implMetadata.InternalErrKeyspaceDoesNotExist) {
		return s.dropV2KeyspaceIfCurrent(name, epoch, revision), nil
	}
	return false, err
}

func (s *Core) runV2PeriodicRefresh(options settings.MetadataOptions) {
	ticker := time.NewTicker(options.PeriodicRefresh)
	defer ticker.Stop()
	p := s.Peripheral()
	for {
		select {
		case <-p.InternalDone:
			return
		case <-ticker.C:
		}
		ctx := implMetadata.InternalV2SchemaContext(s.NewSchemaSource())
		timeout := options.RequestTimeout
		ctx, cancel := InternalExecutionContext(ctx, timeout)
		err := s.RefreshMetadata(ctx)
		cancel()
		if err != nil && s.privateStorage.InternalLogger != nil {
			s.logger().Warn("periodic metadata refresh failed", logging.Err(err))
		}
	}
}

func (s *Core) v2MetadataDepthLimit() int {
	p := s.Peripheral()
	p.InternalMu.Lock()
	limit := p.InternalConfig.Limits.MaxMetadataDepth
	p.InternalMu.Unlock()
	if limit <= 0 {
		return 64
	}
	return limit
}

// startWorker serializes admission with shutdown; Add can never race Wait.
func (p *InternalV2PeripheralState) InternalStartWorker(fn func()) bool {
	p.InternalMu.Lock()
	defer p.InternalMu.Unlock()
	if p.closed {
		return false
	}
	p.workers.Add(1)
	go func() { defer p.workers.Done(); fn() }()
	return true
}

func (p *InternalV2PeripheralState) admitMetadataWork() bool {
	p.InternalMu.Lock()
	defer p.InternalMu.Unlock()
	if p.closed {
		return false
	}
	p.workers.Add(1)
	return true
}

// bumpSchemaEpochLocked advances keyspace's schema epoch. Caller holds p.InternalMu.
func (p *InternalV2PeripheralState) bumpSchemaEpochLocked(keyspace string) {
	p.schemaEpoch[keyspace]++
	p.schemaEpochs.Store(new(maps.Clone(p.schemaEpoch)))
}

// InternalBumpTableRevisionLocked advances k's table revision. Caller holds p.InternalMu.
func (p *InternalV2PeripheralState) InternalBumpTableRevisionLocked(k routing.InternalMetadataTable) {
	p.tableRevision[k]++
	p.tableRevisions.Store(new(maps.Clone(p.tableRevision)))
}

func (p *InternalV2PeripheralState) captureTableRevisionsLocked(keyspace string) map[routing.InternalMetadataTable]uint64 {
	out := make(map[routing.InternalMetadataTable]uint64)
	for key, revision := range p.tableRevision {
		if key.InternalKeyspace == keyspace {
			out[key] = revision
		}
	}
	return out
}
func (p *InternalV2PeripheralState) tableRevisionsCurrentLocked(keyspace string, before map[routing.InternalMetadataTable]uint64) bool {
	for key, revision := range p.tableRevision {
		if key.InternalKeyspace == keyspace && before[key] != revision {
			return false
		}
	}
	return true
}

func (s *Core) v2SchemaRefreshFailure(name string, cause error) error {
	p := s.Peripheral()
	p.InternalMu.Lock()
	if !p.schemaDropped[name] {
		p.schemaStale[name] = true
	}
	p.refreshDiagnostics = []error{fmt.Errorf("keyspace %s: %w", name, cause)}
	p.InternalMu.Unlock()
	s.PublishV2Metadata()
	s.scheduleV2SchemaRetry()
	return &cqlerr.PartialRefreshError{Generation: s.Metadata().Generation(), Keyspaces: map[string]error{name: cause}}
}

func (s *Core) v2MetadataPublicationError() error {
	if s.Closed() {
		// PublishV2Metadata stops retrying once Close has started.
		return cqlerr.ErrClosed
	}
	return &cqlerr.PartialRefreshError{Generation: s.Metadata().Generation(), Keyspaces: map[string]error{"<publication>": fmt.Errorf("metadata sources changed throughout publication; refresh again")}}
}

// sessionRoutingHostIndex indexes hosts with the session's routes to
// them, so that plans route to their pools without looking them up.
func sessionRoutingHostIndex(s *Core, hosts []metadata.HostSnapshot) *routing.InternalRoutingHostIndex {
	if s.privateStorage.InternalPool == nil {
		return routing.InternalBuildRoutingHostIndex(hosts)
	}
	return routing.InternalBuildRoutingHostIndexWith(hosts, s.privateStorage.InternalPool.InternalRoute)
}
