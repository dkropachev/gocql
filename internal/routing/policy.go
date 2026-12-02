// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package routing

import (
	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/internal/cqltype"
	"github.com/scylladb/gocql/v2/internal/link"
	"github.com/scylladb/gocql/v2/internal/model"
	"github.com/scylladb/gocql/v2/metadata"
	routing2 "github.com/scylladb/gocql/v2/routing"

	"context"
	"errors"
	"io"
	"math"
	"math/rand/v2"
	"net"
	"sync"
	"sync/atomic"
	"time"

	pool "github.com/scylladb/gocql/v2/internal/pool"
	"github.com/scylladb/gocql/v2/internal/syncx"
	"github.com/scylladb/gocql/v2/internal/wire"
	// PartitionKey is the canonical encoded component stream. It never owns a
	// second serialization of the bound parameters.
)

// validatePartitionKey applies InternalNewPartitionKey's checks
// without building the key.
func validatePartitionKey(cells []model.EncodedCell, indexes []int) error {
	for _, idx := range indexes {
		if idx < 0 || idx >= len(cells) {
			return cqltype.TypeValidation("partition key", "invalid column index")
		}
		c := cells[idx]
		if c.State != cql.CellNull && c.State != cql.CellUnset && c.State != cql.CellPresent {
			return cqltype.TypeValidation("partition key", "invalid cell state")
		}
		if len(indexes) > 1 && c.Body.Len() > 65535 {
			return cqltype.TypeValidation("partition key", "composite component exceeds 65535 bytes")
		}
	}
	return nil
}

func InternalNewPartitionKey(cells []model.EncodedCell, indexes []int) (routing2.PartitionKey, bool, error) {
	if len(indexes) == 0 {
		return *NewPartitionKey(PartitionKeyState{}), false, nil
	}
	missing := false
	for _, idx := range indexes {
		if idx < 0 || idx >= len(cells) {
			return *NewPartitionKey(PartitionKeyState{}), false, cqltype.TypeValidation("partition key", "invalid column index")
		}
		c := cells[idx]
		if c.State == cql.CellNull || c.State == cql.CellUnset {
			missing = true
		} else if c.State != cql.CellPresent {
			return *NewPartitionKey(PartitionKeyState{}), false, cqltype.TypeValidation("partition key", "invalid cell state")
		}
		if len(indexes) > 1 && c.Body.Len() > 65535 {
			return *NewPartitionKey(PartitionKeyState{}), false, cqltype.TypeValidation("partition key", "composite component exceeds 65535 bytes")
		}
	}
	if missing {
		return *NewPartitionKey(PartitionKeyState{}), false, nil
	}
	b := wire.NewBuilder(256)
	for _, idx := range indexes {
		if idx < 0 || idx >= len(cells) {
			return *NewPartitionKey(PartitionKeyState{}), false, cqltype.TypeValidation("partition key", "invalid column index")
		}
		c := cells[idx]
		if c.State == cql.CellNull || c.State == cql.CellUnset {
			return *NewPartitionKey(PartitionKeyState{}), false, nil
		}
		if c.State != cql.CellPresent {
			return *NewPartitionKey(PartitionKeyState{}), false, cqltype.TypeValidation("partition key", "invalid cell state")
		}
		if len(indexes) > 1 {
			if c.Body.Len() > 65535 {
				return *NewPartitionKey(PartitionKeyState{}), false, cqltype.TypeValidation("partition key", "composite component exceeds 65535 bytes")
			}
			if e := b.Uint16(uint16(c.Body.Len())); e != nil {
				return *NewPartitionKey(PartitionKeyState{}), false, e
			}
		}
		if e := c.Body.Each(b.Borrow); e != nil {
			return *NewPartitionKey(PartitionKeyState{}), false, e
		}
		if len(indexes) > 1 {
			if e := b.Uint8(0); e != nil {
				return *NewPartitionKey(PartitionKeyState{}), false, e
			}
		}
	}
	c, e := b.Freeze()
	return *NewPartitionKey(PartitionKeyState{chain: c}), e == nil, e
}
func InternalComputeRoutingToken(cells []model.EncodedCell, indexes []int, p routing2.TokenPartitioner) (cql.Option[int64], error) {
	if isMurmur3Partitioner(p) {
		for _, index := range indexes {
			if index >= 0 && index < len(cells) && cells[index].State != cql.CellPresent && cells[index].State != cql.CellNull && cells[index].State != cql.CellUnset {
				return cql.Option[int64]{}, cqltype.TypeValidation("partition key", "invalid cell state")
			}
		}
		token, err := InternalRoutingToken(cells, indexes)
		if token.Set && token.Value == math.MinInt64 {
			token.Value = math.MaxInt64
		}
		return token, err
	}
	if p == nil {
		// No partitioner, no token: only validate, without building the key.
		return cql.Option[int64]{}, validatePartitionKey(cells, indexes)
	}
	k, ok, e := InternalNewPartitionKey(cells, indexes)
	if e != nil || !ok {
		return cql.Option[int64]{}, e
	}
	v, e := p.Token(k)
	return cql.Option[int64]{Value: v, Set: e == nil}, e
}

type InternalRoutingLatency struct {
	nextProbe       time.Time // protected by mu, including selection reservations
	InternalUpdated time.Time
	InternalValue   float64
	InternalSamples int
	mu              sync.Mutex
}
type InternalRoutingDecisions struct{ InternalSlow map[cql.UUID]time.Time }
type InternalRoutingPolicy struct {
	InternalDecisions atomic.Pointer[InternalRoutingDecisions]
	updateAfter       atomic.Pointer[time.Time]
	// validated is the last host index in which Validate found the
	// datacenter, and the rack when one is set, eligible.
	validated atomic.Pointer[InternalRoutingHostIndex]
	// fixed holds, for each replica count up to sixteen, the permutation
	// a plan applies when replicas are not shuffled per request, which
	// depends only on seed and the count.
	fixed             *[17][16]uint8
	InternalLatencies syncx.Map[cql.UUID, *InternalRoutingLatency]
	InternalOptions   routing2.Options
	// InternalLatency holds the latency-aware routing settings that
	// routing.LatencyOptions does not expose.
	InternalLatency InternalLatencyTuning
	seed            uint64
	round           atomic.Uint64
	minimumBits     atomic.Uint64
}

// InternalLatencyTuning holds the latency-aware routing settings the public
// routing.LatencyOptions leaves at their defaults: how many measurements a
// host needs before it can be penalized, how older measurements are weighed
// against new ones, and how often the fastest latency is recomputed. Tests
// shorten them.
type InternalLatencyTuning struct {
	MinimumSamples int
	Scale          time.Duration
	UpdateInterval time.Duration
}

// DefaultLatencyTuning is the tuning every built-in policy starts with.
func DefaultLatencyTuning() InternalLatencyTuning {
	return InternalLatencyTuning{MinimumSamples: 50, Scale: 100 * time.Millisecond, UpdateInterval: time.Second}
}

// NewTunedRoutingPolicy returns NewRoutingPolicy(o) with tuning's nonzero
// settings in place of the defaults.
func NewTunedRoutingPolicy(o routing2.Options, tuning InternalLatencyTuning) (RoutingPolicy, error) {
	p, err := NewRoutingPolicy(o)
	if err != nil {
		return nil, err
	}
	policy := p.(*InternalRoutingPolicy)
	if tuning.MinimumSamples != 0 {
		policy.InternalLatency.MinimumSamples = tuning.MinimumSamples
	}
	if tuning.Scale != 0 {
		policy.InternalLatency.Scale = tuning.Scale
	}
	if tuning.UpdateInterval != 0 {
		policy.InternalLatency.UpdateInterval = tuning.UpdateInterval
	}
	return policy, nil
}

// NewRoutingPolicy returns the policy routing.NewPolicy describes, with the
// latency defaults applied, or a cql.ValidationError naming the invalid
// routing.Options field.
func NewRoutingPolicy(o routing2.Options) (RoutingPolicy, error) {
	if o.Remote.MaxHostsPerDC < 0 {
		return nil, cqltype.TypeValidation("Options.Remote.MaxHostsPerDC", "must not be negative, got %d", o.Remote.MaxHostsPerDC)
	}
	if !o.Remote.Allow && (o.Remote.MaxHostsPerDC != 0 || o.Remote.ForLocalConsistency) {
		return nil, cqltype.TypeValidation("Options.Remote.Allow", "must be set with Remote.MaxHostsPerDC or Remote.ForLocalConsistency, which only apply to remote fallback")
	}
	if !o.Latency.Enabled && (o.Latency.ExclusionThreshold != 0 || o.Latency.RetryPeriod != 0) {
		return nil, cqltype.TypeValidation("Options.Latency.Enabled", "must be set with Latency.ExclusionThreshold or Latency.RetryPeriod, which only apply to latency-aware routing")
	}
	if o.Latency.Enabled {
		l := &o.Latency
		if l.ExclusionThreshold == 0 {
			l.ExclusionThreshold = 2
		}
		if l.RetryPeriod == 0 {
			l.RetryPeriod = 10 * time.Second
		}
		switch {
		case l.ExclusionThreshold < 1 || math.IsNaN(l.ExclusionThreshold) || math.IsInf(l.ExclusionThreshold, 0):
			return nil, cqltype.TypeValidation("Options.Latency.ExclusionThreshold", "must be a finite number of at least 1, got %v", l.ExclusionThreshold)
		case l.RetryPeriod <= 0:
			return nil, cqltype.TypeValidation("Options.Latency.RetryPeriod", "must be positive, got %v", l.RetryPeriod)
		}
	}
	p := &InternalRoutingPolicy{InternalOptions: o, InternalLatency: DefaultLatencyTuning(), seed: rand.Uint64()}
	if o.FixedReplicaOrder {
		p.fixed = new([17][16]uint8)
		for n := range p.fixed {
			p.fixed[n] = smallPermutation(p.seed, n)
		}
	}
	return p, nil
}

// validateRackLookup, when set by a test, is called for each rack lookup
// Validate makes.
var validateRackLookup func()

func (p *InternalRoutingPolicy) Validate(m *MetadataSnapshot) error {
	if m == nil {
		return cqltype.TypeValidation("RoutingPolicy", "missing metadata")
	}
	// The index a snapshot publishes is never changed, so the last index
	// that passed passes again. A miss validates the index in hand.
	idx := SnapshotData(m).InternalHostIndex
	if idx != nil && p.validated.Load() == idx {
		return nil
	}
	if idx == nil {
		idx = m.routingIndex()
	}
	if p.locality(idx).dc == "" {
		if p.InternalOptions.Rack != "" {
			return cqltype.TypeValidation("Options.Rack", "requires a datacenter: the policy and the session name none")
		}
		if idx != nil && idx.local.rack != "" {
			return cqltype.TypeValidation("WithLocalRack", "%q requires a local datacenter: none is set with WithLocalDatacenter and Connect inferred none", idx.local.rack)
		}
		return nil
	}
	if err := p.validateIndex(idx); err != nil {
		return err
	}
	if SnapshotData(m).InternalHostIndex == idx {
		p.validated.Store(idx)
	}
	return nil
}

func (p *InternalRoutingPolicy) validateIndex(idx *InternalRoutingHostIndex) error {
	l := p.locality(idx)
	if idx.enabledDC[l.dc] <= 0 {
		return cqltype.TypeValidation(localityField("Options.Datacenter", "WithLocalDatacenter", p.InternalOptions.Datacenter != ""), "%q has no eligible hosts", l.dc)
	}
	if l.rack != "" {
		if validateRackLookup != nil {
			validateRackLookup()
		}
		if idx.enabledRack[l] <= 0 {
			return cqltype.TypeValidation(localityField("Options.Rack", "WithLocalRack", p.InternalOptions.Rack != ""), "%q has no eligible hosts", l.rack)
		}
	}
	return nil
}

// localityField names, for a validation error, the option a locality value
// came from: the policy's own option when it set one, else the session's
// setter.
func localityField(own, session string, policySet bool) string {
	if policySet {
		return own
	}
	return session
}

// locality is the datacenter and rack the policy prefers among the hosts of
// x: its own, else the local datacenter and rack of x's session.
func (p *InternalRoutingPolicy) locality(x *InternalRoutingHostIndex) routingLocality {
	if p.InternalOptions.Datacenter != "" || x == nil {
		if x != nil && p.InternalOptions.Rack == "" && p.InternalOptions.Datacenter == x.local.dc {
			// The session's own datacenter brings the session's rack.
			return x.local
		}
		return routingLocality{p.InternalOptions.Datacenter, p.InternalOptions.Rack}
	}
	if p.InternalOptions.Rack != "" {
		// A rack of the policy's own in the session's local datacenter.
		return routingLocality{x.local.dc, p.InternalOptions.Rack}
	}
	return x.local
}

// InternalTargetPlan routes to its targets in order. A target with a shard
// that is not strict is followed by a route to any shard of its host.
// Targets resolve their hosts through hosts when set, else by ID.
type InternalTargetPlan struct {
	InternalTargets []Target
	hosts           []*pool.HostRoute
	next            int
	fallback        bool
}

func (p *InternalTargetPlan) Next() (Route, bool) {
	if p == nil {
		return Route{}, false
	}
	if p.fallback {
		p.fallback = false
		return p.route(p.next - 1).WithShard(AnyShard), true
	}
	if p.next >= len(p.InternalTargets) {
		return Route{}, false
	}
	t := p.InternalTargets[p.next]
	r := p.route(p.next)
	p.next++
	p.fallback = t.ShardID.Set && t.AnyShardFallback
	return r, true
}
func (p *InternalTargetPlan) route(i int) Route {
	if i < len(p.hosts) && p.hosts[i] != nil {
		r := InternalRouteOf(p.InternalTargets[i])
		r.host = p.hosts[i]
		return r
	}
	return InternalRouteOf(p.InternalTargets[i])
}

// Host indices and locality slices are built once on topology publication.
type routingLocality struct{ dc, rack string }
type InternalRoutingHostIndex struct {
	// local is the session's local datacenter and rack, which a built-in
	// policy without a datacenter of its own prefers.
	local       routingLocality
	enabledDC   map[string]int
	enabledRack map[routingLocality]int
	byID        map[cql.UUID]int
	dc          map[string][]int
	rack        map[routingLocality][]int
	all         []int
	// routes holds each host's route, in host order.
	routes []*pool.HostRoute
	// ids holds the hosts' IDs in host order when there are few enough
	// that scanning them beats hashing an ID.
	ids []cql.UUID
}

// smallHostIndex is the most hosts whose IDs a lookup scans.
const smallHostIndex = 16

// host returns the position of the host with id.
func (x *InternalRoutingHostIndex) host(id cql.UUID) (int, bool) {
	if x.ids != nil {
		for i := range x.ids {
			if x.ids[i] == id {
				return i, true
			}
		}
		return 0, false
	}
	i, ok := x.byID[id]
	return i, ok
}

// InternalBuildRoutingHostIndex indexes hosts with routes that belong to no
// session.
func InternalBuildRoutingHostIndex(hosts []HostSnapshot) *InternalRoutingHostIndex {
	return InternalBuildRoutingHostIndexWith(hosts, pool.NewHostRoute)
}

// InternalBuildRoutingHostIndexWith indexes hosts with the routes route
// returns for their IDs.
func InternalBuildRoutingHostIndexWith(hosts []HostSnapshot, route func(cql.UUID) *pool.HostRoute) *InternalRoutingHostIndex {
	x := &InternalRoutingHostIndex{enabledDC: make(map[string]int), enabledRack: make(map[routingLocality]int), byID: make(map[cql.UUID]int, len(hosts)), dc: make(map[string][]int), rack: make(map[routingLocality][]int), routes: make([]*pool.HostRoute, len(hosts))}
	for i, h := range hosts {
		perfAdd(2, 1)
		x.byID[h.HostID] = i
		x.routes[i] = route(h.HostID)
		x.routes[i].SetSharding(h.Shards, h.ShardingIgnoreMSB)
		x.routes[i].SetLocality(h.Datacenter, h.Rack, h.Enabled)
		if len(hosts) <= smallHostIndex {
			x.ids = append(x.ids, h.HostID)
		}
		x.all = append(x.all, i)
		x.dc[h.Datacenter] = append(x.dc[h.Datacenter], i)
		k := routingLocality{h.Datacenter, h.Rack}
		if h.Enabled {
			x.enabledDC[h.Datacenter]++
			x.enabledRack[k]++
		}
		x.rack[k] = append(x.rack[k], i)
	}
	return x
}

// InternalSetLocal records the session's local datacenter and rack in x,
// before x is published.
func (x *InternalRoutingHostIndex) InternalSetLocal(dc, rack string) {
	x.local = routingLocality{dc, rack}
}

func (m *MetadataSnapshot) routingIndex() *InternalRoutingHostIndex {
	if SnapshotData(m).InternalHostIndex != nil {
		return SnapshotData(m).InternalHostIndex
	}
	return InternalBuildRoutingHostIndex(SnapshotData(m).InternalHosts)
}

type InternalLazyRoutingPlan struct {
	policy       *InternalRoutingPolicy
	metadata     *MetadataSnapshot
	index        *InternalRoutingHostIndex
	InternalSlow *InternalRoutingDecisions
	InternalNow  time.Time
	// fallback is the route to any shard of the host just routed to a
	// shard, which the plan returns next when set.
	fallback                   Route
	smallEmitted               [8]Route
	emitted                    []Route
	replicas                   []Target
	permutation                []int // used only when replicas exceed the inline capacity
	groups                     [3][]int
	leader                     cql.Option[Target]
	stage, cursor, latencyPass int
	rotation                   int
	token                      int64
	smallPermutation           [16]uint8
	shard                      cql.Option[uint32] // the request's own shard, for every host
	pinned                     bool
	tokenSet                   bool
	// rotate says that the fallback tiers start at a rotating offset, taken
	// from the policy's shared counter only when a plan reaches them.
	rotate bool
	// strict plans route to a host's shard only: no fallback to any shard.
	strict bool
	// picking plans first pick a random preferred replica; unprepared
	// plans build the replica permutation and fallback groups when Next
	// first needs them.
	picking, unprepared bool
	// conditional plans keep replica order and do not rotate fallbacks.
	conditional bool
	// remote plans may route outside the local datacenter: the policy
	// allows it, and the request's consistency is not LOCAL_* unless the
	// policy lets those go remote too.
	remote bool
}

// Pick routes to a random replica of info's token that is routable and in
// the preferred tier: the local rack when the policy has one, else the
// local datacenter. Plans that need a leader, avoid a slow
// host, keep replica order or do not shuffle replicas are not picked.
func (p *InternalRoutingPolicy) Pick(info routing2.Info, m *MetadataSnapshot) (Route, bool) {
	o := &p.InternalOptions
	if m == nil || info.Target.Set || o.FixedReplicaOrder || o.NoTokenAware || !info.Token.Set || info.Keyspace == "" || info.Table == "" {
		return Route{}, false
	}
	if info.Conditional() {
		return Route{}, false
	}
	if d := p.InternalDecisions.Load(); d != nil && len(d.InternalSlow) > 0 {
		return Route{}, false
	}
	lookup := InternalLookupTablet(m, info)
	replicas, _ := m.lookupReplicas(&lookup, info.Keyspace, info.Table, info.Token.Value)
	if len(replicas) < 2 || len(replicas) > smallReplicas || !o.NoLeaderAware && p.leader(info, m, &lookup).Set {
		return Route{}, false
	}
	x := m.routingIndex()
	var perm [16]uint8
	k, i, h := pickReplica(p.locality(x), m, x, replicas, &perm)
	if h == nil {
		return Route{}, false
	}
	return replicaRoute(x.routes[i], replicas[k], h, info.Target.Value.ShardID, info.Token.Value), true
}

// smallReplicas is the most replicas a plan permutes inline, and picks.
const smallReplicas = 16

// leader is the replica that leads info's token range when leader-aware
// routing applies to info.
func (p *InternalRoutingPolicy) leader(info routing2.Info, m *MetadataSnapshot, lookup *InternalTabletLookup) cql.Option[Target] {
	o := &p.InternalOptions
	if o.NoLeaderAware || o.NoTokenAware || !info.Token.Set || info.Consistency == cql.ConsistencyOne || info.Consistency == cql.ConsistencyLocalOne {
		return cql.Option[Target]{}
	}
	if ks := SnapshotData(m).InternalKeyspaces[info.Keyspace]; ks == nil || ks.Replication.Consistency != cql.Some(metadata.ConsistencyGlobal) {
		return cql.Option[Target]{}
	}
	_, r := m.lookupReplicas(lookup, info.Keyspace, info.Table, info.Token.Value)
	if r != nil && r.InternalVersion.Set && len(r.InternalSpan.Replicas) > 0 {
		return cql.Option[Target]{Value: r.InternalSpan.Replicas[0], Set: true}
	}
	return cql.Option[Target]{}
}

// replicaRoute is the route to replica t of host h: to the request's shard
// when it names one, else to the shard placement names, else to the shard
// owning token.
func replicaRoute(host *pool.HostRoute, t Target, h *HostSnapshot, shard cql.Option[uint32], token int64) Route {
	if !shard.Set {
		shard = t.ShardID
	}
	if shard.Set {
		return Route{host: host, shard: int32(min(shard.Value, math.MaxInt32))}
	}
	if h.Shards > 0 {
		return Route{host: host, shard: shardOf(token, h.Shards, h.ShardingIgnoreMSB)}
	}
	return Route{host: host, shard: AnyShard}
}

// Fallback returns the full plan: the leader, the replicas by tier in
// shuffled or fixed order, then the other hosts by tier.
func (p *InternalRoutingPolicy) Fallback(info routing2.Info, m *MetadataSnapshot) QueryPlan {
	return p.planWith(info, m, new(InternalLazyRoutingPlan), nil, false)
}

// InternalPlanInto initializes a worker-owned cursor over immutable placement
// data. The preceding traversal must be finished before its storage is reused.
func (p *InternalRoutingPolicy) InternalPlanInto(info routing2.Info, m *MetadataSnapshot, plan *InternalLazyRoutingPlan) QueryPlan {
	return p.InternalPlanWith(info, m, plan, nil)
}

// InternalPlanWith is InternalPlanInto for a request whose tablet was looked
// up in m, or that looks it up itself when tablet is nil or did not run.
// The plan is Pick's route, then Fallback's routes except that one, in one
// cursor that builds the fallback only when the pick does not route.
func (p *InternalRoutingPolicy) InternalPlanWith(info routing2.Info, m *MetadataSnapshot, plan *InternalLazyRoutingPlan, tablet *InternalTabletLookup) QueryPlan {
	return p.planWith(info, m, plan, tablet, true)
}

// planWith initializes plan; a plan that may pick tries Pick's route first.
func (p *InternalRoutingPolicy) planWith(info routing2.Info, m *MetadataSnapshot, plan *InternalLazyRoutingPlan, tablet *InternalTabletLookup, mayPick bool) QueryPlan {
	if info.Target.Set {
		return PinnedPlan(info, m, plan)
	}
	if m == nil {
		return &InternalTargetPlan{}
	}
	*plan = InternalLazyRoutingPlan{policy: p, metadata: m, index: m.routingIndex(), InternalSlow: p.InternalDecisions.Load()}
	if plan.InternalSlow != nil && len(plan.InternalSlow.InternalSlow) > 0 {
		// Only a slow host's penalty reads the plan's time; published
		// decisions are not modified, so a plan without one never does.
		plan.InternalNow = time.Now()
	}
	plan.init(info)
	o := &p.InternalOptions
	// The caller's lookup is used in place; only a plan that looks the
	// tablet up itself needs its own.
	var own InternalTabletLookup
	lookup := tablet
	if tablet == nil || !tablet.done {
		lookup = &own
		if !o.NoTokenAware && info.Token.Set {
			own = InternalLookupTablet(m, info)
		}
	}
	if !o.NoTokenAware && info.Token.Set && info.Keyspace != "" && info.Table != "" {
		plan.replicas, _ = m.lookupReplicas(lookup, info.Keyspace, info.Table, info.Token.Value)
	}
	plan.conditional = info.Conditional()
	plan.remote = o.Remote.Allow && (o.Remote.ForLocalConsistency || !localRequest(info))
	if !o.NoLeaderAware {
		plan.leader = p.leader(info, m, lookup)
	}
	plan.rotate = !plan.conditional
	// The happy path: a shuffled plan whose first route is any routable
	// replica of the preferred tier. A leader or a slow host needs the
	// full plan.
	plan.picking = mayPick && !o.FixedReplicaOrder && !plan.conditional && !plan.leader.Set && plan.InternalNow.IsZero() && len(plan.replicas) > 1 && len(plan.replicas) <= smallReplicas
	plan.unprepared = plan.picking
	if !plan.picking {
		plan.prepare()
	}
	return plan
}

// local is the datacenter and rack the plan prefers. Only a pinned plan
// has no policy, and it never asks.
func (p *InternalLazyRoutingPlan) local() routingLocality {
	return p.policy.locality(p.index)
}

// init sets the plan's fields that follow from info alone.
func (plan *InternalLazyRoutingPlan) init(info routing2.Info) {
	plan.emitted = plan.smallEmitted[:0]
	plan.token, plan.tokenSet = info.Token.Value, info.Token.Set
	plan.shard = info.Target.Value.ShardID
	plan.strict = info.Conditional() || info.Target.Value.ShardID.Set && !info.Target.Value.AnyShardFallback
}

// prepare builds the replica permutation and the fallback groups.
func (plan *InternalLazyRoutingPlan) prepare() {
	p, o, conditional := plan.policy, &plan.policy.InternalOptions, plan.conditional
	if len(plan.replicas) > len(plan.smallPermutation) {
		plan.permutation = make([]int, len(plan.replicas))
		for i := range plan.permutation {
			plan.permutation[i] = i
		}
	} else if !conditional && len(plan.replicas) > 1 && p.fixed != nil {
		plan.smallPermutation = p.fixed[len(plan.replicas)]
	} else {
		// These are replica-relative positions, not global host indices. The
		// inline path has at most sixteen entries; larger sets keep full ints.
		for i := range plan.replicas {
			plan.smallPermutation[i] = uint8(i)
		}
	}
	if !conditional && len(plan.replicas) > 1 && (plan.permutation != nil || p.fixed == nil) {
		seed := p.seed
		if !o.FixedReplicaOrder {
			seed = rand.Uint64()
		}
		rng := rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)
		for i := len(plan.replicas) - 1; i > 0; i-- {
			bound := uint64(i + 1)
			threshold := -bound % bound
			n := rng.Uint64()
			for n < threshold {
				n = rng.Uint64()
			}
			j := int(n % bound)
			if plan.permutation != nil {
				plan.permutation[i], plan.permutation[j] = plan.permutation[j], plan.permutation[i]
			} else {
				plan.smallPermutation[i], plan.smallPermutation[j] = plan.smallPermutation[j], plan.smallPermutation[i]
			}
		}
	}
	if l := plan.local(); l.dc == "" {
		plan.groups[1] = plan.index.all
	} else {
		plan.groups[1] = plan.index.dc[l.dc]
		if l.rack != "" {
			plan.groups[0] = plan.index.rack[l]
		}
		if plan.remote {
			plan.groups[2] = plan.index.all
		}
	}
}

// pickReplica draws replicas in random order, without repeats, until one
// is routable and in the preferred tier, and returns its position, its
// host's position and its host. The replica is uniform over that tier, so
// the full plan, which a miss falls back to, keeps the same odds.
func pickReplica(l routingLocality, m *MetadataSnapshot, x *InternalRoutingHostIndex, replicas []Target, perm *[16]uint8) (k, i int, h *HostSnapshot) {
	k = rand.IntN(len(replicas))
	perfAdd(0, 1)
	if i, ok := x.host(replicas[k].HostID); ok {
		if h = &SnapshotData(m).InternalHosts[i]; preferred(l, h) {
			return k, i, h
		}
	}
	return redrawReplica(l, m, x, replicas, perm, k)
}

// pick routes to the replica pickReplica would; it draws the first replica
// itself, the one the happy path routes to. The scratch permutation a miss
// shuffles is rebuilt by prepare.
func (p *InternalLazyRoutingPlan) pick() (Route, bool) {
	k := rand.IntN(len(p.replicas))
	t := p.replicas[k]
	if i, h := p.host(t); h != nil && preferred(p.local(), h) {
		return p.accept(t, i, h, true, false)
	}
	k, i, h := redrawReplica(p.local(), p.metadata, p.index, p.replicas, &p.smallPermutation, k)
	if h == nil {
		return Route{}, false
	}
	return p.accept(p.replicas[k], i, h, true, false)
}

// redrawReplica is pickReplica after its first draw, replica first, missed:
// it shuffles perm forward one position per draw over the other replicas.
func redrawReplica(l routingLocality, m *MetadataSnapshot, x *InternalRoutingHostIndex, replicas []Target, perm *[16]uint8, first int) (k, i int, h *HostSnapshot) {
	n := len(replicas)
	for j := range n {
		perm[j] = uint8(j)
	}
	perm[0], perm[first] = perm[first], perm[0]
	for c := 1; c < n; c++ {
		j := c + rand.IntN(n-c)
		perm[c], perm[j] = perm[j], perm[c]
		k = int(perm[c])
		perfAdd(0, 1)
		if i, ok := x.host(replicas[k].HostID); ok {
			if h = &SnapshotData(m).InternalHosts[i]; preferred(l, h) {
				return k, i, h
			}
		}
	}
	return 0, 0, nil
}

// smallPermutation is the permutation of n replica positions that a plan
// with seed applies; it shuffles exactly as InternalPlanWith does.
func smallPermutation(seed uint64, n int) [16]uint8 {
	var perm [16]uint8
	for i := range n {
		perm[i] = uint8(i)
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
		perm[i], perm[j] = perm[j], perm[i]
	}
	return perm
}
func (p *InternalLazyRoutingPlan) host(t Target) (int, *HostSnapshot) {
	perfAdd(0, 1)
	i, ok := p.index.host(t.HostID)
	if !ok {
		return -1, nil
	}
	return i, &SnapshotData(p.metadata).InternalHosts[i]
}
func (p *InternalLazyRoutingPlan) eligible(h *HostSnapshot) bool {
	l := p.local()
	return h.Enabled && (l.dc == "" || h.Datacenter == l.dc || p.remote)
}
func (p *InternalLazyRoutingPlan) InternalPenalty(t Target) bool {
	if p.InternalSlow == nil {
		return false
	}
	until, ok := p.InternalSlow.InternalSlow[t.HostID]
	if !ok {
		return false
	}
	if p.InternalNow.Before(until) {
		return true
	}
	if p.policy == nil {
		return false
	}
	sample, ok := p.policy.InternalLatencies.Load(t.HostID)
	if !ok {
		return false
	}
	// Expiration permits a new measurement before the next periodic decision
	// publication. Reserve one probe across concurrent plans; other requests
	// still keep this host behind healthy candidates. Penalized fallback is
	// retained when the ordinary plan has no usable alternative.
	// time.Time retains the full configured duration and monotonic clock. An
	// absolute UnixNano deadline can wrap even for a valid positive duration.
	// Learn already uses this per-host lock; no policy-wide lock is involved.
	sample.mu.Lock()
	defer sample.mu.Unlock()
	if p.InternalNow.Before(sample.nextProbe) {
		return true
	}
	sample.nextProbe = p.InternalNow.Add(p.policy.InternalOptions.Latency.RetryPeriod)
	return false
}

// localConsistency reports a LOCAL_* consistency, which the coordinator's
// datacenter alone satisfies.
func localConsistency(c cql.Consistency) bool {
	return c == cql.ConsistencyLocalOne || c == cql.ConsistencyLocalQuorum || c == cql.ConsistencyLocalSerial
}

// localRequest reports a request that must stay in the local datacenter: one
// at a LOCAL_* consistency, or a possibly conditional one whose Paxos round
// runs at LOCAL_SERIAL, which a remote coordinator would run among the
// replicas of its own datacenter.
func localRequest(info routing2.Info) bool {
	return localConsistency(info.Consistency) || info.Conditional() && info.SerialConsistency == cql.ConsistencyLocalSerial
}

// remoteFull reports whether the plan already routed to as many hosts of
// remote host h's datacenter as the policy's Remote.MaxHostsPerDC allows.
func (p *InternalLazyRoutingPlan) remoteFull(h *HostSnapshot) bool {
	limit := p.policy.InternalOptions.Remote.MaxHostsPerDC
	if limit <= 0 {
		return false
	}
	n := 0
	for i, e := range p.emitted {
		if dc, _ := e.host.Locality(); dc != h.Datacenter {
			continue
		}
		// A host routed to a shard and then to any shard counts once.
		counted := false
		for _, before := range p.emitted[:i] {
			counted = counted || before.host == e.host
		}
		if !counted {
			n++
		}
	}
	return n >= limit
}

// duplicate reports whether the plan already routed to r: to its host and
// shard, or to any shard of its host, or, for r to any shard, to its host.
func (p *InternalLazyRoutingPlan) duplicate(r Route) bool {
	for _, e := range p.emitted {
		if e.host == r.host && (e.shard == r.shard || e.shard == AnyShard || r.shard == AnyShard) {
			return true
		}
	}
	return false
}

// accept returns the route to target t of host i, h, unless the latency
// pass excludes it or the plan already routed to it. A replica's
// route goes to the shard that owns the plan's token, unless placement or
// the request names one; another host's goes to any shard. A route to a
// shard is followed by one to any shard of the host unless the plan or
// strict is set, as for a tablet leader.
func (p *InternalLazyRoutingPlan) accept(t Target, i int, h *HostSnapshot, replica, strict bool) (Route, bool) {
	if p.InternalPenalty(t) != (p.latencyPass == 1) {
		return Route{}, false
	}
	host := p.index.routes[i]
	r := Route{host: host, shard: AnyShard}
	switch {
	case replica && p.tokenSet:
		r = replicaRoute(host, t, h, p.shard, p.token)
	case p.shard.Set:
		r.shard = int32(min(p.shard.Value, math.MaxInt32))
	case t.ShardID.Set:
		r.shard = int32(min(t.ShardID.Value, math.MaxInt32))
	}
	if p.duplicate(r) {
		return Route{}, false
	}
	p.emitted = append(p.emitted, r)
	if r.shard != AnyShard && !p.strict && !strict {
		p.fallback = Route{host: host, shard: AnyShard}
	}
	return r, true
}
func (p *InternalLazyRoutingPlan) Next() (Route, bool) {
	if r := p.fallback; r.host != nil {
		// The fallback follows its host's route to a shard; it repeats
		// only a route to any shard of the host.
		p.fallback = Route{}
		repeated := false
		for _, e := range p.emitted {
			repeated = repeated || e.host == r.host && e.shard == AnyShard
		}
		if !repeated {
			p.emitted = append(p.emitted, r)
			return r, true
		}
	}
	if !p.pinned && p.metadata != nil && placementStale(p.metadata) {
		p.replicas = nil
		p.permutation = nil
		p.leader = cql.Option[Target]{}
		if p.stage <= 3 {
			p.stage = 4
			p.cursor = 0
		}
	}
	if p.pinned {
		if p.stage > 0 {
			return Route{}, false
		}
		p.stage++
		t := p.leader.Value
		if i, h := p.host(t); h != nil && h.Enabled {
			p.latencyPass = 0
			p.InternalSlow = nil // a pinned host is never skipped for latency
			return p.accept(t, i, h, false, false)
		}
		return Route{}, false
	}
	if p.unprepared {
		if p.picking {
			p.picking = false
			if len(p.replicas) > 0 {
				if r, ok := p.pick(); ok {
					return r, true
				}
			}
		}
		p.unprepared = false
		p.prepare()
	}
	for {
		if p.stage == 0 {
			p.stage++
			if p.leader.Set {
				t := p.leader.Value
				if i, h := p.host(t); h != nil && p.eligible(h) && h.Connected && h.Up && (!t.ShardID.Set || h.Shards > 0 && t.ShardID.Value < h.Shards) {
					if r, ok := p.accept(t, i, h, true, t.ShardID.Set); ok {
						return r, true
					}
				}
			}
		}
		// Connected replicas: rack, DC, then permitted remote replicas. Remote
		// replicas precede local nonreplicas.
		for p.stage >= 1 && p.stage <= 3 {
			// A tier no replica can be in is skipped without looking its
			// replicas up: the rack tier without a rack, the remote tier
			// without a datacenter or without remote replicas allowed.
			if p.policy != nil {
				if l := p.local(); p.stage == 1 && l.rack == "" || p.stage == 3 && (l.dc == "" || !p.remote) {
					p.cursor = 0
					p.stage++
					continue
				}
			}
			for p.cursor < len(p.replicas) {
				var k int
				if p.permutation != nil {
					k = p.permutation[p.cursor]
				} else {
					k = int(p.smallPermutation[p.cursor])
				}
				t := p.replicas[k]
				p.cursor++
				i, h := p.host(t)
				if h == nil || !p.eligible(h) || !h.Connected || !h.Up {
					continue
				}
				l := p.local()
				tier := 3
				if l.dc == "" || h.Datacenter == l.dc {
					tier = 2
					if l.rack != "" && h.Rack == l.rack {
						tier = 1
					}
				}
				if tier != p.stage || tier == 3 && p.remoteFull(h) {
					continue
				}
				if r, ok := p.accept(t, i, h, true, false); ok {
					return r, true
				}
			}
			p.cursor = 0
			p.stage++
		}
		// Shared immutable fallback indices are traversed only on demand.
		if p.rotate && p.stage >= 4 {
			p.rotate = false
			p.rotation = int(p.policy.round.Add(1) & uint64(^uint(0)>>1))
		}
		for p.stage >= 4 && p.stage <= 8 {
			group := p.stage - 4
			connected := true
			if p.stage >= 7 {
				group = p.stage - 6
				connected = false
			}
			ids := p.groups[group]
			for p.cursor < len(ids) {
				k := (p.cursor + p.rotation) % len(ids)
				p.cursor++
				perfAdd(1, 1)
				h := &SnapshotData(p.metadata).InternalHosts[ids[k]]
				if !p.eligible(h) || connected && (!h.Connected || !h.Up) {
					continue
				}
				if l := p.local(); group == 2 && l.dc != "" && (h.Datacenter == l.dc || p.remoteFull(h)) {
					continue
				}
				if r, ok := p.accept(Target{HostID: h.HostID}, ids[k], h, false, false); ok {
					return r, true
				}
			}
			p.cursor = 0
			p.stage++
		}
		if p.latencyPass == 0 && p.InternalSlow != nil {
			p.latencyPass = 1
			p.stage = 0
			p.cursor = 0
			continue
		}
		return Route{}, false
	}
}
func (p *InternalRoutingPolicy) Learn(e routing2.AttemptEvent) {
	if !p.InternalOptions.Latency.Enabled || e.Kind == cqlerr.KindCanceled || !InternalRoutingLatencySample(e.Err) || e.Latency <= 0 {
		return
	}
	v, found := p.InternalLatencies.Load(e.HostID)
	if !found {
		v, _ = p.InternalLatencies.LoadOrStore(e.HostID, &InternalRoutingLatency{})
	}
	now := e.Started.Add(e.Latency)
	if e.Started.IsZero() {
		now = time.Now()
	}
	v.mu.Lock()
	weight := 1.0
	if v.InternalSamples > 0 {
		elapsed := max(now.Sub(v.InternalUpdated), 0)
		weight = 1 - math.Exp(-float64(elapsed)/float64(p.InternalLatency.Scale))
	}
	v.InternalValue += weight * (float64(e.Latency) - v.InternalValue)
	v.InternalSamples++
	v.InternalUpdated = now
	v.nextProbe = now.Add(p.InternalOptions.Latency.RetryPeriod)
	value, samples := v.InternalValue, v.InternalSamples
	v.mu.Unlock()
	if samples >= p.InternalLatency.MinimumSamples {
		for {
			bits := p.minimumBits.Load()
			if bits != 0 && value >= math.Float64frombits(bits) {
				break
			}
			if p.minimumBits.CompareAndSwap(bits, math.Float64bits(value)) {
				p.updateAfter.Store(nil)
				break
			}
		}
	}
	clock := time.Now()
	if !p.claimLatencyUpdate(clock) {
		return
	}
	minimum := math.Inf(1)
	for _, v := range p.InternalLatencies.All() {
		v.mu.Lock()
		if v.InternalSamples >= p.InternalLatency.MinimumSamples && v.InternalValue > 0 {
			minimum = min(minimum, v.InternalValue)
		}
		v.mu.Unlock()
	}
	decisions := &InternalRoutingDecisions{InternalSlow: make(map[cql.UUID]time.Time)}
	for key, v := range p.InternalLatencies.All() {
		v.mu.Lock()
		if v.InternalSamples >= p.InternalLatency.MinimumSamples && v.InternalValue > minimum*p.InternalOptions.Latency.ExclusionThreshold {
			decisions.InternalSlow[key] = v.InternalUpdated.Add(p.InternalOptions.Latency.RetryPeriod)
		}
		v.mu.Unlock()
	}
	p.InternalDecisions.Store(decisions)
}

// A publication claim allocates its immutable deadline only at a due boundary.
// Contending claimants may allocate losing candidates there; ordinary enabled
// observations before the deadline and disabled latency paths allocate nothing.
func (p *InternalRoutingPolicy) claimLatencyUpdate(clock time.Time) bool {
	due := p.updateAfter.Load()
	if due != nil && clock.Before(*due) {
		return false
	}
	next := clock.Add(p.InternalLatency.UpdateInterval)
	return p.updateAfter.CompareAndSwap(due, &next)
}

type singleTargetRouting struct {
	target Target
}

func SingleTargetRouting(t Target) RoutingPolicy {
	return &singleTargetRouting{target: t}
}

// SingleTargetError returns the configuration error of a routing.SingleTarget
// target, found without a snapshot: a zero host ID, or AnyShardFallback
// without a shard ID.
func SingleTargetError(t Target) error {
	if t.HostID.IsZero() {
		return cqltype.TypeValidation("SingleTarget.HostID", "empty host ID")
	}
	if t.AnyShardFallback && !t.ShardID.Set {
		return cqltype.TypeValidation("SingleTarget.ShardID", "AnyShardFallback requires a shard ID")
	}
	return nil
}

func (p *singleTargetRouting) Validate(m *MetadataSnapshot) error {
	if err := SingleTargetError(p.target); err != nil {
		return err
	}
	if m != nil {
		if i, ok := m.routingIndex().host(p.target.HostID); ok {
			h := SnapshotData(m).InternalHosts[i]
			if h.Enabled {
				if !p.target.AnyShardFallback && p.target.ShardID.Set && (h.Shards == 0 || p.target.ShardID.Value >= h.Shards) {
					return cqltype.TypeValidation("SingleTarget.ShardID", "unavailable shard")
				}
				return nil
			}
		}
	}
	return cqltype.TypeValidation("SingleTarget.HostID", "host is not eligible")
}

// Pick returns false: a single target's plan is already its first route.
func (*singleTargetRouting) Pick(routing2.Info, *MetadataSnapshot) (Route, bool) {
	return Route{}, false
}

func (p *singleTargetRouting) Fallback(_ routing2.Info, m *MetadataSnapshot) QueryPlan {
	if m != nil {
		if i, ok := m.routingIndex().host(p.target.HostID); ok {
			h := SnapshotData(m).InternalHosts[i]
			if h.Enabled {
				t := p.target
				if t.ShardID.Set && (h.Shards == 0 || t.ShardID.Value >= h.Shards) {
					if !t.AnyShardFallback {
						return &InternalTargetPlan{}
					}
					t.ShardID = cql.Option[uint32]{}
				}
				return &InternalTargetPlan{InternalTargets: []Target{t}, hosts: []*pool.HostRoute{m.routingIndex().routes[i]}}
			}
		}
	}
	return &InternalTargetPlan{}
}
func (*singleTargetRouting) Learn(routing2.AttemptEvent) {}

func InternalRoutingLatencySample(err error) bool {
	if err == nil {
		return true
	}
	if server, ok := errors.AsType[cqlerr.ServerError](err); ok {
		// Fast rejections say nothing about how long the replica takes.
		switch cqlerr.KindOf(server) {
		case cqlerr.KindUnavailable, cqlerr.KindOverloaded, cqlerr.KindRateLimited:
			return false
		}
		return server.Code() != cqlerr.CodeUnprepared
	}
	// Local validation/serialization and broken transport are not response latency.
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, cqlerr.ErrNoConnections) || errors.Is(err, cqlerr.ErrConnectionClosed) {
		return false
	}
	if _, ok := errors.AsType[*cql.ValidationError](err); ok {
		return false
	}
	if _, ok := errors.AsType[net.Error](err); ok {
		return false
	}
	return true
}

// preferred reports whether a pick may route to replica host h: h is
// routable and in the preferred tier, the local rack when l has
// one, else the local datacenter.
func preferred(l routingLocality, h *HostSnapshot) bool {
	return h.Enabled && h.Connected && h.Up && (l.dc == "" || h.Datacenter == l.dc) && (l.rack == "" || h.Rack == l.rack)
}

var isMurmur3Partitioner = link.Get[func(routing2.TokenPartitioner) bool](link.IsMurmur3Partitioner)
