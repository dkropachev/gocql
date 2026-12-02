// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package routing

import (
	"sync/atomic"
	"unsafe"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/link"
	"github.com/scylladb/gocql/v2/internal/pool"
	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/routing"
)

// The bridge between the session's routing and packages routing and
// metadata: the engine works on Route, RoutingPolicy and QueryPlan, an
// application on metadata.Route, routing.Policy and routing.Plan.
//
// unsafe: metadata.Route's unsafe.Pointer mirrors Route's *pool.HostRoute,
// so the conversions in this file (PublicRoute, EngineRoute)
// keep the host visible to the GC. The RouteHost and RouteShardOf links
// receive only pointers that came from a Route.

// PublicRoute returns r as a metadata.Route; the two share a layout, which
// TestMirrorLayouts checks.
func PublicRoute(r Route) metadata.Route { return *(*metadata.Route)(unsafe.Pointer(&r)) }

// EngineRoute returns r as a Route.
func EngineRoute(r metadata.Route) Route { return *(*Route)(unsafe.Pointer(&r)) }

// EngineOf returns the engine policy of p: the session's own for a policy
// routing.NewPolicy or routing.SingleTarget made, an adapter for an
// application's.
func EngineOf(p routing.Policy) RoutingPolicy {
	if p == nil {
		return nil
	}
	if impl, ok := builtinPolicy(p); ok {
		if v, ok := impl.(publicPolicy); ok {
			return v.p
		}
	}
	if v, ok := p.(publicPolicy); ok {
		return v.p
	}
	a := &applicationPolicy{p: p}
	a.validator, _ = p.(routing.Validator)
	a.observer, _ = p.(routing.Learner)
	return a
}

// PlanFor returns the plan a request described by info follows under the
// application's policy p, given m: Pick's route first, then Fallback's. It
// replaces the public routing.NewPlan for tests that inspect a policy's plan.
func PlanFor(p routing.Policy, info routing.Info, m *metadata.Snapshot) routing.Plan {
	return publicPlan{NewPlan(EngineOf(p), info, SnapshotOf(m))}
}

// PlanRoutes returns the routes a session tries, in order, for a request
// described by info under the application's policy p, given m: p's
// configuration error, which building a profile reports, fails it first;
// then, as routePlan does, p is validated against m, unless info pins a
// host, and its plan is Pick's route followed by Fallback's without it.
func PlanRoutes(p routing.Policy, info routing.Info, m *metadata.Snapshot) ([]metadata.Route, error) {
	return EnginePlanRoutes(EngineOf(p), info, SnapshotOf(m))
}

// EnginePlanRoutes is PlanRoutes for the engine policy engine over s. A
// nil engine, a session's profile without a policy, routes only a request
// that pins a host.
func EnginePlanRoutes(engine RoutingPolicy, info routing.Info, s *MetadataSnapshot) ([]metadata.Route, error) {
	if err := OptionsError(engine); err != nil {
		return nil, err
	}
	var plan QueryPlan
	switch {
	case info.Target.Set:
		plan = PinnedPlan(info, s, new(InternalLazyRoutingPlan))
	case engine == nil:
		return nil, nil
	default:
		if err := engine.Validate(s); err != nil {
			return nil, err
		}
		plan = NewPlan(engine, info, s)
	}
	var routes []metadata.Route
	for {
		r, ok := plan.Next()
		if !ok {
			return routes, nil
		}
		routes = append(routes, PublicRoute(r))
	}
}

// InternalBuildDetachedHostIndex indexes hosts with routes that belong to
// no session, whose Usable reports each host's Up && Connected.
func InternalBuildDetachedHostIndex(hosts []HostSnapshot) *InternalRoutingHostIndex {
	byID := make(map[cql.UUID]bool, len(hosts))
	for _, h := range hosts {
		byID[h.HostID] = h.Up && h.Connected
	}
	return InternalBuildRoutingHostIndexWith(hosts, func(id cql.UUID) *pool.HostRoute {
		r := pool.NewHostRoute(id)
		r.SetDetachedUsable(byID[id])
		return r
	})
}

// SetDetachedUsable sets what Route.Usable reports for the routes of the
// host with id in m, and reports false when m has no such host or its
// routes belong to a session.
func SetDetachedUsable(m *metadata.Snapshot, id cql.UUID, usable bool) bool {
	r, ok := SnapshotOf(m).RouteTo(id)
	if !ok || r.host.Bound() {
		return false
	}
	r.host.SetDetachedUsable(usable)
	return true
}

// InternalBuiltin returns the session's default policy behind p, if p is one.
func InternalBuiltin(p routing.Policy) (*InternalRoutingPolicy, bool) {
	b, ok := EngineOf(p).(*InternalRoutingPolicy)
	return b, ok
}

var builtinPolicy = link.Get[func(routing.Policy) (routing.Policy, bool)](link.BuiltinPolicy)

func init() {
	link.Set(link.BuildPolicy, func(single bool, options routing.Options, target metadata.Target) routing.Policy {
		if single {
			if err := SingleTargetError(target); err != nil {
				return publicPolicy{invalidPolicy{err}}
			}
			return publicPolicy{SingleTargetRouting(target)}
		}
		p, err := NewRoutingPolicy(options)
		if err != nil {
			return publicPolicy{invalidPolicy{err}}
		}
		return publicPolicy{p}
	})
	link.Set(link.PlanRoutes, PlanRoutes)
	link.Set(link.BuiltinOptionsError, builtinOptionsError)
	link.Set(link.ReplicaTargets, func(m *metadata.Snapshot, info routing.Info) []metadata.Target {
		return SnapshotOf(m).replicaTargets(info)
	})
	link.Set(link.ReplicaTargetRoute, func(m *metadata.Snapshot, t metadata.Target, token int64) (metadata.Route, bool) {
		r, ok := SnapshotOf(m).replicaTargetRoute(t, token)
		return PublicRoute(r), ok
	})
	link.Set(link.HostPlan, func(m *metadata.Snapshot) routing.Plan {
		return &publicHostPlan{SnapshotOf(m).hostPlan()}
	})
	link.Set(link.ReplicaPlan, func(m *metadata.Snapshot, info routing.Info) routing.Plan {
		return &publicReplicaPlan{SnapshotOf(m).replicaPlan(info)}
	})
	link.Set(link.RouteTo, func(m *metadata.Snapshot, id cql.UUID) (metadata.Route, bool) {
		r, ok := SnapshotOf(m).RouteTo(id)
		return PublicRoute(r), ok
	})
	link.Set(link.RouteLocality, func(host unsafe.Pointer) (string, string) {
		return (*pool.HostRoute)(host).Locality()
	})
	link.Set(link.RouteEnabled, func(host unsafe.Pointer) bool {
		return (*pool.HostRoute)(host).Enabled()
	})
	link.Set(link.RouteHost, func(host unsafe.Pointer) (cql.UUID, bool) {
		h := (*pool.HostRoute)(host)
		return h.ID(), h.Usable()
	})
	link.Set(link.RouteShardOf, func(host unsafe.Pointer, token int64) int32 {
		return (*pool.HostRoute)(host).ShardOf(token)
	})
}

// invalidPolicy is the engine policy of a routing.NewPolicy given invalid
// options: it validates with their error and routes nowhere.
type invalidPolicy struct{ err error }

func (p invalidPolicy) Validate(*MetadataSnapshot) error { return p.err }

func (invalidPolicy) Pick(routing.Info, *MetadataSnapshot) (Route, bool) { return Route{}, false }

func (invalidPolicy) Fallback(routing.Info, *MetadataSnapshot) QueryPlan { return emptyQueryPlan{} }

func (invalidPolicy) Learn(routing.AttemptEvent) {}

type emptyQueryPlan struct{}

func (emptyQueryPlan) Next() (Route, bool) { return Route{}, false }

// OptionsError returns the error of the options a policy routing.NewPolicy
// built was given, or the configuration error of an application's policy,
// such as a nil argument given to a routing combinator or a NewPolicy with
// invalid options that a combinator or a routing.Forward wraps, and nil for
// any other policy, so that building a profile reports them without a
// snapshot.
func OptionsError(p RoutingPolicy) error {
	switch v := p.(type) {
	case invalidPolicy:
		return v.err
	case *applicationPolicy:
		return policyConfigError(v.p)
	}
	return nil
}

var policyConfigError = link.Get[func(routing.Policy) error](link.PolicyConfigError)

var publicPolicyOptions = link.Get[func(routing.Policy) (routing.Options, bool)](link.PolicyOptions)

// PolicyOptions returns the options of the routing.NewPolicy the engine
// policy p is, or that an application's policy wraps through
// routing.Forward, FilterHosts, Prefer or Concat's first policy, and false
// for any other policy.
func PolicyOptions(p RoutingPolicy) (routing.Options, bool) {
	switch v := p.(type) {
	case *InternalRoutingPolicy:
		return v.InternalOptions, true
	case *applicationPolicy:
		return publicPolicyOptions(v.p)
	}
	return routing.Options{}, false
}

// PolicyLocality returns the local datacenter and rack the engine policy p
// names: the Options.Datacenter and Options.Rack of the routing.NewPolicy it
// is, or that an application's policy wraps through routing.Forward,
// FilterHosts, Prefer or Concat's first policy; empty for any other policy.
func PolicyLocality(p RoutingPolicy) (datacenter, rack string) {
	o, _ := PolicyOptions(p)
	return o.Datacenter, o.Rack
}

// FallbackNeverApplies reports whether p, the session's default policy, is
// or wraps a routing.NewPolicy with Remote.Fallback RemoteNonLocal while
// consistency, the session's default, is LOCAL_*: no request at the default
// consistency then falls back to another datacenter.
func FallbackNeverApplies(p RoutingPolicy, consistency cql.Consistency) bool {
	o, ok := PolicyOptions(p)
	return ok && o.Remote.Fallback == routing.RemoteNonLocal && localConsistency(consistency)
}

// builtinOptionsError returns the options error of p, the session's
// implementation of a routing.NewPolicy, and nil when its options are valid
// or p is another policy.
func builtinOptionsError(p routing.Policy) error {
	if v, ok := p.(publicPolicy); ok {
		if invalid, ok := v.p.(invalidPolicy); ok {
			return invalid.err
		}
	}
	return nil
}

// publicPolicy is an engine policy seen as a routing.Policy.
type publicPolicy struct{ p RoutingPolicy }

func (v publicPolicy) Validate(m *metadata.Snapshot) error { return v.p.Validate(SnapshotOf(m)) }

func (v publicPolicy) Pick(info routing.Info, m *metadata.Snapshot) (metadata.Route, bool) {
	r, ok := v.p.Pick(info, SnapshotOf(m))
	return PublicRoute(r), ok
}

func (v publicPolicy) Fallback(info routing.Info, m *metadata.Snapshot) routing.Plan {
	return publicPlan{v.p.Fallback(info, SnapshotOf(m))}
}

func (v publicPolicy) Learn(e routing.AttemptEvent) { v.p.Learn(e) }

// applicationPolicy is an application's routing.Policy seen as an engine
// policy, with the optional interfaces it implements.
type applicationPolicy struct {
	p         routing.Policy
	validator routing.Validator
	observer  routing.Learner
	// validated is the last snapshot the policy validated without error.
	validated atomic.Pointer[MetadataSnapshot]
}

// Validate calls the policy's Validate once per snapshot, until it passes.
func (a *applicationPolicy) Validate(m *MetadataSnapshot) error {
	if a.validator == nil || m != nil && a.validated.Load() == m {
		return nil
	}
	if err := a.validator.Validate(m.Public()); err != nil {
		return err
	}
	if m != nil {
		a.validated.Store(m)
	}
	return nil
}

func (a *applicationPolicy) Pick(info routing.Info, m *MetadataSnapshot) (Route, bool) {
	r, ok := a.p.Pick(info, m.Public())
	return EngineRoute(r), ok
}

func (a *applicationPolicy) Fallback(info routing.Info, m *MetadataSnapshot) QueryPlan {
	plan := a.p.Fallback(info, m.Public())
	if v, ok := plan.(publicPlan); ok {
		return v.p
	}
	if plan == nil {
		return nil
	}
	return applicationPlan{plan}
}

func (a *applicationPolicy) Learn(e routing.AttemptEvent) {
	if a.observer != nil {
		a.observer.Learn(e)
	}
}

// publicPlan is an engine plan seen as a routing.Plan.
type publicPlan struct{ p QueryPlan }

func (v publicPlan) Next() (metadata.Route, bool) {
	if v.p == nil {
		return metadata.Route{}, false
	}
	r, ok := v.p.Next()
	return PublicRoute(r), ok
}

// applicationPlan is an application's routing.Plan seen as an engine plan.
type applicationPlan struct{ p routing.Plan }

func (a applicationPlan) Next() (Route, bool) {
	r, ok := a.p.Next()
	return EngineRoute(r), ok
}

// PublicPolicy returns p as a routing.Policy.
func PublicPolicy(p RoutingPolicy) routing.Policy {
	switch v := p.(type) {
	case nil:
		return nil
	case *applicationPolicy:
		return v.p
	}
	return publicPolicy{p}
}

// publicHostPlan is routing.HostPlan's plan.
type publicHostPlan struct{ p hostPlan }

func (v *publicHostPlan) Next() (metadata.Route, bool) {
	r, ok := v.p.Next()
	return PublicRoute(r), ok
}

// publicReplicaPlan is routing.ReplicaPlan's plan.
type publicReplicaPlan struct{ p replicaPlan }

func (v *publicReplicaPlan) Next() (metadata.Route, bool) {
	r, ok := v.p.Next()
	return PublicRoute(r), ok
}

// UsesHost reports whether the engine policy p may route to h, a host of m,
// as routing.HostSelector describes: the built-in policy uses the hosts of
// its local datacenter, its own or m's, unless it allows remote ones, a
// single target its host, and an application's policy what its Uses
// reports, or every host when it does not implement routing.HostSelector.
// The session opens pools only for the hosts its default profile's policy
// uses.
func UsesHost(p RoutingPolicy, m *metadata.Snapshot, h metadata.HostSnapshot) bool {
	switch v := p.(type) {
	case *InternalRoutingPolicy:
		return v.InternalOptions.Remote.Fallback != routing.RemoteNone || localHost(&v.InternalOptions, m, h)
	case *singleTargetRouting:
		return h.HostID == v.target.HostID
	case *applicationPolicy:
		if s, ok := v.p.(routing.HostSelector); ok {
			return s.Uses(m, h)
		}
	}
	return true
}

// PoolsHost reports whether the session opens a pool to h, a host of m, up
// front for its default policy p at its default consistency: as UsesHost,
// except that a NewPolicy given as is with Remote.Fallback RemoteNonLocal at
// a LOCAL_* consistency, from which no request falls back, pools only its
// local datacenter. A request that falls back opens its remote host's pool
// on demand.
func PoolsHost(p RoutingPolicy, consistency cql.Consistency, m *metadata.Snapshot, h metadata.HostSnapshot) bool {
	if v, ok := p.(*InternalRoutingPolicy); ok && v.InternalOptions.Remote.Fallback == routing.RemoteNonLocal && localConsistency(consistency) {
		return localHost(&v.InternalOptions, m, h)
	}
	return UsesHost(p, m, h)
}

// localHost reports whether h is in the local datacenter of a policy of
// options o, its own or m's, or whether every datacenter is local.
func localHost(o *routing.Options, m *metadata.Snapshot, h metadata.HostSnapshot) bool {
	dc := o.Datacenter
	if dc == "" {
		dc, _ = m.Locality()
	}
	return dc == "" || h.Datacenter == dc
}
