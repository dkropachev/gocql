// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

// Package routing chooses the hosts and shards a request is sent to.
//
// A Policy picks the routes of each request from a metadata.Snapshot.
// NewPolicy builds the default token- and tablet-aware policy and
// SingleTarget one that always routes to a single host; both are implemented
// by the session. An application can implement Policy itself, often by
// wrapping a built-in one, adapt a pair of functions with Funcs or a
// function that builds a plan with PlanFunc, and test it on snapshots from
// package routing/routingtest.
// HostPlan and ReplicaPlan give a policy lazy plans of a snapshot's hosts and
// of a token's replicas; ReplicaRoutes and RouteTo give it routes, and
// ConcatPlans, FilterPlan and Routes work on plans. A policy that wraps
// another one embeds Forward to keep the wrapped policy's validation,
// learning and host selection. RoutesFor returns the routes a session tries
// for a request under a policy. In a program that links no session,
// such as the tests of a policy library that do not import routingtest, the
// built-in policies find no route and fail validation, those functions
// return no routes, and RoutesFor fails.
package routing

import (
	"errors"
	"iter"
	"sync"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/link"
	"github.com/scylladb/gocql/v2/metadata"
)

// Plan returns the routes a request tries, in order, until one of them has a
// connection.
type Plan interface {
	// Next returns the next route, and false when the plan has no more.
	Next() (metadata.Route, bool)
}

// Policy chooses the routes of a request in two steps, optimized for the
// happy path where the first route serves it: Pick returns the first route
// cheaply, and Fallback every route the request may take. The session
// combines them into the plan a request follows. A request pinned to a host
// (execopt.Options.Target) goes there without consulting the policy. Methods
// may be called concurrently.
//
// A Policy may also implement Validator, Learner and HostSelector. A struct
// that embeds a Policy interface to wrap it promotes only Pick and Fallback,
// and so hides those from the session; embed Forward instead, which forwards
// them to the wrapped policy.
type Policy interface {
	// Pick returns the first route, cheaply: without building a plan and
	// without allocating. It returns false when it has no cheap answer, and
	// the request then starts with Fallback's routes.
	Pick(Info, *metadata.Snapshot) (metadata.Route, bool)
	// Fallback returns every route the request may take, in order. The
	// driver calls it only when the picked route fails or Pick returned
	// false, and skips the picked route if Fallback returns it again.
	Fallback(Info, *metadata.Snapshot) Plan
}

// PlanFunc adapts a function that builds a request's whole plan to Policy:
// Pick returns false, so every request starts with Fallback, which calls the
// function, and builds a plan. It suits a policy that has no cheap first
// route; one that has should use Funcs with a PickFunc, or implement Pick,
// which a request tries without building a plan. A PlanFunc does not
// implement HostSelector, so the session opens pools for every host; wrap it
// in FilterHosts to route to, and open pools for, only some hosts.
type PlanFunc func(Info, *metadata.Snapshot) Plan

// Pick returns false: the request starts with Fallback's routes.
func (PlanFunc) Pick(Info, *metadata.Snapshot) (metadata.Route, bool) {
	return metadata.Route{}, false
}

// Fallback returns f(info, snapshot).
func (f PlanFunc) Fallback(info Info, snapshot *metadata.Snapshot) Plan {
	return f(info, snapshot)
}

// Funcs adapts a pair of functions to Policy: Pick calls PickFunc and
// Fallback FallbackFunc. A PickFunc that finds the first route without
// allocating, such as one that ranges over ReplicaRoutes, serves most
// requests without building a plan, as the built-in policy does; a policy
// without a cheap first route leaves it nil, or uses PlanFunc. Funcs
// implements Validator, whose Validate fails with a *cql.ValidationError
// when FallbackFunc is nil, so that config.Builder.Build and
// gocql.Session.CompileOptions reject it. Like PlanFunc, it does not
// implement HostSelector; wrap it in FilterHosts to route to, and open pools
// for, only some hosts.
//
// The zero Funcs has no FallbackFunc, so it fails Validate and routes
// nowhere.
type Funcs struct {
	// PickFunc returns the request's first route, cheaply, as Policy.Pick
	// does. A nil PickFunc returns false: the request starts with
	// FallbackFunc's routes.
	PickFunc func(Info, *metadata.Snapshot) (metadata.Route, bool)
	// FallbackFunc returns every route the request may take, as
	// Policy.Fallback does. It must not be nil.
	FallbackFunc func(Info, *metadata.Snapshot) Plan
}

// Pick returns PickFunc(info, snapshot), and false when PickFunc is nil.
func (f Funcs) Pick(info Info, snapshot *metadata.Snapshot) (metadata.Route, bool) {
	if f.PickFunc == nil {
		return metadata.Route{}, false
	}
	return f.PickFunc(info, snapshot)
}

// Fallback returns FallbackFunc(info, snapshot), and a plan without routes
// when FallbackFunc is nil.
func (f Funcs) Fallback(info Info, snapshot *metadata.Snapshot) Plan {
	if f.FallbackFunc == nil {
		return emptyPlan{}
	}
	return f.FallbackFunc(info, snapshot)
}

// Validate fails with a *cql.ValidationError when FallbackFunc is nil.
func (f Funcs) Validate(*metadata.Snapshot) error { return f.configError() }

func (f Funcs) configError() error {
	if f.FallbackFunc == nil {
		return &cql.ValidationError{Field: "Funcs.FallbackFunc", Err: errors.New("nil function")}
	}
	return nil
}

// Validator is implemented by a Policy that checks itself against the
// cluster. The session calls Validate once per snapshot before it routes a
// request with the policy, and again for the next snapshot; while Validate
// fails, so do the requests the policy would route. Connect fails when it
// fails for the session's default policy, the Routing of
// config.Builder.WithDefaults.
type Validator interface {
	// Validate checks the policy against a snapshot.
	Validate(*metadata.Snapshot) error
}

// HostSelector is implemented by a Policy that routes to only some of the
// hosts, such as the built-in policy with Remote.Fallback RemoteNone, which routes only
// to its local datacenter. The session opens connection pools only for the
// hosts the session's default policy uses; a policy that does not implement
// HostSelector uses every host. A request routed by another policy, such as
// an execopt.Options.RoutingPolicy, to a host that has no pool opens the host's
// pool when it gets there, and waits for it, bounded by its context and the
// connect timeout, when its plan has no route with a connection.
//
// FilterHosts, Prefer and Concat implement it: Prefer uses what the policy
// it wraps uses, FilterHosts the hosts of those that its keep function
// accepts, and Concat what any of its policies uses.
type HostSelector interface {
	// Uses reports whether the policy may route a request to h, a host of
	// the session's current snapshot m with every field the snapshot
	// holds. A policy that depends on the session's locality reads it from
	// m.Locality. Uses must be cheap, must not block, and must answer the
	// same for the same host and locality while the policy's configuration
	// is unchanged.
	Uses(m *metadata.Snapshot, h metadata.HostSnapshot) bool
}

// usesHost reports whether p may route to h of m: through HostSelector, and
// true for a policy that does not implement it.
func usesHost(p Policy, m *metadata.Snapshot, h metadata.HostSnapshot) bool {
	if s, ok := p.(HostSelector); ok {
		return s.Uses(m, h)
	}
	return true
}

// Learner is implemented by a Policy that learns from attempts, such as one
// that tracks latency. The session calls Learn with the outcome of every
// attempt of the requests the policy routes, as the session's default policy
// or an execopt.Options.RoutingPolicy, on the goroutine that ran the attempt, as
// soon as the attempt ends. Learn must be cheap and must not block: the
// request waits for it before it retries or returns, and a panic in it is
// recovered and logged.
type Learner interface {
	// Learn receives the outcome of an attempt; event.Routing describes
	// its request.
	Learn(event AttemptEvent)
}

// NewPolicy builds the default token- and tablet-aware policy with options;
// the session builds the policy itself when it first uses it. Invalid
// options are reported, as a cql.ValidationError naming the field, by
// config.Builder.Build for session defaults
// (config.Builder.WithDefaults) that use the policy, by
// gocql.Session.CompileOptions for an
// execopt.Options.RoutingPolicy set to it, and by its Validate, which also checks that the
// local datacenter and rack have eligible hosts.
func NewPolicy(options Options) *Builtin {
	return &Builtin{options: options}
}

// SingleTarget routes every request to target: to target's shard only when
// it names one, unless target.AnyShardFallback lets a request use another
// shard of the host. Its Validate checks that target is an eligible host. A
// target with a zero HostID, or with AnyShardFallback and no ShardID, fails
// config.Builder.Build, gocql.Session.CompileOptions and Validate with
// a cql.ValidationError whose Field is "SingleTarget.HostID" or
// "SingleTarget.ShardID", whether the policy is used as is or wrapped; so do
// a target that is not an eligible host and a shard the host lacks, at
// Validate. A request pinned with execopt.Options.Target goes to that target
// instead, without consulting the policy.
func SingleTarget(target metadata.Target) *Builtin {
	return &Builtin{single: true, target: target}
}

// HostPlan returns a plan of a route to every host of snapshot, each once,
// to any shard, that reads the snapshot one route per Next instead of
// copying every host first: the cheap way for a policy's Fallback to end
// with every host. The plan follows the order of metadata.Snapshot.Hosts
// from a host that moves one on with each call, wrapping around, as the
// built-in policy's fallback takes turns, so that a policy that tries every
// host spreads its requests across them instead of sending them all to the
// first one. HostPlan is safe for concurrent use. It includes hosts the
// session's host filter rejects (metadata.Route.Enabled) and hosts that are
// down or have no connection (metadata.Route.Usable); a request skips a
// route to a host the filter rejects. Routes ranges over it, and
// slices.Collect(Routes(plan)) collects it into a slice.
func HostPlan(snapshot *metadata.Snapshot) Plan {
	hostPlan, ok := link.Lookup[func(*metadata.Snapshot) Plan](link.HostPlan)
	if !ok {
		return emptyPlan{}
	}
	return hostPlan(snapshot)
}

// ReplicaPlan returns a plan of routes to the replicas of the token of the
// request info describes, each to the replica's shard: the one tablet
// placement names, or for a vnode replica the shard that owns the token on
// the host, from metadata.HostSnapshot.Shards. A route goes to any shard
// when the host's sharding is not known. The plan is empty when info has no
// token, keyspace or table, or when no replica of the token is known. Like
// HostPlan, it includes replicas the host filter rejects and replicas that
// are down. It reads the snapshot's own placement, as
// metadata.Snapshot.Replicas does, resolving one replica per Next instead of
// building every route first. Unlike HostPlan it does not rotate: the
// replicas come in placement order on every call, since a conditional
// (lightweight transaction) request must reach the same first replica each
// time to avoid contention. A policy that should try the replicas, then every
// host, concatenates the two: ConcatPlans(ReplicaPlan(info, m), HostPlan(m)).
// HostPlan itself skips nothing: ConcatPlans drops a route an earlier plan
// returned, so a replica routed to any shard is not tried again, while a
// replica routed to its shard is tried again on any shard of the host, as
// the built-in policy's plan does. ReplicaRoutes yields the same routes
// without allocating, for a policy's Pick; slices.AppendSeq appends them to a
// slice a policy reuses.
func ReplicaPlan(info Info, snapshot *metadata.Snapshot) Plan {
	replicaPlan, ok := link.Lookup[func(*metadata.Snapshot, Info) Plan](link.ReplicaPlan)
	if !ok {
		return emptyPlan{}
	}
	return replicaPlan(snapshot, info)
}

// ReplicaRoutes returns the routes of ReplicaPlan, in its order, as an
// iterator that resolves one replica per step and allocates nothing, so
// that a policy's Pick can look for a replica without building a plan or
// a slice. Each loop over it reads the snapshot again. To append the routes
// to a buffer reused across requests, use slices.AppendSeq; Pick and
// Fallback may run concurrently, so a buffer must not be shared between
// calls in flight: take one from a sync.Pool, for example.
func ReplicaRoutes(info Info, snapshot *metadata.Snapshot) iter.Seq[metadata.Route] {
	return func(yield func(metadata.Route) bool) {
		targets, ok := link.Lookup[func(*metadata.Snapshot, Info) []metadata.Target](link.ReplicaTargets)
		if !ok {
			return
		}
		route := link.Get[func(*metadata.Snapshot, metadata.Target, int64) (metadata.Route, bool)](link.ReplicaTargetRoute)
		for _, t := range targets(snapshot, info) {
			if r, ok := route(snapshot, t, info.Token.Value); ok && !yield(r) {
				return
			}
		}
	}
}

// RouteTo returns the route to target: to its shard when ShardID is set,
// else to any shard of its host. With AnyShardFallback, a shard the host
// does not have, by its HostSnapshot.Shards in snapshot, or any shard of a
// host whose sharding is not known, routes to any shard of the host, as
// SingleTarget does. A route names one shard, so it cannot itself fall back
// from a shard that has no connection: a plan that should, as SingleTarget's
// does, follows the route with RouteTo of the target without its ShardID.
// RouteTo returns false when snapshot has no host with target.HostID, which a
// policy pinning requests should treat as a route it cannot take.
func RouteTo(snapshot *metadata.Snapshot, target metadata.Target) (metadata.Route, bool) {
	routeTo, ok := link.Lookup[func(*metadata.Snapshot, cql.UUID) (metadata.Route, bool)](link.RouteTo)
	if !ok {
		return metadata.Route{}, false
	}
	r, ok := routeTo(snapshot, target.HostID)
	if !ok {
		return metadata.Route{}, false
	}
	shard := target.ShardID
	if target.AnyShardFallback && shard.Set {
		if h, ok := snapshot.Host(target.HostID); !ok || h.Shards == 0 || shard.Value >= h.Shards {
			shard = cql.Option[uint32]{}
		}
	}
	return r.WithShardID(shard), true
}

// RoutesFor returns the routes a session would try, in order, for the request
// info describes under p over snapshot, as the session builds the plan: p's
// Validate first, when p implements Validator and info pins no host, then
// the route p.Pick gives, then the routes of p.Fallback without that one,
// each route once. A request that pins a host (info.Target) follows that
// host alone, whatever the policy. It returns Validate's error, as the
// request would fail with, and a cql.ValidationError for a nil p, for a p
// that config.Builder.Build would reject, such as one wrapping a
// NewPolicy given invalid options, or in a program that links no session. It builds the whole plan, so it suits
// tests, diagnostics and tools that show where a request goes, not a
// request's hot path; to learn a token's replicas, call
// metadata.Snapshot.Replicas.
func RoutesFor(p Policy, info Info, snapshot *metadata.Snapshot) ([]metadata.Route, error) {
	if p == nil {
		return nil, &cql.ValidationError{Field: "RoutesFor.p", Err: errors.New("nil routing.Policy")}
	}
	plan, ok := link.Lookup[func(Policy, Info, *metadata.Snapshot) ([]metadata.Route, error)](link.PlanRoutes)
	if !ok {
		return nil, errNoSession
	}
	return plan(p, info, snapshot)
}

// Routes returns the routes plan has left, in order, as an iterator that
// consumes the plan.
func Routes(plan Plan) iter.Seq[metadata.Route] {
	return func(yield func(metadata.Route) bool) {
		for r, ok := plan.Next(); ok; r, ok = plan.Next() {
			if !yield(r) {
				return
			}
		}
	}
}

// FilterPlan returns a plan of the routes of plan that keep reports true for,
// in order. It reads plan lazily, one route per Next, so a policy can drop
// hosts from a built-in plan without building the whole plan.
func FilterPlan(plan Plan, keep func(metadata.Route) bool) Plan {
	return &filterPlan{plan: plan, keep: keep}
}

type filterPlan struct {
	plan Plan
	keep func(metadata.Route) bool
}

func (p *filterPlan) Next() (metadata.Route, bool) {
	for {
		r, ok := p.plan.Next()
		if !ok || p.keep(r) {
			return r, ok
		}
	}
}

// ConcatPlans returns a plan of the routes of each of plans in turn, read
// lazily, one plan after the other, skipping a route an earlier plan
// returned, as Concat's Fallback does; a nil plan is skipped. A policy's
// Fallback builds one, such as ConcatPlans(ReplicaPlan(info, m),
// HostPlan(m)) to try a request's replicas and then every host.
func ConcatPlans(plans ...Plan) Plan {
	p := &concatPlan{plans: plans}
	p.seen = p.buf[:0]
	return p
}

// PlanOf returns a plan of routes, in order. The plan keeps the slice
// without copying it, so the caller must not modify it afterwards. A plan is followed by
// one request, so it is not safe for concurrent use.
func PlanOf(routes ...metadata.Route) Plan { return &slicePlan{routes: routes} }

type slicePlan struct{ routes []metadata.Route }

func (p *slicePlan) Next() (metadata.Route, bool) {
	if len(p.routes) == 0 {
		return metadata.Route{}, false
	}
	r := p.routes[0]
	p.routes = p.routes[1:]
	return r, true
}

// emptyPlan is the plan of a program without a session: it has no routes.
type emptyPlan struct{}

func (emptyPlan) Next() (metadata.Route, bool) { return metadata.Route{}, false }

// Builtin is a policy the session implements, from NewPolicy or
// SingleTarget. It implements Policy, Validator, Learner and HostSelector.
// A policy that wraps one to override Pick or Fallback embeds Forward with
// the *Builtin as its Policy, as for any other policy, and keeps the
// built-in validation, latency tracking and pool selection; embedding the
// *Builtin itself does the same. A request tries Pick's route before
// Fallback's, so a policy that overrides Fallback overrides Pick too, with
// one consistent with its plan or one returning false: with the built-in
// Pick, most requests go to the built-in route and never reach the new
// Fallback. To drop or reorder routes, wrapping the policy in FilterHosts or
// Prefer handles both.
//
// The zero Builtin is the default policy, as NewPolicy(Options{}) returns. A
// Builtin builds the session's policy on first use, so one made during package
// initialization works whatever order packages initialize in. It must not be
// copied after first use; share a *Builtin instead.
type Builtin struct {
	impl    Policy
	options Options
	target  metadata.Target
	once    sync.Once
	single  bool
}

var (
	_ Policy       = (*Builtin)(nil)
	_ Validator    = (*Builtin)(nil)
	_ Learner      = (*Builtin)(nil)
	_ HostSelector = (*Builtin)(nil)
)

func init() {
	link.Set(link.BuiltinPolicy, func(p Policy) (Policy, bool) {
		b, ok := p.(*Builtin)
		if !ok {
			return nil, false
		}
		return b.policy(), true
	})
}

// policy returns the session's policy, or nil in a program without a
// session, whose package internal/routing fills link.BuildPolicy.
func (b *Builtin) policy() Policy {
	build, ok := link.Lookup[func(single bool, options Options, target metadata.Target) Policy](link.BuildPolicy)
	if !ok {
		return nil
	}
	b.once.Do(func() { b.impl = build(b.single, b.options, b.target) })
	return b.impl
}

// configError reports the error of the options NewPolicy was given, or of
// the target SingleTarget was given, which
// config.Builder.Build and gocql.Session.CompileOptions report for a
// policy that wraps b too, and a nil b, which a policy that embeds a nil
// *Builtin promotes.
func (b *Builtin) configError() error {
	if b == nil {
		return &cql.ValidationError{Field: "Builtin", Err: errors.New("nil *routing.Builtin")}
	}
	p := b.policy()
	if p == nil {
		return nil
	}
	optionsError, ok := link.Lookup[func(Policy) error](link.BuiltinOptionsError)
	if !ok {
		return nil
	}
	return optionsError(p)
}

// errNoSession is what a built-in policy reports in a program without a
// session.
var errNoSession = &cql.ValidationError{Field: "RoutingPolicy", Err: errors.New("the built-in policies need a session")}

// Validate checks the policy against a snapshot: that the local datacenter
// and rack, or the single target, have eligible hosts. In a program without a
// session it reports a cql.ValidationError.
func (b *Builtin) Validate(m *metadata.Snapshot) error {
	p := b.policy()
	if p == nil {
		return errNoSession
	}
	return p.(Validator).Validate(m)
}

// Pick returns the first route of the built-in plan, without building it.
func (b *Builtin) Pick(info Info, m *metadata.Snapshot) (metadata.Route, bool) {
	p := b.policy()
	if p == nil {
		return metadata.Route{}, false
	}
	return p.Pick(info, m)
}

// Fallback returns every route of the built-in plan, in order.
func (b *Builtin) Fallback(info Info, m *metadata.Snapshot) Plan {
	p := b.policy()
	if p == nil {
		return emptyPlan{}
	}
	return p.Fallback(info, m)
}

// Uses reports whether the policy may route to h: for SingleTarget, whether
// h is its target; for NewPolicy, every host when Remote.Fallback is not
// RemoteNone or no datacenter is local, and otherwise the hosts of the local
// datacenter, the policy's own Datacenter or else the session's, from
// m.Locality. Uses does not see a request's consistency, so it reports the
// remote hosts under RemoteNonLocal, which only requests at a consistency
// other than LOCAL_* reach; RemoteOptions.Fallback says which pools a
// session opens.
func (b *Builtin) Uses(m *metadata.Snapshot, h metadata.HostSnapshot) bool {
	if b.single {
		return h.HostID == b.target.HostID
	}
	if b.options.Remote.Fallback != RemoteNone {
		return true
	}
	dc := b.options.Datacenter
	if dc == "" {
		dc, _ = m.Locality()
	}
	return dc == "" || h.Datacenter == dc
}

// Learn feeds an attempt's outcome to latency-aware routing.
func (b *Builtin) Learn(e AttemptEvent) {
	if p := b.policy(); p != nil {
		p.(Learner).Learn(e)
	}
}
