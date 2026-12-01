// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package routing

import (
	"errors"
	"fmt"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/link"
	"github.com/scylladb/gocql/v2/metadata"
)

// FilterHosts returns a policy that routes as p does, only to the hosts keep
// reports true for: Pick's route when keep rejects its host, which sends the
// request to Fallback, and the routes of Fallback's plan, read lazily, each
// judged by its host as the request's snapshot holds it. A route whose host
// the snapshot does not hold is dropped. The policy implements HostSelector:
// it uses a host when p does and keep accepts it, so the session opens
// pools only for those hosts. keep gets the snapshot the host is judged in,
// whose Locality a keep that depends on the session's locality reads, and
// the host with every field that snapshot holds. keep must be cheap, must
// not block, and must answer the same for the same host and locality while
// its configuration is unchanged, as HostSelector.Uses must. The policy
// implements Validator and Learner, forwarding to p when p implements them,
// so wrapping a *Builtin keeps its validation and latency tracking; its
// Validate fails with a *cql.ValidationError when p or keep is nil, so that
// config.ConfigBuilder.Build and gocql.Session.CompileOptions reject it.
// To drop routes by something other than their host, such as their shard,
// for some requests only, filter a plan with FilterPlan.
func FilterHosts(p Policy, keep func(m *metadata.Snapshot, h metadata.HostSnapshot) bool) Policy {
	return &filterHostsPolicy{combined: combine(p), keep: keep}
}

// Validate fails when p or keep is nil, or an argument of a combinator p
// wraps, and otherwise validates p.
func (f *filterHostsPolicy) Validate(m *metadata.Snapshot) error {
	if err := argumentError(f); err != nil {
		return err
	}
	return f.combined.Validate(m)
}

type filterHostsPolicy struct {
	keep func(*metadata.Snapshot, metadata.HostSnapshot) bool
	combined
}

// keeps reports whether keep accepts the host of r, as m holds it.
func (f *filterHostsPolicy) keeps(r metadata.Route, m *metadata.Snapshot) bool {
	h, ok := m.Host(r.HostID())
	return ok && f.keep(m, h)
}

func (f *filterHostsPolicy) Pick(info Info, m *metadata.Snapshot) (metadata.Route, bool) {
	r, ok := f.policies[0].Pick(info, m)
	if !ok || !f.keeps(r, m) {
		return metadata.Route{}, false
	}
	return r, true
}

func (f *filterHostsPolicy) Fallback(info Info, m *metadata.Snapshot) Plan {
	return FilterPlan(f.policies[0].Fallback(info, m), func(r metadata.Route) bool { return f.keeps(r, m) })
}

// Uses reports whether p uses h and keep accepts it.
func (f *filterHostsPolicy) Uses(m *metadata.Snapshot, h metadata.HostSnapshot) bool {
	return usesHost(f.policies[0], m, h) && f.keep(m, h)
}

// Forward is embedded by a policy that wraps another one, to forward the
// optional interfaces to it: a struct that embeds a Policy interface
// promotes only Pick and Fallback, so the session would no longer validate
// the wrapped policy, feed it attempts or ask which hosts it uses. Embed
// Forward instead, set its Policy, and override Pick, Fallback or any of
// Forward's methods:
//
//	type pinned struct {
//		routing.Forward
//		host cql.UUID
//	}
//
//	func (p pinned) Pick(info routing.Info, m *metadata.Snapshot) (metadata.Route, bool) {
//		return routing.RouteTo(m, metadata.Target{HostID: p.host})
//	}
//
// Validate, Learn and Uses forward to Policy when it implements Validator,
// Learner and HostSelector, as FilterHosts, Prefer and Concat do. Its zero
// value wraps no policy: its Validate fails with a *cql.ValidationError, so
// that config.ConfigBuilder.Build and gocql.Session.CompileOptions reject
// it.
type Forward struct {
	// Policy is the wrapped policy, which routes the requests the outer
	// policy does not route itself.
	Policy
}

// Validate fails when Policy is nil, or an argument of a combinator it
// wraps, and otherwise validates Policy when it implements Validator.
func (f Forward) Validate(m *metadata.Snapshot) error {
	if f.Policy == nil {
		return &cql.ValidationError{Field: "Forward.Policy", Err: errors.New("nil routing.Policy")}
	}
	if err := argumentError(f.Policy); err != nil {
		return err
	}
	return combine(f.Policy).Validate(m)
}

// Learn feeds e to Policy when it implements Learner.
func (f Forward) Learn(e AttemptEvent) { combine(f.Policy).Learn(e) }

// Uses reports whether Policy uses h, as HostSelector describes: true when
// Policy does not implement HostSelector.
func (f Forward) Uses(m *metadata.Snapshot, h metadata.HostSnapshot) bool {
	return usesHost(f.Policy, m, h)
}

// Prefer returns a policy that routes as p does, but tries the routes prefer
// reports true for first, in p's order, and then p's other routes, in p's
// order. Pick returns p's pick only when prefer accepts it, and otherwise
// sends the request to Fallback. Fallback's plan reads p's plan lazily,
// holding back the routes prefer rejects until p's plan has no more. The
// policy implements Validator, Learner and HostSelector, forwarding to p
// when p implements them; its Validate fails with a *cql.ValidationError
// when p or prefer is nil, as FilterHosts's does.
func Prefer(p Policy, prefer func(metadata.Route) bool) Policy {
	return &preferPolicy{combined: combine(p), prefer: prefer}
}

// Validate fails when p or prefer is nil, or an argument of a combinator p
// wraps, and otherwise validates p.
func (f *preferPolicy) Validate(m *metadata.Snapshot) error {
	if err := argumentError(f); err != nil {
		return err
	}
	return f.combined.Validate(m)
}

type preferPolicy struct {
	prefer func(metadata.Route) bool
	combined
}

func (f *preferPolicy) Pick(info Info, m *metadata.Snapshot) (metadata.Route, bool) {
	r, ok := f.policies[0].Pick(info, m)
	if !ok || !f.prefer(r) {
		return metadata.Route{}, false
	}
	return r, true
}

func (f *preferPolicy) Fallback(info Info, m *metadata.Snapshot) Plan {
	return &preferPlan{plan: f.policies[0].Fallback(info, m), prefer: f.prefer}
}

type preferPlan struct {
	plan   Plan
	prefer func(metadata.Route) bool
	// later holds the routes prefer rejected, which follow the plan's
	// preferred routes; done reports that the plan has no more.
	later []metadata.Route
	done  bool
}

func (p *preferPlan) Next() (metadata.Route, bool) {
	for !p.done {
		r, ok := p.plan.Next()
		if !ok {
			p.done = true
			break
		}
		if p.prefer(r) {
			return r, true
		}
		p.later = append(p.later, r)
	}
	if len(p.later) == 0 {
		return metadata.Route{}, false
	}
	r := p.later[0]
	p.later = p.later[1:]
	return r, true
}

// Concat returns a policy that tries the routes of each of policies in turn:
// its Pick is the first policy's, and its Fallback's plan reads the plan of
// each policy lazily, one after the other, skipping a route an earlier plan
// returned. Its Validate succeeds when at least one policy validates, as a
// policy that does not implement Validator always does, since the requests
// can then take that policy's routes; it fails with the errors of all of them,
// joined, only when every policy fails. Its Learn feeds every policy that
// implements Learner, and it uses a host, as HostSelector describes, when any
// of its policies does. Concat of no policies routes nowhere. When any of
// policies is nil, its Validate fails with a *cql.ValidationError, whatever
// the other policies, as FilterHosts's does.
func Concat(policies ...Policy) Policy {
	return &concatPolicy{combined: combine(policies...)}
}

type concatPolicy struct{ combined }

// Validate succeeds when any policy validates and otherwise returns every
// policy's error, joined.
func (c *concatPolicy) Validate(m *metadata.Snapshot) error {
	if err := argumentError(c); err != nil {
		return err
	}
	var errs []error
	for _, p := range c.policies {
		v, ok := p.(Validator)
		if !ok {
			return nil
		}
		err := v.Validate(m)
		if err == nil {
			return nil
		}
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func (c *concatPolicy) Pick(info Info, m *metadata.Snapshot) (metadata.Route, bool) {
	if len(c.policies) == 0 {
		return metadata.Route{}, false
	}
	return c.policies[0].Pick(info, m)
}

func (c *concatPolicy) Fallback(info Info, m *metadata.Snapshot) Plan {
	return &concatPlan{policies: c.policies, info: info, snapshot: m}
}

// concatPlan reads the plans of plans, or of policies' Fallback, in turn.
type concatPlan struct {
	snapshot *metadata.Snapshot
	plan     Plan
	plans    []Plan
	policies []Policy
	seen     []metadata.Route
	info     Info
}

// nextPlan returns the next plan to read, and false when there is none.
func (p *concatPlan) nextPlan() (Plan, bool) {
	if len(p.plans) > 0 {
		next := p.plans[0]
		p.plans = p.plans[1:]
		return next, true
	}
	if len(p.policies) > 0 {
		next := p.policies[0].Fallback(p.info, p.snapshot)
		p.policies = p.policies[1:]
		return next, true
	}
	return nil, false
}

func (p *concatPlan) Next() (metadata.Route, bool) {
	for {
		if p.plan == nil {
			next, ok := p.nextPlan()
			if !ok {
				return metadata.Route{}, false
			}
			if p.plan = next; p.plan == nil {
				continue
			}
		}
		r, ok := p.plan.Next()
		if !ok {
			p.plan = nil
			continue
		}
		if !p.repeated(r) {
			p.seen = append(p.seen, r)
			return r, true
		}
	}
}

// repeated reports whether the plan already returned r.
func (p *concatPlan) repeated(r metadata.Route) bool {
	for _, s := range p.seen {
		if s == r {
			return true
		}
	}
	return false
}

// combined is the policies a combined policy routes with, and implements
// Validator and Learner for it.
type combined struct{ policies []Policy }

func combine(policies ...Policy) combined {
	return combined{policies: append([]Policy(nil), policies...)}
}

// Validate validates the snapshot with every policy that implements
// Validator, and returns the first error. The combinators check for nil
// arguments first, with argumentError.
func (c combined) Validate(m *metadata.Snapshot) error {
	for _, p := range c.policies {
		if v, ok := p.(Validator); ok {
			if err := v.Validate(m); err != nil {
				return err
			}
		}
	}
	return nil
}

// argumentError returns a *cql.ValidationError whose Field names the
// combinator when p is a combinator given a nil policy or function, or wraps
// one, at any depth: either would panic in Pick or Fallback. It returns nil
// for any other policy.
func argumentError(p Policy) error {
	var (
		name    string
		c       combined
		nilFunc string
	)
	switch v := p.(type) {
	case *filterHostsPolicy:
		name, c = "FilterHosts", v.combined
		if v.keep == nil {
			nilFunc = "keep"
		}
	case *preferPolicy:
		name, c = "Prefer", v.combined
		if v.prefer == nil {
			nilFunc = "prefer"
		}
	case *concatPolicy:
		name, c = "Concat", v.combined
	default:
		return nil
	}
	for _, inner := range c.policies {
		if inner == nil {
			return &cql.ValidationError{Field: name, Err: errors.New("nil routing.Policy")}
		}
	}
	if nilFunc != "" {
		return &cql.ValidationError{Field: name, Err: fmt.Errorf("nil %s function", nilFunc)}
	}
	for _, inner := range c.policies {
		if err := argumentError(inner); err != nil {
			return err
		}
	}
	return nil
}

// Uses reports whether any of the combined policies may route to h, as
// HostSelector describes.
func (c combined) Uses(m *metadata.Snapshot, h metadata.HostSnapshot) bool {
	for _, p := range c.policies {
		if usesHost(p, m, h) {
			return true
		}
	}
	return false
}

// Learn feeds e to every policy that implements Learner.
func (c combined) Learn(e AttemptEvent) {
	for _, p := range c.policies {
		if l, ok := p.(Learner); ok {
			l.Learn(e)
		}
	}
}

func init() {
	link.Set(link.PolicyArgumentError, argumentError)
}

var (
	_ Validator    = Forward{}
	_ Learner      = Forward{}
	_ HostSelector = Forward{}
	_ Validator    = (*preferPolicy)(nil)
	_ Learner      = (*preferPolicy)(nil)
	_ Validator    = (*concatPolicy)(nil)
	_ HostSelector = (*preferPolicy)(nil)
	_ HostSelector = (*concatPolicy)(nil)
	_ HostSelector = (*filterHostsPolicy)(nil)
	_ Validator    = (*filterHostsPolicy)(nil)
	_ Learner      = (*filterHostsPolicy)(nil)
)
