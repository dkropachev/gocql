// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package routing

import (
	"errors"

	"github.com/scylladb/gocql/v2/metadata"
)

// Filter returns a policy that routes as p does, without the routes keep
// reports false for: Pick's route when keep rejects it, which sends the
// request to Fallback, and the routes of Fallback's plan, read lazily as
// FilterPlan reads them. The policy implements Validator, Learner and
// HostSelector, forwarding to p when p implements them, so wrapping a
// *Builtin keeps its validation, latency tracking and the hosts it uses.
// keep does not narrow the hosts the policy uses: the session still opens a
// pool for every host p uses, since keep judges routes, not hosts. To route
// to some hosts only and open pools only for them, use FilterHosts.
func Filter(p Policy, keep func(metadata.Route) bool) Policy {
	return &filterPolicy{combined: combine(p), keep: keep}
}

type filterPolicy struct {
	keep func(metadata.Route) bool
	combined
}

func (f *filterPolicy) Pick(info Info, m *metadata.Snapshot) (metadata.Route, bool) {
	r, ok := f.policies[0].Pick(info, m)
	if !ok || !f.keep(r) {
		return metadata.Route{}, false
	}
	return r, true
}

func (f *filterPolicy) Fallback(info Info, m *metadata.Snapshot) Plan {
	return FilterPlan(f.policies[0].Fallback(info, m), f.keep)
}

// FilterHosts returns a policy that routes as p does, only to the hosts keep
// reports true for: Pick's route when keep rejects its host, which sends the
// request to Fallback, and the routes of Fallback's plan, read lazily, each
// judged by its host as the request's snapshot holds it. A route whose host
// the snapshot does not hold is dropped. The policy implements HostSelector:
// it uses a host when p does and keep accepts it, so the session opens
// pools only for those hosts. keep must be cheap, must not block, and must
// answer the same for the same host while its configuration is unchanged,
// as HostSelector.Uses must. It implements Validator and Learner as Filter's
// does.
func FilterHosts(p Policy, keep func(metadata.HostSnapshot) bool) Policy {
	return &filterHostsPolicy{combined: combine(p), keep: keep}
}

type filterHostsPolicy struct {
	keep func(metadata.HostSnapshot) bool
	combined
}

// keeps reports whether keep accepts the host of r, as m holds it.
func (f *filterHostsPolicy) keeps(r metadata.Route, m *metadata.Snapshot) bool {
	h, ok := m.Host(r.HostID())
	return ok && f.keep(h)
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

func (f *filterHostsPolicy) usesLocal(h metadata.HostSnapshot, localDatacenter string) bool {
	return usesHost(f.policies[0], h, localDatacenter) && f.keep(h)
}

// Uses reports whether p uses h and keep accepts it.
func (f *filterHostsPolicy) Uses(h metadata.HostSnapshot) bool { return f.usesLocal(h, "") }

// Prefer returns a policy that routes as p does, but tries the routes prefer
// reports true for first, in p's order, and then p's other routes, in p's
// order. Pick returns p's pick only when prefer accepts it, and otherwise
// sends the request to Fallback. Fallback's plan reads p's plan lazily,
// holding back the routes prefer rejects until p's plan has no more. The
// policy implements Validator, Learner and HostSelector as Filter's does.
func Prefer(p Policy, prefer func(metadata.Route) bool) Policy {
	return &preferPolicy{combined: combine(p), prefer: prefer}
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
// of its policies does. Concat of no policies routes nowhere.
func Concat(policies ...Policy) Policy {
	return &concatPolicy{combined: combine(policies...)}
}

type concatPolicy struct{ combined }

// Validate succeeds when any policy validates and otherwise returns every
// policy's error, joined.
func (c *concatPolicy) Validate(m *metadata.Snapshot) error {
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

type concatPlan struct {
	snapshot *metadata.Snapshot
	plan     Plan
	policies []Policy
	seen     []metadata.Route
	info     Info
}

func (p *concatPlan) Next() (metadata.Route, bool) {
	for {
		if p.plan == nil {
			if len(p.policies) == 0 {
				return metadata.Route{}, false
			}
			p.plan = p.policies[0].Fallback(p.info, p.snapshot)
			p.policies = p.policies[1:]
			if p.plan == nil {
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
// Validator, and returns the first error.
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

// usesLocal reports whether any policy uses h; see HostSelector.
func (c combined) usesLocal(h metadata.HostSnapshot, localDatacenter string) bool {
	for _, p := range c.policies {
		if usesHost(p, h, localDatacenter) {
			return true
		}
	}
	return false
}

// Uses reports whether any of the combined policies may route to h, as
// HostSelector describes.
func (c combined) Uses(h metadata.HostSnapshot) bool { return c.usesLocal(h, "") }

// Learn feeds e to every policy that implements Learner.
func (c combined) Learn(e AttemptEvent) {
	for _, p := range c.policies {
		if l, ok := p.(Learner); ok {
			l.Learn(e)
		}
	}
}

var (
	_ Validator    = (*filterPolicy)(nil)
	_ Learner      = (*preferPolicy)(nil)
	_ Validator    = (*concatPolicy)(nil)
	_ HostSelector = (*filterPolicy)(nil)
	_ HostSelector = (*preferPolicy)(nil)
	_ HostSelector = (*concatPolicy)(nil)
	_ HostSelector = (*filterHostsPolicy)(nil)
	_ Validator    = (*filterHostsPolicy)(nil)
	_ Learner      = (*filterHostsPolicy)(nil)
)
