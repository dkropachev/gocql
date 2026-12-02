// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package routing

import (
	"errors"
	"fmt"
	"sync/atomic"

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
// Validate fails with a *cql.ValidationError when p or keep is nil, or p has
// a configuration error, such as a NewPolicy given invalid options, so that
// config.ConfigBuilder.Build and gocql.Session.CompileOptions reject it.
// Once p validates, Validate also fails, with Field "FilterHosts", when the
// snapshot has hosts the session's host filter accepts and p uses, and keep
// rejects every one of them: the policy would route nowhere. Connect fails
// with that error for the session's default policy.
//
// FilterHosts differs from config.ConfigBuilder.WithHostFilter, the
// session's host filter: a host that filter rejects gets no connection at
// all, is not used for the control connection or for schema agreement, and
// does not count as eligible in any policy's Validate, while a host keep
// rejects is only left out of this policy's routes and pools; the control
// connection, discovery, schema agreement and other policies, such as an
// execopt.Options.RoutingPolicy, still use it.
// To drop routes by something other than their host, such as their shard,
// for some requests only, filter a plan with FilterPlan.
func FilterHosts(p Policy, keep func(m *metadata.Snapshot, h metadata.HostSnapshot) bool) Policy {
	return &filterHostsPolicy{combined: combine(p), keep: keep}
}

// Validate fails when p or keep is nil or p has a configuration error,
// otherwise validates p, and then fails when keep rejects every host of m
// that the host filter accepts and p uses. A snapshot that passes is not
// checked again.
func (f *filterHostsPolicy) Validate(m *metadata.Snapshot) error {
	if err := f.configError(); err != nil {
		return err
	}
	if m != nil && f.validated.Load() == m {
		return nil
	}
	if err := f.combined.Validate(m); err != nil {
		return err
	}
	if err := f.keepsAny(m); err != nil {
		return err
	}
	if m != nil {
		f.validated.Store(m)
	}
	return nil
}

// keepsAny fails when m has hosts the host filter accepts and the wrapped
// policy uses, and keep rejects them all.
func (f *filterHostsPolicy) keepsAny(m *metadata.Snapshot) error {
	if m == nil {
		return nil
	}
	used := 0
	for _, h := range m.Hosts() {
		if !h.Enabled || !usesHost(f.policies[0], m, h) {
			continue
		}
		if f.keep(m, h) {
			return nil
		}
		used++
	}
	if used == 0 {
		return nil
	}
	return &cql.ValidationError{Field: "FilterHosts", Err: fmt.Errorf("keep rejects all %d hosts the wrapped policy uses", used)}
}

type filterHostsPolicy struct {
	keep func(*metadata.Snapshot, metadata.HostSnapshot) bool
	// validated is the last snapshot Validate passed.
	validated atomic.Pointer[metadata.Snapshot]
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

// Forward is embedded by a policy that wraps another one, built-in or not,
// to forward the optional interfaces to it: a struct that embeds a Policy
// interface promotes only Pick and Fallback, so the session would no longer
// validate the wrapped policy, feed it attempts or ask which hosts it uses.
// Embed Forward instead, set its Policy, and override Pick, Fallback or any
// of Forward's methods; for a *Builtin, embedding the *Builtin itself does
// the same:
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
// A request tries Pick's route before Fallback's, so a wrapper that
// overrides Fallback overrides Pick too, with one consistent with its plan or
// one returning false: with the wrapped Pick, most requests go to the
// wrapped policy's route and never reach the new Fallback. To drop or reorder
// routes, wrapping the policy in FilterHosts or Prefer handles both.
//
// Validate, Learn and Uses forward to Policy when it implements Validator,
// Learner and HostSelector, as FilterHosts, Prefer and Concat do. Its zero
// value wraps no policy. Its Validate fails with a *cql.ValidationError when
// Policy is nil or has a configuration error, such as a NewPolicy given
// invalid options, and config.ConfigBuilder.Build and
// gocql.Session.CompileOptions reject a policy that embeds such a Forward,
// even one that overrides Validate.
type Forward struct {
	// Policy is the wrapped policy, which routes the requests the outer
	// policy does not route itself.
	Policy
}

// Validate fails when Policy is nil or has a configuration error, and
// otherwise validates Policy when it implements Validator.
func (f Forward) Validate(m *metadata.Snapshot) error {
	if err := f.configError(); err != nil {
		return err
	}
	return combine(f.Policy).Validate(m)
}

// configError reports a nil Policy or Policy's configuration error. A struct
// that embeds Forward promotes it, so that policyError finds the wrapped
// policy's error behind the application's type.
func (f Forward) configError() error {
	if f.Policy == nil {
		return &cql.ValidationError{Field: "Forward.Policy", Err: errors.New("nil routing.Policy")}
	}
	return policyError(f.Policy)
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
// holding back the routes prefer rejects until p's plan has no more. A
// request whose first route p's Pick gives and prefer rejects starts with
// Fallback, so it builds p's whole plan, which Pick alone would not, and
// Fallback's plan allocates to hold back the rejected routes. Prefer costs
// little when prefer accepts most picks; when it rejects most, every
// request builds and allocates a plan, as with PlanFunc. The
// policy implements Validator, Learner and HostSelector, forwarding to p
// when p implements them; its Validate fails with a *cql.ValidationError
// when p or prefer is nil or p has a configuration error, as FilterHosts's
// does.
func Prefer(p Policy, prefer func(metadata.Route) bool) Policy {
	return &preferPolicy{combined: combine(p), prefer: prefer}
}

// Validate fails when p or prefer is nil or p has a configuration error,
// and otherwise validates p.
func (f *preferPolicy) Validate(m *metadata.Snapshot) error {
	if err := f.configError(); err != nil {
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
// policies is nil or has a configuration error, such as a NewPolicy given
// invalid options, its Validate fails, whatever the other policies, as
// FilterHosts's does: only a policy's failure against the snapshot, such as
// a local datacenter without eligible hosts, is covered by another policy.
func Concat(policies ...Policy) Policy {
	return &concatPolicy{combined: combine(policies...)}
}

type concatPolicy struct{ combined }

// Validate fails when any policy is nil or has a configuration error, and
// otherwise succeeds when any policy validates and returns every policy's
// error, joined, when none does.
func (c *concatPolicy) Validate(m *metadata.Snapshot) error {
	if err := c.configError(); err != nil {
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
	p := &concatPlan{policies: c.policies, info: info, snapshot: m}
	p.seen = p.buf[:0]
	return p
}

// concatPlan reads the plans of plans, or of policies' Fallback, in turn.
type concatPlan struct {
	plan     Plan
	snapshot *metadata.Snapshot
	// buf backs seen for the first routes, so that a plan of a few
	// routes allocates nothing for them.
	buf      [8]metadata.Route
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

// configChecker is implemented by the policies whose configuration can be
// checked without a snapshot: the combinators, Forward (and so a struct that
// embeds it), Funcs and *Builtin (and so a struct that embeds one).
type configChecker interface {
	configError() error
}

// policyError returns the configuration error of p, found without a
// snapshot: a *cql.ValidationError for a nil argument given to a combinator,
// a Forward without its Policy, a Funcs without its FallbackFunc, or a
// NewPolicy given invalid options, at any depth of combinators and Forward
// wrappers; either would route nowhere or panic in Pick or Fallback. It
// returns nil for any other policy, and for a nil p, which its caller
// reports.
func policyError(p Policy) error {
	if c, ok := p.(configChecker); ok {
		return c.configError()
	}
	return nil
}

// configError reports a nil policy of c, naming the combinator name, and
// otherwise the first configuration error of c's policies.
func (c combined) configError(name string) error {
	for _, inner := range c.policies {
		if inner == nil {
			return &cql.ValidationError{Field: name, Err: errors.New("nil routing.Policy")}
		}
	}
	for _, inner := range c.policies {
		if err := policyError(inner); err != nil {
			return err
		}
	}
	return nil
}

func (f *filterHostsPolicy) configError() error {
	if err := f.combined.configError("FilterHosts"); err != nil {
		return err
	}
	if f.keep == nil {
		return &cql.ValidationError{Field: "FilterHosts", Err: errors.New("nil keep function")}
	}
	return nil
}

func (f *preferPolicy) configError() error {
	if err := f.combined.configError("Prefer"); err != nil {
		return err
	}
	if f.prefer == nil {
		return &cql.ValidationError{Field: "Prefer", Err: errors.New("nil prefer function")}
	}
	return nil
}

func (c *concatPolicy) configError() error { return c.combined.configError("Concat") }

// Validate validates the snapshot with every policy that implements
// Validator, and returns the first error. The combinators check their
// configuration first, with configError.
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

// localityChecker is implemented by the policies that can name the local
// datacenter and rack of the built-in policy they are or wrap: *Builtin (and
// so a struct that embeds one), Forward (and so a struct that embeds it),
// FilterHosts, Prefer and Concat, which follows its first policy.
type localityChecker interface {
	policyLocality() (datacenter, rack string)
}

// policyLocality returns the Options.Datacenter and Options.Rack of the
// NewPolicy that p is, or wraps through Forward, FilterHosts, Prefer or the
// first policy of Concat, at any depth; empty for any other policy.
func policyLocality(p Policy) (datacenter, rack string) {
	if c, ok := p.(localityChecker); ok {
		return c.policyLocality()
	}
	return "", ""
}

func (b *Builtin) policyLocality() (datacenter, rack string) {
	if b == nil || b.single {
		return "", ""
	}
	return b.options.Datacenter, b.options.Rack
}

func (f Forward) policyLocality() (datacenter, rack string) { return policyLocality(f.Policy) }

func (c combined) policyLocality() (datacenter, rack string) {
	if len(c.policies) == 0 {
		return "", ""
	}
	return policyLocality(c.policies[0])
}

func init() {
	link.Set(link.PolicyConfigError, policyError)
	link.Set(link.PolicyLocality, policyLocality)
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

	_ localityChecker = Forward{}
	_ localityChecker = (*Builtin)(nil)
	_ localityChecker = (*filterHostsPolicy)(nil)
	_ localityChecker = (*preferPolicy)(nil)
	_ localityChecker = (*concatPolicy)(nil)

	_ configChecker = Forward{}
	_ configChecker = (*Builtin)(nil)
	_ configChecker = Funcs{}
	_ configChecker = (*filterHostsPolicy)(nil)
	_ configChecker = (*preferPolicy)(nil)
	_ configChecker = (*concatPolicy)(nil)
)
