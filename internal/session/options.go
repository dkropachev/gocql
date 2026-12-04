// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"sync/atomic"

	"github.com/scylladb/gocql/v2/cql"
	implCluster "github.com/scylladb/gocql/v2/internal/cluster"
	"github.com/scylladb/gocql/v2/internal/cqltype"
	"github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/observe"
)

// CompiledOptions is a frozen set of execution options, validated, resolved and
// encoded once by NewCompiledOptions for one session. The zero CompiledOptions
// executes with the session's default profile and no overrides. CompiledOptions
// never change, so they are safe to share between goroutines and queries.
//
// CompiledOptions resolved for a session carry that session's default profile
// and keyspace, and another session rejects them with a cql.ValidationError
// whose Field is "options". Options built without a session are resolved
// again for the session of each execution.
type CompiledOptions struct{ p *frozenOptions }

type frozenOptions struct {
	// rt is the runtime of the session the options were built for, nil when
	// they were built without one.
	rt *InternalSessionRuntime
	// resolved holds the profile merged with the values, the values
	// themselves and their encoded parameters blocks. It is final for rt's
	// session; options built without a session, or executed on another one,
	// are resolved again for each execution.
	resolved InternalResolvedOptions
}

// layerOptions returns over laid on base field by field, as the options of a
// call are laid over the defaults of a view made by With: each field over
// sets replaces the one of base, and the fields it leaves unset keep those
// of base. Either one zero returns the other as it is. A combination the
// options do not allow, such as an unpaged page size from base with a
// prefetch from over, returns the error compiling it would, an
// UnsupportedSettingError there, inside a not-executed ExecutionError.
// It compiles the combination on every call: views cache it.
func layerOptions(base, over CompiledOptions) (CompiledOptions, error) {
	layered, err := composeOptions(base, over)
	// The call fails before anything is sent.
	return layered, notSent(err)
}

// composeOptions is layerOptions with the error as compiling returns it,
// not wrapped in an ExecutionError: the error of a view made by With, which
// sends nothing.
func composeOptions(base, over CompiledOptions) (CompiledOptions, error) {
	if over.p == nil {
		return base, nil
	}
	if base.p == nil {
		return over, nil
	}
	rt := base.p.rt
	if rt == nil {
		rt = over.p.rt
	} else if err := over.sessionError(rt); err != nil {
		return CompiledOptions{}, err
	}
	var core *implCluster.Core
	if rt != nil {
		core = rt.Core
	}
	// Both were validated and copied when compiled; the values are shared
	// with them, and NewCompiledOptions copies the payload again.
	return NewCompiledOptions(core, overlayOptions(base.p.resolved.InternalOptions, over.p.resolved.InternalOptions))
}

// layerSlots is how many call options a view keeps laid over its defaults.
const layerSlots = 4

// layerCache keeps call options laid over the defaults of one view, keyed by
// the call's options, so that a call that passes options the view has seen
// recently allocates nothing. Its slots are replaced in turn, so a view used
// with more sets of options than it has slots compiles again, without
// growing.
type layerCache struct {
	slots [layerSlots]atomic.Pointer[layeredOptions]
	next  atomic.Uint32
}

// layeredOptions is call options laid over the defaults of one view: the
// result, or the error the combination fails with.
type layeredOptions struct {
	over    *frozenOptions
	options CompiledOptions
	err     error
}

// layered returns over laid on defaults, from the cache when over was laid
// on them before.
func (c *layerCache) layered(defaults, over CompiledOptions) (CompiledOptions, error) {
	for i := range c.slots {
		if l := c.slots[i].Load(); l != nil && l.over == over.p {
			return l.options, l.err
		}
	}
	return c.layer(defaults, over)
}

// layer compiles over on defaults and caches the result. It stays out of
// line, off the cached path.
//
//go:noinline
func (c *layerCache) layer(defaults, over CompiledOptions) (CompiledOptions, error) {
	layered, err := layerOptions(defaults, over)
	slot := c.next.Add(1) % layerSlots
	c.slots[slot].Store(&layeredOptions{over: over.p, options: layered, err: err})
	return layered, err
}

// overlayOptions returns over laid on base field by field: each field over
// sets replaces base's, as resolveOptionValues lays options over a profile.
// A cql.Option is set when its Set is true, a policy when it is not nil, a page size when it is not zero, and a payload when it
// has entries. Observers join, base's first. A Target replaces base's as a
// unit, so a pin to another host does not keep base's shard.
func overlayOptions(base, over Options) Options {
	out := base
	if over.Retry != nil {
		out.Retry = over.Retry
	}
	if over.Speculation != nil {
		out.Speculation = over.Speculation
	}
	if !over.Hooks.IsZero() {
		out.Hooks = observe.Join(base.Hooks, over.Hooks)
	}
	if over.Routing != nil {
		out.Routing = over.Routing
	}
	if over.CQLTraceSampler != nil {
		out.CQLTraceSampler = over.CQLTraceSampler
	}
	if over.privateStorage.InternalConnection != nil {
		out.privateStorage.InternalConnection = over.privateStorage.InternalConnection
	}
	out.privateStorage.InternalUntracked = base.privateStorage.InternalUntracked || over.privateStorage.InternalUntracked
	if len(over.CustomPayload) != 0 {
		out.CustomPayload = over.CustomPayload
	}
	overlayOption(&out.ExecutionTimeout, over.ExecutionTimeout)
	overlayOption(&out.PageTimeout, over.PageTimeout)
	overlayOption(&out.AttemptTimeout, over.AttemptTimeout)
	overlayOption(&out.Prefetch, over.Prefetch)
	if over.Now != nil {
		out.Now = over.Now
	}
	overlayOption(&out.Consistency, over.Consistency)
	overlayOption(&out.SerialConsistency, over.SerialConsistency)
	overlayOption(&out.Idempotent, over.Idempotent)
	if over.PageSize != 0 {
		out.PageSize = over.PageSize
	}
	overlayOption(&out.CQLTrace, over.CQLTrace)
	overlayOption(&out.SessionHooks, over.SessionHooks)
	overlayOption(&out.Target, over.Target)
	overlayOption(&out.Partition, over.Partition)
	return out
}

func overlayOption[T any](dst *cql.Option[T], over cql.Option[T]) {
	if over.Set {
		*dst = over
	}
}

// noOptionValues backs the values of the zero CompiledOptions.
var noOptionValues Options

// NewCompiledOptions validates values and freezes them, resolved for session, so
// executions use them as they are. CompiledOptions built without a session are
// resolved again on each execution. The custom payload is copied, including
// borrowed bytes, so later changes to it do not reach the CompiledOptions.
func NewCompiledOptions(session *implCluster.Core, values Options) (CompiledOptions, error) {
	values, err := cloneQueryOptions(values)
	if err != nil {
		return CompiledOptions{}, err
	}
	var owner *InternalSessionRuntime
	if session != nil {
		owner = InternalRuntimeFor(session)
	}
	var base *settings.Profile
	if owner != nil {
		base = owner.InternalProfile
	}
	if owner != nil {
		if err := checkDialectOptions(&owner.config, &values); err != nil {
			return CompiledOptions{}, err
		}
	}
	resolved, err := resolveOptionValues(base, values)
	if err != nil {
		return CompiledOptions{}, err
	}
	// Options compiled for a session find their hooks for it now; others
	// find them for each execution's session.
	if owner != nil && overridesObserver(&values) {
		resolved.observerHooks = executionHooks(owner, &values)
	}
	var keyspace string
	if owner != nil {
		keyspace = owner.config.Keyspace
	}
	resolved.setTemplates(keyspace)
	return CompiledOptions{p: &frozenOptions{rt: owner, resolved: resolved}}, nil
}

// Values returns a copy of the values o was built from, to derive other
// CompiledOptions.
func (o CompiledOptions) Values() Options {
	v := *o.values()
	v.CustomPayload = append([]cql.PayloadEntry(nil), v.CustomPayload...)
	return v
}

func (o CompiledOptions) values() *Options {
	if o.p == nil {
		return &noOptionValues
	}
	return &o.p.resolved.InternalOptions
}

// sessionError returns the cql.ValidationError of o compiled by a session
// other than rt's, or nil: the zero CompiledOptions, and options compiled
// without a session, belong to any session.
func (o CompiledOptions) sessionError(rt *InternalSessionRuntime) error {
	if o.p == nil || o.p.rt == nil || o.p.rt == rt {
		return nil
	}
	return cqltype.TypeValidation("options", "compiled by another session")
}

// final reports whether o's resolution holds for rt as it is: o was built
// for rt's session.
func (o CompiledOptions) final(rt *InternalSessionRuntime) bool {
	return o.p.rt != nil && o.p.rt == rt
}

// resolve returns o resolved for rt: the zero CompiledOptions and options bound
// for rt as they are, without synchronization. Other options are resolved
// into scratch.
func (o CompiledOptions) resolve(rt *InternalSessionRuntime, scratch *InternalResolvedOptions) *InternalResolvedOptions {
	if r := o.shared(rt); r != nil {
		return r
	}
	// NewCompiledOptions validated the values, and the session profile was
	// validated at Connect, so resolution cannot fail here.
	*scratch, _ = resolveOptionValues(rt.InternalProfile, o.p.resolved.InternalOptions)
	if o.p.rt == rt {
		scratch.observerHooks = o.p.resolved.observerHooks
	}
	return scratch
}

// shared returns o resolved for rt when that resolution is shared and needs
// no work: for the zero CompiledOptions and options bound for rt. Otherwise
// it returns nil.
func (o CompiledOptions) shared(rt *InternalSessionRuntime) *InternalResolvedOptions {
	if o.p == nil {
		return &rt.defaultOptions
	}
	if o.final(rt) {
		return &o.p.resolved
	}
	return nil
}

// resolveFixed returns o resolved for rt in storage that stays valid, for a
// query that keeps its options' resolution.
func (o CompiledOptions) resolveFixed(rt *InternalSessionRuntime) *InternalResolvedOptions {
	if o.p == nil || o.final(rt) {
		return o.resolve(rt, nil)
	}
	r := o.resolve(rt, new(InternalResolvedOptions))
	if r.observerHooks == nil && overridesObserver(&r.InternalOptions) {
		r.observerHooks = executionHooks(rt, &r.InternalOptions)
	}
	r.setTemplates(rt.config.Keyspace)
	return r
}

// InternalResolveFor returns o resolved for session s.
func InternalResolveFor(s *implCluster.Core, o CompiledOptions) InternalResolvedOptions {
	var scratch InternalResolvedOptions
	return *o.resolve(InternalRuntimeFor(s), &scratch)
}

// InternalSetProfile sets the session's default profile and the resolution
// of the zero CompiledOptions, with templates for the session's keyspace: set the
// configuration first.
func (rt *InternalSessionRuntime) InternalSetProfile(profile *settings.Profile) {
	rt.InternalProfile = profile
	rt.defaultOptions, _ = resolveOptionValues(profile, Options{})
	rt.defaultOptions.setTemplates(rt.config.Keyspace)
}

// checkDialectOptions rejects values that the dialect of a session with
// config cannot honor, before anything is sent: a shard, which only ScyllaDB
// has, and now_in_seconds (execopt.Options.Now), which only native protocol 5 carries. The error is
// an UnsupportedSettingError naming the option and the dialect.
func checkDialectOptions(config *settings.Config, values *Options) error {
	if values.Target.Value.ShardID.Set {
		if err := settings.ScyllaOnly(config, "Target.ShardID"); err != nil {
			return err
		}
	}
	if values.Now != nil {
		if err := settings.ProtocolV5Only(config, "Now"); err != nil {
			return err
		}
	}
	return nil
}
