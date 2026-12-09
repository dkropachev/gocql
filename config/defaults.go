// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package config

import (
	"errors"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/execopt"
	implRouting "github.com/scylladb/gocql/v2/internal/routing"
	implSettings "github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/retry"
)

// WithDefaults sets the session's execution defaults, which every execution
// starts from and its own execopt.Options override field by field. The
// fields o sets are laid over the driver's defaults by the rule
// execopt.Options documents, and the fields it leaves unset keep them:
// LOCAL_QUORUM, LOCAL_SERIAL, 30s for each page, no limit on the whole
// execution or on one attempt, 5000-row pages, one page prefetched, token-aware routing
// (routing.NewPolicy(routing.Options{}), preferring WithLocalDatacenter),
// retry.Safe{MaxAttempts: 3}, no speculation and no CQL trace sampler.
//
//	config.New(config.ScyllaV4, "10.0.0.1").
//		WithDefaults(execopt.Options{Consistency: cql.Some(cql.ConsistencyOne)})
//
// To change a few defaults of a running session for a new one, start from
// gocql.Session.Defaults or Config.Defaults, which return every default
// set. The last call wins: a second WithDefaults replaces the first whole,
// and the zero Options restores the driver's defaults.
//
// Speculation retry.NoSpeculation{} turns speculation off, as it does per
// call.
//
// The fields that describe one execution rather than defaults, Now, Target,
// Partition, Idempotent (WithDefaultIdempotence sets the session's), CQLTrace (choose a
// CQLTraceSampler instead), CustomPayload, Hooks (WithHooks sets the
// session's hooks) and SessionHooks, fail Build
// with a cql.ValidationError whose Field names the field, such as
// "WithDefaults.Target"; an invalid setting fails
// it the same way, such as "WithDefaults.PageSize" for a negative page size
// or one above cql.Unpaged. A routing.NewPolicy built with invalid options
// and a retry.FixedSpeculation whose After is not positive fail with their
// own errors. The options are copied; policies and the sampler stay shared
// and must be safe for concurrent use.
func (b *Builder) WithDefaults(o execopt.Options) *Builder {
	b.defaults = o
	return b
}

// WithDefaultIdempotence chooses whether the session's ordinary statements
// run as idempotent, safe to run more than once, so that the retry policy
// may retry them and a speculation policy speculate them, as
// cql.Statement.Idempotent marks one statement. True marks every ordinary
// statement, though not conditional statements, SERIAL reads or counter
// writes, which only their own mark or execopt.Options.Idempotent makes
// idempotent; false leaves each statement's own mark. A call's
// execopt.Options.Idempotent, when set, overrides both. Default false.
func (b *Builder) WithDefaultIdempotence(on bool) *Builder {
	b.idempotent = on
	return b
}

// Defaults returns the execution defaults of c, as gocql.Session.Defaults
// does for a session connected with c: the options WithDefaults chose laid
// over the driver's defaults, every field that can be a default set but
// Idempotent, which DefaultIdempotence reports. Pass them, changed, to
// WithDefaults, and DefaultIdempotence to WithDefaultIdempotence, to derive
// another configuration:
//
//	b := config.New(config.ScyllaV4, "10.0.0.2").
//		WithDefaults(a.Defaults()).
//		WithDefaultIdempotence(a.DefaultIdempotence())
//
// The zero Config returns the driver's defaults.
func (c Config) Defaults() execopt.Options {
	if c.settings == nil || c.settings.DefaultProfile == nil {
		return defaultsOf(implSettings.DefaultConfig().DefaultProfile)
	}
	return defaultsOf(c.settings.DefaultProfile)
}

// DefaultIdempotence reports whether the session's ordinary statements are
// idempotent by default (WithDefaultIdempotence), which Defaults leaves
// out. It is false for the zero Config. gocql.Session.DefaultIdempotence
// reports the same for the session the Config opened.
func (c Config) DefaultIdempotence() bool {
	return c.settings != nil && c.settings.DefaultProfile != nil && c.settings.DefaultProfile.Idempotent
}

// defaultsProfile returns o laid over the driver's defaults, or the
// cql.ValidationError of a field that cannot be a default. The settings
// themselves are validated with the rest of the configuration.
func defaultsProfile(o execopt.Options) (implSettings.Profile, error) {
	if o.Idempotent.Set {
		return implSettings.Profile{}, &cql.ValidationError{Field: "WithDefaults.Idempotent", Err: errors.New("is set per execution; WithDefaultIdempotence sets the session's")}
	}
	for _, f := range []struct {
		name string
		set  bool
	}{
		{"WithDefaults.Now", o.Now != nil},
		{"WithDefaults.Target", o.Target.Set},
		{"WithDefaults.Partition", o.Partition.Set},
		{"WithDefaults.CQLTrace", o.CQLTrace.Set},
		{"WithDefaults.CustomPayload", len(o.CustomPayload) != 0},
		{"WithDefaults.Hooks", !o.Hooks.IsZero()},
		{"WithDefaults.SessionHooks", o.SessionHooks.Set},
	} {
		if f.set {
			return implSettings.Profile{}, &cql.ValidationError{Field: f.name, Err: errors.New("is set per execution, not as a session default")}
		}
	}
	p := *implSettings.DefaultConfig().DefaultProfile
	if v, ok := o.Consistency.Get(); ok {
		p.Consistency = v
	}
	if o.SerialConsistency.Set {
		p.SerialConsistency = o.SerialConsistency
	}
	if v, ok := o.ExecutionTimeout.Get(); ok {
		p.ExecutionTimeout = v
	}
	if v, ok := o.PageTimeout.Get(); ok {
		p.PageTimeout = v
	}
	if v, ok := o.AttemptTimeout.Get(); ok {
		p.AttemptTimeout = v
	}
	if o.PageSize.Set {
		p.InternalSetPageSize(o.PageSize.Value)
	}
	if v, ok := o.Prefetch.Get(); ok {
		p.Prefetch = prefetchPages(v)
	}
	if o.RetryPolicy != nil {
		p.Retry = o.RetryPolicy
	}
	if o.RoutingPolicy != nil {
		p.Routing = implRouting.EngineOf(o.RoutingPolicy)
	}
	switch o.SpeculationPolicy.(type) {
	case nil:
	case retry.NoSpeculation, *retry.NoSpeculation:
		p.Speculation = nil
	default:
		p.Speculation = o.SpeculationPolicy
	}
	if o.CQLTraceSampler != nil {
		p.CQLTraceSampler = o.CQLTraceSampler
	}
	return p, nil
}

// defaultsOf returns the execution defaults p as options, every setting p
// holds set but Idempotent, which WithDefaultIdempotence chooses: a nil speculation policy is retry.NoSpeculation{}, and a nil
// retry policy, which disables retries, retry.NeverRetry{}.
func defaultsOf(p *implSettings.Profile) execopt.Options {
	o := execopt.Options{
		Consistency:       cql.Some(p.Consistency),
		SerialConsistency: p.SerialConsistency,
		ExecutionTimeout:  cql.Some(p.ExecutionTimeout),
		PageTimeout:       cql.Some(p.PageTimeout),
		AttemptTimeout:    cql.Some(p.AttemptTimeout),
		PageSize:          cql.Some(int(p.PageSize)),
		Prefetch:          cql.Some(p.Prefetch != 0),
		RetryPolicy:       p.Retry,
		RoutingPolicy:     implRouting.PublicPolicy(p.Routing),
		SpeculationPolicy: p.Speculation,
		CQLTraceSampler:   p.CQLTraceSampler,
	}
	if o.RetryPolicy == nil {
		o.RetryPolicy = retry.NeverRetry{}
	}
	if o.SpeculationPolicy == nil {
		o.SpeculationPolicy = retry.NoSpeculation{}
	}
	return o
}

// prefetchPages is the internal prefetch depth of the public flag.
func prefetchPages(on bool) int {
	if on {
		return 1
	}
	return 0
}
