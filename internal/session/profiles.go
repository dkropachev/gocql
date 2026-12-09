// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/cqltype"
	"github.com/scylladb/gocql/v2/internal/routing"
	"github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/internal/transport"
	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/observe"
	"github.com/scylladb/gocql/v2/retry"
	routing2 "github.com/scylladb/gocql/v2/routing"
)

// Options lists execution overrides. Query constructors resolve them once;
// Session.CompileOptions resolves recurring overrides for one-shot calls.
type Options struct {
	Hooks       observe.Hooks
	Retry       retry.Policy
	Speculation retry.SpeculationPolicy
	// Routing replaces the profile's routing policy; nil keeps it.
	Routing routing.RoutingPolicy
	// CQLTraceSampler replaces the profile's CQL trace sampler; nil keeps
	// it.
	CQLTraceSampler func(context.Context, routing2.Info) bool
	// Now, when non-nil, is called for every attempt to get the server's
	// current time, sent as now_in_seconds.
	Now            func(routing2.NowInfo) time.Time
	privateStorage OptionsStorage
	CustomPayload  []cql.PayloadEntry
	// Partition routes the execution to a partition's replicas: it sets
	// the keyspace, table and token of its routing.Info.
	Partition                                     cql.Option[routing2.Partition]
	AttemptTimeout, PageTimeout, ExecutionTimeout cql.Option[time.Duration]
	Prefetch                                      cql.Option[int]
	PageSize                                      cql.Option[int]
	// Target pins the execution to a host, and to a shard of it when its
	// ShardID is set.
	Target cql.Option[metadata.Target]
	// SerialConsistency, when set, replaces the profile's serial
	// consistency; it must be SERIAL or LOCAL_SERIAL.
	SerialConsistency cql.Option[cql.Consistency]
	Consistency       cql.Option[cql.Consistency]
	Idempotent        cql.Option[bool]
	// CQLTrace, set true, traces the execution; set false, it turns off a
	// trace that options it is laid over ask for.
	CQLTrace cql.Option[bool]
	// SessionHooks, set false, leaves the session's observer out of the
	// execution, so Hooks alone, or nothing, observe it.
	SessionHooks cql.Option[bool]
}

type InternalResolvedOptions struct {
	// templates holds the options' parameters blocks, encoded when they were
	// resolved; nil for options resolved for one execution.
	templates *optionTemplates
	// oneTemplates are templates with One's page size (see onePageSize),
	// nil where One sends the page size of templates.
	oneTemplates *optionTemplates
	// observerHooks are the hooks an execution with these options calls on
	// the session they were resolved for, as executionHooks finds them; nil
	// when the options leave the session's hooks, or were resolved for
	// another session.
	observerHooks   *observe.Hooks
	InternalProfile settings.Profile
	InternalOptions Options
}

// resolveOptionValues merges options over base, the session's default
// profile, or the default profile when base is nil.
func resolveOptionValues(base *settings.Profile, options Options) (InternalResolvedOptions, error) {
	p := settings.InternalDefaultProfile()
	if base != nil {
		p = *base
	}
	if options.Routing != nil {
		if err := routing.OptionsError(options.Routing); err != nil {
			return InternalResolvedOptions{}, err
		}
		p.Routing = options.Routing
	}
	if options.CQLTraceSampler != nil {
		p.CQLTraceSampler = options.CQLTraceSampler
	}
	if options.Consistency.Set {
		p.Consistency = options.Consistency.Value
	}
	if options.SerialConsistency.Set {
		if !options.SerialConsistency.Value.IsSerial() {
			return InternalResolvedOptions{}, cqltype.TypeValidation("SerialConsistency", "must be SERIAL or LOCAL_SERIAL, got %v", options.SerialConsistency.Value)
		}
		p.SerialConsistency = options.SerialConsistency
	}
	// A set timeout replaces the profile's, and a set zero removes it.
	if options.ExecutionTimeout.Set {
		p.ExecutionTimeout = options.ExecutionTimeout.Value
	}
	if options.PageTimeout.Set {
		p.PageTimeout = options.PageTimeout.Value
	}
	if options.AttemptTimeout.Set {
		p.AttemptTimeout = options.AttemptTimeout.Value
	}
	if options.PageSize.Set {
		if options.PageSize.Value < 1 || options.PageSize.Value > cql.Unpaged {
			return InternalResolvedOptions{}, cqltype.TypeValidation("PageSize", "must be 1 to %d (cql.Unpaged), got %d", cql.Unpaged, options.PageSize.Value)
		}
		p.PageSize = int32(options.PageSize.Value)
	}
	if options.Prefetch.Set {
		p.Prefetch = options.Prefetch.Value
	}
	if options.Retry != nil {
		if err := settings.RetryError("RetryPolicy", options.Retry); err != nil {
			return InternalResolvedOptions{}, err
		}
		p.Retry = options.Retry
	}
	switch options.Speculation.(type) {
	case nil:
	case retry.NoSpeculation, *retry.NoSpeculation:
		// Disabled speculation allocates no scheduler or timer.
		p.Speculation = nil
	default:
		if err := settings.SpeculationError("SpeculationPolicy", options.Speculation); err != nil {
			return InternalResolvedOptions{}, err
		}
		p.Speculation = options.Speculation
	}
	if options.Consistency.Set && !settings.InternalValidConsistency(p.Consistency) {
		return InternalResolvedOptions{}, cqltype.TypeValidation("Consistency", "invalid consistency %v", p.Consistency)
	}
	if options.ExecutionTimeout.Set && options.ExecutionTimeout.Value < 0 {
		return InternalResolvedOptions{}, cqltype.TypeValidation("ExecutionTimeout", "must not be negative, got %v", options.ExecutionTimeout.Value)
	}
	if options.PageTimeout.Set && options.PageTimeout.Value < 0 {
		return InternalResolvedOptions{}, cqltype.TypeValidation("PageTimeout", "must not be negative, got %v", options.PageTimeout.Value)
	}
	if options.AttemptTimeout.Set && options.AttemptTimeout.Value < 0 {
		return InternalResolvedOptions{}, cqltype.TypeValidation("AttemptTimeout", "must not be negative, got %v", options.AttemptTimeout.Value)
	}
	if options.Prefetch.Set && (p.Prefetch < 0 || p.Prefetch > 1) {
		return InternalResolvedOptions{}, cqltype.TypeValidation("Prefetch", "must be zero or one")
	}
	if p.PageSize == cql.Unpaged {
		// The resolved profile carries no page size, so requests omit it,
		// and an unpaged result has no next page to prefetch: a set
		// Prefetch, the session's or a view's included, is ignored.
		p.PageSize = 0
		p.Prefetch = 0
	}
	if options.Target.Set && options.Target.Value.HostID.IsZero() {
		return InternalResolvedOptions{}, cqltype.TypeValidation("Target", "empty host ID")
	}
	if options.Target.Set && options.Target.Value.AnyShardFallback && !options.Target.Value.ShardID.Set {
		return InternalResolvedOptions{}, cqltype.TypeValidation("Target", "AnyShardFallback requires a shard ID")
	}
	if options.Partition.Set && options.Partition.Value.Table == "" {
		return InternalResolvedOptions{}, cqltype.TypeValidation("Partition.Table", "empty table name")
	}
	keys := make(map[string]bool, len(options.CustomPayload))
	for _, entry := range options.CustomPayload {
		if len(entry.Key) > 65535 || keys[entry.Key] {
			return InternalResolvedOptions{}, cqltype.TypeValidation("CustomPayload", "key %q is too long or repeated", entry.Key)
		}
		keys[entry.Key] = true
	}
	// The payload is not copied: NewCompiledOptions copied it already, and
	// a resolution for one execution reads the compiled options' copy.
	return InternalResolvedOptions{InternalProfile: p, InternalOptions: options}, nil
}

type OptionsStorage struct {
	InternalConnection *transport.Conn
	// InternalUntracked leaves the execution out of the session's metrics,
	// as package cqltrace's reads are.
	InternalUntracked bool
}
