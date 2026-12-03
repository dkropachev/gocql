// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package routing

import "time"

// Options configures NewPolicy.
//
// Invalid options, such as a negative Remote.MaxHostsPerDC or a
// LatencyOptions field out of range, fail config.ConfigBuilder.Build,
// gocql.Session.CompileOptions and the policy's
// Validate with a cql.ValidationError whose Field names the option, such as
// "Options.Remote.MaxHostsPerDC" or "Options.Latency.ExclusionThreshold",
// whether the policy is used as is or wrapped in a combinator or a Forward.
// A RemoteOptions field set without Remote.Allow, or a LatencyOptions field
// set without Latency.Enabled, would have no effect and is invalid too, with
// Field "Options.Remote.Allow" or "Options.Latency.Enabled".
// Validate also fails when the local datacenter or rack has no eligible
// host, with Field "Options.Datacenter" or "Options.Rack" when the policy
// names it and "WithLocalDatacenter" or "WithLocalRack" when it comes from
// the session.
//
// The zero Options is the session's default policy: token-aware, with
// replicas shuffled per request and leader-aware for strongly consistent
// tables, in the session's local datacenter (config.ConfigBuilder's
// WithLocalDatacenter) or, without one, over every datacenter.
type Options struct {
	// Datacenter and Rack name the local datacenter and rack. Replicas there
	// are tried first. An empty Datacenter takes the session's local
	// datacenter, and with it, when Rack is empty too, the session's local
	// rack, as does a Datacenter equal to the session's; a Rack without a
	// Datacenter is a rack of the session's local datacenter, and Validate
	// fails when the session has none. Prefer
	// config.ConfigBuilder.WithLocalDatacenter and WithLocalRack for the
	// session's default policy: a default policy, as is or wrapped, whose
	// Datacenter or Rack differs from them fails config.ConfigBuilder.Build,
	// and without them its Datacenter and Rack become the session's
	// locality, which per-call policies share.
	Datacenter, Rack string
	// Remote configures the fallback to hosts outside the local datacenter.
	// The zero RemoteOptions keeps requests in the local datacenter.
	Remote RemoteOptions
	// Latency configures latency-aware routing. A policy learns latencies
	// from the attempts it routes, so build it once and share it, as the
	// session's default or a compiled execopt.Options.RoutingPolicy: one built
	// per call starts from nothing each time and learns nothing.
	Latency LatencyOptions
	// NoTokenAware routes a request without regard to the replicas of its
	// partition. It also turns leader-aware routing off.
	NoTokenAware bool
	// FixedReplicaOrder tries a token's replicas in a fixed order per token
	// rather than shuffling them per request.
	FixedReplicaOrder bool
	// NoLeaderAware turns off leader-aware routing, which routes requests of
	// strongly consistent tables (a ScyllaDB keyspace created with
	// consistency = 'global') to the tablet's leader first, ahead of nearer
	// replicas. Leader-aware routing applies only once a response has
	// reported the tablet over the TABLETS_ROUTING_V2_EXPERIMENTAL extension;
	// requests at ONE or LOCAL_ONE and eventually consistent keyspaces keep
	// normal replica order. A leader the policy would not otherwise use (host
	// filter, another datacenter without Remote.Allow, down or unconnected)
	// is not preferred, and latency-aware routing tries a slow leader last.
	// Only ScyllaDB has tablets; on Cassandra it has no effect.
	NoLeaderAware bool
}

// RemoteOptions configures the fallback to hosts outside the local
// datacenter. It applies only when there is a local datacenter, the
// policy's or the session's; without one every datacenter is local.
//
// The zero RemoteOptions keeps requests in the local datacenter, and the
// session opens no connection pool to the other datacenters' hosts for a
// policy that uses none of them. MaxHostsPerDC and ForLocalConsistency
// require Allow.
type RemoteOptions struct {
	// MaxHostsPerDC, when positive, is the most hosts of each other
	// datacenter a plan tries, replicas included, when Allow is set. Zero
	// tries every one; a negative value is invalid. It limits each
	// request's plan, not the connection pools: the session still opens a
	// pool to every host of the other datacenters, since each plan may pick
	// different ones.
	MaxHostsPerDC int
	// Allow lets requests fall back to hosts outside the local
	// datacenter. Unless NoTokenAware is set, replicas there are tried
	// before local hosts that are not replicas. A request at LOCAL_ONE,
	// LOCAL_QUORUM or LOCAL_SERIAL consistency, or a conditional one
	// (Info.Conditional) at LOCAL_SERIAL serial consistency, stays in the
	// local datacenter unless ForLocalConsistency is set: a remote
	// coordinator would count the replicas of its own datacenter, not of the
	// local one.
	Allow bool
	// ForLocalConsistency lets requests at a LOCAL_* consistency fall back
	// to other datacenters too, when Allow is set.
	ForLocalConsistency bool
}

// LatencyOptions configures latency-aware routing: hosts much slower than
// the fastest one are tried last for a while. Zero fields take defaults;
// ExclusionThreshold and RetryPeriod require Enabled. The zero
// LatencyOptions turns latency-aware routing off.
// The driver weighs measurements over 100ms, needs 50 of them before it
// penalizes a host and recomputes the fastest latency every second.
type LatencyOptions struct {
	// Enabled turns latency-aware routing on.
	Enabled bool
	// ExclusionThreshold is how many times slower than the fastest host a
	// host may be before it is tried last. Default 2.
	ExclusionThreshold float64
	// RetryPeriod is how long a penalized host is tried last before it gets
	// another chance. Default 10s.
	RetryPeriod time.Duration
}
