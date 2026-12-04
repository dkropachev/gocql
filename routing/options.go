// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package routing

import (
	"fmt"
	"time"

)

// Options configures NewPolicy.
//
// Invalid options, such as a negative Remote.MaxHostsPerDC or a
// LatencyOptions field out of range, fail config.Builder.Build,
// gocql.Session.CompileOptions and the policy's
// Validate with a cql.ValidationError whose Field names the option, such as
// "Options.Remote.MaxHostsPerDC" or "Options.Latency.ExclusionThreshold",
// whether the policy is used as is or wrapped in a combinator or a Forward.
// Remote.MaxHostsPerDC set with Remote.Fallback RemoteNone would have no
// effect and is invalid too, with Field "Options.Remote.Fallback", as is a
// Fallback that is not one of the RemoteFallback constants.
// Validate also fails when the local datacenter or rack has no eligible
// host, with Field "Options.Datacenter" or "Options.Rack" when the policy
// names it and "WithLocalDatacenter" or "WithLocalRack" when it comes from
// the session.
//
// The zero Options is the session's default policy: token-aware, with
// replicas shuffled per request and leader-aware for strongly consistent
// tables, in the session's local datacenter (config.Builder's
// WithLocalDatacenter) or, without one, over every datacenter.
type Options struct {
	// Datacenter and Rack name the local datacenter and rack. Replicas there
	// are tried first. An empty Datacenter takes the session's local
	// datacenter, and with it, when Rack is empty too, the session's local
	// rack, as does a Datacenter equal to the session's; a Rack without a
	// Datacenter is a rack of the session's local datacenter, and Validate
	// fails when the session has none. Prefer
	// config.Builder.WithLocalDatacenter and WithLocalRack for the
	// session's default policy: a default policy, as is or wrapped, whose
	// Datacenter or Rack differs from them fails config.Builder.Build,
	// and without them its Datacenter and Rack become the session's
	// locality, which per-call policies share.
	Datacenter, Rack string
	// Remote configures the fallback to hosts outside the local datacenter.
	// The zero RemoteOptions keeps requests in the local datacenter.
	Remote RemoteOptions
	// Latency turns latency-aware routing on when its Enabled is true, with
	// the options it holds; LatencyOptions{Enabled: true} takes the
	// defaults. The zero LatencyOptions, the default, leaves it off. A policy learns latencies from the attempts it
	// routes, so build it once and share it, as the session's default or a
	// compiled execopt.Options.RoutingPolicy: one built per call starts from
	// nothing each time and learns nothing.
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
	// filter, another datacenter the request may not fall back to, down or
	// unconnected) is not preferred, and latency-aware routing tries a slow
	// leader last. Only ScyllaDB has tablets; on Cassandra it has no effect.
	NoLeaderAware bool
}

// RemoteFallback says which requests may fall back to hosts outside the
// local datacenter. The zero RemoteFallback is RemoteNone.
type RemoteFallback uint8

// The remote fallbacks.
const (
	// RemoteNone keeps every request in the local datacenter. It is the
	// default.
	RemoteNone RemoteFallback = iota
	// RemoteNonLocal lets a request fall back to other datacenters unless
	// its consistency is LOCAL_ONE, LOCAL_QUORUM or LOCAL_SERIAL, or it is
	// conditional (Info.Conditional) at LOCAL_SERIAL serial consistency: a
	// remote coordinator would count the replicas of its own datacenter, not
	// of the local one. A session's default consistency, LOCAL_QUORUM, stays
	// local, so it takes effect only for requests at another consistency,
	// such as QUORUM, set with config.Builder.WithDefaults or
	// execopt.Options.Consistency. It is what v1's
	// DCAwareRoundRobinPolicy failover did at v1's QUORUM default.
	RemoteNonLocal
	// RemoteAll lets every request fall back to other datacenters, LOCAL_*
	// ones included, which a remote coordinator then serves among the
	// replicas of its own datacenter.
	RemoteAll
)

// String returns the fallback's name, such as "RemoteNonLocal", or
// RemoteFallback(n) for a value it does not define.
func (f RemoteFallback) String() string {
	switch f {
	case RemoteNone:
		return "RemoteNone"
	case RemoteNonLocal:
		return "RemoteNonLocal"
	case RemoteAll:
		return "RemoteAll"
	default:
		return fmt.Sprintf("RemoteFallback(%d)", uint8(f))
	}
}

// RemoteOptions configures the fallback to hosts outside the local
// datacenter. It applies only when there is a local datacenter, the
// policy's or the session's; without one every datacenter is local.
//
// The zero RemoteOptions keeps requests in the local datacenter, and the
// session opens no connection pool to the other datacenters' hosts for a
// policy that uses none of them. MaxHostsPerDC requires a Fallback other
// than RemoteNone.
type RemoteOptions struct {
	// MaxHostsPerDC, when positive, is the most hosts of each other
	// datacenter a plan tries, replicas included, when a request falls
	// back. Zero tries every one; a negative value is invalid. It limits
	// each request's plan, not the connection pools: the session still
	// opens a pool to every host of the other datacenters it may route to,
	// since each plan may pick different ones.
	MaxHostsPerDC int
	// Fallback says which requests may fall back to hosts outside the
	// local datacenter. Unless NoTokenAware is set, replicas there are
	// tried before local hosts that are not replicas.
	//
	// Builtin.Uses reports the other datacenters' hosts under RemoteAll
	// and RemoteNonLocal, so a session whose default policy falls back
	// keeps pools to them. A default NewPolicy given as is with
	// RemoteNonLocal at a LOCAL_* default consistency, which no request at
	// that consistency ever falls back from, opens none: a request at
	// another consistency that falls back opens the pool of the remote host
	// it reaches, as a per-call policy does. Connect logs a warning for a
	// default policy, as is or wrapped, with RemoteNonLocal at a LOCAL_*
	// default consistency.
	Fallback RemoteFallback
}

// LatencyOptions configures latency-aware routing, which
// Options.Latency turns on: hosts much slower than the fastest one are
// tried last for a while. Its zero value is off; with Enabled set, zero
// fields take defaults, so LatencyOptions{Enabled: true} is the default
// configuration.
// The driver weighs measurements over 100ms, needs 50 of them before it
// penalizes a host and recomputes the fastest latency every second.
type LatencyOptions struct {
	// Enabled turns latency-aware routing on. The other fields are ignored
	// while it is false.
	Enabled bool
	// ExclusionThreshold is how many times slower than the fastest host a
	// host may be before it is tried last. Default 2.
	ExclusionThreshold float64
	// RetryPeriod is how long a penalized host is tried last before it gets
	// another chance. Default 10s.
	RetryPeriod time.Duration
}
