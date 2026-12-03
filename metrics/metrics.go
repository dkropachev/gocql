// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

// Package metrics describes the counters a session keeps, session-wide and
// per host.
//
// Session.Metrics returns a Snapshot of the session's, and
// Session.HostMetrics a Host for each host in the session's metadata, up or
// down. The counters cover every execution of the session, of every
// statement and batch: they start at zero when the session is opened and
// only grow, except the fields that report the present, such as InFlight,
// Connections and the latency percentiles. A Host's counters start again
// only when its host leaves the cluster and returns.
// Reading them is cheap, but a Snapshot is a copy: read it again to see later
// executions. Per-request detail goes to observe.Hooks instead.
//
// Package cqltrace's reads of trace sessions are not counted as requests,
// pages, attempts, retries or errors, in the latency percentiles or in a
// Host, so reading a trace does not change the metrics it may be compared
// with.
package metrics

import (
	"sync/atomic"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/internal/link"
)

// Snapshot is a copy of a session's counters at one moment.
//
// Later releases may add fields to Snapshot, and that is not a breaking
// change. Read its fields by name: do not build a Snapshot with an unkeyed
// composite literal, and do not compare whole Snapshots with == or use them
// as map keys, since a field added later may not be comparable or may make
// two otherwise equal snapshots differ.
//
// The zero Snapshot counts nothing.
type Snapshot struct {
	// Requests counts executions started, Pages the pages they fetched, the
	// first included, and Attempts the attempts they sent to nodes,
	// including retries and speculative attempts. An execution refused
	// because the session is closing is not counted. Cumulative counters
	// are uint64; per-request counts, such as observe.RequestEvent.Pages,
	// are int.
	Requests, Pages, Attempts uint64
	// Errors counts executions that ended with an error; ErrorsOf breaks
	// them down by cqlerr.KindOf of the error, such as
	// ErrorsOf(cqlerr.KindCanceled), the caller's context was canceled or
	// its own deadline passed, and ErrorsOf(cqlerr.KindTimeout), the server
	// or the driver gave up waiting.
	Errors uint64
	// Retries counts the retries the driver sent: the attempts a retry
	// policy's decision started again, those whose observe.RetryEvent's
	// Applied is not retry.Stop. A decision the driver could not carry out,
	// such as one with no host left to try, is not counted, and neither is
	// the driver re-preparing a statement a node no longer knows, which
	// stays within its attempt. Speculations counts the speculative
	// attempts the speculation policy started.
	Retries, Speculations uint64
	// Orphans counts requests abandoned while a node may still answer them,
	// such as attempts sent and then cancelled, including speculative
	// attempts that lost, or timed out by the client. Each holds its stream
	// until the answer arrives or the connection closes. Host.Orphans
	// counts them per host.
	Orphans uint64
	// Prepares counts the PREPAREs the session sent: one per
	// Session.Prepare that was not served from the prepared statement
	// cache, and one each time a statement is prepared on another host or
	// again on a host that no longer knows it. Reprepares counts the latter
	// of them, and PrepareErrors those of all of them that failed. A steady
	// rise of Reprepares means hosts keep evicting or losing their prepared
	// statements; Host's Prepares, Reprepares and PrepareErrors name the
	// hosts. These PREPAREs are not counted in Requests, Attempts or Errors;
	// the observe.Hooks Prepare hook sees each one.
	Prepares, Reprepares, PrepareErrors uint64
	// InFlight is the number of executions started and not yet finished.
	InFlight int
	// Connections is the number of connections the session's pools hold to
	// nodes, the control connection not included. Session.Metrics counts
	// them host by host, so reading it costs a lock per host.
	Connections int
	// LatencyP50, LatencyP95 and LatencyP99 are percentiles of the latency
	// of the pages that succeeded in the last ten seconds, at most 1024 of
	// them, newer seconds first, recomputed once a second. A page's latency
	// runs from sending its first attempt to the response that served it,
	// retries and speculative attempts included; the time the caller spends
	// reading rows is not, so a speculation policy reading them waits for
	// the cluster, not for the application. In a second with more than 1024
	// pages, the samples are spread over its requests rather than being the
	// latest 1024 to finish. Failed pages are not included. When none
	// succeeded since the last computation, the previous values stay. They
	// are zero until the first computation.
	//
	// They are meant for decisions that follow the cluster's current
	// latency, such as a retry.SpeculationPolicy that waits LatencyP95
	// before speculating (retry.Speculation carries them), and for a quick look at a live session. They are
	// not a latency histogram: a sample of ten seconds of successes cannot
	// be summed across sessions or over time. To chart latency, record
	// each request's latency in a histogram of your own from an
	// observe.Hooks RequestEnd hook, as Example_prometheus in package observe
	// does.
	LatencyP50, LatencyP95, LatencyP99 time.Duration
	// errorsByKind counts the executions that ended with an error by
	// cqlerr.KindOf of the error; ErrorsOf reads it.
	errorsByKind errorCounts
}

// ErrorsOf returns how many executions ended with an error of kind, as
// cqlerr.KindOf reports the error's kind. It is zero for a kind never
// counted, and for one a later release defines past those this one counts.
func (s Snapshot) ErrorsOf(kind cqlerr.Kind) uint64 { return s.errorsByKind.of(kind) }

// errorKindCount bounds the cqlerr.Kind values Snapshot and Host count;
// the session counts a later kind past it as cqlerr.KindUnknown. It is
// unexported, so a later release may raise it.
const errorKindCount = 32

// errorCounts counts errors by cqlerr.Kind.
type errorCounts [errorKindCount]uint64

func (c *errorCounts) of(kind cqlerr.Kind) uint64 {
	if int(kind) >= len(c) {
		return 0
	}
	return c[kind]
}

// load copies counts, indexed by kind, into c, as far as both reach.
func (c *errorCounts) load(counts []atomic.Uint64) {
	for kind := range min(len(c), len(counts)) {
		c[kind] = counts[kind].Load()
	}
}

func init() {
	// The Snapshot goes by value, so that filling it does not move it to
	// the heap.
	link.Set(link.SnapshotErrorCounts, func(s Snapshot, counts []atomic.Uint64) Snapshot {
		s.errorsByKind.load(counts)
		return s
	})
	link.Set(link.HostErrorCounts, func(h *Host, counts []atomic.Uint64) { h.errorsByKind.load(counts) })
}

// Host is a copy of the counters a session keeps for one host, at one
// moment. The session keeps them by host ID for as long as the host is in
// its metadata, whether or not it is up or has a pool: they start at zero
// when the session first counts something for the host, keep counting
// across the host going down and coming back, and start again only after
// the host left the cluster, as a REMOVED_NODE event or a topology refresh
// reports it, and later returns.
//
// Later releases may add fields to Host, as to Snapshot, so read its fields
// by name.
//
// The zero Host counts nothing.
type Host struct {
	// Node is the host the counters belong to: its ID, its location, and
	// the address the session connects to it at.
	cql.Node
	// Attempts counts the attempts sent to the host, retries and
	// speculative attempts included. Errors counts those of them that
	// ended with an error, and ErrorsOf breaks them down by kind, such as
	// ErrorsOf(cqlerr.KindCanceled) for a speculative attempt the driver
	// canceled because another one won or an attempt cut short by the
	// caller's context, and ErrorsOf(cqlerr.KindOverloaded) for a host
	// that sheds load.
	//
	// These counters count attempts, while Snapshot's Errors and ErrorsOf
	// count executions: one execution that a retry or a speculative
	// attempt rescued adds to Errors here and not there.
	Attempts, Errors uint64
	// ConnectAttempts counts the connections the session tried to open to
	// the host, each retry of a failed dial included, and ConnectErrors
	// those of them that failed: to dial, in TLS, in authentication or in
	// the rest of the connection's setup.
	ConnectAttempts, ConnectErrors uint64
	// Prepares, Reprepares and PrepareErrors count the PREPAREs sent to
	// the host as Snapshot counts them session-wide: each one sent,
	// those of them that prepared a statement again, and those that
	// failed. A host whose Reprepares keeps rising keeps evicting or
	// losing its prepared statements.
	Prepares, Reprepares, PrepareErrors uint64
	// Orphans counts the streams the host's connections abandoned while
	// the host may still answer them, as Snapshot.Orphans counts them
	// session-wide. The control connection's are not counted here.
	Orphans uint64
	// OffShardAttempts counts the attempts sent on a connection to another
	// shard of the host than the one the request was routed to, the shard
	// that owns its token or tablet replica, or the one a Target names: the
	// host's connection to that shard was missing or busy, and the attempt
	// went to another shard of the host, as routing.AttemptStart.ShardMiss
	// reports it. Attempts with no shard to route to, such as those without
	// a token, are not counted. A rising count against Attempts means
	// shard-aware routing is not working for the host.
	OffShardAttempts uint64
	// NonReplicaAttempts counts the attempts with a token, sent to the host
	// while it was not a replica of the token in the session's metadata, as
	// routing.AttemptStart.Replica reports it: the request was coordinated
	// by a host that does not own its data. Attempts without a token are
	// not counted. A rising count against Attempts means token-aware
	// routing is not working, as for a mistyped keyspace, a tablet the
	// driver has not learned yet, or a policy that ignores replicas.
	NonReplicaAttempts uint64
	// TabletHints counts the responses from the host that carried a tablet
	// routing hint: the host was not a replica of the request's tablet, or
	// the driver's tablet map did not know it, and the driver learned the
	// tablet's replicas from the response, as routing.AttemptEvent.TabletHint
	// reports it. A steady count means tablet-aware routing keeps missing,
	// such as while tablets migrate.
	TabletHints uint64
	// Connections is the number of connections the host's pool holds, and
	// InFlight the requests in flight on them. Both are zero for a host
	// without a pool, such as one that is down.
	Connections, InFlight int
	// Shards is the host's shard count as its pool sees it: the number of
	// ScyllaDB shards it keeps connections to, 1 for a host that is not
	// sharded, and 0 before the pool's first connection or without a pool.
	// With the default of one connection per shard, a host whose
	// Connections is below Shards is short of connections.
	Shards int
	// Up reports that the driver considers the host up, and Enabled that
	// the session's host filter accepts it, as metadata.HostSnapshot
	// reports them.
	Up, Enabled bool
	// ShardAwarePort reports that the host's pool opens its connections
	// through the host's shard-aware port, which lets it pick each
	// connection's shard. It is false for a host that advertises no such
	// port, when the session does not use it, and for five minutes after a
	// connection through it landed on another shard than the one asked
	// for, as when a NAT or an address translator rewrites source ports:
	// the pool then falls back to the regular port, and reaches the
	// shards it lacks by chance.
	ShardAwarePort bool
	// errorsByKind counts the attempts sent to the host that ended with
	// an error by cqlerr.KindOf of the error; ErrorsOf reads it.
	errorsByKind errorCounts
}

// ErrorsOf returns how many attempts sent to the host ended with an error
// of kind, as cqlerr.KindOf reports the error's kind. It is zero for a
// kind never counted, and for one a later release defines past those this
// one counts.
func (h Host) ErrorsOf(kind cqlerr.Kind) uint64 { return h.errorsByKind.of(kind) }
