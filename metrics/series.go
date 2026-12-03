// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package metrics

import (
	"iter"

	"github.com/scylladb/gocql/v2/cqlerr"
)

// Series describes one value Snapshot.All or Host.All yields, for an
// exporter that maps every counter onto a series of its metrics system
// without naming each one, so that it exports the counters a later release
// adds without a change.
//
// The zero Series names nothing.
type Series struct {
	// Name is the series' name in snake case, without a prefix or a unit
	// suffix such as _total: "requests", "errors_by_kind",
	// "off_shard_attempts". An exporter prefixes it, such as with "cql_"
	// for a Snapshot's series and "cql_host_" for a Host's, and adds the
	// suffix its metrics system's conventions ask for. Names are stable
	// across releases; a release may add series.
	Name string
	// Help describes the series in one sentence, for a metrics system's
	// help text.
	Help string
	// Label names the label that tells a labeled series' values apart,
	// such as "kind" for "errors_by_kind", which yields one value for each
	// kind cqlerr.Kinds yields, counted or not, so that each labeled series
	// exists from the first scrape. It is "" for a series with one value.
	// An exporter keys a series' descriptor by Name and Label, and adds the
	// label to those it attaches itself, such as a host's address: then
	// it exports a labeled series a later release adds without a change.
	Label string
	// LabelValue is the value of Label for this value of a labeled
	// series, such as "timeout", the cqlerr.Kind's String for
	// "errors_by_kind", and "" for a series with one value.
	LabelValue string
	// Counter reports a cumulative counter, which only grows while the
	// session lives; a series that is not one is a gauge, which reports
	// the present, such as InFlight. A bool, such as Host.Up, is a gauge
	// of 1 or 0.
	Counter bool
}

// The series of a Snapshot, in the order All yields them.
var (
	seriesRequests      = Series{Name: "requests", Help: "Executions started.", Counter: true}
	seriesPages         = Series{Name: "pages", Help: "Pages the executions fetched.", Counter: true}
	seriesAttempts      = Series{Name: "attempts", Help: "Attempts sent to nodes, retries and speculative attempts included.", Counter: true}
	seriesErrors        = Series{Name: "errors", Help: "Executions that ended with an error.", Counter: true}
	seriesRetries       = Series{Name: "retries", Help: "Retries the driver sent.", Counter: true}
	seriesSpeculations  = Series{Name: "speculations", Help: "Speculative attempts started.", Counter: true}
	seriesOrphans       = Series{Name: "orphans", Help: "Requests abandoned while a node may still answer them.", Counter: true}
	seriesPrepares      = Series{Name: "prepares", Help: "PREPAREs sent.", Counter: true}
	seriesReprepares    = Series{Name: "reprepares", Help: "PREPAREs of statements prepared before.", Counter: true}
	seriesPrepareErrors = Series{Name: "prepare_errors", Help: "PREPAREs that failed.", Counter: true}
	seriesInFlight      = Series{Name: "in_flight", Help: "Executions started and not yet finished."}
	seriesConnections   = Series{Name: "connections", Help: "Connections the session's pools hold."}
	seriesErrorsByKind  = Series{Name: "errors_by_kind", Help: "Executions that ended with an error, by the error's kind.", Counter: true, Label: "kind"}
)

// All yields each of s's counters with the Series that names it: Requests,
// Pages, Attempts, Errors, Retries, Speculations, Orphans, Prepares,
// Reprepares, PrepareErrors, InFlight and Connections, then ErrorsOf as
// one "errors_by_kind" value, labeled "kind", for every kind cqlerr.Kinds
// yields. It leaves out the latency percentiles, a sample of the last
// seconds that a metrics system cannot aggregate: chart latency from an
// observe.Hooks histogram instead. A later release yields the series of the
// fields it adds.
func (s Snapshot) All() iter.Seq2[Series, float64] {
	return func(yield func(Series, float64) bool) {
		for _, v := range [...]struct {
			series Series
			value  float64
		}{
			{seriesRequests, float64(s.Requests)},
			{seriesPages, float64(s.Pages)},
			{seriesAttempts, float64(s.Attempts)},
			{seriesErrors, float64(s.Errors)},
			{seriesRetries, float64(s.Retries)},
			{seriesSpeculations, float64(s.Speculations)},
			{seriesOrphans, float64(s.Orphans)},
			{seriesPrepares, float64(s.Prepares)},
			{seriesReprepares, float64(s.Reprepares)},
			{seriesPrepareErrors, float64(s.PrepareErrors)},
			{seriesInFlight, float64(s.InFlight)},
			{seriesConnections, float64(s.Connections)},
		} {
			if !yield(v.series, v.value) {
				return
			}
		}
		yieldErrorsByKind(yield, seriesErrorsByKind, &s.errorsByKind)
	}
}

// yieldErrorsByKind yields one value of series, labeled with its kind, for
// every kind cqlerr.Kinds yields, and reports whether yield asked for more.
func yieldErrorsByKind(yield func(Series, float64) bool, series Series, counts *errorCounts) bool {
	for kind := range cqlerr.Kinds() {
		series.LabelValue = kind.String()
		if !yield(series, float64(counts.of(kind))) {
			return false
		}
	}
	return true
}

// The series of a Host, in the order All yields them.
var (
	hostAttempts         = Series{Name: "attempts", Help: "Attempts sent to the host, retries and speculative attempts included.", Counter: true}
	hostErrors           = Series{Name: "errors", Help: "Attempts sent to the host that ended with an error.", Counter: true}
	hostConnectAttempts  = Series{Name: "connect_attempts", Help: "Connections the session tried to open to the host.", Counter: true}
	hostConnectErrors    = Series{Name: "connect_errors", Help: "Connections to the host that failed to open.", Counter: true}
	hostPrepares         = Series{Name: "prepares", Help: "PREPAREs sent to the host.", Counter: true}
	hostReprepares       = Series{Name: "reprepares", Help: "PREPAREs sent to the host of statements prepared before.", Counter: true}
	hostPrepareErrors    = Series{Name: "prepare_errors", Help: "PREPAREs sent to the host that failed.", Counter: true}
	hostOrphans          = Series{Name: "orphans", Help: "Streams the host's connections abandoned while it may still answer them.", Counter: true}
	hostOffShardAttempts = Series{Name: "off_shard_attempts", Help: "Attempts sent to another shard of the host than the one they were routed to.", Counter: true}
	hostNonReplica       = Series{Name: "non_replica_attempts", Help: "Attempts with a token sent to the host while it was not a replica of the token.", Counter: true}
	hostTabletHints      = Series{Name: "tablet_hints", Help: "Responses from the host that carried a tablet routing hint.", Counter: true}
	hostConnections      = Series{Name: "connections", Help: "Connections the host's pool holds."}
	hostInFlight         = Series{Name: "in_flight", Help: "Requests in flight on the host's connections."}
	hostShards           = Series{Name: "shards", Help: "The host's shard count as its pool sees it."}
	hostUp               = Series{Name: "up", Help: "1 when the driver considers the host up."}
	hostEnabled          = Series{Name: "enabled", Help: "1 when the session's host filter accepts the host."}
	hostShardAwarePort   = Series{Name: "shard_aware_port", Help: "1 when the host's pool opens connections through its shard-aware port."}
	hostErrorsByKind     = Series{Name: "errors_by_kind", Help: "Attempts sent to the host that ended with an error, by the error's kind.", Counter: true, Label: "kind"}
)

// All yields each of h's counters with the Series that names it, every
// numeric and boolean field of Host but its Node, which names the host: an
// exporter labels the series with the Node's fields it chooses, such as
// Address and Datacenter. A bool yields 1 for true and 0 for false. Then it
// yields ErrorsOf as one "errors_by_kind" value, labeled "kind", for every
// kind cqlerr.Kinds yields, as Snapshot.All does. A later release yields the
// series of the fields it adds.
func (h Host) All() iter.Seq2[Series, float64] {
	return func(yield func(Series, float64) bool) {
		for _, v := range [...]struct {
			series Series
			value  float64
		}{
			{hostAttempts, float64(h.Attempts)},
			{hostErrors, float64(h.Errors)},
			{hostConnectAttempts, float64(h.ConnectAttempts)},
			{hostConnectErrors, float64(h.ConnectErrors)},
			{hostPrepares, float64(h.Prepares)},
			{hostReprepares, float64(h.Reprepares)},
			{hostPrepareErrors, float64(h.PrepareErrors)},
			{hostOrphans, float64(h.Orphans)},
			{hostOffShardAttempts, float64(h.OffShardAttempts)},
			{hostNonReplica, float64(h.NonReplicaAttempts)},
			{hostTabletHints, float64(h.TabletHints)},
			{hostConnections, float64(h.Connections)},
			{hostInFlight, float64(h.InFlight)},
			{hostShards, float64(h.Shards)},
			{hostUp, gauge(h.Up)},
			{hostEnabled, gauge(h.Enabled)},
			{hostShardAwarePort, gauge(h.ShardAwarePort)},
		} {
			if !yield(v.series, v.value) {
				return
			}
		}
		yieldErrorsByKind(yield, hostErrorsByKind, &h.errorsByKind)
	}
}

// gauge is 1 for true and 0 for false.
func gauge(b bool) float64 {
	if b {
		return 1
	}
	return 0
}
