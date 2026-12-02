// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package observe

import (
	"net/netip"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
)

// PrepareStart describes a PREPARE the session sends to a host, as the
// Hooks.Prepare hook receives it.
//
// The driver fills it; its zero value is empty.
type PrepareStart struct {
	// Started is when the PREPARE was sent.
	Started time.Time
	// Statement is the CQL text being prepared.
	Statement string
	// Keyspace is the keyspace the statement is prepared in, or empty for
	// the session's.
	Keyspace string
	// Address is the host:port of the connection the PREPARE is sent on.
	Address string
	// Datacenter and Rack are the location of the host the PREPARE is sent
	// to, as in routing.AttemptStart, and empty when the host has not
	// reported one.
	Datacenter, Rack string
	// AddrPort is Address as an IP address and port, the zero AddrPort
	// when the address is not an IP.
	AddrPort netip.AddrPort
	// HostID is the ID of the host the PREPARE is sent to.
	HostID cql.UUID
	// ShardID is the shard of the connection the PREPARE is sent on, set
	// when the host is shard-aware, as in routing.AttemptStart.ShardID.
	ShardID cql.Option[uint32]
	// SessionID identifies the session, as RequestStart.SessionID does.
	SessionID cql.UUID
	// RequestID is the ID of the request whose execution sends the
	// PREPARE, as RequestStart.RequestID names it, when a request prepares its
	// statement again on a host, and zero for the PREPARE of
	// Session.Prepare, which belongs to no request. When concurrent
	// requests need the same PREPARE, one is sent, under the ID of the
	// request that started it.
	RequestID uint64
	// Reprepare reports that the session had already prepared the
	// statement: it is now preparing it on a host that has not seen it, or
	// again on a host that answered that it no longer knows it, such as
	// after a restart or an eviction from its prepared statement cache.
	// It is false for the PREPARE of Session.Prepare.
	Reprepare bool
}

// PrepareEvent describes how a PREPARE ended: the PrepareStart its Prepare
// hook received, and its outcome, so that a PrepareEnd hook needs no state
// of its own per PREPARE.
//
// The driver fills it; its zero value is empty.
type PrepareEvent struct {
	// Err is the PREPARE's error, or nil when it succeeded.
	Err error
	// Finished is when the PREPARE's outcome arrived.
	Finished time.Time
	// PrepareStart is the PREPARE, as the Prepare hook received it.
	PrepareStart
	// Latency is the time from sending the PREPARE to its outcome, exactly
	// Finished.Sub(Started), given for a histogram to record as is.
	Latency time.Duration
	// Kind is cqlerr.KindOf(Err), and cqlerr.KindUnknown when Err is nil.
	// Outcome tells a success from an error the driver does not classify.
	Kind cqlerr.Kind
}

// Outcome names how the PREPARE ended, for a metrics label: "ok" when Err
// is nil, otherwise Kind.String(), as RequestEvent.Outcome does.
func (e PrepareEvent) Outcome() string { return outcome(e.Err, e.Kind) }
