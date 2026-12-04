// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package routing

import (
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/metadata"
)

// NowInfo identifies the attempt an execopt.Options.Now func is called for.
// Its Page and Attempt count as AttemptStart's do, so a func can return the
// value it chose for the page's first attempt again, or read the clock anew
// for a retry.
//
// The driver fills it; its zero value describes no attempt.
type NowInfo struct {
	// Page is the 1-based number of the page the attempt fetches.
	Page int
	// Attempt is the 1-based number of the attempt within its page,
	// speculative attempts and retries included.
	Attempt int
	// Speculative reports a speculative attempt.
	Speculative bool
}

// Info describes a request for routing: what it reads or writes, and any
// host or shard it must go to.
//
// Target describes a request pinned with execopt.Options.Target. The session
// routes such a request to that host itself, without consulting the Policy,
// so a Policy's Pick and Fallback never see it set;
// observe.RequestStart.Routing and an execopt.Options.CQLTraceSampler do.
//
// The driver fills it; its zero value describes a request with no keyspace,
// token or target.
type Info struct {
	// Keyspace and Table name the statement's table, when known.
	Keyspace, Table string
	// Token is the token of the request's partition, when known.
	Token cql.Option[int64]
	// Consistency is the request's consistency level.
	Consistency cql.Consistency
	// SerialConsistency is the serial consistency level the request sends,
	// SERIAL or LOCAL_SERIAL, which a conditional statement's Paxos round
	// runs at, or zero when it sends none and the server uses SERIAL. The
	// built-in policies keep a conditional request at LOCAL_SERIAL in the
	// local datacenter, as they keep one at a LOCAL_* Consistency, unless
	// RemoteOptions.Fallback is RemoteAll.
	SerialConsistency cql.Consistency
	// StatementKind classifies the statement, or a batch's statements
	// together. Any StatementKind but OrdinaryStatement is routed as possibly
	// conditional. A SERIAL or LOCAL_SERIAL read keeps its own kind,
	// OrdinaryStatement, but runs a Paxos round, so the built-in policies
	// route it as a conditional statement; Conditional reports both.
	StatementKind cql.StatementKind
	// Target pins the request to a host, and to a shard of it when its
	// ShardID is set, when set: it is execopt.Options.Target.
	Target cql.Option[metadata.Target]
}

// Conditional reports whether the request runs, or may run, a Paxos round,
// as the built-in policies route it: a statement not known to be ordinary
// (StatementKind is not cql.OrdinaryStatement), or a SERIAL or LOCAL_SERIAL
// read. The built-in policies try the replicas of such a request in a fixed
// order, so that its attempts reach the same coordinator and do not contend.
func (i Info) Conditional() bool {
	return i.StatementKind != cql.OrdinaryStatement || i.Consistency.IsSerial()
}

// Partition names the partition a request reads or writes, for routing, as
// execopt.Options.Partition sets it: the table and the token of the
// partition key. It routes a statement the driver cannot route itself, such
// as an unprepared statement or a batch of only unprepared members, to the
// partition's replicas. metadata.Snapshot.Token computes Token from typed
// key values and the table's loaded schema, and a TokenPartitioner from
// NewPartitionKey's raw key bytes.
//
// The zero Partition names no table and is invalid as an option.
type Partition struct {
	// Keyspace and Table name the partition's table. An empty Keyspace is
	// the statement's, or else the session's keyspace; Table must be set.
	Keyspace, Table string
	// Token is the token of the partition's key.
	Token int64
}

// AttemptStart describes an attempt as it is sent to its target.
//
// The driver fills it; its zero value is empty.
type AttemptStart struct {
	// Started is when the attempt was sent.
	Started time.Time
	// Node is the host the attempt is sent to: its ID, its location, and
	// the address of the connection the attempt is sent on.
	cql.Node
	// Routing describes the attempt's request for routing, as
	// observe.RequestStart.Routing does, so that a Learner, an observer or
	// a retry policy can tell requests apart by table, token, statement
	// kind or consistency. Its Consistency is the request's; Consistency
	// below is the one the attempt uses, which a retry may have changed.
	Routing Info
	// ShardID is the shard of the connection the attempt was sent on, set
	// only when the host is shard-aware; it is unset on any other host,
	// whatever shard the request asked for.
	ShardID cql.Option[uint32]
	// RequestID is the ID of the attempt's request.
	RequestID uint64
	// SessionID identifies the session that runs the attempt, as
	// observe.RequestStart.SessionID does, so that RequestIDs, unique only
	// within a session, can be told apart across sessions.
	SessionID cql.UUID
	// Page is the 1-based number of the page the attempt fetches within its
	// request: a statement that returns rows over several pages sends each
	// page's attempts in turn.
	Page int
	// Attempt is the 1-based number of the attempt within its page: the
	// first attempt of every page is 1, and retries and speculative
	// attempts of that page count on from it.
	Attempt int
	// Consistency is the consistency level the attempt uses.
	Consistency cql.Consistency
	// Speculative reports a speculative attempt.
	Speculative bool
	// ShardMiss reports that the attempt was sent on a connection to
	// another shard of its host than the one the driver routed it to: the
	// shard that owns the request's token, or its tablet replica's shard,
	// or the shard a Target names. The host's connection to that shard was
	// missing or had no free stream, so the attempt went to another shard,
	// which forwards it to the owner at some cost. ShardID is then the
	// shard the attempt went to. An attempt with no shard to go to, such
	// as one without a token or to a host that is not shard-aware, never
	// misses. metrics.Host.OffShardAttempts counts them per host.
	ShardMiss bool
	// Replica reports that the attempt's host is a replica of the
	// request's token, of its tablet or its token range, in the session's
	// metadata when the attempt started. An attempt of a request with a
	// token that is not on a replica went to a coordinator that does not
	// own the data: the keyspace or table is not loaded, routing is not
	// token-aware (Options.NoTokenAware, metadata.ModeNone, a partitioner
	// the driver does not know), the tablet is not learned yet, the
	// replicas are down or filtered out, or the policy, or a Target, chose
	// another host. It is false for a request without a token.
	// metrics.Host.NonReplicaAttempts counts the attempts with a token
	// that are not on a replica, per host.
	Replica bool
}

// AttemptEvent describes how an attempt ended: the AttemptStart the attempt
// began with, and its outcome.
//
// The driver fills it; its zero value is empty.
type AttemptEvent struct {
	// Err is the attempt's error, or nil when it succeeded.
	Err error
	// Finished is when the attempt's response or failure arrived, or when
	// the request stopped waiting for it.
	Finished time.Time
	AttemptStart
	// Latency is how long the attempt took, from sending it to its
	// response or its failure: exactly Finished.Sub(Started), given for a
	// histogram or a routing policy to record as is.
	Latency time.Duration
	// CQLTraceID is the CQL trace session the attempt's response named, when
	// the execution ran with CQL tracing and a response arrived. CQLTrace
	// returns it as the reference package cqltrace reads.
	CQLTraceID cql.Option[cql.UUID]
	// ExecutionStatus reports what the attempt may have done on the
	// cluster: cqlerr.Executed when it succeeded, otherwise what
	// cqlerr.AttemptFailure.ExecutionStatus reports for it.
	ExecutionStatus cqlerr.ExecutionStatus
	// Kind is cqlerr.KindOf(Err), and cqlerr.KindUnknown when Err is nil:
	// cqlerr.KindCanceled for an attempt the caller's context or the
	// driver canceled, as when another attempt of the request won, and
	// cqlerr.KindTimeout for one the server or the driver gave up waiting
	// for. Outcome tells a success from an error the driver does not
	// classify.
	Kind cqlerr.Kind
	// TabletHint reports that the attempt's response carried a tablet
	// routing hint: the host was not a replica of the request's tablet, or
	// the driver's tablet map did not know the tablet, and the response
	// named the tablet's replicas, which the driver records so that later
	// requests go to them. Only a prepared statement on a table that uses
	// tablets gets one. metrics.Host.TabletHints counts them per host.
	TabletHint bool
}

// Outcome names how the attempt ended, for a metrics label: "ok" when Err
// is nil, otherwise Kind.String(), so that a success and an unclassified
// error, both cqlerr.KindUnknown, get different labels.
func (e AttemptEvent) Outcome() string {
	if e.Err == nil {
		return "ok"
	}
	return e.Kind.String()
}

// CQLTrace returns the reference to the attempt's CQL trace session, as
// cql.Result.CQLTraces lists it, for cqltrace.Fetch: the session ID, the
// target host as its coordinator, the page, the attempt, whether it failed
// and whether it was speculative. It returns false when CQLTraceID is unset.
func (e AttemptEvent) CQLTrace() (cql.CQLTraceRef, bool) {
	if !e.CQLTraceID.Set {
		return cql.CQLTraceRef{}, false
	}
	return cql.CQLTraceRef{ID: e.CQLTraceID.Value, HostID: e.HostID, Page: e.Page, Attempt: e.Attempt, Failed: e.Err != nil, Speculative: e.Speculative}, true
}
