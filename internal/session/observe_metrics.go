// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"encoding/binary"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	implCluster "github.com/scylladb/gocql/v2/internal/cluster"
	"github.com/scylladb/gocql/v2/internal/codec"
	"github.com/scylladb/gocql/v2/internal/link"
	"github.com/scylladb/gocql/v2/internal/model"
	"github.com/scylladb/gocql/v2/internal/pool"
	"github.com/scylladb/gocql/v2/internal/transport"
	"github.com/scylladb/gocql/v2/internal/wire"
	"github.com/scylladb/gocql/v2/observe"
	routing2 "github.com/scylladb/gocql/v2/routing"
)

// tracked reports whether l counts in the session's metrics: every
// execution but those whose options leave it out (OptionsStorage's
// InternalUntracked), such as package cqltrace's reads.
func (l *logicalExecution) tracked() bool { return l == nil || !l.lifetime.untracked }

// countAttempt counts an attempt request sends on conn, in the session's
// metrics and its host's; miss reports that conn is to another shard than
// the one the request was routed to.
func (rt *InternalSessionRuntime) countAttempt(request *InternalExecutionRequest, conn *transport.Conn, miss bool) {
	if !request.InternalLogical.tracked() {
		return
	}
	rt.attempts.Add(1)
	if c := pool.CountersOf(conn); c != nil {
		c.Attempts.Add(1)
		if miss {
			c.OffShardAttempts.Add(1)
		}
		if request.routing.Token.Set && !request.onReplica(conn) {
			c.NonReplicaAttempts.Add(1)
		}
	}
}

// onReplica reports whether conn's host is a replica of request's token in
// the session's current metadata, as routing.AttemptStart.Replica reports
// it: false for a request without a token, keyspace or table, or whose
// placement the metadata does not know.
func (r *InternalExecutionRequest) onReplica(conn *transport.Conn) bool {
	if r == nil || conn == nil || !r.routing.Token.Set || r.routing.Keyspace == "" || r.routing.Table == "" {
		return false
	}
	l := r.InternalLogical
	if l == nil || l.rt == nil {
		return false
	}
	m := l.rt.Core.Metadata()
	tablet := lookupRequestTablet(m, r)
	return m.IsReplica(&tablet, r.routing, conn.InternalHostID())
}

// countTabletHint counts a tablet routing hint a response of request on
// conn carried, in its host's metrics.
func (rt *InternalSessionRuntime) countTabletHint(request *InternalExecutionRequest, conn *transport.Conn) {
	if !request.InternalLogical.tracked() {
		return
	}
	if c := pool.CountersOf(conn); c != nil {
		c.TabletHints.Add(1)
	}
}

// responseTabletHint reports whether response carried a tablet routing
// hint, as routing.AttemptEvent.TabletHint reports it.
func responseTabletHint(response *transport.InternalResponsePage) bool {
	if response == nil || response.Extras == nil {
		return false
	}
	for _, entry := range response.Payload() {
		if entry.Key == implCluster.TabletHintKeyV1 || entry.Key == implCluster.TabletHintKeyV2 {
			return true
		}
	}
	return false
}

// countAttemptEnd counts a failed attempt of request on conn in its host's
// metrics; a nil err counts nothing.
func (rt *InternalSessionRuntime) countAttemptEnd(request *InternalExecutionRequest, conn *transport.Conn, err error) {
	if err == nil || !request.InternalLogical.tracked() {
		return
	}
	if c := pool.CountersOf(conn); c != nil {
		c.Errors.Add(1)
		c.ErrorKinds.Add(err)
	}
}

// startPrepare counts a PREPARE of statement in keyspace that is about to
// be sent on conn for the request requestID, zero for none, and tells the
// Prepare and PrepareEnd hooks of hooks, the request's execution's or, for
// Session.Prepare, the session's, with ctx. It returns the function to call
// with the PREPARE's error once it ends.
func (rt *InternalSessionRuntime) startPrepare(ctx context.Context, hooks *observe.Hooks, conn *transport.Conn, statement, keyspace string, reprepare bool, requestID uint64) func(error) {
	host := pool.CountersOf(conn)
	rt.prepares.Add(1)
	if host != nil {
		host.Prepares.Add(1)
	}
	if reprepare {
		rt.reprepares.Add(1)
		if host != nil {
			host.Reprepares.Add(1)
		}
	}
	var end func(context.Context, observe.PrepareEvent)
	var start observe.PrepareStart
	endCtx := ctx
	started := time.Now()
	if hooks != nil && (hooks.Prepare != nil || hooks.PrepareEnd != nil) {
		start = observe.PrepareStart{Started: started, Statement: statement, Keyspace: keyspace, Node: connNode(conn), ShardID: connShard(conn), SessionID: rt.ID(), RequestID: requestID, Reprepare: reprepare}
		if prepare := hooks.Prepare; prepare != nil {
			rt.ObserveSafely(ctx, implCluster.HookPrepare, requestID, func() {
				// A panic leaves endCtx the context Prepare was given.
				endCtx = prepare(ctx, start)
			})
		}
		if endCtx != nil {
			// A nil context from Prepare skips PrepareEnd.
			end = hooks.PrepareEnd
		}
	}
	return func(err error) {
		if err != nil {
			rt.prepareErrors.Add(1)
			if host != nil {
				host.PrepareErrors.Add(1)
			}
		}
		if end != nil {
			finished := time.Now()
			event := observe.PrepareEvent{PrepareStart: start, Err: err, Finished: finished, Latency: finished.Sub(started)}
			if err != nil {
				event.Kind = cqlerr.KindOf(err)
			}
			rt.ObserveSafely(ctx, implCluster.HookPrepareEnd, requestID, func() { end(endCtx, event) })
		}
	}
}

// countRetry counts a retry of request.
func (rt *InternalSessionRuntime) countRetry(request *InternalExecutionRequest) {
	if request.InternalLogical.tracked() {
		rt.retries.Add(1)
	}
}

// recordPage records latency, from sending a page's first attempt to the
// response that served it, in the session's latency percentiles and in the
// request's observe.RequestEvent.Waited. Failed pages are not recorded in
// the percentiles: a burst of timeouts would otherwise pin them at the
// timeout, and a speculation policy reading them would wait that long
// before speculating.
func (rt *InternalSessionRuntime) recordPage(request *InternalExecutionRequest, latency time.Duration) {
	l := request.InternalLogical
	if l == nil {
		return
	}
	l.waited.Add(int64(latency))
	if !l.lifetime.untracked {
		rt.RecordV2Latency(l.id, latency)
	}
}

// sampleCQLTrace asks the profile's sampler whether to trace the request
// info describes, with the caller's context ctx, on which a panic in it is
// logged, leaving the request untraced.
func sampleCQLTrace(ctx context.Context, rt *InternalSessionRuntime, l *logicalExecution, sample func(context.Context, routing2.Info) bool, info routing2.Info) bool {
	traced := false
	rt.ObserveSafely(ctx, implCluster.HookCQLTraceSampler, l.requestID(), func() { traced = sample(ctx, info) })
	return traced
}

// requestPageSize is the page size request asks for, cql.Unpaged for a
// request that asks for its whole result in one page.
func requestPageSize(request *InternalExecutionRequest) int {
	if size := request.options.InternalProfile.PageSize; size > 0 {
		return int(size)
	}
	return cql.Unpaged
}

// newBoundValues builds an observe.BoundValues.
var newBoundValues = link.Get[func(cql.Columns, int, any, func(any, int) cql.ValueReader) observe.BoundValues](link.NewBoundValues)

// encodedBoundValues views values, which stay the request's until it ends.
func encodedBoundValues(values *model.EncodedValues) observe.BoundValues {
	return newBoundValues(values.Columns, len(values.Cells), values, encodedValueAt)
}

func encodedValueAt(src any, i int) cql.ValueReader {
	cell := &src.(*model.EncodedValues).Cells[i]
	return codec.NewValueReader(cell.Typ, cell.State, cell.Body, nil)
}

// batchStatementValues is one batch statement's values: the framed values
// [start, end) of the batch's storage.
type batchStatementValues struct {
	values  []byte
	columns cql.Columns
}

// boundStatements returns the batch's statements, each with a view of its
// values.
func (b *batchState) boundStatements() []observe.BatchStatement {
	statements := make([]observe.BatchStatement, len(b.entries))
	views := make([]batchStatementValues, len(b.entries))
	for i, entry := range b.entries {
		views[i] = batchStatementValues{values: b.values[entry.start:entry.end], columns: entry.columns}
		statements[i] = observe.BatchStatement{Statement: entry.statement, Values: newBoundValues(entry.columns, entry.count, &views[i], batchValueAt)}
	}
	return statements
}

// batchValueAt reads the i-th of a batch statement's framed values: each is
// a [int] length, -1 for NULL and -2 for UNSET, then that many bytes.
func batchValueAt(src any, i int) cql.ValueReader {
	v := src.(*batchStatementValues)
	b := v.values
	var column cql.ColumnSpec
	column, _ = v.columns.At(i)
	for k := 0; ; k++ {
		if len(b) < 4 {
			return codec.NewValueReader(column.Type, cql.CellNull, wire.Chain{}, nil)
		}
		n := int32(binary.BigEndian.Uint32(b))
		b = b[4:]
		size := max(int(n), 0)
		if size > len(b) {
			size = len(b)
		}
		if k < i {
			b = b[size:]
			continue
		}
		switch n {
		case -1:
			return codec.NewValueReader(column.Type, cql.CellNull, wire.Chain{}, nil)
		case -2:
			return codec.NewValueReader(column.Type, cql.CellUnset, wire.Chain{}, nil)
		}
		return codec.NewValueReader(column.Type, cql.CellPresent, wire.ChainOf(b[:size]), nil)
	}
}
