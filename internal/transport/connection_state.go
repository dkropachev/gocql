// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements. See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership. The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package transport

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/internal/cqltype"
	frm "github.com/scylladb/gocql/v2/internal/frame"
	"github.com/scylladb/gocql/v2/internal/protocol"
)

var errOrphanBudget = errors.New("gocql: abandoned stream budget exceeded")

// admission packs a connection's shared-operation count with two flags.
// Shared operations enter with a CAS loop and leave with one Add. The flags
// change only under InternalMu: closed once, by InternalCloseWithError;
// exclusive by a reserver, which waits under InternalMu until the count and the
// streams in use (which cover every registered call, orphans included) are both
// zero. A shared operation that finds a flag set takes InternalMu and waits on
// the change channel; the endShared or stream free that leaves an exclusive
// connection idle wakes the reserver the same way.
//
// admissionClosed gates admission, call registration and the reader's
// dispatch, which read it without the lock. InternalClosed remains the
// authority for everything else; both are written under InternalMu.
const (
	admissionClosed    = 1 << 63
	admissionExclusive = 1 << 62
	admissionCountMask = admissionExclusive - 1
)

// InternalExclusive reports whether an exclusive reservation holds or is
// acquiring the connection.
func (c *Conn) InternalExclusive() bool {
	return c.admission.Load()&admissionExclusive != 0
}

// InternalSetExclusive sets or clears the exclusive flag without the
// reservation protocol, for tests that stand in for a reservation.
func (c *Conn) InternalSetExclusive(exclusive bool) {
	c.InternalMu.Lock()
	if exclusive {
		c.admission.Or(admissionExclusive)
	} else {
		c.admission.And(^uint64(admissionExclusive))
	}
	c.changeLocked()
	c.InternalMu.Unlock()
}

// InternalSharedOps returns the number of shared operations in flight.
func (c *Conn) InternalSharedOps() int {
	return int(c.admission.Load() & admissionCountMask)
}

// The change channel and the other admission state are protected by
// InternalMu. Notifications allocate only while an exclusive acquisition or a
// shared waiter exists, never per ordinary call.
func (c *Conn) changeLocked() {
	if c.sharedChanged != nil {
		close(c.sharedChanged)
		c.sharedChanged = nil
	}
}

func (c *Conn) changedLocked() <-chan struct{} {
	if c.sharedChanged == nil {
		c.sharedChanged = make(chan struct{})
	}
	return c.sharedChanged
}

// beginShared admits a shared operation, waiting while the connection is
// reserved. The caller ends a successful admission with endShared.
func (c *Conn) beginShared(ctx context.Context) error {
	for {
		w := c.admission.Load()
		if w&(admissionClosed|admissionExclusive) != 0 {
			return c.beginSharedSlow(ctx)
		}
		if c.admission.CompareAndSwap(w, w+1) {
			return nil
		}
	}
}

// beginSharedSlow is beginShared on a closed or reserved connection.
//
//go:noinline
func (c *Conn) beginSharedSlow(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		c.InternalMu.Lock()
		w := c.admission.Load()
		if w&admissionClosed != 0 {
			c.InternalMu.Unlock()
			return cqlerr.ErrConnectionClosed
		}
		if w&admissionExclusive == 0 {
			// The flags cannot change while we hold InternalMu, only the count.
			admitted := c.admission.CompareAndSwap(w, w+1)
			c.InternalMu.Unlock()
			if admitted {
				return nil
			}
			continue
		}
		changed := c.changedLocked()
		c.InternalMu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		}
	}
}

// endShared ends one shared admission. Every call must pair with a successful
// beginShared (or allocSharedCall): the count shares a word with the flags, so
// an unbalanced call would borrow from the exclusive bit instead of going
// negative.
func (c *Conn) endShared() {
	if w := c.admission.Add(^uint64(0)); w&admissionExclusive != 0 && w&admissionCountMask == 0 {
		c.wakeReserver()
	}
}

// wakeReserver tells a reserver waiting for shared operations to drain that
// the last one ended. The reserver reads the count under InternalMu, so it
// either sees zero or registers its change channel before this closes it.
//
//go:noinline
func (c *Conn) wakeReserver() {
	c.InternalMu.Lock()
	c.changeLocked()
	c.InternalMu.Unlock()
}

// freeStream releases stream. A release that leaves no stream in use while a
// reservation is acquiring wakes the reserver: it set the exclusive flag
// before reading the in-use count, and this release cleared the count before
// reading the flag, so one of the two sees the other.
func (c *Conn) freeStream(stream int) {
	if inuse, idle := c.InternalStreams.Release(stream); inuse && idle && c.admission.Load()&admissionExclusive != 0 {
		c.wakeReserver()
	}
}

// InternalDefaultOrphanBudget is the number of orphaned streams a connection
// without a typed configuration tolerates before it is recycled.
const InternalDefaultOrphanBudget = 1024

// markOrphan records that call stopped waiting for a response that may still
// arrive: the call keeps its slot and stream until that response or close. It
// reports whether the connection exceeded its orphan budget. Only call's
// caller marks it, before it stops waiting; whoever releases the stream later
// reads the mark after the call's state CAS that hands it the call.
func (c *Conn) markOrphan(call *InternalCallReq) bool {
	if c.admission.Load()&admissionClosed != 0 || c.InternalCalls.Get(call.InternalStreamID) != call || call.orphaned {
		return false
	}
	call.orphaned = true
	n := int(c.orphans.Add(1))
	budget := InternalDefaultOrphanBudget
	if c.InternalCfg != nil {
		if c.InternalCfg.InternalOrphans != nil {
			c.InternalCfg.InternalOrphans.Add(1)
		}
		if c.InternalCfg.TypedConfig != nil {
			budget = c.InternalCfg.TypedConfig.Pool.MaxOrphanedStreams
		}
	}
	budget = min(budget, c.InternalStreams.NumStreams-1)
	return n > budget
}

// pauseSharedReader is called only at a complete native frame/v5 segment
// boundary. It acknowledges exclusive ownership before the acquiring goroutine
// can read and acknowledges shared resumption before admission reopens.
func (c *Conn) pauseSharedReader(ctx context.Context) bool {
	// pauseWanted is set under InternalMu before the reader is interrupted, so a
	// reader that misses it here is interrupted and checks again.
	if !c.pauseRequested.Load() {
		return false
	}
	c.InternalMu.Lock()
	if !c.pauseWanted {
		c.InternalMu.Unlock()
		return false
	}
	ack, resume, resumed := c.readerPaused, c.readerResume, c.readerResumed
	close(ack)
	c.InternalMu.Unlock()
	select {
	case <-resume:
	case <-ctx.Done():
	}
	c.InternalMu.Lock()
	close(resumed)
	c.InternalMu.Unlock()
	return true
}

type InternalExclusiveConn struct {
	transferred            exclusiveReadSource
	terminalCause          error
	InternalCtx            context.Context
	closeErr               error
	ioDone                 <-chan struct{}
	ioStop                 func() bool
	InternalConn           *Conn
	stop                   func() bool
	InternalDone           chan struct{}
	InternalMetadataBudget *protocol.StreamMetadataBudget
	InternalUnits          *InternalVerifiedStreamUnits
	readAhead              nativeStreamReadAhead
	InternalLimits         StreamLimits
	InternalIoGeneration   uint64
	InternalStream         int
	cancelMu               sync.Mutex
	active                 sync.Mutex
	InternalClosing        atomic.Bool
	ioActive, ioWatching   bool
	InternalComplete       bool
	closed                 bool
}

func (c *Conn) InternalReserveExclusive(ctx context.Context) (*InternalExclusiveConn, error) {
	return c.InternalReserveExclusiveWithLimits(ctx, StreamLimits{})
}

func (c *Conn) InternalReserveExclusiveWithLimits(ctx context.Context, limits StreamLimits) (_ *InternalExclusiveConn, err error) {
	limits, err = InternalCheckedStreamLimits(limits)
	if err != nil {
		return nil, err
	}
	if ctx == nil {
		return nil, cqltype.TypeValidation("stream context", "nil context")
	}
	reader, ok := c.InternalR.(*InternalConnReader)
	if !ok || reader.InternalConn == nil || reader.InternalR != nil && !reader.transferable {
		return nil, &cql.StreamCapabilityError{Protocol: int(c.InternalVersion), Reason: "connection has no transferable reader"}
	}
	if !c.InternalWire().Segments && c.InternalCompressor != nil {
		return nil, &cql.StreamCapabilityError{Protocol: int(c.InternalVersion), Reason: "frame compression has no incremental receive transform"}
	}
	if c.InternalWire().Segments && c.InternalCompressor != nil && c.InternalCompressor.Name() != "lz4" {
		return nil, &cql.StreamCapabilityError{Protocol: int(c.InternalVersion), Reason: "v5 streaming requires raw or LZ4 segments"}
	}
	c.InternalMu.Lock()
	if c.InternalClosed {
		c.InternalMu.Unlock()
		return nil, cqlerr.ErrConnectionClosed
	}
	if c.InternalCfg != nil && c.InternalCfg.InternalIsControlConn {
		c.InternalMu.Unlock()
		return nil, &cql.StreamCapabilityError{Protocol: int(c.InternalVersion), Reason: "control connection cannot be reserved"}
	}
	if c.admission.Load()&admissionExclusive != 0 {
		c.InternalMu.Unlock()
		return nil, cqlerr.ErrNoStreams
	}
	// From here on beginShared fails its CAS and waits under InternalMu.
	c.admission.Or(admissionExclusive)
	c.changeLocked()
	c.InternalMu.Unlock()
	acquired := false
	defer func() {
		if !acquired {
			c.restoreSharedReader(reader)
		}
	}()
	for {
		c.InternalMu.Lock()
		if c.InternalClosed {
			c.InternalMu.Unlock()
			return nil, cqlerr.ErrConnectionClosed
		}
		// Every registered call, orphans included, holds a stream until it
		// leaves the table, so no stream in use means no call either. The
		// last endShared and the last stream free wake this loop.
		if c.admission.Load()&admissionCountMask == 0 && c.InternalStreams.InUse() == 0 {
			c.pauseWanted = true
			c.pauseRequested.Store(true)
			c.readerPaused = make(chan struct{})
			c.readerResume = make(chan struct{})
			c.readerResumed = make(chan struct{})
			paused := c.readerPaused
			c.InternalMu.Unlock()
			if err = reader.requestPause(true); err != nil {
				return nil, err
			}
			select {
			case <-paused:
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-c.InternalCtx.Done():
				return nil, cqlerr.ErrConnectionClosed
			}
			break
		}
		changed := c.changedLocked()
		c.InternalMu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.InternalCtx.Done():
			return nil, cqlerr.ErrConnectionClosed
		}
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	stream, ok := c.InternalStreams.GetStream()
	if !ok {
		return nil, cqlerr.ErrNoStreams
	}
	r := &InternalExclusiveConn{InternalConn: c, InternalCtx: ctx, InternalStream: stream, InternalDone: make(chan struct{}), InternalComplete: true}
	// The shared reader acknowledged a native-frame/v5-unit boundary. Move its
	// unread buffer into the reservation before any exclusive I/O can start.
	r.transferred = exclusiveReadSource{raw: reader, buffered: reader.InternalR}
	reader.InternalR = nil
	defer func() {
		if !acquired {
			reader.InternalR = r.transferred.buffered
		}
	}()

	if err = r.InternalInitStream(limits); err != nil {
		c.freeStream(stream)
		return nil, err
	}
	r.stop = context.AfterFunc(ctx, func() { r.cancelLifetime(ctx.Err()) })
	acquired = true
	return r, nil
}

func (c *Conn) restoreSharedReader(reader *InternalConnReader) {
	c.InternalMu.Lock()
	paused, resume, resumed := c.readerPaused, c.readerResume, c.readerResumed
	if c.pauseWanted {
		c.pauseWanted = false
		c.pauseRequested.Store(false)
		if resume != nil {
			close(resume)
		}
	}
	c.InternalMu.Unlock()
	reader.requestPause(false)
	if paused != nil {
		select {
		case <-paused:
			select {
			case <-resumed:
			case <-c.InternalCtx.Done():
			}
		default:
		}
	}
	c.InternalMu.Lock()
	c.admission.And(^uint64(admissionExclusive))
	c.changeLocked()
	c.InternalMu.Unlock()
	if pool, ok := c.InternalErrorHandler.(poolOwner); ok {
		pool.InternalNotifyReservationChanged()
	}
}

func (r *InternalExclusiveConn) InternalClose(reusable bool) error {
	if r == nil {
		return nil
	}

	if !r.InternalClosing.CompareAndSwap(false, true) {
		<-r.InternalDone
		return r.closeErr
	}
	return r.closeOwned(reusable)
}

// closeOwned is called only after winning the terminal generation gate.
func (r *InternalExclusiveConn) closeOwned(reusable bool) error {
	defer close(r.InternalDone)
	if r.stop != nil {
		r.stop()
	}

	if !reusable {
		r.InternalConn.InternalCloseWithError(cqlerr.ErrConnectionClosed)
	}
	r.active.Lock()
	defer r.active.Unlock()
	if r.closed {
		return nil
	}
	r.closed = true
	r.stopIOContext()
	if reusable && r.InternalComplete && r.InternalUnits != nil {
		if err := r.drainVerifiedControl(); err != nil {
			r.closeErr = err
			r.InternalConn.InternalCloseWithError(err)
			reusable = false
		}
	}
	if r.stop != nil {
		r.stop()
	}
	r.InternalConn.freeStream(r.InternalStream)
	reader := r.InternalConn.InternalR.(*InternalConnReader)
	if reusable && (!r.InternalComplete || r.InternalUnits != nil && !r.InternalUnits.boundary()) {
		r.closeErr = fmt.Errorf("gocql: incomplete streaming response")
		r.InternalConn.InternalCloseWithError(r.closeErr)
		reusable = false
	}
	if r.InternalUnits != nil {
		r.InternalUnits.InternalData = nil
		r.InternalUnits.offset = 0
		r.InternalUnits.InternalUnits.Close()
		r.InternalUnits = nil
	}
	r.readAhead = nativeStreamReadAhead{}
	if r.transferred.raw != nil {
		reader.InternalR = r.transferred.buffered
	}
	r.transferred = exclusiveReadSource{}
	r.InternalConn.restoreSharedReader(reader)
	return r.closeErr
}

// exclusiveReadSource consumes transferred bytes first. Once empty it reads
// directly from the socket; incremental read-ahead remains separately bounded.
type exclusiveReadSource struct {
	raw      *InternalConnReader
	buffered *bufio.Reader
}

func (s *exclusiveReadSource) Read(p []byte) (int, error) {
	if s.buffered != nil && s.buffered.Buffered() > 0 {
		return s.buffered.Read(p[:min(len(p), s.buffered.Buffered())])
	}
	return s.raw.Read(p)
}
func (s *exclusiveReadSource) readAvailable(p []byte) (int, error) {
	if s.buffered != nil && s.buffered.Buffered() > 0 {
		return s.buffered.Read(p[:min(len(p), s.buffered.Buffered())])
	}
	return s.raw.readAvailable(p)
}

// startTypedHeartbeat sends heartbeats from a timer callback, so that an
// idle connection holds no goroutine between them.
func (c *Conn) startTypedHeartbeat(ctx context.Context) {
	config := c.InternalCfg.TypedConfig
	if config.KeepaliveInterval == 0 {
		return
	}
	h := &typedHeartbeat{conn: c, ctx: ctx, interval: config.KeepaliveInterval, timeout: config.KeepaliveTimeout}
	// The callback re-arms the timer, so it is set before the first run.
	h.timer = time.AfterFunc(time.Duration(math.MaxInt64), h.beat)
	h.timer.Reset(h.interval)
	context.AfterFunc(ctx, func() { h.timer.Stop() })
}

type typedHeartbeat struct {
	conn              *Conn
	ctx               context.Context
	timer             *time.Timer
	interval, timeout time.Duration
	failures          int    // read by one beat at a time: each re-arms the timer last
	received          uint64 // conn.received at the previous beat, likewise
}

func (h *typedHeartbeat) beat() {
	if h.ctx.Err() == nil && h.once() {
		h.timer.Reset(h.interval)
	}
}

// once sends one heartbeat and reports whether to schedule the next.
func (h *typedHeartbeat) once() bool {
	c, ctx := h.conn, h.ctx
	received := c.received.Load()
	callCtx := ctx
	cancel := func() {}
	if h.timeout > 0 {
		callCtx, cancel = context.WithTimeout(ctx, h.timeout)
	}
	err := c.beginShared(callCtx)
	if err != nil {
		cancel()
		return ctx.Err() == nil
	}
	done := make(chan struct{})
	stop := context.AfterFunc(callCtx, func() {
		err := callCtx.Err()
		if ctx.Err() == nil {
			// The heartbeat's own timeout, not the connection's end.
			err = closedByContext("heartbeat timed out", err)
		}
		c.InternalCloseWithError(err)
		close(done)
	})
	f, err := c.execAdmitted(callCtx, &protocol.WriteOptionsFrame{}, nil, 0, true)
	if !stop() {
		<-done
	}
	cancel()
	c.endShared()
	if err == nil {
		var result protocol.Frame
		result, err = f.ParseFrame()
		f.Release()
		if err == nil {
			if _, ok := result.(*frm.SupportedFrame); !ok {
				err = fmt.Errorf("gocql: unexpected heartbeat response %T", result)
			}
		}
	}
	if errors.Is(err, cqlerr.ErrNoStreams) && received != h.received {
		// Every stream is in use, but responses arrived since the last beat:
		// the connection is busy, not failing. Without responses it counts
		// as a failed beat, as callers without a timeout never leave orphans
		// for the orphan budget to close it. Proof of life clears earlier
		// failures, as a successful heartbeat does.
		h.received = received
		h.failures = 0
		return true
	}
	h.received = received
	if err == nil {
		h.failures = 0
	} else {
		h.failures++
		if c.Closed() {
			return false
		}
	}
	if h.failures > 5 {
		c.InternalCloseWithError(fmt.Errorf("gocql: heartbeat failed"))
		return false
	}
	return true
}

func (c *Conn) InternalOpeningContext(parent context.Context) (context.Context, context.CancelFunc) {
	if !c.InternalOpeningDeadline.IsZero() {
		return context.WithDeadline(parent, c.InternalOpeningDeadline)
	}
	return context.WithCancel(parent)
}

func (c *Conn) InternalValidateOpeningTarget(parent context.Context) error {
	ctx, cancel := c.InternalOpeningContext(parent)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.InternalValidateTarget != nil {
		if err := c.InternalValidateTarget(ctx); err != nil {
			return err
		}
	}
	return ctx.Err()
}

// Setup cancellation interrupts socket I/O before joining accepted calls. Its
// returned barrier is idempotent and must finish before publishing a connection.
func (c *Conn) InternalSetupCancellation(ctx context.Context) func() {
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() { c.InternalCloseWithError(ctx.Err()); close(done) })
	stopped := false
	return func() {
		if stopped {
			return
		}
		stopped = true
		if !stop() {
			<-done
		}
	}
}

func (r *InternalExclusiveConn) cancelLifetime(cause error) {
	r.cancelMu.Lock()
	won := r.InternalClosing.CompareAndSwap(false, true)
	if won {
		r.terminalCause = cause
	}
	r.cancelMu.Unlock()
	if won {
		r.closeOwned(false)
	}
}

// Caller holds active. Register at most once per actual page/cancel domain,
// not once per row. A callback claims termination while holding the generation
// gate, before it can wait on active I/O; old page callbacks cannot affect new IO.
func (r *InternalExclusiveConn) watchIOContext(ctx context.Context) error {
	done := ctx.Done()
	if r.ioWatching && r.ioDone == done {
		return nil
	}
	r.cancelMu.Lock()
	if r.ioStop != nil {
		r.ioStop()
		r.ioStop = nil
	}
	r.InternalIoGeneration++
	generation := r.InternalIoGeneration
	r.ioActive = true
	r.ioWatching = true
	r.ioDone = done
	if done != nil && done != r.InternalCtx.Done() {
		r.ioStop = context.AfterFunc(ctx, func() { r.InternalCancelIOGeneration(generation, ctx.Err()) })
	}
	r.cancelMu.Unlock()
	if r.InternalClosing.Load() {
		return cqlerr.ErrClosed
	}
	return ctx.Err()
}

func (r *InternalExclusiveConn) stopIOContext() {
	r.cancelMu.Lock()
	r.ioActive = false
	r.ioWatching = false
	r.InternalIoGeneration++
	r.ioDone = nil
	if r.ioStop != nil {
		r.ioStop()
		r.ioStop = nil
	}
	r.cancelMu.Unlock()
}

func (r *InternalExclusiveConn) cancellationCause() error {
	r.cancelMu.Lock()
	defer r.cancelMu.Unlock()
	return r.terminalCause
}

func (r *InternalExclusiveConn) InternalCancelIOGeneration(generation uint64, cause error) {
	r.cancelMu.Lock()
	won := r.ioActive && r.InternalIoGeneration == generation && r.InternalClosing.CompareAndSwap(false, true)
	if won {
		r.terminalCause = cause
	}
	r.cancelMu.Unlock()
	if won {
		r.closeOwned(false)
	}
}

// requestPause interrupts only the idle first-header-byte wait. If a frame
// races the request, its header/body complete normally before reader ack.
func (r *InternalConnReader) requestPause(pause bool) error {
	r.deadlineMu.Lock()
	defer r.deadlineMu.Unlock()
	r.pause.Store(pause)
	if r.InternalConn == nil {
		return nil
	}
	if pause && r.InternalDisarm.Load() {
		r.lastDeadlineZero = false
		return r.InternalConn.SetReadDeadline(time.Now())
	}
	if !pause {
		err := r.InternalConn.SetReadDeadline(time.Time{})
		r.lastDeadlineZero = err == nil
		return err
	}
	return nil
}

func (r *InternalExclusiveConn) socketSource() io.Reader {
	if r.transferred.raw != nil {
		return &r.transferred
	}
	return r.InternalConn.InternalR
}
