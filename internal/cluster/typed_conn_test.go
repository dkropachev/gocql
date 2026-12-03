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

package cluster

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/internal/endpoint"
	implEndpoint "github.com/scylladb/gocql/v2/internal/endpoint"
	frm "github.com/scylladb/gocql/v2/internal/frame"
	"github.com/scylladb/gocql/v2/internal/logging"
	"github.com/scylladb/gocql/v2/internal/model"
	"github.com/scylladb/gocql/v2/internal/protocol"
	"github.com/scylladb/gocql/v2/internal/segment"
	"github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/internal/streams"
	"github.com/scylladb/gocql/v2/internal/transport"
	"github.com/scylladb/gocql/v2/internal/wire"
	"github.com/scylladb/gocql/v2/internal/wirecompress"
	lz4 "github.com/scylladb/gocql/v2/internal/wirecompress"
)

func TestTypedConn(t *testing.T) {
	t.Run("DispatchEvent", func(t *testing.T) {
		for iteration := 0; iteration < 20; iteration++ {
			c, _ := typedTestConn(t, 4, nil)
			c.InternalHooks = func() *Core {
				opaqueStorageValuexxxx := new(Core)
				SessionData(opaqueStorageValuexxxx).InternalCtx = c.InternalCtx
				SessionData(opaqueStorageValuexxxx).InternalLogger = logging.Nop()
				return opaqueStorageValuexxxx
			}().NewConnectionHooks()
			budget := &protocol.StreamMetadataBudget{Limit: 1 << 20}
			var wg sync.WaitGroup
			wg.Add(4)
			for worker := 0; worker < 4; worker++ {
				go func() {
					defer wg.Done()
					for i := 0; i < 50; i++ {
						if err := budget.Reserve(16); err != nil {
							t.Error(err)
							return
						}
						c.InternalDispatchEventOwned(&frm.ClientRoutesChanged{}, func() { budget.Release(16) })
					}
				}()
			}
			c.InternalCancel()
			wg.Wait()
			c.InternalWaitEventDispatch()
			if n := budget.Bytes(); n != 0 {
				t.Fatal("terminal queue retained charges", iteration, n)
			}
		}
	})

	t.Run("Exclusive", func(t *testing.T) {
		t.Run("AcquisitionDrainsAcceptedWriterOwnership", func(t *testing.T) {
			c, server := typedTestConn(t, 4, nil)
			go c.InternalServe(c.InternalCtx)
			entered := make(chan struct{})
			c.InternalW = &transport.InternalDeadlineContextWriter{InternalW: &acceptedWriter{Conn: c.InternalR.(*transport.InternalConnReader).InternalConn, entered: entered}, InternalSemaphore: make(chan struct{}, 1), InternalQuit: make(chan struct{})}
			payload := bytes.Repeat([]byte("borrowed"), 20000)
			prefix := binary.BigEndian.AppendUint32(nil, uint32(len(payload)))
			values := typedTestChain(t, prefix, payload)
			var released atomic.Bool
			inputDrained := make(chan struct{})
			owner := wire.NewLease(values, func() { released.Store(true); close(inputDrained) })
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() {
				_, err := c.InternalExecuteTyped(ctx, &model.AttemptRequest{Statement: "INSERT INTO ks.tbl(value) VALUES(?)", Values: values, ValueCount: 1, Consistency: cql.ConsistencyOne, Lease: owner})
				done <- err
			}()
			<-entered
			owner.Release()
			cancel()
			wait, stop := context.WithTimeout(context.Background(), 10*time.Millisecond)
			defer stop()
			if _, err := c.InternalReserveExclusive(wait); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal("reservation bypassed accepted writer", err)
			}
			if released.Load() {
				t.Fatal("input released while accepted writer still reads it")
			}
			serverDone := make(chan struct{})
			go func() {
				defer close(serverDone)
				stream := typedTestReadRequest(t, c, server)
				writeResponse(t, c, server, stream, typedTestRowsBody(nil))
			}()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			<-serverDone
			select {
			case <-inputDrained:
			case <-time.After(time.Second):
				t.Fatal("accepted writer did not drain input after transmission")
			}
		})

		t.Run("CloseStopsBlockedCallerStorage", func(t *testing.T) {
			c, server := typedTestConn(t, 4, nil)
			r := reserve(t, c)
			entered := make(chan struct{})
			go func() {
				stream := typedTestReadRequest(t, c, server)
				body := typedTestRowsBody([]byte("payload"))
				frame := typedTestResponse(t, 4, stream, body)
				server.Write(frame[:len(frame)-7])
				close(entered)
			}()
			response, err := r.InternalExchange(context.Background(), &model.AttemptRequest{Statement: "SELECT value", Consistency: cql.ConsistencyOne})
			if err != nil {
				t.Fatal(err)
			}
			if err = response.InternalInstallColumns(response.InternalColumns); err != nil {
				t.Fatal(err)
			}
			plan := codecTestMust(cql.StreamOneColumn(cql.StreamByteSlice).Compile(response.InternalColumns))
			dst := make([]byte, 0, 16)
			done := make(chan error)
			go func() { _, err := transport.InternalDecodeStreamRow(response, plan, &dst); done <- err }()
			<-entered
			if err = r.InternalClose(false); err != nil {
				t.Fatal(err)
			}
			if err = <-done; err == nil {
				t.Fatal("blocked decode succeeded")
			}
			snapshot := append([]byte(nil), dst[:cap(dst)]...)
			time.Sleep(time.Millisecond)
			if !bytes.Equal(snapshot, dst[:cap(dst)]) {
				t.Fatal("caller storage modified after close")
			}
		})

		t.Run("ClosedResponseDropsValidatedArena", func(t *testing.T) {
			c, server := typedTestConn(t, 5, nil)
			r := reserve(t, c)
			sent := make(chan struct{})
			go func() {
				defer close(sent)
				stream := typedTestReadRequest(t, c, server)
				writeResponse(t, c, server, stream, typedTestRowsBody(bytes.Repeat([]byte("value"), 30000)))
			}()
			response, err := r.InternalExchange(context.Background(), &model.AttemptRequest{Statement: "SELECT value", Consistency: cql.ConsistencyOne})
			if err != nil {
				t.Fatal(err)
			}
			if err = response.InternalInstallColumns(response.InternalColumns); err != nil {
				t.Fatal(err)
			}
			dst := make([]byte, 0, 150000)
			plan := codecTestMust(cql.StreamOneColumn(cql.StreamByteSlice).Compile(response.InternalColumns))
			if ok, err := transport.InternalDecodeStreamRow(response, plan, &dst); !ok || err != nil {
				t.Fatal(ok, err)
			}
			heldUnits := r.InternalUnits
			if heldUnits.InternalUnits.StorageBytes() <= 16 {
				t.Fatal("fixture allocated no transform arena")
			}
			<-sent
			if err = r.InternalClose(true); err != nil {
				t.Fatal(err)
			}
			if heldUnits.InternalData != nil || heldUnits.InternalUnits.StorageBytes() != 16 {
				t.Fatal("closed response retained transform arena")
			}
			response.InternalReleaseMetadata()
			if response.InternalBody != nil || response.InternalReader != nil || response.InternalBudget != nil || response.InternalColumns.Len() != 0 {
				t.Fatal("released response retained control/reader state")
			}
			if len(dst) != 150000 || dst[0] != 'v' {
				t.Fatal("caller-owned output invalidated on close")
			}
		})

		t.Run("ControlOverflowPoisonsAndReleases", func(t *testing.T) {
			for _, limit := range []int64{512, 1 << 20} {
				t.Run(fmt.Sprint(limit), func(t *testing.T) {
					c, server := typedTestConn(t, 4, nil)
					consumer := &InternalEventDebouncer{InternalTimer: time.NewTimer(time.Hour), InternalLogger: logging.Nop()}
					defer consumer.InternalTimer.Stop()
					consumer.InternalMu.Lock()
					c.InternalHooks = func() *Core {
						opaqueStorageValuexxx := new(Core)
						SessionData(opaqueStorageValuexxx).InternalCtx = c.InternalCtx
						SessionData(opaqueStorageValuexxx).InternalLogger = logging.Nop()
						SessionData(opaqueStorageValuexxx).InternalNodeEvents = consumer
						return opaqueStorageValuexxx
					}().NewConnectionHooks()
					go c.InternalServe(c.InternalCtx)
					ctx, cancel := context.WithTimeout(context.Background(), time.Second)
					defer cancel()
					r, err := c.InternalReserveExclusiveWithLimits(ctx, transport.StreamLimits{MaxMetadataBytes: limit})
					if err != nil {
						consumer.InternalMu.Unlock()
						t.Fatal(err)
					}
					serverDone := make(chan struct{})
					go func() {
						defer close(serverDone)
						typedTestReadRequest(t, c, server)
						for i := 0; i < 50; i++ {
							if _, err := server.Write(eventPacket(t, 4, "STATUS_CHANGE")); err != nil {
								return
							}
						}
					}()
					_, err = r.InternalExchange(context.Background(), &model.AttemptRequest{Statement: "SELECT value", Consistency: cql.ConsistencyOne})
					if err == nil || !c.Closed() {
						consumer.InternalMu.Unlock()
						t.Fatal("control overflow remained reusable", err)
					}
					consumer.InternalMu.Unlock()
					c.InternalWaitEventDispatch()
					<-serverDone
					if r.InternalMetadataBudget.Bytes() != 0 {
						t.Fatal("overflow leaked retained control charges", r.InternalMetadataBudget.Bytes())
					}
				})
			}
		})

		t.Run("HandoffFinishesPartialHeader", func(t *testing.T) {
			c, server := typedTestConn(t, 4, nil)
			go c.InternalServe(c.InternalCtx)
			packet := eventPacket(t, 4, "CLIENT_ROUTES_CHANGE")
			first := make(chan struct{})
			go func() { server.Write(packet[:1]); close(first) }()
			<-first
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			done := make(chan *transport.InternalExclusiveConn)
			failed := make(chan error, 1)
			go func() {
				r, err := c.InternalReserveExclusive(ctx)
				if err != nil {
					failed <- err
					return
				}
				done <- r
			}()
			select {
			case <-done:
				t.Fatal("handoff occurred mid-header")
			case err := <-failed:
				t.Fatal(err)
			case <-time.After(10 * time.Millisecond):
			}
			sent := make(chan struct{})
			go func() { server.Write(packet[1:]); close(sent) }()
			var r *transport.InternalExclusiveConn
			select {
			case r = <-done:
			case err := <-failed:
				t.Fatal(err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			<-sent
			r.InternalClose(true)
		})

		t.Run("HandoffWaitsForWholeV5Segment", func(t *testing.T) {
			c, server := typedTestConn(t, 5, nil)
			gate := &headerPause{entered: make(chan struct{}), release: make(chan struct{})}
			c.InternalFrameObserver = gate
			go c.InternalServe(c.InternalCtx)
			event := eventPacket(t, 5, "CLIENT_ROUTES_CHANGE")
			packet := codecTestMust(segment.EncodeSpans(typedTestChain(t, event, event), true, false))
			sent := make(chan struct{})
			go func() { server.Write(typedTestBytes(t, packet)); close(sent) }()
			<-gate.entered
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			done := make(chan *transport.InternalExclusiveConn)
			failed := make(chan error, 1)
			go func() {
				r, err := c.InternalReserveExclusive(ctx)
				if err != nil {
					failed <- err
					return
				}
				done <- r
			}()
			select {
			case <-done:
				t.Fatal("handoff occurred with unread validated segment frames")
			case err := <-failed:
				t.Fatal(err)
			case <-time.After(10 * time.Millisecond):
			}
			close(gate.release)
			var r *transport.InternalExclusiveConn
			select {
			case r = <-done:
			case err := <-failed:
				t.Fatal(err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			<-sent
			r.InternalClose(true)
		})

		t.Run("RawFirstRowBeforeRemainingResponse", func(t *testing.T) {
			c, server := typedTestConn(t, 4, nil)
			r := reserve(t, c)
			first, second := []byte("first"), []byte("second")
			body := typedTestRowsBody(first)
			binary.BigEndian.PutUint32(body[len(body)-len(first)-8:], 2)
			firstEnd := len(body)
			body = binary.BigEndian.AppendUint32(body, uint32(len(second)))
			body = append(body, second...)
			delivered := make(chan struct{})
			serverDone := make(chan struct{})
			go func() {
				defer close(serverDone)
				stream := typedTestReadRequest(t, c, server)
				frame := typedTestResponse(t, 4, stream, body)
				if _, err := server.Write(frame[:9+firstEnd]); err != nil {
					t.Error(err)
					return
				}
				<-delivered
				if _, err := server.Write(frame[9+firstEnd:]); err != nil {
					t.Error(err)
				}
			}()
			response, err := r.InternalExchange(context.Background(), &model.AttemptRequest{Statement: "SELECT value", Consistency: cql.ConsistencyOne})
			if err != nil {
				t.Fatal(err)
			}
			if err = response.InternalInstallColumns(response.InternalColumns); err != nil {
				t.Fatal(err)
			}
			plan := codecTestMust(cql.StreamOneColumn(cql.StreamByteSlice).Compile(response.InternalColumns))
			dst := make([]byte, 0, 32)
			if ok, err := transport.InternalDecodeStreamRow(response, plan, &dst); !ok || err != nil || string(dst) != "first" {
				t.Fatal(ok, err, string(dst))
			}
			close(delivered)
			if ok, err := transport.InternalDecodeStreamRow(response, plan, &dst); !ok || err != nil || string(dst) != "second" {
				t.Fatal(ok, err, string(dst))
			}
			<-serverDone
			r.InternalClose(true)
		})

		t.Run("StreamingModesAndSafeReuse", func(t *testing.T) {
			for _, mode := range []struct {
				version     byte
				compression protocol.Compressor
			}{{4, nil}, {5, nil}, {5, lz4.LZ4Compressor{}}} {
				t.Run(string(rune('0'+mode.version))+func() string {
					if mode.compression != nil {
						return "lz4"
					}
					return "raw"
				}(), func(t *testing.T) {
					c, server := typedTestConn(t, mode.version, mode.compression)
					r := reserve(t, c)
					payload := bytes.Repeat([]byte("segmented-value"), 20000)
					sent := make(chan struct{})
					go func() {
						defer close(sent)
						stream := typedTestReadRequest(t, c, server)
						writeResponse(t, c, server, stream, typedTestRowsBody(payload))
					}()
					response, err := r.InternalExchange(context.Background(), &model.AttemptRequest{Statement: "SELECT value FROM ks.tbl", Consistency: cql.ConsistencyOne})
					if err != nil {
						t.Fatal(err)
					}
					if err = response.InternalInstallColumns(response.InternalColumns); err != nil {
						t.Fatal(err)
					}
					plan := codecTestMust(cql.StreamOneColumn(cql.StreamByteSlice).Compile(response.InternalColumns))
					dst := make([]byte, 0, len(payload))
					backing := &dst[:cap(dst)][0]
					ok, err := transport.InternalDecodeStreamRow(response, plan, &dst)
					if err != nil || !ok || !bytes.Equal(dst, payload) || &dst[0] != backing {
						t.Fatal("stream decode", ok, err)
					}
					if ok, err = transport.InternalDecodeStreamRow(response, plan, &dst); err != nil || ok {
						t.Fatal("exhaustion", ok, err)
					}
					<-sent
					response.InternalReleaseMetadata()
					if err = r.InternalClose(true); err != nil {
						t.Fatal(err)
					}
					// A delayed old cursor close cannot affect a reused shared connection.
					r.InternalClose(false)
					if c.Closed() {
						t.Fatal("released cursor closed reused connection")
					}
					go func() {
						stream := typedTestReadRequest(t, c, server)
						writeResponse(t, c, server, stream, typedTestRowsBody([]byte("shared")))
					}()
					page, err := c.InternalExecuteTyped(context.Background(), &model.AttemptRequest{Statement: "SELECT value", Consistency: cql.ConsistencyOne})
					if err != nil {
						t.Fatal(err)
					}
					page.Owner.Release()
				})
			}
		})

		t.Run("TLSStreaming", func(t *testing.T) {
			for _, mode := range []struct {
				version    byte
				compressor protocol.Compressor
			}{{4, nil}, {5, nil}, {5, lz4.LZ4Compressor{}}} {
				version := mode.version
				t.Run(fmt.Sprintf("%d-%v", version, mode.compressor), func(t *testing.T) {
					c, rawServer := typedTestConn(t, version, mode.compressor)
					defer rawServer.Close()
					rawClient := c.InternalR.(*transport.InternalConnReader).InternalConn
					cert, clientConfig := testTLS(t)
					client := tls.Client(rawClient, clientConfig)
					server := tls.Server(rawServer, &tls.Config{Certificates: []tls.Certificate{cert}})
					done := make(chan error, 1)
					go func() { done <- server.Handshake() }()
					if err := client.Handshake(); err != nil {
						t.Fatal(err)
					}
					if err := <-done; err != nil {
						t.Fatal(err)
					}
					c.InternalR.(*transport.InternalConnReader).InternalConn = client
					c.InternalW = &transport.InternalDeadlineContextWriter{InternalW: client, InternalSemaphore: make(chan struct{}, 1), InternalQuit: make(chan struct{})}
					r := reserve(t, c)
					payload := bytes.Repeat([]byte("tls-final-storage"), 30000)
					go func() {
						stream := typedTestReadRequest(t, c, server)
						writeResponse(t, c, server, stream, typedTestRowsBody(payload))
					}()
					response, err := r.InternalExchange(context.Background(), &model.AttemptRequest{Statement: "SELECT value", Consistency: cql.ConsistencyOne})
					if err != nil {
						t.Fatal(err)
					}
					if err = response.InternalInstallColumns(response.InternalColumns); err != nil {
						t.Fatal(err)
					}
					plan := codecTestMust(cql.StreamOneColumn(cql.StreamByteSlice).Compile(response.InternalColumns))
					dst := make([]byte, 0, len(payload))
					if ok, err := transport.InternalDecodeStreamRow(response, plan, &dst); !ok || err != nil || !bytes.Equal(dst, payload) {
						t.Fatal("TLS stream", ok, err)
					}
					if err = r.InternalClose(true); err != nil {
						t.Fatal(err)
					}
				})
			}
		})

		t.Run("V5TrailingControlReuse", func(t *testing.T) {
			for _, bad := range []bool{false, true} {
				t.Run(fmt.Sprint(bad), func(t *testing.T) {
					c, server := typedTestConn(t, 5, nil)
					c.InternalHooks = func() *Core {
						opaqueStorageValuexx := new(Core)
						SessionData(opaqueStorageValuexx).InternalCtx = c.InternalCtx
						SessionData(opaqueStorageValuexx).InternalLogger = logging.Nop()
						return opaqueStorageValuexx
					}().NewConnectionHooks()
					r := reserve(t, c)
					go func() {
						stream := typedTestReadRequest(t, c, server)
						result := typedTestResponse(t, 5, stream, typedTestRowsBody([]byte("one")))
						control := eventPacket(t, 5, "CLIENT_ROUTES_CHANGE")
						if bad {
							control = control[:len(control)-1]
						}
						packet := codecTestMust(segment.EncodeSpans(typedTestChain(t, result, control), true, false))
						server.Write(typedTestBytes(t, packet))
					}()
					response, err := r.InternalExchange(context.Background(), &model.AttemptRequest{Statement: "SELECT value", Consistency: cql.ConsistencyOne})
					if err != nil {
						t.Fatal(err)
					}
					if err = response.InternalInstallColumns(response.InternalColumns); err != nil {
						t.Fatal(err)
					}
					dst := make([]byte, 0, 8)
					plan := codecTestMust(cql.StreamOneColumn(cql.StreamByteSlice).Compile(response.InternalColumns))
					if ok, err := transport.InternalDecodeStreamRow(response, plan, &dst); !ok || err != nil {
						t.Fatal(ok, err)
					}
					err = r.InternalClose(true)
					if bad {
						if err == nil || !c.Closed() {
							t.Fatal("bad trailing control reused connection", err)
						}
					} else {
						if err != nil || c.Closed() {
							t.Fatal("valid trailing control prevented reuse", err)
						}
					}
				})
			}
		})

		t.Run("WaitsForOrphanAndAcquisitionCancellation", func(t *testing.T) {
			c, server := typedTestConn(t, 4, nil)
			go c.InternalServe(c.InternalCtx)
			requestCtx, cancel := context.WithCancel(context.Background())
			requested := make(chan struct{})
			allowLate := make(chan struct{})
			go func() {
				stream := typedTestReadRequest(t, c, server)
				close(requested)
				<-allowLate
				writeResponse(t, c, server, stream, typedTestRowsBody(nil))
			}()
			done := make(chan error)
			go func() {
				_, err := c.InternalExecuteTyped(requestCtx, &model.AttemptRequest{Statement: "SELECT value", Consistency: cql.ConsistencyOne})
				done <- err
			}()
			<-requested
			cancel()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			ctx, stop := context.WithTimeout(context.Background(), 20*time.Millisecond)
			defer stop()
			if _, err := c.InternalReserveExclusive(ctx); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal("orphan acquisition", err)
			}
			if c.InternalExclusive() {
				t.Fatal("canceled acquisition retained admission gate")
			}
			close(allowLate)
			deadline := time.After(time.Second)
			for c.InternalStreams.InUse() != 0 {
				select {
				case <-deadline:
					t.Fatal("late orphan not released")
				default:
					time.Sleep(time.Millisecond)
				}
			}
			ctx2, cancel2 := context.WithTimeout(context.Background(), time.Second)
			defer cancel2()
			r, err := c.InternalReserveExclusive(ctx2)
			if err != nil {
				t.Fatal(err)
			}
			r.InternalClose(true)
		})
	})

	t.Run("OrphanBudget", func(t *testing.T) {
		for _, capacity := range []int{1, 2, 65} {
			c, server := typedTestConn(t, 4, nil)
			cfg := settings.DefaultConfig("localhost")
			cfg.Pool.MaxOrphanedStreams = 1024
			c.InternalCfg = &transport.ConnConfig{TypedConfig: cfg.ConnectivityPointer()}
			c.InternalStreams = streams.NewLimited(capacity)
			go c.InternalServe(c.InternalCtx)
			received := make(chan struct{})
			go func() {
				for i := 0; i < capacity; i++ {
					typedTestReadRequest(t, c, server)
					received <- struct{}{}
				}
			}()
			for i := 0; i < capacity; i++ {
				ctx, cancel := context.WithCancel(context.Background())
				done := make(chan error)
				go func() {
					_, err := c.InternalExecuteTyped(ctx, &model.AttemptRequest{Statement: "SELECT", Consistency: cql.ConsistencyOne})
					done <- err
				}()
				select {
				case <-received:
				case err := <-done:
					t.Fatalf("capacity %d request %d ended before write: %v", capacity, i, err)
				case <-time.After(time.Second):
					t.Fatal("request not written")
				}
				cancel()
				<-done
			}

			if !c.Closed() {
				t.Fatal("effective orphan budget failed to poison", capacity)
			}
		}
	})

	t.Run("Page", func(t *testing.T) {
		t.Run("CancellationGenerationIsolated", func(t *testing.T) {
			c, server := typedTestConn(t, 4, nil)
			r := reserve(t, c)
			serverDone := make(chan struct{})
			go func() {
				defer close(serverDone)
				for i := 0; i < 3; i++ {
					stream := typedTestReadRequest(t, c, server)
					writeResponse(t, c, server, stream, typedTestRowsBody([]byte("value")))
				}
			}()
			pageCtx, cancelPage := context.WithCancel(r.InternalCtx)
			first, err := r.InternalExchange(pageCtx, &model.AttemptRequest{Statement: "SELECT value", Consistency: cql.ConsistencyOne})
			if err != nil {
				t.Fatal(err)
			}
			oldGeneration := r.InternalIoGeneration
			if err = first.InternalInstallColumns(first.InternalColumns); err != nil {
				t.Fatal(err)
			}
			plan := codecTestMust(cql.StreamOneColumn(cql.StreamByteSlice).Compile(first.InternalColumns))
			dst := make([]byte, 0, 16)
			if ok, err := transport.InternalDecodeStreamRow(first, plan, &dst); !ok || err != nil {
				t.Fatal(ok, err)
			}
			first.InternalReleaseMetadata()
			cancelPage()
			secondCtx, cancelSecond := context.WithCancel(r.InternalCtx)
			defer cancelSecond()
			second, err := r.InternalExchange(secondCtx, &model.AttemptRequest{Statement: "SELECT value", Consistency: cql.ConsistencyOne})
			if err != nil {
				t.Fatal("old page context canceled new page", err)
			}
			r.InternalCancelIOGeneration(oldGeneration, context.Canceled)
			if c.Closed() || r.InternalClosing.Load() {
				t.Fatal("delayed old page cancellation reached new page")
			}
			if err = second.InternalInstallColumns(second.InternalColumns); err != nil {
				t.Fatal(err)
			}
			if ok, err := transport.InternalDecodeStreamRow(second, plan, &dst); !ok || err != nil {
				t.Fatal(ok, err)
			}
			second.InternalReleaseMetadata()
			if err = r.InternalClose(true); err != nil {
				t.Fatal(err)
			}
			r.InternalCancelIOGeneration(oldGeneration, context.Canceled)
			page, err := c.InternalExecuteTyped(context.Background(), &model.AttemptRequest{Statement: "SELECT value", Consistency: cql.ConsistencyOne})
			if err != nil {
				t.Fatal("delayed callback reached shared reuse", err)
			}
			page.Owner.Release()
			<-serverDone
		})

		t.Run("ContextCancellationWinsAndJoinsRead", func(t *testing.T) {
			c, server := typedTestConn(t, 4, nil)
			r := reserve(t, c)
			prefixWritten := make(chan struct{})
			serverDone := make(chan struct{})
			go func() {
				defer close(serverDone)
				stream := typedTestReadRequest(t, c, server)
				body := typedTestRowsBody([]byte("blocked"))
				frame := typedTestResponse(t, 4, stream, body)
				server.Write(frame[:len(frame)-7])
				close(prefixWritten)
				var b [1]byte
				server.Read(b[:])
			}()
			pageCtx, cancelPage := context.WithCancel(r.InternalCtx)
			response, err := r.InternalExchange(pageCtx, &model.AttemptRequest{Statement: "SELECT value", Consistency: cql.ConsistencyOne})
			if err != nil {
				t.Fatal(err)
			}
			if err = response.InternalInstallColumns(response.InternalColumns); err != nil {
				t.Fatal(err)
			}
			plan := codecTestMust(cql.StreamOneColumn(cql.StreamByteSlice).Compile(response.InternalColumns))
			dst := make([]byte, 0, 16)
			done := make(chan error, 1)
			go func() { _, err := transport.InternalDecodeStreamRow(response, plan, &dst); done <- err }()
			<-prefixWritten
			cancelPage()
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatal("winning cancellation erased", err)
				}
			case <-time.After(time.Second):
				t.Fatal("page cancellation failed to interrupt read")
			}
			if err = r.InternalClose(false); err != nil {
				t.Fatal(err)
			}
			<-serverDone
			if !c.Closed() {
				t.Fatal("canceled page returned to shared pool")
			}
		})
	})

	t.Run("SocketControls", func(t *testing.T) {
		listener := codecTestMust(net.Listen("tcp", "127.0.0.1:0"))
		defer listener.Close()
		peer := make(chan net.Conn, 1)
		go func() {
			c, err := listener.Accept()
			if err == nil {
				peer <- c
			}
		}()
		raw := codecTestMust(net.Dial("tcp", listener.Addr().String()))
		defer raw.Close()
		server := <-peer
		defer server.Close()
		tcp := raw.(*net.TCPConn)
		config := settings.DefaultConfig("localhost")
		opaque := &opaqueTCP{Conn: tcp}
		if err := applyV2SocketOptions(opaque, config, "tcp"); err != nil {
			t.Fatal("the default NODELAY failed on a TCP wrapper without controls", err)
		}
		// NODELAY chosen at its default stays best-effort; Nagle chosen on
		// is required.
		chosen := config
		chosen.ChosenSocketOptions = settings.SocketNoDelay
		if err := applyV2SocketOptions(opaque, chosen, "tcp"); err != nil {
			t.Fatal("NODELAY chosen at its default failed on a TCP wrapper without controls", err)
		}
		chosen.NoDelay = false
		err := applyV2SocketOptions(opaque, chosen, "tcp")
		if _, ok := errors.AsType[*settings.UnsupportedSettingError](err); !ok {
			t.Fatal("TCP wrapper silently ignored Nagle chosen on", err)
		}
		forwarding := &forwardingTCP{TCPConn: tcp}
		for _, value := range []bool{true, false} {
			config.NoDelay = value
			if err := applyV2SocketOptions(forwarding, config, "tcp"); err != nil {
				t.Fatal(err)
			}
		}
		if len(forwarding.noDelay) != 2 || !forwarding.noDelay[0] || forwarding.noDelay[1] || len(forwarding.keepalive) != 2 || forwarding.keepalive[0] || forwarding.keepalive[1] {
			t.Fatal("wrapped socket controls not applied", forwarding.noDelay, forwarding.keepalive)
		}
	})

	t.Run("Startup", func(t *testing.T) {
		for _, compressor := range []protocol.Compressor{wirecompress.SnappyCompressor{}, lz4.LZ4Compressor{}} {
			t.Run(compressor.Name(), func(t *testing.T) {
				client, server := net.Pipe()
				defer server.Close()
				config := settings.DefaultConfig("localhost")
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				session := func() *Core {
					opaqueStorageValuexxxxxxx := new(Core)
					SessionData(opaqueStorageValuexxxxxxx).InternalCtx = ctx
					SessionData(opaqueStorageValuexxxxxxx).InternalLogger = logging.Nop()
					return opaqueStorageValuexxxxxxx
				}()
				host := func() *endpoint.HostInfo {
					opaqueStorageValuexxxxxxxx := new(endpoint.HostInfo)
					implEndpoint.HostInfoData(opaqueStorageValuexxxxxxxx).InternalConnectAddress = net.ParseIP("127.0.0.1")
					implEndpoint.HostInfoData(opaqueStorageValuexxxxxxxx).InternalPort = 9042
					return opaqueStorageValuexxxxxxxx
				}()
				done := make(chan error, 1)
				go func() {
					var header [9]byte
					if _, err := io.ReadFull(server, header[:]); err != nil {
						done <- err
						return
					}
					if header[4] != byte(frm.OpOptions) {
						done <- fmt.Errorf("expected OPTIONS")
						return
					}
					if _, err := io.CopyN(io.Discard, server, int64(binary.BigEndian.Uint32(header[5:]))); err != nil {
						done <- err
						return
					}
					response := []byte{0x84, 0, header[2], header[3], byte(frm.OpSupported), 0, 0, 0, 2, 0, 0}
					if _, err := server.Write(response); err != nil {
						done <- err
						return
					}
					var next [1]byte
					n, err := server.Read(next[:])
					if n != 0 || err == nil {
						done <- fmt.Errorf("unsupported compressor sent STARTUP/query fallback")
						return
					}
					done <- nil
				}()
				cfg := &transport.ConnConfig{TypedConfig: config.ConnectivityPointer(), ProtoVersion: 4, CQLVersion: "3.0.0", ConnectTimeout: time.Second, HostDialer: fixedHostDialer{client}, Compressor: compressor, Logger: logging.Nop()}
				conn, err := sessionDialWithoutObserver(session, ctx, host, cfg, transport.InternalConnErrorHandlerFn(func(*transport.Conn, error, bool) {}), 0, 0)
				if _, ok := errors.AsType[*settings.UnsupportedSettingError](err); conn != nil || !ok {
					t.Fatal("requested compression silently downgraded", err)
				}
				if err := <-done; err != nil {
					t.Fatal(err)
				}
			})
		}
		config := settings.DefaultConfig("localhost")
		config.Protocol = 5
		config.Compression = settings.CompressionSnappy
		err := config.Validate()
		if _, ok := errors.AsType[*settings.UnsupportedSettingError](err); !ok {
			t.Fatal("known protocol/compressor incompatibility not explicit", err)
		}
	})

	t.Run("TLSCoalescing", func(t *testing.T) {
		for _, partial := range []bool{false, true} {
			t.Run(fmt.Sprint(partial), func(t *testing.T) {
				c, unused := typedTestConn(t, 4, nil)
				unused.Close()
				c.InternalKeepOnCancel() // the connection is reused below
				c.InternalCancel()
				client, server, _, cleanup := benchTLS(t)
				defer cleanup()
				ctx, cancel := context.WithCancel(context.Background())
				c.InternalCtx, c.InternalCancel = ctx, cancel
				c.InternalClosed = false
				c.InternalR = &transport.InternalConnReader{InternalConn: client}
				payload := bytes.Repeat([]byte("original-borrowed"), 10000)
				values := typedTestChain(t, binary.BigEndian.AppendUint32(nil, uint32(len(payload))), payload)
				recorder := &tlsCoalescedRecorder{conn: client, payload: payload, remaining: len(payload) / 2, partial: partial, entered: make(chan struct{})}
				c.InternalW = transport.InternalNewWriteCoalescer(recorder, 0, 100*time.Microsecond, c.InternalCtx.Done())
				go c.InternalServe(c.InternalCtx)
				serverDone := make(chan error, 1)
				go func() {
					if partial {
						_, err := io.Copy(io.Discard, server)
						serverDone <- err
						return
					}
					stream := typedTestReadRequest(t, c, server)
					response := typedTestResponse(t, 4, stream, binary.BigEndian.AppendUint32(nil, 1))
					_, err := server.Write(response)
					serverDone <- err
				}()
				var released atomic.Bool
				owner := wire.NewLease(values, func() { released.Store(true) })
				result := make(chan error, 1)
				go func() {
					page, err := c.InternalExecuteTyped(context.Background(), &model.AttemptRequest{Statement: "INSERT INTO ks.tbl(value) VALUES(?)", Values: values, ValueCount: 1, Consistency: cql.ConsistencyOne, Lease: owner})
					if page != nil {
						page.Owner.Release()
					}
					result <- err
				}()
				<-recorder.entered
				owner.Release()
				err := <-result
				if partial {
					if err == nil || cqlerr.ExecutionStatusOf(err) != cqlerr.MaybeExecuted || !c.Closed() {
						t.Fatal("partial TLS write not poisoned", err)
					}
				} else if err != nil || recorder.borrowed != len(payload) {
					t.Fatal("ordered TLS spans", err, recorder.borrowed)
				}
				if !released.Load() {
					t.Fatal("accepted TLS writer input did not drain")
				}
				if err := <-serverDone; err != nil {
					t.Fatal("TLS peer", err)
				}
			})
		}
	})
}
