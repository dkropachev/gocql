// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/link"
	"github.com/scylladb/gocql/v2/internal/transport"
)

func TestPreparedStream(t *testing.T) {
	t.Run("UnpreparedStatementBindMarkers", func(t *testing.T) {
		s, conns, peers := runtimeTestSession(t, 1)
		session := InternalWrapSession(s)
		statement := StreamStatement[int32, []byte]{
			CQL:    "SELECT value FROM ks.tbl WHERE k = ?",
			Params: cql.OneParam(cql.Int32Codec),
			Rows:   cql.StreamOneColumn(cql.StreamByteSlice),
		}
		if _, err := unpreparedStreamQuery(session.Core(), statement, StreamOptions{}); err == nil {
			t.Fatal("missing bind metadata accepted")
		}
		statement.BindMarkers = cql.NewColumns(cql.ColumnSpec{Name: "k", Type: cql.IntType})
		q := codecTestMust(unpreparedStreamQuery(session.Core(), statement, StreamOptions{}))
		defer q.Close()
		served := make(chan struct{})
		go func() {
			defer close(served)
			stream := typedTestReadRequest(t, conns[0], peers[0])
			if _, err := peers[0].Write(typedTestResponse(t, 4, stream, runtimeRowsBody(nil, "value"))); err != nil {
				t.Error(err)
			}
		}()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		cursor := codecTestMust(q.Run(ctx, int32(7)))
		defer cursor.Close()
		dst := make([]byte, 0, 8)
		if !cursor.NextInto(&dst) || string(dst) != "value" || cursor.NextInto(&dst) || cursor.Err() != nil {
			t.Fatalf("unprepared stream: row %q, error %v", dst, cursor.Err())
		}
		<-served
	})

	t.Run("ConditionalMetadataDeferred", func(t *testing.T) {
		for _, incremental := range []bool{false, true} {
			t.Run(fmt.Sprintf("incremental=%t", incremental), func(t *testing.T) {
				s, _, peer := rowStreamSession(t, 4, nil)
				defer peer.Close()
				defer s.Close()
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				served := make(chan error, 1)
				go func() {
					op, stream, _, err := readRequest(peer)
					if err == nil && op != 9 {
						err = fmt.Errorf("expected PREPARE, got %d", op)
					}
					if err == nil {
						_, err = peer.Write(typedTestResponse(t, 4, stream, preparedBody([]byte("conditional"), cql.NewColumns(), cql.NewColumns())))
					}
					if err == nil {
						op, stream, _, err = readRequest(peer)
					}
					if err == nil && op != 10 {
						err = fmt.Errorf("expected EXECUTE, got %d", op)
					}
					if err == nil {
						_, err = peer.Write(typedTestResponse(t, 4, stream, runtimeRowsBody(nil, "result")))
					}
					served <- err
				}()
				decoder := new(countStreamDecoder)
				p, err := PrepareStream(ctx, s, StreamStatement[cql.EmptyParams, []byte]{CQL: "UPDATE ks.tbl SET value='x' WHERE k=1 IF EXISTS", Kind: cql.ConditionalStatement, Rows: decoder}, PrepareOptions{})
				if err != nil {
					t.Fatal(err)
				}
				if decoder.compiles.Load() != 0 {
					t.Fatal("missing conditional metadata compiled eagerly")
				}
				q, err := p.Query(StreamOptions{Incremental: incremental})
				if err != nil {
					t.Fatal(err)
				}
				defer q.Close()
				rows, err := q.Run(ctx, cql.NoParams)
				if err != nil {
					t.Fatal(err)
				}
				dst := make([]byte, 0, 8)
				if !rows.NextInto(&dst) || string(dst) != "result" {
					t.Fatalf("conditional result %q: %v", dst, rows.Err())
				}
				if err := rows.Close(); err != nil {
					t.Fatal(err)
				}
				if err := <-served; err != nil {
					t.Fatal(err)
				}
				if decoder.compiles.Load() != 1 {
					t.Fatalf("conditional actual metadata compiled %d times", decoder.compiles.Load())
				}
			})
		}
	})

	t.Run("IncrementalReusesInitialPlan", func(t *testing.T) {
		s, _, peer := rowStreamSession(t, 4, nil)
		defer peer.Close()
		defer s.Close()
		requests := make(chan oneShotRequest, 1)
		oneShotServer(t, peer, requests)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		decoder := new(countStreamDecoder)
		p, err := PrepareStream(ctx, s, StreamStatement[int32, []byte]{CQL: oneShotStatement().CQL, Params: cql.OneParam(cql.Int32Codec), Rows: decoder}, PrepareOptions{})
		if err != nil {
			t.Fatal(err)
		}
		q, err := p.Query(StreamOptions{Incremental: true})
		if err != nil {
			t.Fatal(err)
		}
		defer q.Close()
		for range 2 {
			go func() {
				r := <-requests
				_, _ = peer.Write(typedTestResponse(t, 4, r.stream, runtimeRowsBody(nil, "value")))
			}()
			rows, err := q.Run(ctx, 1)
			if err != nil {
				t.Fatal(err)
			}
			dst := make([]byte, 0, 8)
			if !rows.NextInto(&dst) || string(dst) != "value" {
				t.Fatalf("stream result %q: %v", dst, rows.Err())
			}
			if err := rows.Close(); err != nil {
				t.Fatal(err)
			}
		}
		if decoder.compiles.Load() != 1 {
			t.Fatalf("initial plan compiled %d times", decoder.compiles.Load())
		}
	})
	t.Run("EagerMetadataValidation", func(t *testing.T) {
		s, _, peers := runtimeTestSession(t, 1)
		defer peers[0].Close()
		requests := make(chan oneShotRequest, 1)
		oneShotServer(t, peers[0], requests)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		statement := StreamStatement[int32, int32]{CQL: oneShotStatement().CQL, Params: cql.OneParam(cql.Int32Codec), Rows: cql.StreamOneColumn(cql.StreamInt32)}
		if _, err := PrepareStream(ctx, s, statement, PrepareOptions{}); err == nil {
			t.Fatal("blob metadata accepted by integer stream decoder")
		}
		select {
		case <-requests:
			t.Fatal("invalid metadata submitted an execution")
		default:
		}
	})

	t.Run("SharesInitialPlanBetweenWorkers", func(t *testing.T) {
		s := loopbackTestSession(t, "pone")
		defer s.Close()
		decoder := new(countStreamDecoder)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		p, err := PrepareStream(ctx, s, StreamStatement[int32, []byte]{CQL: oneShotStatement().CQL, Params: cql.OneParam(cql.Int32Codec), Rows: decoder}, PrepareOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if decoder.compiles.Load() != 1 || p.BindMarkers().Len() != 1 || p.Columns().Len() != 1 {
			t.Fatal("preparation did not validate and expose metadata")
		}
		var workers sync.WaitGroup
		failures := make(chan error, 4)
		for worker := range 4 {
			workers.Go(func() {
				q, err := p.Query(StreamOptions{})
				if err != nil {
					failures <- err
					return
				}
				defer q.Close()
				dst := make([]byte, 0, len(loopbackValue))
				for range 3 {
					rows, err := q.Run(ctx, int32(worker))
					if err != nil {
						failures <- err
						return
					}
					if !rows.NextInto(&dst) || string(dst) != loopbackValue {
						failures <- fmt.Errorf("unexpected stream value %q: %v", dst, rows.Err())
						rows.Close()
						return
					}
					if rows.NextInto(&dst) || rows.Err() != nil {
						failures <- fmt.Errorf("unexpected stream termination: %v", rows.Err())
						rows.Close()
						return
					}
					if err := rows.Close(); err != nil {
						failures <- err
						return
					}
				}
			})
		}
		workers.Wait()
		close(failures)
		for err := range failures {
			t.Error(err)
		}
		if got := decoder.compiles.Load(); got != 1 {
			t.Fatalf("unchanged metadata compiled %d times", got)
		}
	})

	t.Run("AcceptsLimits", func(t *testing.T) {
		s := loopbackTestSession(t, "pone")
		defer s.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		p, err := PrepareStream(ctx, s, StreamStatement[int32, []byte]{CQL: oneShotStatement().CQL, Params: cql.OneParam(cql.Int32Codec), Rows: new(countStreamDecoder)}, PrepareOptions{})
		if err != nil {
			t.Fatal(err)
		}
		for name, limits := range map[string]transport.StreamLimits{
			"MaxMetadataBytes":  {MaxMetadataBytes: 1024},
			"ReadAheadBytes":    {ReadAheadBytes: 1024},
			"MaxTransformBytes": {MaxTransformBytes: 1024},
		} {
			q, err := p.Query(StreamOptions{Limits: limits, Incremental: true})
			if err != nil {
				t.Errorf("incremental stream with %s = %v", name, err)
				continue
			}
			q.Close()
		}
		// DiscardBytes also bounds a buffered stream's skipping.
		q, err := p.Query(StreamOptions{Limits: transport.StreamLimits{DiscardBytes: 1024}})
		if err != nil {
			t.Fatalf("buffered stream with DiscardBytes = %v", err)
		}
		q.Close()
	})

	// A view's worker uses the view's compiled defaults as they are, not
	// a recompiled copy of their values.
	t.Run("DefaultsQueryKeepsCompiledOptions", func(t *testing.T) {
		s := loopbackTestSession(t, "pone")
		defer s.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		p, err := PrepareStream(ctx, s, StreamStatement[int32, []byte]{CQL: oneShotStatement().CQL, Params: cql.OneParam(cql.Int32Codec), Rows: new(countStreamDecoder)}, PrepareOptions{})
		if err != nil {
			t.Fatal(err)
		}
		compiled, err := NewCompiledOptions(s, Options{PageSize: cql.Some(3)})
		if err != nil {
			t.Fatal(err)
		}
		q, err := p.With(compiled).DefaultsQuery(StreamOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer q.Close()
		if q.query.options.p != compiled.p {
			t.Fatal("the worker recompiled the view's defaults")
		}
		prefetch, err := NewCompiledOptions(s, Options{Prefetch: cql.Some(1)})
		if err != nil {
			t.Fatal(err)
		}
		// A stream ignores a prefetch: it never prefetches.
		pq, err := p.With(prefetch).DefaultsQuery(StreamOptions{})
		if err != nil {
			t.Fatalf("a stream view with prefetch: %v", err)
		}
		pq.Close()
	})

	t.Run("RevalidatesChangedMetadata", func(t *testing.T) {
		s, _, peers := runtimeTestSession(t, 1)
		defer peers[0].Close()
		requests := make(chan oneShotRequest, 2)
		oneShotServer(t, peers[0], requests)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		decoder := new(countStreamDecoder)
		p, err := PrepareStream(ctx, s, StreamStatement[int32, []byte]{CQL: oneShotStatement().CQL, Params: cql.OneParam(cql.Int32Codec), Rows: decoder}, PrepareOptions{})
		if err != nil {
			t.Fatal(err)
		}
		q, err := p.Query(StreamOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer q.Close()
		// The response supplies a column with another name. The one-column
		// decoder accepts its type, but must compile the changed metadata.
		body := runtimeRowsBody(nil, "changed")
		for i := 0; i+5 <= len(body); i++ {
			if string(body[i:i+5]) == "value" {
				copy(body[i:i+5], "other")
				break
			}
		}
		go func() { r := <-requests; _, _ = peers[0].Write(typedTestResponse(t, 4, r.stream, body)) }()
		rows, err := q.Run(ctx, 1)
		if err != nil {
			t.Fatal(err)
		}
		dst := make([]byte, 0, 16)
		if !rows.NextInto(&dst) || string(dst) != "changed" {
			t.Fatalf("changed metadata result %q: %v", dst, rows.Err())
		}
		if err := rows.Close(); err != nil {
			t.Fatal(err)
		}
		if decoder.compiles.Load() != 2 {
			t.Fatal("actual metadata did not recompile stream plan")
		}
		// An incompatible actual type is rejected before any destination access.
		invalid := runtimeRowsBody(nil, "1234")
		typeAt := bytes.Index(invalid, []byte("value")) + len("value")
		binary.BigEndian.PutUint16(invalid[typeAt:], uint16(cql.KindInt))
		go func() { r := <-requests; _, _ = peers[0].Write(typedTestResponse(t, 4, r.stream, invalid)) }()
		dst = append(dst[:0], "untouched"...)
		if rows, err := q.Run(ctx, 1); err == nil || rows != nil {
			t.Fatalf("incompatible actual metadata accepted: %v", err)
		}
		if string(dst) != "untouched" || decoder.compiles.Load() != 3 {
			t.Fatal("incompatible metadata bypassed validation or touched output")
		}
		q.Close()
		if err := q.Wait(ctx); err != nil {
			t.Fatal(err)
		}
		if q.query.state.runtime.inflight.Load() != 0 {
			t.Fatal("metadata failure left inflight execution")
		}
	})

	t.Run("RejectsNilCompiledPlan", func(t *testing.T) {
		s, _, peers := runtimeTestSession(t, 1)
		defer peers[0].Close()
		requests := make(chan oneShotRequest, 1)
		oneShotServer(t, peers[0], requests)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := PrepareStream(ctx, s, StreamStatement[int32, []byte]{CQL: oneShotStatement().CQL, Params: cql.OneParam(cql.Int32Codec), Rows: nilPreparedStreamPlan{}}, PrepareOptions{})
		if err == nil {
			t.Fatal("nil streaming plan accepted")
		}
	})

	t.Run("RejectsNilDecoderAndHandle", func(t *testing.T) {
		if _, err := PrepareStream(context.Background(), nil, StreamStatement[cql.EmptyParams, []byte]{CQL: "SELECT value FROM ks.tbl"}, PrepareOptions{}); err == nil {
			t.Fatal("nil decoder accepted")
		}
		var p *PreparedStream[int32, []byte]
		if _, err := p.Query(StreamOptions{}); err == nil {
			t.Fatal("nil prepared stream accepted")
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		s, _ := attachmentSession()
		_, err := PrepareStream(ctx, s, StreamStatement[int32, []byte]{CQL: "SELECT value FROM ks.tbl", Params: cql.OneParam(cql.Int32Codec), Rows: cql.StreamOneColumn(cql.StreamByteSlice)}, PrepareOptions{})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled preparation: %v", err)
		}
	})
}

type nilPreparedStreamPlan struct{}

func (nilPreparedStreamPlan) Compile(cql.Columns) (cql.CompiledStreamRow[[]byte], error) {
	return nil, nil
}

func (nilPreparedStreamPlan) Reset(*[]byte) {}

// TestPublicStreamStatementLayout checks that publicStreamStatement mirrors
// cql.StreamStatement.
func TestPublicStreamStatementLayout(t *testing.T) {
	if err := link.CheckLayout[cql.StreamStatement[cql.EmptyParams, []byte], publicStreamStatement[cql.EmptyParams, []byte]](); err != nil {
		t.Fatal(err)
	}
	if err := link.CheckLayout[cql.StreamStatement[[]int64, map[string]any], publicStreamStatement[[]int64, map[string]any]](); err != nil {
		t.Fatal(err)
	}
}

// TestStreamSelectBuilt checks that a streaming statement cql.StreamSelect
// built is rejected by PrepareStream, before anything is sent, when it is a
// write, a counter or conditional one included, while the same text built by
// cql.NewStreamStatement is not marked and keeps Idempotent false.
func TestStreamSelectBuilt(t *testing.T) {
	read := cql.StreamSelect("SELECT value FROM ks.tbl WHERE k = ?", cql.OneParam(cql.Int32Codec), cql.StreamOneColumn(cql.StreamByteSlice)).WithIdempotent(true)
	if s := FromPublicStream(&read); !s.SelectBuilt || !s.Idempotent || s.CQL != read.CQL || s.Params == nil || s.Rows == nil {
		t.Fatalf("FromPublicStream(StreamSelect) = %+v", s)
	}
	internal := FromPublicStream(&read)
	if back := ToPublicStream(&internal); !FromPublicStream(&back).SelectBuilt || back.CQL != read.CQL || !back.Idempotent || back.Rows == nil {
		t.Fatalf("ToPublicStream(FromPublicStream(StreamSelect)) = %+v", back)
	}
	plain := cql.NewStreamStatement("UPDATE ks.c SET n = n + 1 WHERE k = ?", cql.OneParam(cql.Int32Codec), cql.StreamOneColumn(cql.StreamByteSlice))
	if s := FromPublicStream(&plain); s.SelectBuilt || s.Idempotent {
		t.Fatalf("FromPublicStream(NewStreamStatement) = %+v", s)
	}
	for name, text := range map[string]string{
		"Counter":     "UPDATE ks.c SET n = n + 1 WHERE k = ?",
		"Conditional": "UPDATE ks.tbl SET value = 0x01 WHERE k = ? IF EXISTS",
		"Insert":      "INSERT INTO ks.tbl (k, value) VALUES (?, 0x01)",
	} {
		t.Run(name, func(t *testing.T) {
			s, _, peers := runtimeTestSession(t, 1)
			sent := make(chan byte, 1)
			go func() {
				defer close(sent)
				if op, _, _, err := readRequest(peers[0]); err == nil {
					sent <- op
				}
			}()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			statement := cql.StreamSelect(text, cql.OneParam(cql.Int32Codec), cql.StreamOneColumn(cql.StreamByteSlice))
			_, err := PrepareStream(ctx, s, FromPublicStream(&statement), PrepareOptions{})
			var validation *cql.ValidationError
			if !errors.As(err, &validation) || !strings.Contains(err.Error(), "cql.NewStreamStatement") {
				t.Fatalf("PrepareStream(StreamSelect(%q)) = %v, want a ValidationError", text, err)
			}
			peers[0].Close()
			if op, ok := <-sent; ok {
				t.Fatalf("request %d sent before the statement was rejected", op)
			}
		})
	}
}
