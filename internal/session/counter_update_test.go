// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"encoding/binary"
	"errors"
	"sync"
	"testing"
	"time"

	implCql "github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/binding"
	frm "github.com/scylladb/gocql/v2/internal/frame"
	"github.com/scylladb/gocql/v2/internal/settings"
)

// counterUpdateStatement is an unprepared write of one bigint marker whose
// bind markers show no counter column: only CounterUpdate says it updates one.
func counterUpdateStatement(declared bool) binding.Statement[int64, implCql.EmptyRow] {
	return binding.Statement[int64, implCql.EmptyRow]{
		Kind: implCql.OrdinaryStatement, Declared: true, CounterUpdate: declared,
		CQL:         "UPDATE ks.tbl SET c = c + ? WHERE k = 1",
		Params:      implCql.OneParam(implCql.Int64Codec),
		BindMarkers: implCql.NewColumns(implCql.ColumnSpec{Name: "c", Type: implCql.BigIntType}),
	}
}

// TestDeclaredCounterUpdateRequest checks that a declared counter update
// marks its request a counter write, for an unprepared statement, whose bind
// markers show no counter column, and so keeps it out of the session's
// default idempotence, while an undeclared statement with the same markers is
// an ordinary write.
func TestDeclaredCounterUpdateRequest(t *testing.T) {
	for _, declared := range []bool{true, false} {
		statement := counterUpdateStatement(declared)
		bound, err := BindUnpreparedBorrowed(statement, statement.BindMarkers, 1)
		if err != nil {
			t.Fatal(err)
		}
		request := &bound.privateStorage.InternalRequest
		if request.hasCounter != declared {
			t.Fatalf("declared %v: hasCounter = %v", declared, request.hasCounter)
		}
		options := &InternalResolvedOptions{}
		options.InternalProfile.Idempotent = true
		request.options = options
		if got := request.isIdempotent(); got == declared {
			t.Fatalf("declared %v: the profile's idempotence marked it %v", declared, got)
		}
		bound.Close()
	}
}

// TestCounterUpdateHasNoClientTimestamp checks that, with driver timestamps,
// a declared counter update sends no timestamp, prepared, whose metadata shows
// no counter column, and unprepared, while the same statements undeclared
// send one.
func TestCounterUpdateHasNoClientTimestamp(t *testing.T) {
	s, _, peers := runtimeTestSession(t, 1)
	defer s.Close()
	InternalRuntimeFor(s).config.Timestamps = settings.DriverTimestamps()
	var mu sync.Mutex
	var queries, executes []bool // whether each QUERY and EXECUTE had a timestamp
	go func() {
		for {
			op, stream, body, err := readRequest(peers[0])
			if err != nil {
				return
			}
			var response []byte
			switch op {
			case byte(frm.OpPrepare):
				params := implCql.NewColumns(implCql.ColumnSpec{Keyspace: "ks", Table: "tbl", Name: "c", Type: implCql.BigIntType})
				response = preparedBody([]byte("id"), params, implCql.NewColumns())
			case byte(frm.OpQuery):
				n := int(binary.BigEndian.Uint32(body))
				mu.Lock()
				queries = append(queries, body[4+n+2]&0x20 != 0)
				mu.Unlock()
				response = binary.BigEndian.AppendUint32(nil, frm.ResultKindVoid)
			default:
				n := int(binary.BigEndian.Uint16(body))
				mu.Lock()
				executes = append(executes, body[2+n+2]&0x20 != 0)
				mu.Unlock()
				response = binary.BigEndian.AppendUint32(nil, frm.ResultKindVoid)
			}
			if _, err := peers[0].Write(typedTestResponse(t, 4, stream, response)); err != nil {
				return
			}
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	session := InternalWrapSession(s)
	for _, declared := range []bool{true, false} {
		statement := counterUpdateStatement(declared)
		if _, err := session.UnpreparedExec(ctx, statement, 1, CompiledOptions{}); err != nil {
			t.Fatalf("declared %v, unprepared: %v", declared, err)
		}
		p, err := Prepare(ctx, s, statement, PrepareOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := p.Exec(ctx, 1, CompiledOptions{}); err != nil {
			t.Fatalf("declared %v, prepared: %v", declared, err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(queries) != 2 || queries[0] || !queries[1] {
		t.Fatalf("QUERY timestamps %v, want none for the declared counter update and one for the undeclared", queries)
	}
	if len(executes) != 2 || executes[0] || !executes[1] {
		t.Fatalf("EXECUTE timestamps %v, want none for the declared counter update and one for the undeclared", executes)
	}
}

// TestCounterUpdateBatchMember checks that a declared counter update joins a
// batch as a counter update, unprepared, with bind markers that show no
// counter column: a logged batch rejects it and a counter batch takes it, and
// an undeclared member is not one.
func TestCounterUpdateBatchMember(t *testing.T) {
	s, _, _ := runtimeTestSession(t, 0)
	session := InternalWrapSession(s)
	for _, declared := range []bool{true, false} {
		var batch Batch
		if err := session.UnpreparedAddToBatch(&batch, counterUpdateStatement(declared), 1); err != nil {
			t.Fatal(err)
		}
		if batch.counterMember != declared {
			t.Fatalf("declared %v: counterMember = %v", declared, batch.counterMember)
		}
		if request := batch.requestRouting(); request.StatementKind != implCql.OrdinaryStatement {
			t.Fatalf("declared %v: batch kind %v, want ordinary", declared, request.StatementKind)
		}
		batch.Kind = implCql.LoggedBatch
		err := validateBatch(s, &batch)
		if _, ok := errors.AsType[*implCql.ValidationError](err); ok != declared {
			t.Fatalf("declared %v, logged batch: %v", declared, err)
		}
		batch.Kind = implCql.CounterBatch
		if err := validateBatch(s, &batch); err != nil {
			t.Fatalf("declared %v, counter batch: %v", declared, err)
		}
	}
}
