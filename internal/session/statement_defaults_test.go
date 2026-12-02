// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"encoding/binary"
	"strings"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/binding"
	frm "github.com/scylladb/gocql/v2/internal/frame"
	"github.com/scylladb/gocql/v2/internal/settings"
)

// TestStatementDefaults pins how an unclassified statement and a
// statement's Idempotent flag reach executions and batches.
func TestStatementDefaults(t *testing.T) {
	// TestStatementDefaults/InferredKind checks that an unprepared query
	// resolves an unclassified statement from its decoder and CQL, a
	// SELECT reading rows included, and rejects an ordinary one that is
	// conditional, or a SELECT declared conditional or decoded with CASDecoder,
	// before anything is sent.
	t.Run("InferredKind", func(t *testing.T) {
		s, _, _ := runtimeTestSession(t, 1)
		defer s.Close()
		kindOf := func(t *testing.T, err error, request *InternalExecutionRequest) cql.StatementKind {
			t.Helper()
			if err != nil {
				t.Fatal(err)
			}
			return request.routing.StatementKind
		}
		sel, err := unpreparedQuery(s, binding.Statement[cql.EmptyParams, int32]{CQL: "SELECT v FROM ks.t", Rows: cql.OneColumn(cql.Int32Codec)}, Options{})
		if got := kindOf(t, err, &sel.bound.privateStorage.InternalRequest); got != cql.OrdinaryStatement {
			t.Errorf("SELECT: %v, want ordinary", got)
		}
		sel.Close()
		lwt, err := unpreparedQuery(s, binding.Statement[cql.EmptyParams, cql.EmptyRow]{CQL: "UPDATE ks.t SET v = 1 WHERE k = 1 IF v = 0"}, Options{})
		if got := kindOf(t, err, &lwt.bound.privateStorage.InternalRequest); got != cql.ConditionalStatement {
			t.Errorf("UPDATE IF: %v, want conditional", got)
		}
		lwt.Close()
		cas, err := unpreparedQuery(s, binding.Statement[cql.EmptyParams, cql.CASRow[cql.EmptyRow]]{CQL: "INSERT INTO ks.t(k) VALUES(1)", Rows: cql.CASApplied}, Options{})
		if got := kindOf(t, err, &cas.bound.privateStorage.InternalRequest); got != cql.ConditionalStatement {
			t.Errorf("CASDecoder: %v, want conditional", got)
		}
		cas.Close()
		// A SELECT can never be conditional, so neither a CASDecoder decoder
		// nor an explicit ConditionalStatement kind is accepted for one.
		_, err = unpreparedQuery(s, binding.Statement[cql.EmptyParams, cql.CASRow[cql.EmptyRow]]{CQL: "SELECT * FROM ks.t", Rows: cql.CASApplied}, Options{})
		if !hasErrorType[*cql.ValidationError](err) {
			t.Errorf("CASDecoder SELECT: %v, want a ValidationError", err)
		}
		_, err = unpreparedQuery(s, binding.Statement[cql.EmptyParams, int32]{CQL: "SELECT v FROM ks.t", Rows: cql.OneColumn(cql.Int32Codec), Kind: cql.ConditionalStatement}, Options{})
		if !hasErrorType[*cql.ValidationError](err) {
			t.Errorf("conditional SELECT: %v, want a ValidationError", err)
		}
		_, err = unpreparedQuery(s, binding.Statement[cql.EmptyParams, cql.EmptyRow]{CQL: "INSERT INTO ks.t(k) VALUES(1) IF NOT EXISTS", Kind: cql.OrdinaryStatement}, Options{})
		if !hasErrorType[*cql.ValidationError](err) {
			t.Errorf("ordinary INSERT IF NOT EXISTS: %v, want a ValidationError", err)
		}
		var batch Batch
		err = InternalWrapSession(s).UnpreparedAddToBatch(&batch, binding.Statement[cql.EmptyParams, cql.EmptyRow]{CQL: "DELETE FROM ks.t WHERE k = 1 IF EXISTS", Kind: cql.OrdinaryStatement}, cql.EmptyParams{})
		if !hasErrorType[*cql.ValidationError](err) || batch.Len() != 0 {
			t.Errorf("ordinary DELETE IF EXISTS in a batch: %v, %d members", err, batch.Len())
		}
	})

	// TestStatementDefaults/Unprepared checks that an unprepared query
	// carries the inferred kind and the statement's idempotence, as a batch
	// member too.
	t.Run("Unprepared", func(t *testing.T) {
		s, _, _ := runtimeTestSession(t, 1)
		defer s.Close()
		for _, idempotent := range []bool{false, true} {
			statement := binding.Statement[cql.EmptyParams, cql.EmptyRow]{CQL: "INSERT INTO ks.t(v) VALUES(1)", Idempotent: idempotent}
			q, err := unpreparedQuery(s, statement, Options{})
			if err != nil {
				t.Fatal(err)
			}
			request := &q.bound.privateStorage.InternalRequest
			if request.routing.StatementKind != cql.OrdinaryStatement || request.idempotent != idempotent {
				t.Errorf("idempotent %v: kind %v, idempotent %v", idempotent, request.routing.StatementKind, request.idempotent)
			}
			var batch Batch
			if err := q.AddToBatch(&batch, cql.EmptyParams{}); err != nil {
				t.Fatal(err)
			}
			if batch.routing.StatementKind != cql.OrdinaryStatement {
				t.Errorf("batch kind %v, want ordinary", batch.routing.StatementKind)
			}
			q.Close()
		}
	})

	// TestStatementDefaults/Idempotence checks that Options.Idempotent, when
	// set, overrides the statement's flag, and that a batch is idempotent
	// only when every member is.
	t.Run("Idempotence", func(t *testing.T) {
		for _, tc := range []struct {
			statement bool
			option    cql.Option[bool]
			want      bool
		}{
			{false, cql.Option[bool]{}, false},
			{true, cql.Option[bool]{}, true},
			{true, cql.Some(false), false},
			{false, cql.Some(true), true},
		} {
			request := InternalExecutionRequest{idempotent: tc.statement, options: &InternalResolvedOptions{InternalOptions: Options{Idempotent: tc.option}}}
			if got := request.isIdempotent(); got != tc.want {
				t.Errorf("statement %v, option %+v: %v, want %v", tc.statement, tc.option, got, tc.want)
			}
		}

		s, _, _ := runtimeTestSession(t, 1)
		defer s.Close()
		session := InternalWrapSession(s)
		add := func(batch *Batch, idempotent bool) {
			t.Helper()
			statement := binding.Statement[cql.EmptyParams, cql.EmptyRow]{CQL: "INSERT INTO ks.t(v) VALUES(1)", Kind: cql.OrdinaryStatement, Idempotent: idempotent}
			if err := session.UnpreparedAddToBatch(batch, statement, cql.EmptyParams{}); err != nil {
				t.Fatal(err)
			}
		}
		var batch Batch
		add(&batch, true)
		add(&batch, true)
		var request InternalExecutionRequest
		batch.queryExec(&request, &queryState{})
		if !request.idempotent {
			t.Error("batch of idempotent members is not idempotent")
		}
		add(&batch, false)
		batch.queryExec(&request, &queryState{})
		if request.idempotent {
			t.Error("batch with a non-idempotent member is idempotent")
		}
		batch.Reset()
		add(&batch, true)
		batch.queryExec(&request, &queryState{})
		if !request.idempotent {
			t.Error("Reset kept the previous members' idempotence")
		}
	})

	// TestStatementDefaults/Prepared checks, against a server that does not
	// mark conditional statements, that an unclassified prepared statement
	// reading no rows is stamped with a client timestamp, carries its
	// idempotence, and joins a batch as ordinary.
	t.Run("Prepared", func(t *testing.T) {
		s, _, peers := runtimeTestSession(t, 1)
		defer s.Close()
		InternalRuntimeFor(s).config.Timestamps = settings.DriverTimestamps()
		stamped := make(chan bool, 1)
		go func() {
			for {
				op, stream, body, err := readRequest(peers[0])
				if err != nil {
					return
				}
				var response []byte
				if op == byte(frm.OpPrepare) {
					response = preparedBody([]byte("id"), cql.NewColumns(), cql.NewColumns())
				} else {
					n := int(binary.BigEndian.Uint16(body))
					stamped <- body[2+n+2]&0x20 != 0
					response = binary.BigEndian.AppendUint32(nil, frm.ResultKindVoid)
				}
				if _, err := peers[0].Write(typedTestResponse(t, 4, stream, response)); err != nil {
					return
				}
			}
		}()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		p, err := Prepare(ctx, s, binding.Statement[cql.EmptyParams, cql.EmptyRow]{CQL: "UPDATE ks.t SET v = 1 WHERE k = 1", Idempotent: true}, PrepareOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if p.Info().StatementKind != cql.OrdinaryStatement || !p.privateStorage.idempotent {
			t.Fatalf("prepared kind %v, idempotent %v", p.Info().StatementKind, p.privateStorage.idempotent)
		}
		if _, err := p.Exec(ctx, cql.EmptyParams{}, CompiledOptions{}); err != nil {
			t.Fatal(err)
		}
		if !<-stamped {
			t.Error("EXECUTE carried no client timestamp")
		}
		q, err := p.Query(Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer q.Close()
		if request := &q.bound.privateStorage.InternalRequest; request.routing.StatementKind != cql.OrdinaryStatement || !request.idempotent {
			t.Errorf("query kind %v, idempotent %v", request.routing.StatementKind, request.idempotent)
		}
		for _, add := range []func(*Batch) error{
			func(b *Batch) error { return p.AddToBatch(b, cql.EmptyParams{}) },
			func(b *Batch) error { return q.AddToBatch(b, cql.EmptyParams{}) },
		} {
			var batch Batch
			if err := add(&batch); err != nil {
				t.Fatal(err)
			}
			if batch.routing.StatementKind != cql.OrdinaryStatement || batch.notIdempotent {
				t.Errorf("batch kind %v, not idempotent %v", batch.routing.StatementKind, batch.notIdempotent)
			}
		}
	})
}

// TestUnpreparedMarkers checks that an unprepared statement with parameters
// but no BindMarkers fails before it is sent, unless it binds
// cql.DynamicParams, whose markers come from the values' types, a
// positional typed mapping, whose markers come from its Go types, or, in a
// QUERY but not a BATCH, a mapping by name, whose values go named.
func TestUnpreparedMarkers(t *testing.T) {
	s, _, _ := runtimeTestSession(t, 1)
	defer s.Close()
	session := InternalWrapSession(s)

	// A mapping by name does not give its markers' order: a QUERY sends
	// its values named, and a BATCH, which cannot, rejects it.
	missing := binding.Statement[int64, cql.EmptyRow]{CQL: "INSERT INTO ks.t(v) VALUES(?)", Params: cql.Params(cql.Param("v", cql.Int64Codec, func(v int64) int64 { return v }))}
	byName := missing
	names, err := unpreparedMarkers(&byName, 1, true)
	if marker, _ := byName.BindMarkers.At(0); err != nil || len(names) != 1 || names[0] != "v" || byName.BindMarkers.Len() != 1 || marker.Name != "v" || !marker.Type.Equal(cql.BigIntType) {
		t.Errorf("a mapping by name in a QUERY: names %v, markers %v, %v; want v bigint", names, byName.BindMarkers, err)
	}
	if _, err := unpreparedMarkers(&missing, 1, false); !hasErrorType[*cql.ValidationError](err) || !strings.Contains(err.Error(), "BindMarkers") {
		t.Errorf("a mapping by name without names: %v, want a ValidationError naming BindMarkers", err)
	}
	var batch Batch
	if err := session.UnpreparedAddToBatch(&batch, missing, 1); !hasErrorType[*cql.ValidationError](err) || batch.Len() != 0 {
		t.Errorf("UnpreparedAddToBatch without BindMarkers: %v, %d members", err, batch.Len())
	}

	named := binding.Statement[[]cql.ValueField, cql.EmptyRow]{CQL: "INSERT INTO ks.t(v) VALUES(:v)", Params: cql.NamedDynamicParams}
	if _, err := unpreparedMarkers(&named, []cql.ValueField{{Name: "v", Value: cql.NullValue()}}, true); !hasErrorType[*cql.ValidationError](err) {
		t.Errorf("NamedDynamicParams without BindMarkers: %v, want a ValidationError", err)
	}

	dynamic := binding.Statement[[]cql.Value, cql.EmptyRow]{CQL: "INSERT INTO ks.t(k, v) VALUES(?, ?)", Params: cql.DynamicParams}
	// An untyped NULL takes blob, which writes NULL as any type does.
	values := []cql.Value{cql.BigIntValue(1), cql.NullValue()}
	if _, err := unpreparedMarkers(&dynamic, values, true); err != nil {
		t.Fatal(err)
	}
	first, _ := dynamic.BindMarkers.At(0)
	second, _ := dynamic.BindMarkers.At(1)
	if dynamic.BindMarkers.Len() != 2 || !first.Type.Equal(cql.BigIntType) || !second.Type.Equal(cql.BlobType) {
		t.Errorf("derived markers %v", dynamic.BindMarkers)
	}
	if err := session.UnpreparedAddToBatch(&batch, binding.Statement[[]cql.Value, cql.EmptyRow]{CQL: dynamic.CQL, Params: cql.DynamicParams}, values); err != nil || batch.Len() != 1 {
		t.Errorf("UnpreparedAddToBatch with DynamicParams: %v, %d members", err, batch.Len())
	}

	// OneParam and OneParamOf infer one marker of their Go type's default
	// CQL type.
	inferred := binding.Statement[int64, cql.EmptyRow]{CQL: missing.CQL, Params: cql.OneParam(cql.Int64Codec)}
	if _, err := unpreparedMarkers(&inferred, 1, true); err != nil {
		t.Fatal(err)
	}
	if marker, _ := inferred.BindMarkers.At(0); inferred.BindMarkers.Len() != 1 || !marker.Type.Equal(cql.BigIntType) {
		t.Errorf("OneParam(Int64Codec) markers %v, want one bigint", inferred.BindMarkers)
	}
	text := binding.Statement[string, cql.EmptyRow]{CQL: missing.CQL, Params: cql.OneParamOf[string]()}
	if _, err := unpreparedMarkers(&text, "a", true); err != nil {
		t.Fatal(err)
	}
	if marker, _ := text.BindMarkers.At(0); text.BindMarkers.Len() != 1 || !marker.Type.Equal(cql.TextType) {
		t.Errorf("OneParamOf[string] markers %v, want one text", text.BindMarkers)
	}
	batch = Batch{}
	if err := session.UnpreparedAddToBatch(&batch, binding.Statement[int64, cql.EmptyRow]{CQL: missing.CQL, Params: cql.OneParam(cql.Int64Codec)}, 1); err != nil || batch.Len() != 1 {
		t.Errorf("UnpreparedAddToBatch with an inferred marker: %v, %d members", err, batch.Len())
	}

	for _, explicit := range []cql.Columns{cql.NewColumns(cql.ColumnSpec{Name: "v", Type: cql.BigIntType})} {
		statement := missing
		statement.BindMarkers = explicit
		if _, err := unpreparedMarkers(&statement, 1, true); err != nil || statement.BindMarkers.Len() != 1 {
			t.Errorf("explicit markers: %v", err)
		}
	}
}
