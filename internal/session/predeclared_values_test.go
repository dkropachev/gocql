// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/binding"
	"github.com/scylladb/gocql/v2/internal/codec"
)

// TestDriverIgnoresReassignedPredeclaredValues checks that the engine reads
// its own copies of cql.CASApplied, cql.DynamicParams, the codecs and the
// scalar types, so an application that reassigns the exported variables
// does not change it. It reassigns package cql's variables, so it must not
// run in parallel with other tests.
func TestDriverIgnoresReassignedPredeclaredValues(t *testing.T) {
	dynamicParams, casApplied, uuidCodec, blobType := cql.DynamicParams, cql.CASApplied, cql.UUIDCodec, cql.BlobType
	t.Cleanup(func() {
		cql.DynamicParams, cql.CASApplied, cql.UUIDCodec, cql.BlobType = dynamicParams, casApplied, uuidCodec, blobType
	})
	cql.DynamicParams = cql.ConvertParams(dynamicParams, func(v []cql.Value) ([]cql.Value, error) { return v, nil })
	cql.CASApplied = nil
	cql.UUIDCodec = nil
	cql.BlobType = cql.TextType

	// DynamicParams is recognised by type: the original encoder still infers
	// markers, with blob standing in for an untyped NULL.
	dynamic := binding.Statement[[]cql.Value, cql.EmptyRow]{CQL: "INSERT INTO ks.t(k, v) VALUES(?, ?)", Params: dynamicParams}
	if _, err := unpreparedMarkers(&dynamic, []cql.Value{cql.BigIntValue(1), cql.NullValue()}, true); err != nil {
		t.Fatal(err)
	}
	if second, _ := dynamic.BindMarkers.At(1); dynamic.BindMarkers.Len() != 2 || second.Type.Kind() != cql.KindBlob {
		t.Errorf("markers %v, want bigint and blob", dynamic.BindMarkers)
	}
	// A wrapped encoder is not DynamicParams, so it needs BindMarkers.
	wrapped := binding.Statement[[]cql.Value, cql.EmptyRow]{CQL: dynamic.CQL, Params: cql.DynamicParams}
	if _, err := unpreparedMarkers(&wrapped, []cql.Value{cql.BigIntValue(1), cql.NullValue()}, true); err == nil {
		t.Error("a wrapped DynamicParams inferred markers")
	}

	// The engine's CASApplied still decodes [applied].
	columns := cql.NewColumns(cql.ColumnSpec{Name: "[applied]", Type: cql.BooleanType})
	if codec.CASApplied == nil || !codec.ConditionalRows(codec.CASApplied) {
		t.Fatal("the engine's CASApplied is not a CASDecoder decoder")
	}
	if _, err := codec.CompileRow(codec.CASApplied, columns); err != nil {
		t.Errorf("CASApplied: %v", err)
	}
	if codec.UUID == nil || codec.UUID.CheckType(cql.UUIDType) != nil {
		t.Error("the engine's UUID codec changed")
	}
	if codec.BlobType.Kind() != cql.KindBlob {
		t.Errorf("the engine's blob type is %v", codec.BlobType)
	}
}
