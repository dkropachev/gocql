// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package protocol

import (
	"encoding/binary"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/wire"
)

// TestPayloadValue checks that a custom payload value is read as a copy, nil
// for null and empty but not nil for an empty value.
func TestPayloadValue(t *testing.T) {
	body := binary.BigEndian.AppendUint32(nil, 0xFFFFFFFF)
	body = binary.BigEndian.AppendUint32(body, 0)
	body = binary.BigEndian.AppendUint32(body, 2)
	body = append(body, 'h', 'i')
	p := &TypedParser{Cursor: wire.NewCursor(wire.ChainOf(body)), Proto: 4, MaxDepth: 64}
	null, empty, value := p.PayloadValue(), p.PayloadValue(), p.PayloadValue()
	if p.Err != nil {
		t.Fatal(p.Err)
	}
	if null != nil || empty == nil || len(empty) != 0 || string(value) != "hi" {
		t.Fatalf("got %v, %v, %q", null, empty, value)
	}
	body[len(body)-1] = 'o'
	if string(value) != "hi" {
		t.Fatal("the value shares the body")
	}

	bad := &TypedParser{Cursor: wire.NewCursor(wire.ChainOf(binary.BigEndian.AppendUint32(nil, 0xFFFFFFFE))), Proto: 4, MaxDepth: 64}
	if bad.PayloadValue(); bad.Err == nil {
		t.Fatal("a negative length other than -1 was accepted")
	}
}

// TestLegacyTextTypeID checks that result metadata's legacy text ID 0x000A,
// which cql.ScalarType rejects, decodes as cql.KindText, also inside a
// collection.
func TestLegacyTextTypeID(t *testing.T) {
	body := binary.BigEndian.AppendUint16(nil, 0x000A)
	body = binary.BigEndian.AppendUint16(body, uint16(cql.KindList))
	body = binary.BigEndian.AppendUint16(body, 0x000A)
	p := &TypedParser{Cursor: wire.NewCursor(wire.ChainOf(body)), Proto: 4, MaxDepth: 64}
	text, list := p.dataType(0), p.dataType(0)
	if p.Err != nil {
		t.Fatal(p.Err)
	}
	if !text.Equal(cql.TextType) || !list.Equal(cql.ListType(cql.TextType)) {
		t.Fatalf("got %v and %v", text, list)
	}
}
