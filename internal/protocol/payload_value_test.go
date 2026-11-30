// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package protocol

import (
	"encoding/binary"
	"testing"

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
