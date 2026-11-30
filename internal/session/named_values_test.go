// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"bytes"
	"context"
	"encoding/binary"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/binding"
	frm "github.com/scylladb/gocql/v2/internal/frame"
)

// TestUnpreparedNamedValues checks that an unprepared QUERY of a mapping by
// name without BindMarkers sends its values with the names-for-values flag,
// each after its field's name and encoded as the field's Go type's default
// CQL type, in field order whatever the order of the markers.
func TestUnpreparedNamedValues(t *testing.T) {
	s, _, peers := runtimeTestSession(t, 1)
	defer s.Close()
	void := binary.BigEndian.AppendUint32(nil, 1)
	requests := make(chan []byte, 1)
	go serveLoopback(peers[0], func(request []byte) []byte {
		requests <- bytes.Clone(request)
		return void
	}, nil)
	type row struct {
		ID   int32
		Name string `cql:"label"`
		Note *string
	}
	const statement = "INSERT INTO ks.t (label, id, note) VALUES (:label, ?, ?)"
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	session := InternalWrapSession(s)
	if _, err := session.UnpreparedExec(ctx, binding.Statement[row, cql.EmptyRow]{CQL: statement, Params: cql.ParamsOf[row]()}, row{ID: 7, Name: "ab"}); err != nil {
		t.Fatal(err)
	}
	body := <-requests
	n := int(binary.BigEndian.Uint32(body))
	if got := string(body[4 : 4+n]); got != statement {
		t.Fatalf("statement %q", got)
	}
	body = body[4+n+2:] // the statement and the consistency
	if flags := uint32(body[0]); flags&frm.FlagValues == 0 || flags&frm.FlagWithNameValues == 0 {
		t.Fatalf("flags %#x, want values with names", flags)
	}
	var want []byte
	want = binary.BigEndian.AppendUint16(want, 3)
	want = append(want, 0, 2, 'i', 'd', 0, 0, 0, 4, 0, 0, 0, 7)
	want = append(want, 0, 5, 'l', 'a', 'b', 'e', 'l', 0, 0, 0, 2, 'a', 'b')
	want = append(want, 0, 4, 'n', 'o', 't', 'e', 0xff, 0xff, 0xff, 0xff)
	if got := body[1:]; !bytes.HasPrefix(got, want) {
		t.Fatalf("named values\n got %x\nwant %x...", got, want)
	}
}
