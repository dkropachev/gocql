// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package protocol

import (
	"bytes"
	"encoding/binary"
	"strings"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	frm "github.com/scylladb/gocql/v2/internal/frame"
	"github.com/scylladb/gocql/v2/internal/model"
)

// TestNamedValues checks that a QUERY with ValueNames sets the
// names-for-values flag and writes each value after its name, with or
// without a parameters template, whatever the spans the values arrive in;
// and that names that do not match the values fail the request.
func TestNamedValues(t *testing.T) {
	const statement = "INSERT INTO ks.t (a, b, c) VALUES (?, :b, ?)"
	// An int, a NULL and a split blob, in spans that cut the cells.
	values := typedTestChain(t, []byte{0, 0}, []byte{0, 4, 0, 0, 0, 7, 0xff, 0xff}, []byte{0xff, 0xff, 0, 0, 0, 3, 'x'}, []byte{'y', 'z'})
	request := func() *model.AttemptRequest {
		return &model.AttemptRequest{Statement: statement, Values: values, ValueCount: 3, ValueNames: []string{"a", "b", "c"}, Consistency: cql.ConsistencyOne, PageSize: 100}
	}
	var want []byte
	want = binary.BigEndian.AppendUint32(want, uint32(len(statement)))
	want = append(want, statement...)
	want = binary.BigEndian.AppendUint16(want, uint16(cql.ConsistencyOne))
	want = append(want, byte(frm.FlagValues|frm.FlagWithNameValues|frm.FlagPageSize))
	want = binary.BigEndian.AppendUint16(want, 3)
	want = append(want, 0, 1, 'a', 0, 0, 0, 4, 0, 0, 0, 7)
	want = append(want, 0, 1, 'b', 0xff, 0xff, 0xff, 0xff)
	want = append(want, 0, 1, 'c', 0, 0, 0, 3, 'x', 'y', 'z')
	want = binary.BigEndian.AppendUint32(want, 100)

	settings := protocolSettings(4)
	plain := request()
	frame, err := settings.BuildTypedRequest(plain, 1)
	if err != nil {
		t.Fatal(err)
	}
	if got := typedTestBytes(t, frame)[9:]; !bytes.Equal(got, want) {
		t.Fatalf("named QUERY body\n got %x\nwant %x", got, want)
	}

	templated := request()
	template, err := NewParamsTemplate(templated, 4)
	if err != nil {
		t.Fatal(err)
	}
	templated.Params = template
	frame, err = settings.BuildTypedRequest(templated, 1)
	if err != nil {
		t.Fatal(err)
	}
	if got := typedTestBytes(t, frame)[9:]; !bytes.Equal(got, want) {
		t.Fatalf("templated named QUERY body\n got %x\nwant %x", got, want)
	}

	// Without names, the values go as they are and the flag stays clear.
	unnamed := request()
	unnamed.ValueNames = nil
	frame, err = settings.BuildTypedRequest(unnamed, 1)
	if err != nil {
		t.Fatal(err)
	}
	if flags := typedTestBytes(t, frame)[9+4+len(statement)+2]; uint32(flags)&frm.FlagWithNameValues != 0 {
		t.Fatalf("unnamed QUERY flags %#x set names-for-values", flags)
	}

	for name, names := range map[string][]string{"fewer": {"a", "b"}, "more": {"a", "b", "c", "d"}} {
		bad := request()
		bad.ValueNames = names
		if _, err := settings.BuildTypedRequest(bad, 1); err == nil {
			t.Errorf("%s names than values: no error", name)
		}
	}
	truncated := request()
	truncated.Values = typedTestChain(t, []byte{0, 0, 0, 4, 0, 0})
	truncated.ValueCount, truncated.ValueNames = 1, []string{"a"}
	if _, err := settings.BuildTypedRequest(truncated, 1); err == nil {
		t.Error("a truncated named value: no error")
	}
	trailing := request()
	trailing.ValueCount, trailing.ValueNames = 2, []string{"a", "b"}
	if _, err := settings.BuildTypedRequest(trailing, 1); err == nil || !strings.Contains(err.Error(), "after") {
		t.Errorf("bytes after the named values: %v", err)
	}
}
