// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"encoding/binary"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	implCluster "github.com/scylladb/gocql/v2/internal/cluster"
	frm "github.com/scylladb/gocql/v2/internal/frame"
	"github.com/scylladb/gocql/v2/internal/model"
	"github.com/scylladb/gocql/v2/routing"
)

type casBatchRow struct {
	applied bool
	value   string
}

// casRowsBody is a v4 ROWS result with columns [applied] and value, one row
// per row.
func casRowsBody(rows ...casBatchRow) []byte {
	b := binary.BigEndian.AppendUint32(nil, frm.ResultKindRows)
	b = binary.BigEndian.AppendUint32(b, 1)
	b = binary.BigEndian.AppendUint32(b, 2)
	for _, v := range []string{"ks", "tbl"} {
		b = binary.BigEndian.AppendUint16(b, uint16(len(v)))
		b = append(b, v...)
	}
	for _, c := range []struct {
		name string
		typ  cql.Kind
	}{{"[applied]", cql.KindBoolean}, {"value", cql.KindBlob}} {
		b = binary.BigEndian.AppendUint16(b, uint16(len(c.name)))
		b = append(b, c.name...)
		b = binary.BigEndian.AppendUint16(b, uint16(c.typ))
	}
	b = binary.BigEndian.AppendUint32(b, uint32(len(rows)))
	for _, row := range rows {
		b = binary.BigEndian.AppendUint32(b, 1)
		if row.applied {
			b = append(b, 1)
		} else {
			b = append(b, 0)
		}
		b = binary.BigEndian.AppendUint32(b, uint32(len(row.value)))
		b = append(b, row.value...)
	}
	return b
}

var casBatchDecoder = cql.CASRows(batchRowA)

// newCASBatch returns a session answering every request with a RESULT of
// body, and a batch of one conditional member.
func newCASBatch(t testing.TB, body []byte) (*Session, *Batch) {
	t.Helper()
	return newServedBatchOf(t, body, func(s *implCluster.Core, batch *Batch) error {
		return batch.add(s, cqlText{}, "UPDATE ks.t SET v = 1 WHERE k = 1 IF v = 0", &routing.Info{StatementKind: cql.ConditionalStatement}, false, model.EncodedValues{})
	})
}

func runCASBatch(t testing.TB, session *Session, batch *Batch) CASBatchRows[batchRow] {
	t.Helper()
	rows, err := session.RunConditionalBatch(context.Background(), batch, casBatchDecoder, CompiledOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

func TestRunConditionalBatch(t *testing.T) {
	applied := casRowsBody(casBatchRow{true, "a"}, casBatchRow{true, "b"})
	notApplied := casRowsBody(casBatchRow{true, "a"}, casBatchRow{false, "b"}, casBatchRow{true, "c"})

	for _, tc := range []struct {
		name string
		body []byte
		// read is how many rows NextInto reads before Applied.
		read int
		want bool
		// total is how many rows the result has.
		total int
	}{
		{"AppliedUnread", applied, 0, true, 2},
		{"AppliedRead", applied, 2, true, 2},
		{"NotAppliedUnread", notApplied, 0, false, 3},
		{"NotAppliedPartlyRead", notApplied, 1, false, 3},
		{"NotAppliedRead", notApplied, 3, false, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			session, batch := newCASBatch(t, tc.body)
			rows := runCASBatch(t, session, batch)
			defer rows.Close()
			var row cql.CASResult[batchRow]
			for i := 0; i < tc.read; i++ {
				if !rows.NextInto(&row) {
					t.Fatalf("row %d: %v", i, rows.Err())
				}
			}
			got, err := rows.Applied()
			if err != nil || got != tc.want {
				t.Fatalf("Applied = %v, %v; want %v", got, err, tc.want)
			}
			// Applied uses up nothing: the unread rows follow.
			for i := tc.read; i < tc.total; i++ {
				if !rows.NextInto(&row) {
					t.Fatalf("row %d after Applied: %v", i, rows.Err())
				}
			}
			if rows.NextInto(&row) {
				t.Fatal("a row past the end")
			}
			if got, err := rows.Applied(); err != nil || got != tc.want {
				t.Fatalf("second Applied = %v, %v", got, err)
			}
		})
	}

	t.Run("ClosedEarly", func(t *testing.T) {
		session, batch := newCASBatch(t, applied)
		rows := runCASBatch(t, session, batch)
		var row cql.CASResult[batchRow]
		if !rows.NextInto(&row) {
			t.Fatal(rows.Err())
		}
		if err := rows.Close(); err != nil {
			t.Fatal(err)
		}
		if got, err := rows.Applied(); err != nil || !got {
			t.Fatalf("Applied after an early Close = %v, %v", got, err)
		}
	})

	t.Run("ClosedAfterApplied", func(t *testing.T) {
		session, batch := newCASBatch(t, applied)
		rows := runCASBatch(t, session, batch)
		if _, err := rows.Applied(); err != nil {
			t.Fatal(err)
		}
		if err := rows.Close(); err != nil {
			t.Fatal(err)
		}
		if got, err := rows.Applied(); err != nil || !got {
			t.Fatalf("Applied after Close = %v, %v", got, err)
		}
	})

	// The next execution reuses the rows storage: a kept handle is stale for
	// iteration but still reports its own execution's Applied.
	t.Run("StaleHandle", func(t *testing.T) {
		session, batch := newCASBatch(t, notApplied)
		old := runCASBatch(t, session, batch)
		if err := old.Close(); err != nil {
			t.Fatal(err)
		}
		current := runCASBatch(t, session, batch)
		defer current.Close()
		var row cql.CASResult[batchRow]
		if old.NextInto(&row) {
			t.Fatal("stale handle read a row")
		}
		if got, err := old.Applied(); err != nil || got {
			t.Fatalf("stale Applied = %v, %v", got, err)
		}
		if err := old.Err(); err != cqlerr.ErrStaleRows {
			t.Fatalf("stale Err: %v", err)
		}
		if err := old.Close(); err != nil {
			t.Fatal(err)
		}
		if got, err := current.Applied(); err != nil || got {
			t.Fatalf("current Applied = %v, %v", got, err)
		}
	})

	// Closing before NextInto reports the end leaves Applied answering.
	t.Run("ClosedAfterLastRow", func(t *testing.T) {
		session, batch := newCASBatch(t, applied)
		rows := runCASBatch(t, session, batch)
		var row cql.CASResult[batchRow]
		for range 2 {
			if !rows.NextInto(&row) {
				t.Fatal(rows.Err())
			}
		}
		if err := rows.Close(); err != nil {
			t.Fatal(err)
		}
		if got, err := rows.Applied(); err != nil || !got {
			t.Fatalf("Applied after Close before the end = %v, %v", got, err)
		}
	})

	// A batch known to have no condition is rejected before it is sent.
	t.Run("Ordinary", func(t *testing.T) {
		session, batch := newServedBatch(t, binary.BigEndian.AppendUint32(nil, frm.ResultKindVoid))
		if _, err := session.RunConditionalBatch(context.Background(), batch, casBatchDecoder, CompiledOptions{}); !hasErrorType[*cql.ValidationError](err) {
			t.Fatalf("ordinary batch: %v", err)
		}
		if m := session.Core().Metrics(); m.Requests != 0 {
			t.Fatalf("a rejected batch counted a request: %+v", m)
		}
	})

	// A conditional result always has a row; none cannot report Applied.
	t.Run("NoRows", func(t *testing.T) {
		session, batch := newCASBatch(t, casRowsBody())
		rows := runCASBatch(t, session, batch)
		defer rows.Close()
		if got, err := rows.Applied(); err == nil {
			t.Fatalf("Applied without rows = %v", got)
		}
	})

	// A result without [applied] fails the call: there is nothing to tally.
	t.Run("NotCAS", func(t *testing.T) {
		session, batch := newCASBatch(t, runtimeRowsBody(nil, "a"))
		if _, err := session.RunConditionalBatch(context.Background(), batch, casBatchDecoder, CompiledOptions{}); err == nil {
			t.Fatal("rows without [applied] were accepted")
		}
	})

	// The reviewer's case: decide on Applied, then read the rows.
	t.Run("AppliedThenAll", func(t *testing.T) {
		session, batch := newCASBatch(t, notApplied)
		rows := runCASBatch(t, session, batch)
		if got, err := rows.Applied(); err != nil || got {
			t.Fatalf("Applied = %v, %v", got, err)
		}
		n := 0
		for _, err := range rows.All(nil) {
			if err != nil {
				t.Fatal(err)
			}
			n++
		}
		if n != 3 {
			t.Fatalf("All after Applied yielded %d rows, want 3", n)
		}
	})

	// Breaking out of All closes the rows; Applied still answers.
	t.Run("BreakThenApplied", func(t *testing.T) {
		session, batch := newCASBatch(t, notApplied)
		rows := runCASBatch(t, session, batch)
		for _, err := range rows.All(nil) {
			if err != nil {
				t.Fatal(err)
			}
			break
		}
		if got, err := rows.Applied(); err != nil || got {
			t.Fatalf("Applied after break = %v, %v", got, err)
		}
	})

	// A null [applied] counts as not applied, as CASRows decodes it.
	t.Run("NullApplied", func(t *testing.T) {
		body := casRowsBody(casBatchRow{true, "a"}, casBatchRow{true, "b"})
		// Turn the second row's [applied] (after the first row's 4+1+4+1
		// bytes) into a null: drop its byte and write length -1.
		at := len(body) - (4 + 1 + 4 + 1)
		null := append(append([]byte(nil), body[:at]...), 0xff, 0xff, 0xff, 0xff)
		null = append(null, body[at+5:]...)
		session, batch := newCASBatch(t, null)
		rows := runCASBatch(t, session, batch)
		defer rows.Close()
		if got, err := rows.Applied(); err != nil || got {
			t.Fatalf("Applied with a null = %v, %v", got, err)
		}
	})

	t.Run("Zero", func(t *testing.T) {
		var rows CASBatchRows[batchRow]
		if _, err := rows.Applied(); err == nil {
			t.Fatal("zero rows reported Applied")
		}
	})
}

// TestCASBatchRowsAll checks that All yields every row, closes the rows, and
// leaves Applied reporting the outcome.
func TestCASBatchRowsAll(t *testing.T) {
	session, batch := newCASBatch(t, casRowsBody(casBatchRow{true, "a"}, casBatchRow{false, "b"}))
	rows := runCASBatch(t, session, batch)
	var values []string
	for row, err := range rows.All(nil) {
		if err != nil {
			t.Fatal(err)
		}
		values = append(values, string(row.Previous.Value.A))
	}
	if len(values) != 2 || values[0] != "a" || values[1] != "b" {
		t.Fatalf("rows %q", values)
	}
	if applied, err := rows.Applied(); err != nil || applied {
		t.Fatalf("Applied = %v, %v; want false", applied, err)
	}
}
