// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/transport"
)

// TestStreamMaxGrowBytes checks that StreamLimits.MaxGrowBytes reaches the
// row decoder of a buffered and of an incremental stream: a value larger
// than its seeded destination grows it within the budget, and fails the
// row with a StreamCapacityError without one.
func TestStreamMaxGrowBytes(t *testing.T) {
	payload := bytes.Repeat([]byte{17}, 1000)
	for _, incremental := range []bool{false, true} {
		for _, grow := range []int64{0, 1000} {
			t.Run(fmt.Sprintf("incremental=%v/grow=%d", incremental, grow), func(t *testing.T) {
				s, c, peer := rowStreamSession(t, 4, nil)
				defer s.Close()
				done := make(chan error, 1)
				go func() {
					stream := typedTestReadRequest(t, c, peer)
					_, err := peer.Write(testResponse(t, c, stream, runtimeRowsBody(nil, string(payload))))
					done <- err
				}()
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				b := runtimeQuery(t)
				defer b.Close()
				cursor, err := RunStream(ctx, s, b, cql.StreamOneColumn(cql.StreamByteSlice), StreamOptions{Incremental: incremental, Limits: transport.StreamLimits{MaxGrowBytes: grow}})
				if err != nil {
					t.Fatal(err)
				}
				defer cursor.Close()
				dst := make([]byte, 0, 10)
				got := cursor.NextInto(&dst)
				if grow == 0 {
					if _, ok := errors.AsType[*cql.StreamCapacityError](cursor.Err()); got || !ok {
						t.Fatalf("NextInto = %v, %v; want a StreamCapacityError", got, cursor.Err())
					}
				} else if !got || !bytes.Equal(dst, payload) {
					t.Fatalf("NextInto = %v, %v; want the grown payload", got, cursor.Err())
				}
				// A failed incremental row closes its reserved connection, which
				// may cut the response short.
				if err := <-done; err != nil && (grow != 0 || !incremental) {
					t.Fatal(err)
				}
			})
		}
	}
	if _, err := transport.InternalCheckedStreamLimits(transport.StreamLimits{MaxGrowBytes: -1}); err == nil {
		t.Fatal("a negative MaxGrowBytes was accepted")
	}
}
