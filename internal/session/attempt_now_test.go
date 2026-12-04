// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"errors"
	"math"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/model"
	routing2 "github.com/scylladb/gocql/v2/routing"
)

// TestAttemptNow checks that the Now option is called with the attempt it is
// for, that its time is sent as whole seconds, and that a time out of the
// protocol's range fails the attempt with a ValidationError of Now.
func TestAttemptNow(t *testing.T) {
	var got []routing2.NowInfo
	request := &InternalExecutionRequest{options: &InternalResolvedOptions{}, page: 3}
	request.options.InternalOptions.Now = func(i routing2.NowInfo) time.Time {
		got = append(got, i)
		return time.Unix(int64(100*i.Attempt), 999)
	}

	w := new(model.AttemptRequest)
	if err := request.setAttemptNow(w, 2, true); err != nil {
		t.Fatal(err)
	}
	if !w.HasNowInSeconds || w.NowInSeconds != 200 {
		t.Fatalf("attempt 2 sends now_in_seconds %v/%d, want 200", w.HasNowInSeconds, w.NowInSeconds)
	}
	if want := []routing2.NowInfo{{Page: 3, Attempt: 2, Speculative: true}}; len(got) != 1 || got[0] != want[0] {
		t.Fatalf("Now was called with %+v, want %+v", got, want)
	}

	for _, at := range []time.Time{time.Unix(math.MaxInt32+1, 0), time.Unix(math.MinInt32-1, 0), {}} {
		request.options.InternalOptions.Now = func(routing2.NowInfo) time.Time { return at }
		w := new(model.AttemptRequest)
		err := request.setAttemptNow(w, 1, false)
		if v, ok := errors.AsType[*cql.ValidationError](err); !ok || v.Field != "Now" {
			t.Fatalf("Now %v = %v, want a ValidationError of Now", at, err)
		}
		if w.HasNowInSeconds {
			t.Fatalf("Now %v sets now_in_seconds despite the error", at)
		}
	}

	request.options.InternalOptions.Now = nil
	w = new(model.AttemptRequest)
	if err := request.setAttemptNow(w, 1, false); err != nil || w.HasNowInSeconds {
		t.Fatalf("an unset Now sets now_in_seconds %v, err %v", w.HasNowInSeconds, err)
	}
}
