// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cluster

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/endpoint"
	implSettings "github.com/scylladb/gocql/v2/internal/settings"
)

type negativeReconnect struct{ calls []int }

func (p *negativeReconnect) Delay(attempt int) (time.Duration, bool) {
	p.calls = append(p.calls, attempt)
	return -time.Second, true
}

// TestConnectRejectsNegativeReconnectDelay checks that Connect asks the
// reconnect policy for attempt 1, the first reconnection, and fails before
// dialing when the policy answers with a negative delay.
func TestConnectRejectsNegativeReconnectDelay(t *testing.T) {
	policy := &negativeReconnect{}
	config := implSettings.DefaultConfig("127.0.0.1")
	config.Reconnect = policy
	_, err := InternalConnectCluster(context.Background(), config, nil)
	if err == nil || !strings.Contains(err.Error(), "WithReconnect") {
		t.Fatalf("got %v, want a WithReconnect validation error", err)
	}
	if len(policy.calls) != 1 || policy.calls[0] != 1 {
		t.Fatalf("Delay calls %v, want [1]", policy.calls)
	}
}

// TestProbeReconnectAsksOnce checks that settings whose first delay was
// already asked for, as config.Build does, are not asked again.
func TestProbeReconnectAsksOnce(t *testing.T) {
	policy := &negativeReconnect{}
	config := implSettings.DefaultConfig("127.0.0.1")
	config.Reconnect = policy
	config.ReconnectFirst = implSettings.ReconnectProbe{Delay: time.Second, Again: true, Set: true}
	if err := config.ProbeReconnect(); err != nil || len(policy.calls) != 0 {
		t.Fatalf("ProbeReconnect = %v with calls %v, want the kept answer and no call", err, policy.calls)
	}
}

// TestReconnectSchedule checks that a down host's attempt n waits
// policy.Delay(n): attempt 1 waits Delay(1) after the host is first seen
// down, and the count starts again once the host is up.
func TestReconnectSchedule(t *testing.T) {
	var asked []int
	policy := endpoint.ReconnectFunc(func(attempt int) (time.Duration, bool) {
		asked = append(asked, attempt)
		return time.Duration(attempt) * time.Second, attempt < 3
	})
	schedule := newReconnectSchedule(policy)
	id := cql.NewRandomUUID()
	start := time.Unix(1000, 0)
	at := func(d time.Duration) time.Time { return start.Add(d) }

	if due, _ := schedule.due(id, start); due {
		t.Fatal("a host first seen down was due at once")
	}
	if due, _ := schedule.due(id, at(999*time.Millisecond)); due {
		t.Fatal("attempt 1 was due before Delay(1)")
	}
	if due, _ := schedule.due(id, at(time.Second)); !due {
		t.Fatal("attempt 1 was not due after Delay(1)")
	}
	schedule.attempted(id, at(time.Second))
	if due, _ := schedule.due(id, at(2999*time.Millisecond)); due {
		t.Fatal("attempt 2 was due before Delay(2) after attempt 1")
	}
	if due, _ := schedule.due(id, at(3*time.Second)); !due {
		t.Fatal("attempt 2 was not due Delay(2) after attempt 1")
	}
	schedule.attempted(id, at(3*time.Second))
	if due, _ := schedule.due(id, at(time.Hour)); due {
		t.Fatal("attempt 3 was due though Delay(3) declined")
	}
	if want := []int{1, 2, 3}; !reflect.DeepEqual(asked, want) {
		t.Fatalf("asked for attempts %v, want %v", asked, want)
	}

	schedule.up(id)
	asked = nil
	if due, _ := schedule.due(id, at(time.Hour)); due || !reflect.DeepEqual(asked, []int{1}) {
		t.Fatalf("after the host was up, due = %v asking %v; want attempt 1 scheduled", due, asked)
	}

	negative := newReconnectSchedule(endpoint.ReconnectFunc(func(int) (time.Duration, bool) { return -time.Second, true }))
	if due, neg := negative.due(id, start); due || !neg {
		t.Fatalf("negative delay: due = %v, negative = %v; want false, true", due, neg)
	}
	if due, _ := negative.due(id, at(time.Hour)); due {
		t.Fatal("a negative delay did not stop reconnection")
	}
}
