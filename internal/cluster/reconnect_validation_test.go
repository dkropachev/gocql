// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cluster

import (
	"context"
	"errors"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/endpoint"
	implEndpoint "github.com/scylladb/gocql/v2/internal/endpoint"
	implSettings "github.com/scylladb/gocql/v2/internal/settings"
)

type negativeReconnect struct{ calls []int }

func (p *negativeReconnect) Delay(r endpoint.Reconnect) (time.Duration, bool) {
	attempt := r.Attempt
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
// down, and the count starts again once the host is up. The policy sees the
// host and the error of the attempt before, under ReconnectHost.
func TestReconnectSchedule(t *testing.T) {
	var asked []int
	var seen []endpoint.Reconnect
	policy := endpoint.ReconnectFunc(func(r endpoint.Reconnect) (time.Duration, bool) {
		attempt := r.Attempt
		asked = append(asked, attempt)
		seen = append(seen, r)
		return time.Duration(attempt) * time.Second, attempt < 3
	})
	schedule := newReconnectSchedule(policy)
	id := cql.NewRandomUUID()
	host := implEndpoint.HostInfoBuilder{ConnectAddress: net.ParseIP("10.0.0.7"), Port: 9042, HostId: id.String()}.Build()
	failed := errors.New("connection refused")
	start := time.Unix(1000, 0)
	at := func(d time.Duration) time.Time { return start.Add(d) }

	if due, _ := schedule.due(id, &host, start); due {
		t.Fatal("a host first seen down was due at once")
	}
	if due, _ := schedule.due(id, &host, at(999*time.Millisecond)); due {
		t.Fatal("attempt 1 was due before Delay(1)")
	}
	if due, _ := schedule.due(id, &host, at(time.Second)); !due {
		t.Fatal("attempt 1 was not due after Delay(1)")
	}
	schedule.attempted(id, &host, failed, at(time.Second))
	if due, _ := schedule.due(id, &host, at(2999*time.Millisecond)); due {
		t.Fatal("attempt 2 was due before Delay(2) after attempt 1")
	}
	if due, _ := schedule.due(id, &host, at(3*time.Second)); !due {
		t.Fatal("attempt 2 was not due Delay(2) after attempt 1")
	}
	schedule.attempted(id, &host, failed, at(3*time.Second))
	if due, _ := schedule.due(id, &host, at(time.Hour)); due {
		t.Fatal("attempt 3 was due though Delay(3) declined")
	}
	if want := []int{1, 2, 3}; !reflect.DeepEqual(asked, want) {
		t.Fatalf("asked for attempts %v, want %v", asked, want)
	}
	for i, r := range seen {
		if r.Source != endpoint.ReconnectHost || r.Host.HostID != id || (i == 0) != (r.Err == nil) || (i > 0 && !errors.Is(r.Err, failed)) {
			t.Fatalf("call %d = %+v, want the host, ReconnectHost, and the last error after the first attempt", i, r)
		}
	}

	schedule.up(id)
	asked = nil
	if due, _ := schedule.due(id, &host, at(time.Hour)); due || !reflect.DeepEqual(asked, []int{1}) {
		t.Fatalf("after the host was up, due = %v asking %v; want attempt 1 scheduled", due, asked)
	}

	negative := newReconnectSchedule(endpoint.ReconnectFunc(func(endpoint.Reconnect) (time.Duration, bool) { return -time.Second, true }))
	if due, neg := negative.due(id, &host, start); due || !neg {
		t.Fatalf("negative delay: due = %v, negative = %v; want false, true", due, neg)
	}
	if due, _ := negative.due(id, &host, at(time.Hour)); due {
		t.Fatal("a negative delay did not stop reconnection")
	}
}
