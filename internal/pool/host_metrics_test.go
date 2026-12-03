// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package pool

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	endpoint2 "github.com/scylladb/gocql/v2/endpoint"
	"github.com/scylladb/gocql/v2/internal/connectivity"
	"github.com/scylladb/gocql/v2/internal/endpoint"
	logging "github.com/scylladb/gocql/v2/internal/logging"
	"github.com/scylladb/gocql/v2/internal/transport"
	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/metrics"
)

// A host's metrics outlive its pool: a host that goes down keeps its
// counters and is still listed, with no connections, and a pool opened when
// it comes back adds to the same counters. Only InternalForgetHost, as the
// host leaves the cluster, resets them.
func TestHostMetricsSurvivePool(t *testing.T) {
	id := cql.MustParseUUID("9f3b8cab-d382-4c16-9c4c-07283f206bbc")
	host := (endpoint.HostInfoBuilder{HostId: id.String(), ConnectAddress: net.ParseIP("127.0.0.7"), Port: 9042, DataCenter: "dc1", Rack: "r1"}).Build()
	p := &InternalPolicyConnPool{
		InternalServices:      InternalPoolServices{Config: &connectivity.Config{}, Context: context.Background()},
		InternalHostConnPools: map[cql.UUID]*InternalHostConnPool{},
		InternalNumConns:      1,
	}
	defer p.Close()
	snapshot := metadata.HostSnapshot{HostID: id, Address: "127.0.0.7:9042", AddrPort: netip.MustParseAddrPort("127.0.0.7:9042"), Datacenter: "dc1", Rack: "r1", Enabled: true, Up: true}

	hp := p.InternalEnsureHost(&host)
	hp.InternalCounters.Attempts.Add(3)
	hp.InternalCounters.Errors.Add(1)
	hp.InternalCounters.ConnectAttempts.Add(2)
	hp.InternalCounters.Prepares.Add(4)
	hp.InternalCounters.Reprepares.Add(2)
	hp.InternalCounters.PrepareErrors.Add(1)
	// The pool's connections count the streams they orphan through it.
	var owner transport.ConnErrorHandler = hp
	owner.(interface{ InternalCountOrphan() }).InternalCountOrphan()
	(&InternalHostConnPool{}).InternalCountOrphan() // a pool without counters counts nothing

	// The host goes down: its pool is dropped.
	p.InternalRemoveHost(id)
	snapshot.Up = false
	got := p.AppendHostMetrics(nil, []metadata.HostSnapshot{snapshot})
	want := metrics.Host{HostID: id, Address: "127.0.0.7:9042", AddrPort: snapshot.AddrPort, Datacenter: "dc1", Rack: "r1", Enabled: true, Attempts: 3, Errors: 1, ConnectAttempts: 2, Prepares: 4, Reprepares: 2, PrepareErrors: 1, Orphans: 1}
	if len(got) != 1 || got[0] != want {
		t.Fatalf("down host = %+v, want %+v", got, want)
	}

	// It comes back: the new pool counts on.
	snapshot.Up = true
	p.InternalEnsureHost(&host).InternalCounters.Attempts.Add(1)
	got = p.AppendHostMetrics(got[:0], []metadata.HostSnapshot{snapshot})
	if len(got) != 1 || got[0].Attempts != 4 || !got[0].Up || got[0].Shards != 0 {
		t.Fatalf("host back up = %+v, want 4 attempts, up, no shards before a connection", got)
	}

	// It leaves the cluster and returns: the counters start again.
	p.InternalRemoveHost(id)
	p.InternalForgetHost(id)
	p.InternalEnsureHost(&host)
	got = p.AppendHostMetrics(got[:0], []metadata.HostSnapshot{snapshot})
	if len(got) != 1 || got[0].Attempts != 0 || got[0].ConnectAttempts != 0 {
		t.Fatalf("returned host = %+v, want fresh counters", got)
	}

	// A host the metadata holds that never had a pool is listed with zero
	// counters, and a pool for a host the metadata does not hold yet is
	// listed after the metadata's hosts.
	other := metadata.HostSnapshot{HostID: cql.NewRandomUUID(), Enabled: false, Up: true}
	got = p.AppendHostMetrics(got[:0], []metadata.HostSnapshot{other})
	if len(got) != 2 || got[0].HostID != other.HostID || got[0].Enabled || got[0].Attempts != 0 || got[1].HostID != id || got[1].Address != "127.0.0.7:9042" {
		t.Fatalf("hosts = %+v", got)
	}

	// A nil policy pool still lists the metadata's hosts.
	var none *InternalPolicyConnPool
	if got := none.AppendHostMetrics(nil, []metadata.HostSnapshot{other}); len(got) != 1 || got[0].HostID != other.HostID {
		t.Fatalf("nil pool hosts = %+v", got)
	}
}

// InternalConnect counts each dial as a connection attempt and each failed
// one as a connection error, in the counters the host's pools share.
func TestHostConnPoolCountsConnectAttempts(t *testing.T) {
	id := cql.MustParseUUID("9f3b8cab-d382-4c16-9c4c-07283f206bbc")
	host := (endpoint.HostInfoBuilder{HostId: id.String(), ConnectAddress: net.ParseIP("127.0.0.7"), Port: 9042, DataCenter: "dc1", Rack: "r1"}).Build()
	counters := new(HostCounters)
	p := &InternalHostConnPool{InternalHost: &host, InternalConnPicker: convictionPicker{count: 1}, InternalLogger: logging.Nop(), InternalRepairCtx: context.Background(), InternalCounters: counters}
	p.InternalServices = InternalPoolServices{
		Config:       &connectivity.Config{},
		Conviction:   &convictionRecorder{callback: func(endpoint2.ConvictionEvent) bool { return false }},
		Down:         func(*endpoint.HostInfo) {},
		Connected:    func(*InternalHostConnPool) {},
		Reconnection: &ConstantReconnectionPolicy{MaxRetries: 3, Interval: time.Millisecond},
	}
	cause := errors.New("dial failed")
	p.InternalServices.Dial = func(context.Context, *endpoint.HostInfo, transport.ConnErrorHandler, int, int) (*transport.Conn, error) {
		// A temporary error, so that the reconnection policy retries it.
		return nil, &net.OpError{Op: "dial", Err: temporaryError{cause}}
	}
	if err := p.InternalConnect(); !errors.Is(err, cause) {
		t.Fatalf("InternalConnect = %v, want the dial error", err)
	}
	if a, e := counters.ConnectAttempts.Load(), counters.ConnectErrors.Load(); a != 3 || e != 3 {
		t.Fatalf("ConnectAttempts, ConnectErrors = %d, %d; want 3, 3", a, e)
	}
}

// temporaryError is a dial error that net.OpError reports as temporary.
type temporaryError struct{ error }

func (temporaryError) Temporary() bool { return true }
func (temporaryError) Timeout() bool   { return false }
func (e temporaryError) Unwrap() error { return e.error }
