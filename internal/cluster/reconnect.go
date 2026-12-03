// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cluster

import (
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/endpoint"
	implEndpoint "github.com/scylladb/gocql/v2/internal/endpoint"
	logging "github.com/scylladb/gocql/v2/internal/logging"
	implSettings "github.com/scylladb/gocql/v2/internal/settings"
)

// startReconnectingDownedHosts starts the loop that reopens the pools of down
// hosts, paced by the session's reconnect policy. A policy whose first delay,
// which the configuration asked for once (settings.Config.ProbeReconnect),
// declines to retry starts no loop: down hosts then come back only through
// status and topology events. So does no policy, which only internal
// settings have.
func (s *Core) startReconnectingDownedHosts() {
	owner := s.CurrentExecution()
	if owner == nil {
		return
	}
	config := owner.ConfigSnapshot()
	policy, first := config.Reconnect, config.ReconnectFirst
	if policy == nil || !first.Set || !first.Again {
		return
	}
	delay := first.Delay
	// A session worker, so Close joins the loop after cancelling its ctx.
	s.Peripheral().InternalStartWorker(func() { s.reconnectTypedDownedHosts(policy, max(delay, time.Millisecond)) })
}

// reconnectTypedDownedHosts keeps independent bounded backoff state for each host.
func (s *Core) reconnectTypedDownedHosts(policy implSettings.ReconnectPolicy, initial time.Duration) {
	schedule := newReconnectSchedule(policy)
	warnNegative := func(host *implEndpoint.HostInfo) {
		s.logger().Warn("reconnect policy returned a negative delay; not reconnecting host", logging.KeyHost, host.ConnectAddress().String())
	}
	tick := min(max(initial, time.Millisecond), time.Second)
	timer := time.NewTicker(tick)
	defer timer.Stop()
	for {
		select {
		case <-s.privateStorage.InternalCtx.Done():
			return
		case now := <-timer.C:
			for _, host := range s.privateStorage.InternalHostSource.InternalGetHostsList() {
				id := implEndpoint.InternalHostInfoHostUUID(host)
				if host.IsUp() {
					schedule.up(id)
					continue
				}
				due, negative := schedule.due(id, host, now)
				if negative {
					warnNegative(host)
				}
				if !due {
					continue
				}
				if s.privateStorage.InternalCtx.Err() != nil {
					return
				}
				if !s.poolable(host) {
					continue // a request that routes there opens its pool
				}
				err := s.privateStorage.InternalPool.InternalAddHost(host) // the pool logs its failures
				if schedule.attempted(id, host, err, now) {
					warnNegative(host)
				}
			}
		}
	}
}

// reconnectSchedule paces the reconnection of each down host by the
// reconnect policy: attempt n starts policy.Delay(n) after the host was first
// seen down, for n == 1, or after attempt n-1. The count starts again once
// the host is up.
type reconnectSchedule struct {
	policy implSettings.ReconnectPolicy
	hosts  map[cql.UUID]reconnectState
}

type reconnectState struct {
	next    time.Time
	attempt int // attempts made
	stopped bool
}

func newReconnectSchedule(policy implSettings.ReconnectPolicy) *reconnectSchedule {
	return &reconnectSchedule{policy: policy, hosts: make(map[cql.UUID]reconnectState)}
}

// up forgets a host that is up again.
func (r *reconnectSchedule) up(id cql.UUID) { delete(r.hosts, id) }

// due reports whether the down host id is due its next attempt at now. The
// first time it sees the host down it schedules attempt 1 policy.Delay(1)
// later instead; negative reports that the policy gave a negative delay
// then, which stops the host's reconnection.
func (r *reconnectSchedule) due(id cql.UUID, host *implEndpoint.HostInfo, now time.Time) (due, negative bool) {
	state, seen := r.hosts[id]
	if !seen {
		return false, r.schedule(id, host, nil, state, now)
	}
	return !state.stopped && !now.Before(state.next), false
}

// attempted records that the host id was reconnected at now, failing with
// err, and schedules its next attempt; it reports whether the policy gave a
// negative delay.
func (r *reconnectSchedule) attempted(id cql.UUID, host *implEndpoint.HostInfo, err error, now time.Time) (negative bool) {
	state := r.hosts[id]
	state.attempt++
	return r.schedule(id, host, err, state, now)
}

func (r *reconnectSchedule) schedule(id cql.UUID, host *implEndpoint.HostInfo, err error, state reconnectState, now time.Time) (negative bool) {
	snapshot, _ := implEndpoint.SnapshotHost(host)
	delay, again := r.policy.Delay(endpoint.Reconnect{Attempt: state.attempt + 1, Host: snapshot, Err: err, Source: endpoint.ReconnectHost})
	state.stopped = !again || delay < 0
	state.next = now.Add(max(delay, time.Millisecond))
	r.hosts[id] = state
	return delay < 0
}
