// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package pool

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/internal/connectivity"
	"github.com/scylladb/gocql/v2/internal/endpoint"
	"github.com/scylladb/gocql/v2/internal/transport"
)

// shardedConn is a connection to shard of a host with shards shards.
func shardedConn(shard, shards int) *transport.Conn {
	var features endpoint.ScyllaConnectionFeatures
	endpoint.ScyllaHostFeaturesData(&features.ScyllaHostFeatures).InternalNrShards = shards
	endpoint.ScyllaConnectionFeaturesData(&features).InternalShard = shard
	return &transport.Conn{InternalScyllaSupported: features}
}

// TestUsesShardAwarePort checks when a picker reports that it opens
// connections through the shard-aware port, as metrics.Host.ShardAwarePort
// reports it: not when the session turns it off, for an unsharded host, or
// while the fallback after a connection landed on the wrong shard lasts.
func TestUsesShardAwarePort(t *testing.T) {
	t.Run("Typed", func(t *testing.T) {
		options := connectivity.PoolOptions{ConnectionsPerShard: 1, AdvancedShardAwareness: connectivity.AdvancedShardAwarenessOptions{Enabled: true}}
		p, err := InternalNewTypedConnPicker(shardedConn(0, 4), options)
		if err != nil {
			t.Fatal(err)
		}
		if !p.usesShardAwarePort() {
			t.Fatal("a sharded host's picker does not use the shard-aware port")
		}
		p.fallbackUntil = time.Now().Add(time.Minute)
		if p.usesShardAwarePort() {
			t.Fatal("the picker uses the shard-aware port during the fallback")
		}
		p.fallbackUntil = time.Time{}
		p.options.AdvancedShardAwareness.Enabled = false
		if p.usesShardAwarePort() {
			t.Fatal("the picker uses the shard-aware port the session turned off")
		}
		single, err := InternalNewTypedConnPicker(shardedConn(0, 1), options)
		if err != nil {
			t.Fatal(err)
		}
		if single.usesShardAwarePort() {
			t.Fatal("an unsharded host's picker uses the shard-aware port")
		}
	})
	t.Run("Scylla", func(t *testing.T) {
		p := &InternalScyllaConnPicker{InternalNrShards: 4, InternalDisableShardAwarePortUntil: new(atomic.Pointer[time.Time])}
		if !p.usesShardAwarePort() {
			t.Fatal("a sharded host's picker does not use the shard-aware port")
		}
		until := time.Now().Add(time.Minute)
		p.InternalDisableShardAwarePortUntil.Store(&until)
		if p.usesShardAwarePort() {
			t.Fatal("the picker uses the shard-aware port during the fallback")
		}
		p.InternalDisableShardAwarePortUntil.Store(nil)
		p.InternalShardAwarePortDisabled = true
		if p.usesShardAwarePort() {
			t.Fatal("the picker uses the shard-aware port the session turned off")
		}
	})
	t.Run("Pool", func(t *testing.T) {
		options := connectivity.PoolOptions{ConnectionsPerShard: 1, AdvancedShardAwareness: connectivity.AdvancedShardAwarenessOptions{Enabled: true}}
		p, err := InternalNewTypedConnPicker(shardedConn(0, 4), options)
		if err != nil {
			t.Fatal(err)
		}
		host := (endpoint.HostInfoBuilder{}).Build()
		pool := &InternalHostConnPool{InternalHost: &host, InternalConnPicker: p}
		if pool.shardAwarePort() {
			t.Fatal("a host that advertises no shard-aware port uses one")
		}
		var features endpoint.ScyllaHostFeatures
		endpoint.ScyllaHostFeaturesData(&features).InternalNrShards = 4
		endpoint.ScyllaHostFeaturesData(&features).InternalShardAwarePort = 19042
		endpoint.InternalHostInfoSetScyllaFeatures(&host, features)
		if !pool.shardAwarePort() {
			t.Fatal("a host that advertises a shard-aware port does not use it")
		}
		pool.InternalConnPicker = InternalNopConnPicker{}
		if pool.shardAwarePort() {
			t.Fatal("a pool without a sharded picker uses the shard-aware port")
		}
	})
}
