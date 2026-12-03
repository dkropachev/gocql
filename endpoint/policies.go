// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package endpoint

import (
	"crypto/tls"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/metadata"
)

// ReconnectPolicy decides how long to wait before reconnecting to a node.
type ReconnectPolicy interface {
	// Delay returns the wait before the reconnection r describes, or false
	// to give up.
	//
	// Under config.Builder.WithReconnect, r.Source is ReconnectHost
	// and r.Attempt counts a node's reconnections, 1-based, since the node
	// was last marked down; false gives up until the node is reported up
	// again. Attempt 1 starts its delay after the driver first sees the node
	// down, attempt n its delay after attempt n-1, and the count starts
	// again once the node is up. The driver checks for down nodes once a
	// second, or every first delay when that is shorter, so a wait can be
	// longer by up to that period. A node's pool that lost some of its
	// connections is refilled the same way. A negative delay also gives up,
	// and is logged. The driver calls Delay from several goroutines, at each
	// reconnection, and config.Builder.Build calls it once with
	// attempt 1: a negative delay there fails Build with a validation error,
	// and false means down nodes are not reconnected at all. A policy that
	// always returns false turns reconnection off.
	//
	// config.Builder.WithConnectRetry uses a policy for Connect
	// instead: r.Source is ReconnectConnect, r.Attempt counts its failed
	// rounds of contact points and r.Host is zero. Build calls that policy's
	// Delay once too, with attempt 1, rejects a negative delay, and
	// Connect's first retry uses that answer, so the policy sees r.Err, the
	// failed round's error, from attempt 2 on.
	Delay(r Reconnect) (time.Duration, bool)
}

// ReconnectSource names what a ReconnectPolicy is asked about: a node
// (config.Builder.WithReconnect) or Connect's contact points
// (WithConnectRetry). The zero ReconnectSource is ReconnectHost. Later
// releases may add values, so a switch over them needs a default case.
type ReconnectSource uint8

const (
	// ReconnectHost is the reconnection of a node, or the refill of its
	// pool, under config.Builder.WithReconnect.
	ReconnectHost ReconnectSource = iota
	// ReconnectConnect is a retry of Connect's contact points under
	// config.Builder.WithConnectRetry.
	ReconnectConnect
)

// String returns the reconnect source name, or ReconnectSource(n) for a
// value it does not define.
func (s ReconnectSource) String() string {
	switch s {
	case ReconnectHost:
		return "host"
	case ReconnectConnect:
		return "connect"
	default:
		return fmt.Sprintf("ReconnectSource(%d)", uint8(s))
	}
}

// Reconnect describes a reconnection a ReconnectPolicy is asked to delay.
//
// The driver fills it. Its zero value is not one the driver passes:
// Attempt is at least 1. config.Builder.Build's own call carries
// Attempt 1 and Source, with no Host and no Err.
type Reconnect struct {
	// Err is the failure that led to this attempt: Connect's last round
	// under ReconnectConnect, and the node's last failed connection, or
	// its pool's last failed fill, under ReconnectHost. It is nil when
	// there is none yet, as for a node's first attempt after it was
	// reported down, and in Build's call, whose answer Connect's first
	// retry uses.
	Err error
	// Host is the node to reconnect, detached and read-only, under
	// ReconnectHost; it is zero under ReconnectConnect and in Build's call.
	Host metadata.HostSnapshot
	// Attempt is the attempt the delay comes before, 1-based.
	Attempt int
	// Source names which setter's policy is asked.
	Source ReconnectSource
}

// ReconnectFunc adapts a function to ReconnectPolicy, for
// config.Builder.WithReconnect and WithConnectRetry:
//
//	endpoint.ReconnectFunc(func(r endpoint.Reconnect) (time.Duration, bool) {
//		return min(time.Duration(r.Attempt)*time.Second, 10*time.Second), true
//	})
//
// A nil ReconnectFunc panics when called.
type ReconnectFunc func(r Reconnect) (time.Duration, bool)

// Delay calls f.
func (f ReconnectFunc) Delay(r Reconnect) (time.Duration, bool) { return f(r) }

// Backoff is an exponential ReconnectPolicy: attempt n waits Min doubled n-1
// times, capped at Max, for config.Builder.WithReconnect and
// WithConnectRetry. The zero Backoff is the default reconnect policy,
//
//	endpoint.Backoff{}
//
// jittered backoff from 1s to 32s without an attempt limit: a zero Min is 1s,
// a zero Max is 32s and jitter is on unless NoJitter, so setting only
// MaxAttempts keeps the rest of the default. A Max below Min waits Min every
// time. With a zero Max and a Min above 32s, the delay is Min every time: the
// cap is the larger of the default and Min. A negative Min or Max is a
// negative delay, which Validate rejects, so Build refuses it under
// WithReconnect and WithConnectRetry alike.
type Backoff struct {
	// Min is the delay before the first attempt. Zero is 1s.
	Min time.Duration
	// Max caps the delay. Zero is 32s, or Min when that is larger, so a
	// Min above 32s waits Min every time. A Max below Min also waits Min
	// every time. Negative is rejected.
	Max time.Duration
	// MaxAttempts, when positive, gives up after that many attempts: Delay
	// returns false for a later one. Zero or less never gives up.
	MaxAttempts int
	// NoJitter waits exactly the computed delay. By default each delay is a
	// random one from half the computed delay up to it, so that clients
	// reconnecting together spread out.
	NoJitter bool
}

// Validate implements cql.Validator: it rejects a negative Min or Max.
func (b Backoff) Validate() error {
	if b.Min < 0 {
		return fmt.Errorf("endpoint: Backoff.Min must not be negative, got %v", b.Min)
	}
	if b.Max < 0 {
		return fmt.Errorf("endpoint: Backoff.Max must not be negative, got %v", b.Max)
	}
	return nil
}

// Delay returns the wait before r.Attempt, 1-based, and false past
// MaxAttempts. It reads only r.Attempt.
func (b Backoff) Delay(r Reconnect) (time.Duration, bool) {
	attempt := r.Attempt
	if b.MaxAttempts > 0 && attempt > b.MaxAttempts {
		return 0, false
	}
	lo, hi := b.bounds()
	if lo < 0 {
		return lo, true
	}
	hi = max(hi, lo)
	delay := lo
	for n := 1; n < attempt && delay < hi; n++ {
		if delay > hi/2 {
			delay = hi
			break
		}
		delay *= 2
	}
	delay = min(delay, hi)
	if !b.NoJitter && delay > 1 {
		delay = delay/2 + rand.N(delay-delay/2)
	}
	return delay, true
}

// bounds returns Min and Max with their defaults filled in.
func (b Backoff) bounds() (minDelay, maxDelay time.Duration) {
	minDelay, maxDelay = b.Min, b.Max
	if minDelay == 0 {
		minDelay = time.Second
	}
	if maxDelay == 0 {
		maxDelay = 32 * time.Second
	}
	return minDelay, maxDelay
}

// TLSSource supplies the TLS configuration of each new connection, so the
// configuration can change while sessions run. The driver calls TLSConfig on
// every dial, from many goroutines, and copies the result; it must be fast and
// must not return nil. Connections already open keep the configuration they
// were dialed with. Pass a source as config.TLS.Source to
// config.Builder.WithTLS; config.TLSFileSource is a ready-made one. Use
// config.TLS.Config for a fixed configuration. A source that also reports
// its failures implements ReportingTLSSource.
type TLSSource interface {
	// TLSConfig returns the configuration for the next connection. It is
	// called on every dial, from many goroutines; the result is copied and
	// must not be nil.
	TLSConfig() *tls.Config
}

// ReportingTLSSource is a TLSSource that also reports its last failure, as
// config.TLSFileSource does. When config.TLS.Source implements it, the
// driver calls Err after TLSConfig on each dial and logs a rate-limited
// warning on the session's logger whenever Err returns a non-nil error other
// than the one it returned last, such as a reload that failed and kept the
// previous files.
type ReportingTLSSource interface {
	TLSSource
	// Err returns the source's last failure, or nil when it has none. It is
	// called on every dial, from many goroutines, and must be fast.
	Err() error
}

// ConvictionSource names what failed to connect: a pool connection or the
// control connection. The zero ConvictionSource is ConvictionPool. Later
// releases may add values, so a switch over them needs a default case.
type ConvictionSource uint8

const (
	// ConvictionPool is a host pool connection. An event with ShardID set
	// is one shard's connection; an event without it means the pool lost
	// its last connection to the host.
	ConvictionPool ConvictionSource = iota
	// ConvictionControl is the control connection's dial to the host.
	ConvictionControl
)

// String returns the conviction source name, or ConvictionSource(n) for a
// value it does not define.
func (s ConvictionSource) String() string {
	switch s {
	case ConvictionPool:
		return "pool"
	case ConvictionControl:
		return "control"
	default:
		return fmt.Sprintf("ConvictionSource(%d)", uint8(s))
	}
}

// ConvictionEvent describes a connection failure, or a recovery, that a
// ConvictionPolicy receives.
//
// The driver fills it; its zero value is empty.
type ConvictionEvent struct {
	// Err is the connection error; nil in Reset.
	Err error
	// Host is detached, read-only host metadata that may be retained.
	Host metadata.HostSnapshot
	// ShardID is set when the event concerns a connection the pool opened to
	// one shard: a failed attempt to open it or, in Reset, the connection
	// to it opened again. It is the shard the pool asked for; a dialer that
	// cannot target shards connects wherever the server places it.
	ShardID cql.Option[uint32]
	// Source names what failed to connect.
	Source ConvictionSource
}

// ConvictionPolicy decides whether connection failures mark a host down.
// Callbacks run concurrently, some on the goroutine that opens connections,
// so they must not block.
//
// When the pool asks for a specific shard, which takes a shard-aware port and
// a known shard count, it reports each failed attempt to open that connection
// with ShardID set, once per attempt after reconnection retries, before the
// event without ShardID that follows when the host has no connection left. A
// new pool does not know the shard count, so the failure of its first
// connection has no ShardID.
//
// Delivery is at most once: the policy never sees the same event twice, but
// it does not see every failure. A failed shard dial is reported once as a
// shard event and, when it leaves the pool empty, once more in the host event
// above. These failures are never reported:
//   - a pool dial that fails while its pool is being closed, which races the
//     close and is dropped;
//   - control connection setup failures: only the control connection's dial
//     failures while it reconnects reach the policy. A failure to set up a
//     connection it dialled (reading the node's identity, registering for
//     events) is only logged, and Connect returns the failures of the first
//     control connection instead of reporting them;
//   - a failed dial to no particular shard while the pool still has other
//     connections, as when a pool keeps several connections per host.
type ConvictionPolicy interface {
	// AddFailure reports a failure and returns whether to mark the host
	// down. A true verdict on a shard event marks the whole host down once
	// the pool stops filling, even though the pool still has connections
	// to other shards; there is no per-shard down state. A request for a
	// shard without a connection already uses another shard of the host,
	// unless it names a shard or is conditional.
	AddFailure(event ConvictionEvent) bool
	// Reset reports that connections opened again: with ShardID set, the
	// connection to a shard whose failure was reported; without it, the
	// first connection of a pool that had none, such as a new pool at
	// startup or after the host was marked down, or a pool that lost every
	// connection. Implementations should clear the matching state.
	Reset(event ConvictionEvent)
}
