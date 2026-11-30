// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package config

import (
	"fmt"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/link"
	implRouting "github.com/scylladb/gocql/v2/internal/routing"
	implSettings "github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/retry"
	"github.com/scylladb/gocql/v2/routing"
)

// Profile is a read-only snapshot of execution defaults, as
// Config.DefaultProfile and gocql.Session.DefaultProfile return them. Its
// methods read its settings, and nothing takes a Profile: to run with other
// session defaults, derive a ProfileBuilder from it with Builder, or start
// one with NewProfile, and pass the builder to
// ConfigBuilder.WithDefaultProfile; to change a setting for some executions,
// set the matching execopt.Options field. Policy objects stay shared with the
// profile they came from, and copies of a Profile share its snapshot.
//
// The zero Profile, which the zero Config returns, holds no settings: its
// methods return zero values instead of the driver's defaults (consistency
// ANY, no retries, no prefetch), and a builder derived from it fails
// ProfileBuilder.Validate.
type Profile struct {
	p *implSettings.Profile
}

// get returns the snapshot of p, the zero settings for the zero Profile.
func (p Profile) get() *implSettings.Profile {
	if p.p == nil {
		return &zeroProfile
	}
	return p.p
}

// zeroProfile is the settings of the zero Profile.
var zeroProfile implSettings.Profile

// Retry returns the retry policy, nil for the zero Profile. See
// ProfileBuilder.WithRetry.
func (p Profile) Retry() retry.Policy { return p.get().Retry }

// Routing returns the routing policy, nil for the zero Profile. See
// ProfileBuilder.WithRouting.
func (p Profile) Routing() routing.Policy { return implRouting.PublicPolicy(p.get().Routing) }

// Speculation returns the speculative execution policy; nil disables it.
func (p Profile) Speculation() retry.SpeculationPolicy { return p.get().Speculation }

// CQLTraceSampler returns the function asked once per request, as it is
// admitted, whether to record a CQL trace session of its attempts, or nil;
// see ProfileBuilder.WithCQLTraceSampler.
func (p Profile) CQLTraceSampler() func(routing.Info) bool { return p.get().CQLTraceSampler }

// ExecutionTimeout returns the bound on one execution, retries, pages and
// the time between pages included; zero means no limit. See
// ProfileBuilder.WithExecutionTimeout.
func (p Profile) ExecutionTimeout() time.Duration { return p.get().ExecutionTimeout }

// PageTimeout returns the bound on fetching one page, retries included;
// zero means no limit. See ProfileBuilder.WithPageTimeout.
func (p Profile) PageTimeout() time.Duration { return p.get().PageTimeout }

// PageSize returns the rows per page, 1 to cql.Unpaged; cql.Unpaged
// requests the whole result in one response.
func (p Profile) PageSize() int { return int(p.get().PageSize) }

// SerialConsistency returns the serial consistency of conditional
// statements, SERIAL or LOCAL_SERIAL. Every request carries one.
func (p Profile) SerialConsistency() cql.Consistency { return p.get().SerialConsistency.Value }

// Consistency returns the consistency level.
func (p Profile) Consistency() cql.Consistency { return p.get().Consistency }

// Idempotent reports whether every ordinary statement the profile runs is
// marked safe to run more than once, as cql.Statement.Idempotent marks one;
// false leaves each statement's own. See ProfileBuilder.WithIdempotent.
func (p Profile) Idempotent() bool { return p.get().Idempotent }

// Prefetch reports whether Rows request the next page as soon as a page
// arrives, as ProfileBuilder.WithPrefetch describes.
func (p Profile) Prefetch() bool { return p.get().Prefetch != 0 }

// Builder returns a ProfileBuilder that starts from p's values, so a profile
// can be derived from another, such as gocql.Session.DefaultProfile:
//
//	profile := session.DefaultProfile().Builder().WithPageSize(1000)
//	cfg, err := config.New(config.ScyllaV4, "10.0.0.1").WithDefaultProfile(profile).Build()
//
// Changes to the builder do not reach p. The builder of the zero Profile is
// a zero ProfileBuilder, which ProfileBuilder.Validate and WithDefaultProfile
// reject.
func (p Profile) Builder() *ProfileBuilder {
	if p.p == nil {
		return &ProfileBuilder{}
	}
	return &ProfileBuilder{profile: *p.p, started: true}
}

// Limits caps what a session accepts from servers and keeps for paging, as
// ConfigBuilder.WithLimits sets. A zero field keeps the driver's default for
// that limit, so the zero Limits is the defaults.
type Limits struct {
	// MaxFrameBytes caps a received frame's size, at most 2 GiB - 1.
	// Default 256 MiB.
	MaxFrameBytes int64
	// MaxDecompressedBytes caps a frame's decompressed size, at most
	// 2 GiB - 1. Default 256 MiB.
	MaxDecompressedBytes int64
	// MaxPagingStateBytes caps the paging states one execution keeps to
	// detect a server that repeats a state, and the token a RunPage call may
	// resume from. Default 16 MiB.
	MaxPagingStateBytes int64
	// MaxMetadataDepth caps the nesting depth of result type metadata, at
	// most 128. Default 64.
	MaxMetadataDepth int
	// MaxPagingStates caps the paging states a session keeps. Default 65536.
	MaxPagingStates int
	// MaxRequestsPerConnection caps the requests in flight on one
	// connection, at most 32768. Default 32768.
	MaxRequestsPerConnection int
	// MaxOrphanedStreams caps the streams of one connection that cancelled
	// requests abandoned before the connection is recycled. Default 1024.
	MaxOrphanedStreams int
}

// SchemaChangeWait is what a statement that changes the schema waits for
// before it returns, as SchemaChange.Wait chooses. The zero
// SchemaChangeWait is SchemaChangeWaitNone; the default, an unset
// SchemaChange.Wait, is SchemaChangeWaitRefresh. Later releases may add
// values, so a switch over them needs a default case.
type SchemaChangeWait uint8

const (
	// SchemaChangeWaitNone returns as soon as the coordinator answers. Call
	// gocql.Session.AwaitSchemaAgreement where agreement matters; schema
	// events still reload metadata in the background.
	SchemaChangeWaitNone SchemaChangeWait = iota
	// SchemaChangeWaitAgreement waits for the nodes to agree on the schema,
	// so a statement that uses the change on any node finds it.
	SchemaChangeWaitAgreement
	// SchemaChangeWaitRefresh waits for agreement and then reloads the
	// changed keyspace's metadata, so Session.Metadata and routing see the
	// change when the statement returns.
	SchemaChangeWaitRefresh
)

// String returns "none", "agreement" or "refresh", or SchemaChangeWait(n)
// for a value it does not define.
func (w SchemaChangeWait) String() string {
	switch w {
	case SchemaChangeWaitNone:
		return "none"
	case SchemaChangeWaitAgreement:
		return "agreement"
	case SchemaChangeWaitRefresh:
		return "refresh"
	default:
		return fmt.Sprintf("SchemaChangeWait(%d)", uint8(w))
	}
}

// SchemaAgreementHosts is which hosts schema agreement waits for, as
// SchemaChange.Hosts chooses. The zero SchemaAgreementHosts is
// SchemaAgreementUpHosts, the default. Later releases may add values, so a
// switch over them needs a default case.
type SchemaAgreementHosts uint8

const (
	// SchemaAgreementUpHosts waits for the hosts the host filter accepts
	// and the driver considers up. A host that is down is skipped, so a
	// node outage, such as during a rolling restart, does not stall every
	// schema change until the agreement timeout. A down host that comes
	// back with an older schema pulls the newer one from its peers. The
	// coordinator of a schema change is always waited for.
	SchemaAgreementUpHosts SchemaAgreementHosts = iota
	// SchemaAgreementAllHosts waits for every host the host filter accepts,
	// up or down: a down host blocks agreement until it comes back or the
	// agreement timeout ends.
	SchemaAgreementAllHosts
)

// String returns "up" or "all", or SchemaAgreementHosts(n) for a value it
// does not define.
func (h SchemaAgreementHosts) String() string {
	switch h {
	case SchemaAgreementUpHosts:
		return "up"
	case SchemaAgreementAllHosts:
		return "all"
	default:
		return fmt.Sprintf("SchemaAgreementHosts(%d)", uint8(h))
	}
}

func publicProfile(p implSettings.Profile) Profile {
	return Profile{p: &p}
}

// prefetchPages is the internal prefetch depth of the public flag.
func prefetchPages(on bool) int {
	if on {
		return 1
	}
	return 0
}

func init() {
	link.Set(link.ConfigResolve, Config.resolved)
	link.Set(link.ProfileFromEngine, publicProfile)
}
