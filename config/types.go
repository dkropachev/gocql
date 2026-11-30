// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package config

import (
	"fmt"
	"sync"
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
// fields are for reading, and nothing takes a Profile: to run with other
// defaults, derive a ProfileBuilder from it with Builder, or start one with
// NewProfile, and pass the builder to ConfigBuilder.WithDefaultProfile or
// execopt.Options.Profile. Policy objects stay shared with the profile they
// came from.
//
// The zero Profile, like a literal such as config.Profile{PageSize: 1000},
// holds zero fields instead of the driver's defaults (consistency ANY, no
// retries, no prefetch), so a builder derived from it fails
// ProfileBuilder.Validate.
type Profile struct {
	// Retry is the retry policy; nil is the default, retry.Safe{MaxAttempts:
	// 3}, as for ProfileBuilder.WithRetry. retry.NeverRetry{} disables retries.
	Retry retry.Policy
	// Routing is the routing policy; nil is the default policy, as for
	// ProfileBuilder.WithRouting.
	Routing routing.Policy
	// Speculation is the speculative execution policy; nil disables it.
	Speculation retry.SpeculationPolicy
	// CQLTraceSampler, when not nil, is asked once per request, as it is
	// admitted, whether to record a CQL trace session of its attempts, as
	// execopt.Options.CQLTrace does for every request it is set on; see
	// ProfileBuilder.WithCQLTraceSampler.
	CQLTraceSampler func(routing.Info) bool
	// Timeout bounds one execution, retries included, and PageTimeout the
	// fetch of one page. Zero means no limit.
	Timeout, PageTimeout time.Duration
	// PageSize is the rows per page, 1 to cql.Unpaged; cql.Unpaged requests
	// the whole result in one response.
	PageSize int
	// SerialConsistency is the serial consistency of conditional statements,
	// SERIAL or LOCAL_SERIAL; unset is the default, LOCAL_SERIAL. Every
	// request carries one.
	SerialConsistency cql.Option[cql.Consistency]
	// Consistency is the consistency level.
	Consistency cql.Consistency
	// Idempotent marks every ordinary statement the profile runs safe to
	// run more than once, as cql.Statement.Idempotent marks one; false
	// leaves each statement's own. It does not mark a conditional
	// statement, a SERIAL or LOCAL_SERIAL read, or a counter write, which
	// replaying could apply twice: only the statement's own Idempotent or
	// execopt.Options.Idempotent marks those. execopt.Options.Idempotent
	// overrides it for one execution.
	Idempotent bool
	// Prefetch makes Rows request the next page as soon as a page arrives,
	// as ProfileBuilder.WithPrefetch describes.
	Prefetch bool
	// built reports that the driver returned the profile.
	built bool
}

// Builder returns a ProfileBuilder that starts from p's values, so a profile
// can be derived from another, such as gocql.Session.DefaultProfile:
//
//	reads := session.DefaultProfile().Builder().WithConsistency(cql.ConsistencyOne)
//	opts, err := session.CompileOptions(execopt.Options{Profile: reads})
//
// Changes to the builder do not reach p. A builder derived from a Profile
// the driver did not return, such as a literal or the zero Profile, fails
// ProfileBuilder.Validate, and WithDefaultProfile and execopt.Options.Profile
// reject it the same way.
func (p Profile) Builder() *ProfileBuilder {
	return &ProfileBuilder{profile: internalProfile(p), started: true}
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

// defaultRouting is the policy of a Profile whose Routing was set to nil
// after the driver returned it, shared so that converting such a profile allocates none.
var defaultRouting = sync.OnceValue(implSettings.DefaultRouting)

func internalProfile(p Profile) implSettings.Profile {
	v := implSettings.Profile{Retry: p.Retry, Routing: implRouting.EngineOf(p.Routing), Speculation: p.Speculation,
		Timeout: p.Timeout, PageTimeout: p.PageTimeout, Prefetch: prefetchPages(p.Prefetch),
		SerialConsistency: p.SerialConsistency, Consistency: p.Consistency, Idempotent: p.Idempotent,
		CQLTraceSampler: p.CQLTraceSampler}
	if !v.SerialConsistency.Set {
		v.SerialConsistency = cql.Some(cql.ConsistencyLocalSerial)
	}
	v.InternalSetPageSize(p.PageSize)
	if v.Retry == nil {
		v.Retry = defaultRetry
	}
	if v.Routing == nil {
		v.Routing = defaultRouting()
	}
	if !p.built {
		v.InternalMarkUnbuilt()
	}
	return v
}

// defaultRetry is the retry policy of a Profile whose Retry is nil.
var defaultRetry = implSettings.InternalDefaultProfile().Retry

func publicProfile(p implSettings.Profile) Profile {
	return Profile{Retry: p.Retry, Routing: implRouting.PublicPolicy(p.Routing), Speculation: p.Speculation,
		Timeout: p.Timeout, PageTimeout: p.PageTimeout, Prefetch: p.Prefetch != 0,
		PageSize: int(p.PageSize), SerialConsistency: p.SerialConsistency, Consistency: p.Consistency,
		Idempotent: p.Idempotent, CQLTraceSampler: p.CQLTraceSampler, built: p.InternalBuilt()}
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
	link.Set(link.ProfileBuilderToEngine, (*ProfileBuilder).engineProfile)
}
