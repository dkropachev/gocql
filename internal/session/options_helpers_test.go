// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"errors"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/routing"
	"github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/retry"
)

// testOptions freezes v, failing loudly on values a test meant to be valid.
func testOptions(v Options) CompiledOptions {
	o, err := NewCompiledOptions(nil, v)
	if err != nil {
		panic(err)
	}
	return o
}

// hasErrorType reports whether err's tree holds an error of type E.
func hasErrorType[E error](err error) bool {
	_, ok := errors.AsType[E](err)
	return ok
}

// goroutineRouting is the default routing policy under a type the direct
// path does not know, which keeps attempts on goroutines of their own.
type goroutineRouting struct{ routing.RoutingPolicy }

// generalPathProfile keeps executions on the general path: attempts run on
// goroutines of their own, so a blocked observer keeps an execution
// draining after its caller returned. On the direct path, and for the first
// attempt of a speculating execution, observers run on the caller.
func generalPathProfile() *settings.Profile {
	base := settings.DefaultConfig("localhost")
	p := *base.DefaultProfile
	p.Routing = goroutineRouting{base.DefaultProfile.Routing}
	return &p
}

// withProfile returns o with each setting of p that o leaves unset, as
// options that name every setting of p override a session's default
// profile. A nil p returns o.
func withProfile(o Options, p *settings.Profile) Options {
	if p == nil {
		return o
	}
	if o.Retry == nil {
		o.Retry = p.Retry
	}
	if o.Speculation == nil {
		o.Speculation = p.Speculation
		if o.Speculation == nil {
			o.Speculation = retry.NoSpeculation{}
		}
	}
	if o.Routing == nil {
		o.Routing = p.Routing
	}
	if o.CQLTraceSampler == nil {
		o.CQLTraceSampler = p.CQLTraceSampler
	}
	if !o.Consistency.Set {
		o.Consistency = cql.Some(p.Consistency)
	}
	if !o.SerialConsistency.Set && p.SerialConsistency.Set {
		o.SerialConsistency = p.SerialConsistency
	}
	if !o.ExecutionTimeout.Set {
		o.ExecutionTimeout = cql.Some(p.ExecutionTimeout)
	}
	if !o.PageTimeout.Set {
		o.PageTimeout = cql.Some(p.PageTimeout)
	}
	// Paging is set only where p differs from the default profile, since
	// a batch rejects paging options.
	defaults := settings.InternalDefaultProfile()
	if !o.PageSize.Set && p.PageSize != defaults.PageSize {
		o.PageSize = cql.Some(int(p.PageSize))
	}
	if !o.Prefetch.Set && p.Prefetch != defaults.Prefetch && o.PageSize != cql.Some(cql.Unpaged) {
		o.Prefetch = cql.Some(p.Prefetch)
	}
	if !o.Idempotent.Set && p.Idempotent {
		o.Idempotent = cql.Some(true)
	}
	return o
}
