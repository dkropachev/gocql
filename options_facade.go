// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql

import (
	"errors"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/execopt"
	implBinding "github.com/scylladb/gocql/v2/internal/binding"
	"github.com/scylladb/gocql/v2/internal/link"
	implRouting "github.com/scylladb/gocql/v2/internal/routing"
	implSession "github.com/scylladb/gocql/v2/internal/session"
)

func init() { link.Set(link.CompileUntracked, compileUntracked) }

// compileUntracked is Session.CompileOptions for executions that the
// session's metrics leave out, such as package cqltrace's reads.
func compileUntracked(s *Session, options execopt.Options) (execopt.CompiledOptions, error) {
	o, err := internalOptions(options)
	if err != nil {
		return execopt.CompiledOptions{}, err
	}
	implSession.OptionsData(&o).InternalUntracked = true
	compiled, err := s.internal().CompileOptions(o)
	return execopt.CompiledOptions(compiled), err
}

// internalOptions converts o to the engine's options. It reports no error
// today: what only the public form can get wrong, a Now out of the protocol's
// range, is found when Now is called for an attempt.
func internalOptions(o execopt.Options) (implSession.Options, error) {
	return implSession.Options{
		Retry: o.RetryPolicy, Speculation: o.SpeculationPolicy, Routing: implRouting.EngineOf(o.RoutingPolicy), CQLTraceSampler: o.CQLTraceSampler, Hooks: o.Hooks,
		CustomPayload: o.CustomPayload, ExecutionTimeout: o.ExecutionTimeout, PageTimeout: o.PageTimeout, AttemptTimeout: o.AttemptTimeout,
		Prefetch: prefetchPages(o.Prefetch), PageSize: o.PageSize, Target: o.Target, Partition: o.Partition,
		SerialConsistency: o.SerialConsistency, Consistency: o.Consistency,
		Idempotent: o.Idempotent, CQLTrace: o.CQLTrace, SessionHooks: o.SessionHooks, Now: o.Now,
	}, nil
}

// tooManyStreamWorkerOptions is the error of a PreparedStream.Worker call
// given more than one StreamOptions.
//
//go:noinline
func tooManyStreamWorkerOptions() error {
	return &cql.ValidationError{Field: "options", Err: errors.New("at most one StreamOptions")}
}

func internalStatement[P, R any](s cql.Statement[P, R]) implBinding.Statement[P, R] {
	return implBinding.FromPublic(&s)
}

func internalStreamStatement[P, R any](s cql.StreamStatement[P, R]) implSession.StreamStatement[P, R] {
	return implSession.FromPublicStream(&s)
}

// prefetchPages is the internal prefetch depth of a public override.
func prefetchPages(on cql.Option[bool]) cql.Option[int] {
	if !on.Set {
		return cql.Option[int]{}
	}
	if on.Value {
		return cql.Some(1)
	}
	return cql.Some(0)
}
