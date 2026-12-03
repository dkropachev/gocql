// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql

import (
	"errors"
	"fmt"
	"math"
	"time"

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

// internalOptions converts o to the engine's options, validating what only
// the public form can get wrong: a Now out of the protocol's range.
func internalOptions(o execopt.Options) (implSession.Options, error) {
	v := implSession.Options{
		Retry: o.RetryPolicy, Speculation: o.SpeculationPolicy, Routing: implRouting.EngineOf(o.RoutingPolicy), CQLTraceSampler: o.CQLTraceSampler, Hooks: o.Hooks,
		CustomPayload: o.CustomPayload, ExecutionTimeout: o.ExecutionTimeout, PageTimeout: o.PageTimeout, AttemptTimeout: o.AttemptTimeout,
		Prefetch: prefetchPages(o.Prefetch), PageSize: o.PageSize, Target: o.Target, Partition: o.Partition,
		SerialConsistency: o.SerialConsistency, Consistency: o.Consistency,
		Idempotent: o.Idempotent, CQLTrace: o.CQLTrace, SessionHooks: o.SessionHooks,
	}
	if o.Now.Set {
		seconds := o.Now.Value.Unix()
		if seconds < math.MinInt32 || seconds > math.MaxInt32 {
			return implSession.Options{}, nowRange(o.Now.Value)
		}
		v.Now = cql.Some(int32(seconds))
	}
	return v, nil
}

// nowRange is the error of an execopt.Options.Now whose seconds since the
// Unix epoch do not fit the protocol's int32.
//
//go:noinline
func nowRange(now time.Time) error {
	return &cql.ValidationError{Field: "Now", Err: fmt.Errorf("%v is outside the seconds since the Unix epoch an int32 holds", now)}
}

// pageSize32 checks a RunPage page size, which the protocol carries as an
// int32: a negative one, or one above cql.Unpaged, is a cql.ValidationError
// inside a not-executed cqlerr.ExecutionError, as RunPage refuses the call
// before sending anything.
func pageSize32(pageSize int) (int32, error) {
	if pageSize < 0 || pageSize > cql.Unpaged {
		return 0, pageSizeRange()
	}
	return int32(pageSize), nil
}

// pageSizeRange is the error of a page size out of range.
//
//go:noinline
func pageSizeRange() error {
	return implSession.InternalNotSent(&cql.ValidationError{Field: "pageSize", Err: errors.New("must not be negative or above cql.Unpaged")})
}

// readPageSizeRange is the error of a ReadPage pageSize out of range.
//
//go:noinline
func readPageSizeRange() error {
	return implSession.InternalNotSent(&cql.ValidationError{Field: "pageSize", Err: errors.New("must be positive and at most cql.Unpaged")})
}

// tooManyStreamWorkerOptions is the error of a PreparedStream.Worker call
// given more than one StreamOptions.
//
//go:noinline
func tooManyStreamWorkerOptions() error {
	return &cql.ValidationError{Field: "options", Err: errors.New("at most one StreamOptions")}
}

// oneOption returns the optional execopt.CompiledOptions of a call, the zero
// one when it passes none, and false when it passes more than one.
func oneOption(options []execopt.CompiledOptions) (implSession.CompiledOptions, bool) {
	switch len(options) {
	case 0:
		return implSession.CompiledOptions{}, true
	case 1:
		return implSession.CompiledOptions(options[0]), true
	default:
		return implSession.CompiledOptions{}, false
	}
}

// tooManyOptions is the error of a call that sends nothing, such as
// Prepared.Routing, given more than one CompiledOptions: the bare
// cql.ValidationError. It and the helpers below stay out of line to keep the
// error path out of the facade methods.
//
//go:noinline
func tooManyOptions() error {
	return &cql.ValidationError{Field: "options", Err: errors.New("at most one CompiledOptions")}
}

// tooManyOptionsUnsent is the error of an execution given more than one
// CompiledOptions: tooManyOptions inside a not-executed
// cqlerr.ExecutionError, as for every refusal before a request is sent.
//
//go:noinline
func tooManyOptionsUnsent() error {
	return implSession.InternalNotSent(tooManyOptions())
}

// tooManyOptionsResult returns tooManyOptionsUnsent with its execution
// result.
//
//go:noinline
func tooManyOptionsResult() (cql.Result, error) {
	err := tooManyOptionsUnsent()
	return implSession.InternalExecutionErrorResult(err), err
}

// tooManyOptionsFound returns tooManyOptionsResult for a call that reports
// whether a row was found.
//
//go:noinline
func tooManyOptionsFound() (bool, cql.Result, error) {
	r, err := tooManyOptionsResult()
	return false, r, err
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
