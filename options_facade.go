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
	implSession "github.com/scylladb/gocql/v2/internal/session"
	implSettings "github.com/scylladb/gocql/v2/internal/settings"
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
// the public form can get wrong: a Now out of the protocol's range and the
// builder of Profile.
func internalOptions(o execopt.Options) (implSession.Options, error) {
	v := implSession.Options{
		Retry: o.Retry, Speculation: o.Speculation, Observer: o.Observer, Keyspace: o.Keyspace,
		CustomPayload: o.CustomPayload, Timeout: o.Timeout, PageTimeout: o.PageTimeout,
		Prefetch: prefetchPages(o.Prefetch), PageSize: o.PageSize, ShardID: o.ShardID,
		SerialConsistency: o.SerialConsistency, Consistency: o.Consistency,
		HostID: o.HostID, Idempotent: o.Idempotent, CQLTrace: o.CQLTrace,
		NoSessionObserver: o.NoSessionObserver, AnyShardFallback: o.AnyShardFallback,
	}
	if o.Now.Set {
		seconds := o.Now.Value.Unix()
		if seconds < math.MinInt32 || seconds > math.MaxInt32 {
			return implSession.Options{}, nowRange(o.Now.Value)
		}
		v.Now = cql.Some(int32(seconds))
	}
	if o.Profile != nil {
		// The only copy of the caller's profile: compiling keeps it.
		profile, err := implSettings.InternalProfileFromBuilder(o.Profile)
		if err != nil {
			return implSession.Options{}, err
		}
		v.Profile = &profile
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
// int32: a negative one, or one above cql.Unpaged, is a cql.ValidationError.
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
	return &cql.ValidationError{Field: "page size", Err: errors.New("must not be negative or above cql.Unpaged")}
}

// tooManyPrepareOptions is the error of a call given more than one
// PrepareOptions.
//
//go:noinline
func tooManyPrepareOptions() error {
	return &cql.ValidationError{Field: "options", Err: errors.New("at most one PrepareOptions")}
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

// tooManyOptions is the error of a call given more than one CompiledOptions.
// It and the helpers below stay out of line to keep the error path out of the
// facade methods.
//
//go:noinline
func tooManyOptions() error {
	return &cql.ValidationError{Field: "options", Err: errors.New("at most one CompiledOptions")}
}

// tooManyOptionsResult returns tooManyOptions with its execution result.
//
//go:noinline
func tooManyOptionsResult() (cql.Result, error) {
	err := tooManyOptions()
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
	return implBinding.Statement[P, R]{CQL: s.CQL, Params: s.Params, Rows: s.Rows, BindMarkers: s.BindMarkers, Idempotent: s.Idempotent}
}

func internalStreamStatement[P, R any](s cql.StreamStatement[P, R]) implSession.StreamStatement[P, R] {
	return implSession.StreamStatement[P, R]{CQL: s.CQL, Params: s.Params, Rows: s.Rows, Idempotent: s.Idempotent}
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
