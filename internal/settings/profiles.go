// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package settings

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/cqltype"
	"github.com/scylladb/gocql/v2/internal/routing"
	"github.com/scylladb/gocql/v2/retry"
	routing2 "github.com/scylladb/gocql/v2/routing"
)

type Profile struct {
	Retry       retry.Policy
	Routing     routing.RoutingPolicy
	Speculation retry.SpeculationPolicy
	// CQLTraceSampler chooses, per request, whether to ask for a CQL trace
	// session; nil traces only what execopt.Options.CQLTrace asks for.
	CQLTraceSampler                               func(context.Context, routing2.Info) bool
	ExecutionTimeout, PageTimeout, AttemptTimeout time.Duration
	Prefetch                                      int
	PageSize                                      int32
	SerialConsistency                             cql.Option[cql.Consistency]
	Consistency                                   cql.Consistency
	// Idempotent marks every statement the profile runs idempotent.
	Idempotent bool
	// badPageSize is a public page size that PageSize cannot carry, which
	// validation rejects; zero when PageSize holds the chosen size.
	badPageSize int
}

// InternalSetPageSize sets the page size from the public int, recording one
// that an int32 cannot carry for ValidateProfile to reject.
func (p *Profile) InternalSetPageSize(rows int) {
	p.badPageSize = 0
	if rows < math.MinInt32 || rows > math.MaxInt32 {
		p.badPageSize = rows
		p.PageSize = 0
		return
	}
	p.PageSize = int32(rows)
}

func InternalDefaultProfile() Profile {
	return Profile{Consistency: cql.ConsistencyLocalQuorum, SerialConsistency: cql.Option[cql.Consistency]{Value: cql.ConsistencyLocalSerial, Set: true}, PageTimeout: 30 * time.Second, PageSize: 5000, Prefetch: 1, Retry: retry.Safe{MaxAttempts: 3}}
}

// OnePageTimeout is the time limit of a request of one page under p: the
// shorter of its positive ExecutionTimeout and PageTimeout, or zero, no limit, when
// neither is set.
func (p Profile) OnePageTimeout() time.Duration {
	timeout := p.ExecutionTimeout
	if page := p.PageTimeout; page > 0 && (timeout <= 0 || page < timeout) {
		timeout = page
	}
	return timeout
}

// ValidateProfile checks the profile. A cql.ValidationError names the
// execopt.Options field that chose the invalid value after WithDefaults,
// as config.Builder.WithDefaults documents.
func (p Profile) ValidateProfile() error {
	if !InternalValidConsistency(p.Consistency) {
		return cqltype.TypeValidation("WithDefaults.Consistency", "unknown consistency %v", p.Consistency)
	}
	if p.SerialConsistency.Set && p.SerialConsistency.Value != cql.ConsistencySerial && p.SerialConsistency.Value != cql.ConsistencyLocalSerial {
		return cqltype.TypeValidation("WithDefaults.SerialConsistency", "must be SERIAL or LOCAL_SERIAL, got %v", p.SerialConsistency.Value)
	}
	if p.ExecutionTimeout < 0 {
		return cqltype.TypeValidation("WithDefaults.ExecutionTimeout", "must not be negative, got %v", p.ExecutionTimeout)
	}
	if p.PageTimeout < 0 {
		return cqltype.TypeValidation("WithDefaults.PageTimeout", "must not be negative, got %v", p.PageTimeout)
	}
	if p.AttemptTimeout < 0 {
		return cqltype.TypeValidation("WithDefaults.AttemptTimeout", "must not be negative, got %v", p.AttemptTimeout)
	}
	if p.badPageSize != 0 {
		return cqltype.TypeValidation("WithDefaults.PageSize", "must be 1 to %d (cql.Unpaged), got %d", cql.Unpaged, p.badPageSize)
	}
	if p.PageSize <= 0 {
		return cqltype.TypeValidation("WithDefaults.PageSize", "must be 1 to %d (cql.Unpaged), got %d", cql.Unpaged, p.PageSize)
	}
	if p.Prefetch < 0 || p.Prefetch > 1 {
		return cqltype.TypeValidation("WithDefaults.Prefetch", "must be zero or one, got %d", p.Prefetch)
	}
	if err := routing.OptionsError(p.Routing); err != nil {
		return err
	}
	if err := RetryError("WithDefaults.RetryPolicy", p.Retry); err != nil {
		return err
	}
	return SpeculationError("WithDefaults.SpeculationPolicy", p.Speculation)
}

// RetryError reports a retry policy that implements cql.Validator and
// rejects itself, as retry.Backoff does a negative delay, as a
// cql.ValidationError whose Field is field unless it is one already.
func RetryError(field string, policy retry.Policy) error {
	switch b := policy.(type) {
	case nil:
		return nil
	case *retry.Backoff:
		if b == nil {
			return nil
		}
	}
	return validatorError(field, policy)
}

// SpeculationError reports a speculation policy that implements
// cql.Validator and rejects itself, as retry.FixedSpeculation does an After
// that is not positive, which would start every speculative attempt at once,
// as a cql.ValidationError whose Field is field unless it is one already.
func SpeculationError(field string, policy retry.SpeculationPolicy) error {
	switch f := policy.(type) {
	case nil:
		return nil
	case *retry.FixedSpeculation:
		if f == nil {
			return nil
		}
	}
	return validatorError(field, policy)
}

func validatorError(field string, policy any) error {
	v, ok := policy.(cql.Validator)
	if !ok {
		return nil
	}
	err := v.Validate()
	if err == nil {
		return nil
	}
	if _, ok := errors.AsType[*cql.ValidationError](err); ok {
		return err
	}
	return &cql.ValidationError{Field: field, Err: err}
}
func InternalValidConsistency(c cql.Consistency) bool {
	return c >= cql.ConsistencyAny && c <= cql.ConsistencyLocalOne
}

// SpeculationPolicy schedules additional attempts of eligible executions.
// Delay receives the number of attempts started so far and returns how long
// to wait before starting another, and whether to start one at all.
