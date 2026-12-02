// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"fmt"
	"iter"

	"github.com/scylladb/gocql/v2/cql"
	implCluster "github.com/scylladb/gocql/v2/internal/cluster"
	"github.com/scylladb/gocql/v2/internal/cqltype"
	"github.com/scylladb/gocql/v2/internal/transport"
	"github.com/scylladb/gocql/v2/internal/wire"
)

// CASBatchRows are the rows of a conditional batch, each reporting whether
// the batch applied, and whether it applied over all of them.
//
// Like Rows, CASBatchRows is a small value whose storage the Batch reuses
// for its next execution once these rows are closed; a handle kept from an
// earlier execution is stale for iteration. Applied stays answerable on it.
// It is not safe for concurrent use.
type CASBatchRows[X any] struct {
	// appliedErr is why Applied cannot answer, if anything.
	appliedErr error
	rows       Rows[cql.CASResult[X]]
	// applied is the [applied] tally of every row, counted when the
	// response arrived; known reports that the tally was taken.
	applied, known bool
}

// All iterates the remaining rows as Rows.All does.
func (r CASBatchRows[X]) All(dst *cql.CASResult[X]) iter.Seq2[*cql.CASResult[X], error] {
	return allRows(dst, r.NextInto, r.Clone, r.Close)
}

// NextInto decodes the next row into dst and reports whether there was one.
func (r CASBatchRows[X]) NextInto(dst *cql.CASResult[X]) bool { return r.rows.NextInto(dst) }

// Applied reports whether the batch applied: on Cassandra and ScyllaDB alike,
// it applied if and only if every row reports it. The [applied] column of
// every row is counted once when the response arrives (a batch response is a
// single page), so Applied neither reads nor uses up the rows: it may be
// called before, during or after iteration, after breaking out of All, and
// after Close, with the same answer each time. It returns an error instead
// when the result had no rows, which no conditional batch returns, when an
// [applied] value was malformed, and for the zero CASBatchRows. A failure
// while iterating the rows is reported by Err, not by Applied.
func (r CASBatchRows[X]) Applied() (bool, error) {
	if !r.known {
		return false, cqltype.TypeValidation("CASBatchRows", "zero rows handle")
	}
	if r.appliedErr != nil {
		return false, r.appliedErr
	}
	return r.applied, nil
}

// tallyApplied reads the leading [applied] column of every row of response
// without decoding the others: the batch applied if and only if every row
// says so. A null [applied] counts as not applied, as CASRows decodes it.
func tallyApplied(response *transport.InternalResponsePage) (bool, error) {
	if response == nil || response.RowCount <= 0 {
		return false, cqltype.TypeValidation("CASBatchRows", "conditional batch returned no rows")
	}
	columns := response.Columns.Len()
	if columns == 0 {
		return false, cqltype.TypeValidation("CAS result", "first column must be [applied]")
	}
	cursor := wire.CursorOver(response.Rows)
	applied := true
	for range response.RowCount {
		n, err := cursor.Uint32()
		if err != nil {
			return false, &cql.ProtocolError{Stage: "rows", Err: err}
		}
		switch length := int32(n); {
		case length < 0:
			applied = false
		case length == 1:
			b, err := cursor.Uint8()
			if err != nil {
				return false, &cql.ProtocolError{Stage: "rows", Err: err}
			}
			if b == 0 {
				applied = false
			}
		default:
			return false, &cql.ProtocolError{Stage: "rows", Err: fmt.Errorf("[applied] value of %d bytes, want 1", length)}
		}
		for range columns - 1 {
			n, err := cursor.Uint32()
			if err != nil {
				return false, &cql.ProtocolError{Stage: "rows", Err: err}
			}
			if length := int32(n); length > 0 {
				if err := cursor.Skip(int64(length)); err != nil {
					return false, &cql.ProtocolError{Stage: "rows", Err: err}
				}
			}
		}
	}
	return applied, nil
}

// Err returns the error that ended iteration, if any.
func (r CASBatchRows[X]) Err() error { return r.rows.Err() }

// Close releases the execution. It is idempotent, and does nothing for a
// stale handle. Applied keeps answering after it.
func (r CASBatchRows[X]) Close() error { return r.rows.Close() }

// Columns returns the result metadata of the rows.
func (r CASBatchRows[X]) Columns() cql.Columns { return r.rows.Columns() }

// Clone returns an owned copy of the row the last NextInto decoded.
func (r CASBatchRows[X]) Clone() (cql.CASResult[X], error) { return r.rows.Clone() }

// Retain keeps the current row's page alive past advancement.
func (r CASBatchRows[X]) Retain() (*PageLease, error) { return r.rows.Retain() }

// Info returns the execution's result information so far.
func (r CASBatchRows[X]) Info() cql.Result { return r.rows.Info() }

// RunConditionalBatch sends batch as RunBatch does and returns its rows as
// CASBatchRows, whose Applied reports whether the batch applied. decoder is
// a CASRows decoder, typically the Rows of a member's statement, and must not
// be nil: cql.CASApplied reads [applied] alone. A batch
// whose members are all known not to be conditional is rejected before it is
// sent.
func (s *Session) RunConditionalBatch[X any](ctx context.Context, batch *Batch, decoder cql.RowDecoder[cql.CASResult[X]], options CompiledOptions) (CASBatchRows[X], error) {
	if s == nil {
		return CASBatchRows[X]{}, notSent(cqltype.TypeValidation("session", "nil session"))
	}
	return runConditionalBatch(ctx, s.Core(), batch, decoder, options)
}

// RunConditional sends b on the session its members belong to and returns
// its rows, as Session.RunConditionalBatch does. A batch with no members
// fails with the cql.ValidationError of an empty batch.
func (b *Batch) RunConditional[X any](ctx context.Context, decoder cql.RowDecoder[cql.CASResult[X]], options CompiledOptions) (CASBatchRows[X], error) {
	return runConditionalBatch(ctx, b.core(), b, decoder, options)
}

// runConditionalBatch sends batch on core; see Session.RunConditionalBatch.
func runConditionalBatch[X any](ctx context.Context, core *implCluster.Core, batch *Batch, decoder cql.RowDecoder[cql.CASResult[X]], options CompiledOptions) (CASBatchRows[X], error) {
	if decoder == nil {
		// One way to read [applied] alone is enough: cql.CASApplied, or
		// Apply with nothing to close.
		return CASBatchRows[X]{}, notSent(cqltype.TypeValidation("decoder", "nil decoder; pass cql.CASApplied to read [applied] alone, or send the batch with Apply"))
	}
	if err := validateBatch(core, batch); err != nil {
		err = notSent(err)
		runtimeOf(core).describeBatch(err, batch)
		return CASBatchRows[X]{}, err
	}
	// A batch known to hold no condition gets a VOID result, which has no
	// [applied] to report: reject it before sending, as ExecBatch rejects a
	// conditional one.
	if batch.routing.StatementKind == cql.OrdinaryStatement {
		err := notSent(cqltype.TypeValidation("RunConditional", "batch has no conditional statement; send it with Exec"))
		runtimeOf(core).describeBatch(err, batch)
		return CASBatchRows[X]{}, err
	}
	r, rows, err := sendBatchRows(ctx, core, batch, decoder, options)
	if err != nil {
		return CASBatchRows[X]{}, err
	}
	applied, appliedErr := tallyApplied(r.holder.page.privateStorage.response)
	return CASBatchRows[X]{appliedErr: appliedErr, rows: rows, applied: applied, known: true}, nil
}
