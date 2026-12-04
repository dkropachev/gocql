// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package model

import (
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/wire"
)

type EncodedCell struct {
	Typ   cql.DataType
	Body  wire.Chain
	State cql.CellState
}
type EncodedValues struct {
	Columns cql.Columns
	Cells   []EncodedCell
	Framed  wire.Chain
}

// attemptRequest contains only immutable protocol inputs. The transport retains
// lease until every accepted writer has stopped accessing its spans.
type AttemptRequest struct {
	Lease *wire.Lease
	Batch *TypedBatchRequest
	// Params is the request's pre-encoded parameters block, which must
	// match it (see ParamsTemplate.Matches); the encoder copies it instead
	// of encoding each option, and ignores it for a batch.
	Params                       *ParamsTemplate
	Statement                    string
	Keyspace                     string
	PreparedID, ResultMetadataID []byte
	PagingState                  []byte
	Payload                      []cql.PayloadEntry
	// ValueNames, when not nil, names each of the ValueCount values, which
	// a QUERY then sends with the names-for-values flag.
	ValueNames []string
	Values     wire.Chain
	ValueCount int
	PageSize   int
	Timestamp  int64
	Timeout    time.Duration
	// NowInSeconds is sent when HasNowInSeconds is set.
	NowInSeconds                   int32
	Consistency, SerialConsistency cql.Consistency
	TabletVersionBlock             byte
	DefaultTimestamp, SkipMetadata bool
	Trace, HasNowInSeconds         bool
	Prepare                        bool
}

// ParamsTemplate is a query parameters block encoded once for the options
// that stay fixed across a query's executions. Each attempt adds only what
// varies: the consistency, the values, the skip-metadata and paging bits of
// the flags, the paging state and the timestamp value. A template is
// immutable once built, so attempts running at once share it.
type ParamsTemplate struct {
	Keyspace string
	// Tail is everything after the values: the page size, then, after where
	// a paging state goes, the serial consistency, a timestamp placeholder,
	// the keyspace and now_in_seconds.
	Tail     []byte
	PageSize int
	// PagingAt is the offset in Tail where a paging state goes.
	PagingAt int
	// TimestampAt is the offset in Tail of the timestamp, or -1.
	TimestampAt int
	// NowAt is the offset in Tail of now_in_seconds, or -1.
	NowAt int
	// Flags holds the flags of the fixed options.
	Flags             uint32
	SerialConsistency cql.Consistency
	// The options the template encodes, compared by Matches.
	Protocol         byte
	DefaultTimestamp bool
	HasNowInSeconds  bool
}

// Matches reports whether t encodes r's fixed options for protocol.
func (t *ParamsTemplate) Matches(r *AttemptRequest, protocol byte) bool {
	if t == nil || t.Protocol != protocol || t.PageSize != r.PageSize || t.SerialConsistency != r.SerialConsistency || t.DefaultTimestamp != r.DefaultTimestamp || t.Keyspace != r.Keyspace {
		return false
	}
	return t.HasNowInSeconds == r.HasNowInSeconds
}

type TypedBatchRequest struct {
	Items []TypedBatchItem
	Kind  cql.BatchKind
}
type TypedBatchItem struct {
	Statement  string
	PreparedID []byte
	Values     wire.Chain
	ValueCount int
}
