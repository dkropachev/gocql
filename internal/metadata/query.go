// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package metadata

import (
	"context"
	"fmt"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/binding"
	"github.com/scylladb/gocql/v2/internal/codec"
	"github.com/scylladb/gocql/v2/internal/cqltype"
	"github.com/scylladb/gocql/v2/internal/model"
	"github.com/scylladb/gocql/v2/internal/paging"
	"github.com/scylladb/gocql/v2/internal/wire"
)

// Source supplies encoded system I/O and immutable capabilities, independently
// of the public session or its generic application execution facade.
type Source interface {
	InternalQuerySystem(context.Context, *model.AttemptRequest) (*model.ResponseData, error)
	InternalSchemaSettings() QuerySettings
	InternalSchemaContext() context.Context
}
type QuerySettings struct {
	// Tablets reports a server that takes the tablets keyspace option.
	SystemSchema, Available, Scylla, Tablets, TabletsV2, Aggregates bool
	Timeout                                                         time.Duration
	Depth                                                           int
}
type Query[P, R any] struct {
	Params cql.ParamEncoder[P]
	Rows   cql.RowDecoder[R]
	CQL    string
}

// ReadRows uses the canonical binding and row plans. System metadata is
// explicitly detached before each leased response is released.
func ReadRows[P, R any](ctx context.Context, version byte, timeout time.Duration, execute func(context.Context, *model.AttemptRequest) (*model.ResponseData, error), query Query[P, R], columns cql.Columns, value P) ([]R, error) {
	if ctx == nil || execute == nil {
		return nil, cqltype.TypeValidation("system query", "nil context or connection")
	}
	if query.Params == nil || query.Rows == nil {
		return nil, cqltype.TypeValidation("statement", "parameter and row codecs are required")
	}
	plan, err := query.Params.Compile(columns)
	if err != nil {
		return nil, err
	}
	values, err := binding.InternalEncodeParameters(plan, columns, value, true, true)
	if err != nil {
		return nil, err
	}
	req := &model.AttemptRequest{Statement: query.CQL, Values: values.Framed, ValueCount: len(values.Cells), Consistency: cql.ConsistencyOne, PageSize: 1000, Timeout: timeout}
	var rows []R
	var history paging.InternalPagingHistory
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		pageCtx := ctx
		cancel := func() {}
		if timeout > 0 {
			pageCtx, cancel = context.WithTimeout(ctx, timeout)
		} else {
			pageCtx, cancel = context.WithCancel(ctx)
		}
		response, err := execute(pageCtx, req)
		if err != nil {
			cancel()
			if response != nil && response.Owner != nil {
				response.Owner.Release()
			}
			return nil, err
		}
		if response == nil {
			cancel()
			return nil, &cql.ProtocolError{Stage: "system query", Err: fmt.Errorf("missing response")}
		}
		if response.NoMetadata {
			cancel()
			response.Owner.Release()
			return nil, &cql.ProtocolError{Stage: "system query", Err: fmt.Errorf("unexpected omitted metadata")}
		}
		rows, err = decodeSystemPage(pageCtx, response, query.Rows, rows)
		token := append([]byte(nil), response.PagingState...)
		more := response.PagingState != nil
		response.Owner.Release()
		cancel()
		if err != nil {
			return nil, err
		}
		if !more {
			return rows, nil
		}
		if err := history.InternalAdd(cqltype.PageStateOwned(token)); err != nil {
			return nil, err
		}
		if token == nil {
			token = []byte{}
		}
		req.PagingState = token
	}
}
func decodeSystemPage[R any](ctx context.Context, response *model.ResponseData, decoder cql.RowDecoder[R], rows []R) ([]R, error) {
	plan, err := codec.CompileRow(decoder, response.Columns)
	if err != nil {
		return rows, err
	}
	if response.RowCount < 0 {
		return rows, &cql.ProtocolError{Stage: "rows", Err: fmt.Errorf("negative row count")}
	}
	cursor := wire.NewCursor(response.Rows)
	for i := int32(0); i < response.RowCount; i++ {
		if err := ctx.Err(); err != nil {
			return rows, err
		}
		reader := codec.RowReaderFromCursor(response.Columns, cursor, response.Owner)
		var value R
		err := plan.DecodeInto(&reader, &value)
		if err == nil {
			err = codec.FinishRowReader(&reader)
		}
		if err == nil {
			err = ctx.Err()
		}
		if err != nil {
			return rows, err
		}
		rows = append(rows, decoder.Clone(value))
	}
	if err := ctx.Err(); err != nil {
		return rows, err
	}
	if err := cursor.RequireEnd(); err != nil {
		return rows, &cql.ProtocolError{Stage: "rows", Err: err}
	}
	return rows, nil
}
