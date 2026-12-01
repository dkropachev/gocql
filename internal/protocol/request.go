// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package protocol

import (
	"encoding/binary"
	"fmt"
	"math"

	"github.com/scylladb/gocql/v2/cqlerr"
	frm "github.com/scylladb/gocql/v2/internal/frame"
	"github.com/scylladb/gocql/v2/internal/model"
	"github.com/scylladb/gocql/v2/internal/segment"
	"github.com/scylladb/gocql/v2/internal/wire"
	"github.com/scylladb/gocql/v2/internal/wirecompress"
)

// typedEnvelope owns only newly encoded Protocol fields. Borrowed values never
// enter the slab, and Freeze cannot relocate any published bytes.
// A TypedEnvelope must not be copied after its first use.
type TypedEnvelope struct {
	err error
	b   wire.Builder
}

func NewTypedEnvelope() *TypedEnvelope {
	// Most requests need only short scalar framing; strings and payloads are
	// borrowed spans. Additional slabs handle larger envelopes without moving
	// bytes already published to the builder.
	e := new(TypedEnvelope)
	e.b.SetSlabSize(256)
	return e
}
func (e *TypedEnvelope) check(err error) {
	if e.err == nil {
		e.err = err
	}
}
func (e *TypedEnvelope) U8(v byte)    { e.check(e.b.Uint8(v)) }
func (e *TypedEnvelope) U16(v uint16) { e.check(e.b.Uint16(v)) }
func (e *TypedEnvelope) U32(v uint32) { e.check(e.b.Uint32(v)) }
func (e *TypedEnvelope) U64(v uint64) { e.check(e.b.Uint64(v)) }
func (e *TypedEnvelope) Chain(c wire.Chain) {
	e.check(c.Each(func(s wire.Span) error { return e.b.Borrow(s) }))
}
func (e *TypedEnvelope) Str(s string, long bool) {
	if (!long && len(s) > math.MaxUint16) || int64(len(s)) > math.MaxInt32 {
		e.check(fmt.Errorf("gocql: oversized Protocol string"))
		return
	}
	if long {
		e.U32(uint32(len(s)))
	} else {
		e.U16(uint16(len(s)))
	}
	e.check(e.b.Borrow(wire.BorrowString(s)))
}
func (e *TypedEnvelope) Bytes(p []byte, short bool) {
	if short {
		if len(p) > math.MaxUint16 {
			e.check(fmt.Errorf("gocql: oversized short bytes"))
			return
		}
		e.U16(uint16(len(p)))
	} else {
		if int64(len(p)) > math.MaxInt32 {
			e.check(cqlerr.ErrFrameTooBig)
			return
		}
		e.U32(uint32(len(p)))
	}
	e.check(e.b.Borrow(wire.Borrow(p)))
}

// values writes r's values: as they are, or, when r names them, each
// preceded by its name as a [string], as the names-for-values flag sends
// them. A value is an [int] length, negative for NULL and UNSET, and that
// many bytes.
func (e *TypedEnvelope) values(r *model.AttemptRequest) {
	if r.ValueNames == nil {
		e.Chain(r.Values)
		return
	}
	if len(r.ValueNames) != r.ValueCount {
		e.check(fmt.Errorf("gocql: %d value names for %d values", len(r.ValueNames), r.ValueCount))
		return
	}
	cursor := wire.NewCursor(r.Values)
	var offset int64
	for _, name := range r.ValueNames {
		e.Str(name, false)
		n, err := cursor.Uint32()
		if err != nil {
			e.check(err)
			return
		}
		size := int64(4)
		if body := int32(n); body > 0 {
			size += int64(body)
			if err := cursor.Skip(int64(body)); err != nil {
				e.check(err)
				return
			}
		}
		value, err := r.Values.Slice(offset, size)
		if err != nil {
			e.check(err)
			return
		}
		e.Chain(value)
		offset += size
	}
	if cursor.Remaining() != 0 {
		e.check(fmt.Errorf("gocql: %d bytes after %d named values", cursor.Remaining(), r.ValueCount))
	}
}

func (e *TypedEnvelope) Freeze() (wire.Chain, error) {
	if e.err != nil {
		return wire.Chain{}, e.err
	}
	return e.b.Freeze()
}

// checkValueCount checks that count bound values fit a [short] count. The
// values themselves come framed from the driver's parameter writer, which
// wrote each length, and execution rejects unset values before protocol 4,
// so an attempt does not walk them again.
func checkValueCount(count int) error {
	if count < 0 || count > math.MaxUint16 {
		return fmt.Errorf("gocql: invalid bound value count %d", count)
	}
	return nil
}

func (c *Settings) BuildTypedRequest(req *model.AttemptRequest, stream int) (wire.Chain, error) {
	frame, _, err := c.BuildTypedRequestInto(req, stream, nil)
	return frame, err
}

// BuildTypedRequestInto builds the request like BuildTypedRequest. A non-nil
// scratch supplies the envelope's scalar slab and span descriptors; borrowed
// values are still only referenced. When used reports true, the frame aliases
// scratch until its writer finishes.
func (c *Settings) BuildTypedRequestInto(req *model.AttemptRequest, stream int, scratch *wire.BuilderScratch) (frame wire.Chain, used bool, err error) {
	proto := c.Version.Number
	if proto != ProtoVersion4 && proto != ProtoVersion5 {
		return wire.Chain{}, false, fmt.Errorf("gocql: unsupported typed Protocol %d", proto)
	}
	if req.Keyspace != "" && !c.Version.QueryKeyspace || req.HasNowInSeconds && !c.Version.NowInSeconds {
		return wire.Chain{}, false, fmt.Errorf("gocql: keyspace and now_in_seconds overrides require Protocol v5")
	}
	if req.PageSize < 0 || int64(req.PageSize) > math.MaxInt32 {
		return wire.Chain{}, false, fmt.Errorf("gocql: invalid page size")
	}
	if err := checkValueCount(req.ValueCount); err != nil {
		return wire.Chain{}, false, err
	}
	var e TypedEnvelope
	e.b.SetSlabSize(256)
	Flags := c.Flags & frm.FlagBetaProtocol
	if req.Trace {
		Flags |= frm.FlagTracing
	}
	if len(req.Payload) > 0 {
		Flags |= frm.FlagCustomPayload
	}
	op := frm.OpQuery
	switch {
	case req.Prepare:
		op = frm.OpPrepare
	case req.Batch != nil:
		op = frm.OpBatch
	case len(req.PreparedID) > 0:
		op = frm.OpExecute
	}
	// Uncompressed native frames can share one scalar slab and immutable span
	// index with their body. Write the known header now and patch only its owned
	// length field before Freeze; v4 compressors still receive the body alone.
	inlineHeader := proto >= 5 || c.Compression == ""
	used = scratch != nil && inlineHeader
	if used {
		e.b.UseScratch(scratch)
	} else if inlineHeader && req.Batch == nil && len(req.PreparedID) > 0 && req.Values.Len() > 0 {
		// Prepared requests need scalar framing, the borrowed ID, parameter
		// framing and at least one borrowed value span. Extra value spans or
		// paging fields cross the next descriptor growth threshold. Reserve only
		// that bounded initial capacity; larger requests still grow normally.
		parts := 4
		if _, contiguous := req.Values.Contiguous(); !contiguous || req.PageSize > 0 || req.PagingState != nil {
			parts = 8
		}
		e.b.ReserveParts(parts)
	}
	var bodyLength wire.Mark
	if inlineHeader {
		e.U8(proto)
		e.U8(Flags)
		e.U16(uint16(stream))
		e.U8(byte(op))
		bodyLength = e.b.Mark()
		e.U32(0)
	}
	if len(req.Payload) > 0 {
		if len(req.Payload) > math.MaxUint16 {
			return wire.Chain{}, false, fmt.Errorf("gocql: too many payload entries")
		}
		e.U16(uint16(len(req.Payload)))
		for _, entry := range req.Payload {
			e.Str(entry.Key, false)
			if entry.Value == nil {
				e.U32(math.MaxUint32)
				continue
			}
			if int64(len(entry.Value)) > math.MaxInt32 {
				return wire.Chain{}, false, cqlerr.ErrFrameTooBig
			}
			e.Bytes(entry.Value, false)
		}
	}
	switch {
	case req.Prepare:
		e.Str(req.Statement, true)
		if proto >= 5 {
			var f uint32
			if req.Keyspace != "" {
				f = frm.FlagWithPreparedKeyspace
			}
			e.U32(f)
		}
		if req.Keyspace != "" {
			e.Str(req.Keyspace, false)
		}
	case req.Batch != nil:
		if len(req.Batch.Items) > math.MaxUint16 {
			return wire.Chain{}, false, fmt.Errorf("gocql: too many batch entries")
		}
		e.U8(byte(req.Batch.Kind))
		e.U16(uint16(len(req.Batch.Items)))
		for _, item := range req.Batch.Items {
			if err := checkValueCount(item.ValueCount); err != nil {
				return wire.Chain{}, false, err
			}
			if len(item.PreparedID) > 0 {
				e.U8(1)
				e.Bytes(item.PreparedID, true)
			} else {
				e.U8(0)
				e.Str(item.Statement, true)
			}
			e.U16(uint16(item.ValueCount))
			e.Chain(item.Values)
		}
		c.WriteTypedParams(&e, req, true)
	default:
		if len(req.PreparedID) > 0 {
			e.Bytes(req.PreparedID, true)
			if proto >= 5 || c.MetadataID {
				e.Bytes(req.ResultMetadataID, true)
			}
		} else {
			e.Str(req.Statement, true)
		}
		c.WriteTypedParams(&e, req, false)
		if op == frm.OpExecute && c.TabletsRoutingV2 {
			e.U8(req.TabletVersionBlock)
		}
	}
	if inlineHeader {
		if e.err != nil {
			return wire.Chain{}, false, e.err
		}
		size := e.b.Len() - HeadSize
		if size > c.MaxFrameBytes {
			return wire.Chain{}, false, cqlerr.ErrFrameTooBig
		}
		e.check(e.b.PatchUint32(bodyLength, uint32(size)))
		frame, err = e.Freeze()
	} else {
		body, freezeErr := e.Freeze()
		if freezeErr != nil {
			return wire.Chain{}, false, freezeErr
		}
		if body.Len() > c.MaxFrameBytes {
			return wire.Chain{}, false, cqlerr.ErrFrameTooBig
		}
		var out []byte
		switch c.Compression {
		case "lz4":
			out = make([]byte, 4)
			binary.BigEndian.PutUint32(out, uint32(body.Len()))
			out, err = wirecompress.AppendLZ4(out, body)
		case "snappy":
			out, err = wirecompress.AppendSnappy(nil, body)
		default:
			err = fmt.Errorf("gocql: span encoder unavailable for compressor %q", c.Compression)
		}
		if err != nil {
			return wire.Chain{}, false, err
		}
		body, _ = wire.NewChain(wire.Borrow(out))
		Flags |= frm.FlagCompress
		if body.Len() > c.MaxFrameBytes {
			return wire.Chain{}, false, cqlerr.ErrFrameTooBig
		}
		header := NewTypedEnvelope()
		header.U8(proto)
		header.U8(Flags)
		header.U16(uint16(stream))
		header.U8(byte(op))
		header.U32(uint32(body.Len()))
		header.Chain(body)
		frame, err = header.Freeze()
	}
	if err != nil || proto < 5 {
		return frame, used, err
	}
	if c.SegmentCompression && c.Compression != "lz4" {
		return wire.Chain{}, false, fmt.Errorf("gocql: v5 spans require LZ4 segment Compression")
	}
	selfContained := frame.Len() <= segment.MaxPayloadSize
	if used && selfContained && !c.SegmentCompression {
		// The common case: one uncompressed segment, built in the scratch.
		frame, err = segment.EncodeUncompressedInto(scratch, frame, true)
		return frame, used, err
	}
	var spans []wire.Span
	for offset := int64(0); offset < frame.Len(); {
		size := min(int64(segment.MaxPayloadSize), frame.Len()-offset)
		part, _ := frame.Slice(offset, size)
		encoded, err := segment.EncodeSpans(part, selfContained, c.SegmentCompression)
		if err != nil {
			return wire.Chain{}, false, err
		}
		_ = encoded.Each(func(s wire.Span) error { spans = append(spans, s); return nil })
		offset += size
	}
	frame, err = wire.NewChain(spans...)
	return frame, used, err
}

// WriteTypedParams writes r's parameters block, a batch's when batch is set:
// from r's template when it has one, else field by field, in at most three
// scalar runs around the borrowed values and paging state.
func (c *Settings) WriteTypedParams(e *TypedEnvelope, r *model.AttemptRequest, batch bool) {
	if !batch && r.Params != nil {
		c.writeTemplatedParams(e, r)
		return
	}
	if len(r.Keyspace) > math.MaxUint16 {
		e.check(fmt.Errorf("gocql: oversized Protocol string"))
		return
	}
	var flags uint32
	values, pageSize, paging := false, false, false
	if !batch {
		values, pageSize, paging = r.ValueCount > 0, r.PageSize > 0, r.PagingState != nil
		if values {
			flags |= frm.FlagValues
			if r.ValueNames != nil {
				flags |= frm.FlagWithNameValues
			}
		}
		if r.SkipMetadata {
			flags |= frm.FlagSkipMetaData
		}
		if pageSize {
			flags |= frm.FlagPageSize
		}
		if paging {
			flags |= frm.FlagWithPagingState
		}
	}
	// after is the size of the options after the paging state.
	after := 0
	if r.SerialConsistency != 0 {
		flags |= frm.FlagWithSerialConsistency
		after += 2
	}
	if r.DefaultTimestamp {
		flags |= frm.FlagDefaultTimestamp
		after += 8
	}
	if r.Keyspace != "" {
		flags |= frm.FlagWithKeyspace
		after += 2 + len(r.Keyspace)
	}
	if r.HasNowInSeconds {
		flags |= frm.FlagWithNowInSeconds
		after += 4
	}
	n := 2 + c.Version.FlagsWidth()
	if values {
		n += 2
	}
	p, err := e.b.ScalarBytes(n)
	if err != nil {
		e.check(err)
		return
	}
	binary.BigEndian.PutUint16(p, uint16(r.Consistency))
	if c.Version.WideFlags {
		binary.BigEndian.PutUint32(p[2:], flags)
		p = p[6:]
	} else {
		p[2] = byte(flags)
		p = p[3:]
	}
	if values {
		binary.BigEndian.PutUint16(p, uint16(r.ValueCount))
		e.values(r)
	}
	// The page size and the paging state's length go in one run, and the
	// options after it in another, or all of them in one without it.
	before := 0
	if pageSize {
		before = 4
	}
	if paging {
		if int64(len(r.PagingState)) > math.MaxInt32 {
			e.check(cqlerr.ErrFrameTooBig)
			return
		}
		before += 4
	} else {
		before, after = 0, before+after
	}
	if before > 0 {
		if p, err = e.b.ScalarBytes(before); err != nil {
			e.check(err)
			return
		}
		if pageSize {
			binary.BigEndian.PutUint32(p, uint32(r.PageSize))
			p = p[4:]
		}
		binary.BigEndian.PutUint32(p, uint32(len(r.PagingState)))
		e.check(e.b.Borrow(wire.Borrow(r.PagingState)))
	}
	if after == 0 {
		return
	}
	if p, err = e.b.ScalarBytes(after); err != nil {
		e.check(err)
		return
	}
	if pageSize && !paging {
		binary.BigEndian.PutUint32(p, uint32(r.PageSize))
		p = p[4:]
	}
	if r.SerialConsistency != 0 {
		binary.BigEndian.PutUint16(p, uint16(r.SerialConsistency))
		p = p[2:]
	}
	if r.DefaultTimestamp {
		binary.BigEndian.PutUint64(p, uint64(r.Timestamp))
		p = p[8:]
	}
	if r.Keyspace != "" {
		binary.BigEndian.PutUint16(p, uint16(len(r.Keyspace)))
		p = p[2+copy(p[2:], r.Keyspace):]
	}
	if r.HasNowInSeconds {
		binary.BigEndian.PutUint32(p, uint32(r.NowInSeconds))
	}
}

// Settings snapshots only negotiated, immutable wire settings.
type Settings struct {
	MetadataReuse                       *MetadataReuse
	Compression                         string
	MaxFrameBytes, MaxDecompressedBytes int64
	MaxMetadataDepth                    int
	FlagLWT, RateLimitingErrorCode      int
	// Version is what the connection's protocol version puts on the wire.
	Version                      Version
	Flags                        byte
	MetadataID, TabletsRoutingV2 bool
	SegmentCompression           bool
}
