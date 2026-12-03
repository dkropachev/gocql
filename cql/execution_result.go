// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strconv"
	"time"
)

// Result describes a completed execution. Warnings, trace IDs and custom
// payload are rare, so they live behind one pointer that is nil when absent;
// read them with the methods of the same names. A Result is a value: copies
// never observe each other's later additions.
//
// The zero Result is empty: no warnings, CQL traces or custom payload.
type Result struct {
	diag *resultDiagnostics
	// Node is the coordinator of the last completed attempt: its host ID,
	// its location, and the address of the connection the attempt used.
	Node
	// RequestID identifies the execution within its session, as the
	// RequestID of observe.RequestStart, routing.AttemptStart,
	// retry.Attempt and cqlerr.AttemptFailure, and the request_id key of
	// the driver's log records, name it, so that a Result can be matched
	// with its hook spans and log records. Every page of an execution has
	// the same one. It is zero for an execution the driver did not admit,
	// such as one refused for an invalid argument or a closed session, and
	// for the empty page RunPage returns for a complete PageState.
	RequestID uint64
	// Attempts is the number of attempts started, speculative ones included.
	Attempts int
	// Retries is the number of the Attempts that a retry policy's decision
	// started again after an earlier one failed, as metrics.Snapshot.Retries
	// counts them session-wide, and Speculations the number of the Attempts
	// a speculation policy started beside one still in flight, as
	// metrics.Snapshot.Speculations counts them. Re-preparing a statement a
	// node no longer knows stays within its attempt and counts as neither.
	// Attempts is at least Retries plus Speculations plus the pages fetched;
	// both are zero for a request that never needed them.
	Retries, Speculations int
	// AttemptLatency is the sum of the latencies of the completed
	// attempts, from sending each to its response, over every page. It is
	// not the request's wall time: retries add backoff it leaves out, and
	// speculative attempts overlap, so it can exceed the wall time.
	AttemptLatency time.Duration
	// FetchedRows is the number of rows the responses held, over every
	// page, a stream's included. It counts rows fetched, which can exceed
	// the rows a caller read when iteration stopped early.
	FetchedRows int64
	// AchievedConsistency is the consistency level the last completed
	// attempt ran at, which a retry policy may have lowered. It is unset
	// when no attempt completed: an execution refused before it sent
	// anything, or the empty page RunPage returns for a complete PageState.
	AchievedConsistency Option[Consistency]
	// SpeculationSkipped reports why an execution whose options name a
	// speculation policy (execopt.Options.SpeculationPolicy, of the call or of the
	// session's defaults) started no speculative attempt because the
	// request is not eligible, and is SpeculationNotSkipped otherwise.
	// Streams never speculate and do not report it.
	SpeculationSkipped SpeculationSkip
}

// SpeculationSkip says why an execution that has a speculation policy is not
// eligible to speculate; see Result.SpeculationSkipped. Later releases may
// add values, so a switch over them needs a default case.
type SpeculationSkip uint8

const (
	// SpeculationNotSkipped: the execution had no speculation policy, or
	// was eligible to speculate.
	SpeculationNotSkipped SpeculationSkip = iota
	// SpeculationSkippedConditional: the statement is conditional (an LWT,
	// or a SERIAL read), or for a batch one of its statements is. Sending a
	// conditional statement twice could apply it twice.
	SpeculationSkippedConditional
	// SpeculationSkippedNotIdempotent: the request is not idempotent, as
	// the driver resolved it (execopt.Options.Idempotent, else the statement's
	// or the session default).
	SpeculationSkippedNotIdempotent
)

// String returns the reason's name, or SpeculationSkip(n) for a value it
// does not define.
func (s SpeculationSkip) String() string {
	switch s {
	case SpeculationNotSkipped:
		return "not skipped"
	case SpeculationSkippedConditional:
		return "conditional"
	case SpeculationSkippedNotIdempotent:
		return "not idempotent"
	default:
		return "SpeculationSkip(" + strconv.Itoa(int(s)) + ")"
	}
}

type resultDiagnostics struct {
	warnings      []string
	traces        []CQLTraceRef
	customPayload []PayloadEntry
}

// CQLTraceRef names a server-side CQL trace session and the attempt it
// records. Read the session with package cqltrace.
//
// The zero CQLTraceRef names no session.
type CQLTraceRef struct {
	// ID is the trace session ID.
	ID UUID
	// HostID is the node that coordinated the attempt.
	HostID UUID
	// Page is the 1-based number, within its execution, of the page the
	// attempt fetched.
	Page int
	// Attempt is the attempt's 1-based number within its page.
	Attempt int
	// Failed reports that the attempt ended in an error, such as a timeout
	// the driver then retried. Every page's last reference that has Failed
	// unset is the attempt that served it.
	Failed bool
	// Speculative reports that the attempt was a speculative execution.
	Speculative bool
}

// Warnings returns the server warnings of all attempts and pages, as a copy
// the caller may change.
func (r Result) Warnings() []string {
	if r.diag == nil {
		return nil
	}
	return slices.Clone(r.diag.warnings)
}

// CQLTraces returns the server-side CQL trace sessions of the execution's
// traced attempts, failed ones included, in the order they finished, page
// after page; package cqltrace reads them. It returns a copy the caller may
// change.
func (r Result) CQLTraces() []CQLTraceRef {
	if r.diag == nil {
		return nil
	}
	return slices.Clone(r.diag.traces)
}

// CustomPayload returns the custom payload entries of all responses, as a
// copy the caller may change, values included. A nil Value is null.
func (r Result) CustomPayload() []PayloadEntry {
	if r.diag == nil {
		return nil
	}
	out := slices.Clone(r.diag.customPayload)
	for i := range out {
		out[i].Value = bytes.Clone(out[i].Value)
	}
	return out
}

// CustomPayloadValue returns the value of the custom payload entry named
// key that the execution's responses returned last, and true, or nil and
// false when no response carried key. With several attempts or pages that
// carry key, it is the latest response's value. The value is a copy the
// caller may change; nil with true is a null value.
func (r Result) CustomPayloadValue(key string) ([]byte, bool) {
	if r.diag == nil {
		return nil, false
	}
	for i := len(r.diag.customPayload) - 1; i >= 0; i-- {
		if entry := r.diag.customPayload[i]; entry.Key == key {
			return bytes.Clone(entry.Value), true
		}
	}
	return nil, false
}

// LogValue implements slog.LogValuer, so a log handler records a Result as
// a group of its host (Address), host_id, attempts, attempt_latency and
// fetched_rows; request_id, retries, speculations, dc (Datacenter), rack,
// achieved_consistency and speculation_skipped only when set;
// and warnings and trace_ids, the IDs of CQLTraces, only when present. The
// custom payload, which may carry application data, is left out; log
// CustomPayload explicitly when it is safe to.
func (r Result) LogValue() slog.Value {
	attrs := make([]slog.Attr, 0, 14)
	attrs = append(attrs,
		slog.String("host", r.Address),
		slog.String("host_id", r.HostID.String()),
		slog.Int("attempts", r.Attempts),
		slog.Duration("attempt_latency", r.AttemptLatency),
		slog.Int64("fetched_rows", r.FetchedRows),
	)
	if r.RequestID != 0 {
		attrs = append(attrs, slog.Uint64("request_id", r.RequestID))
	}
	if r.Retries != 0 {
		attrs = append(attrs, slog.Int("retries", r.Retries))
	}
	if r.Speculations != 0 {
		attrs = append(attrs, slog.Int("speculations", r.Speculations))
	}
	if r.Datacenter != "" {
		attrs = append(attrs, slog.String("dc", r.Datacenter))
	}
	if r.Rack != "" {
		attrs = append(attrs, slog.String("rack", r.Rack))
	}
	if r.AchievedConsistency.Set {
		attrs = append(attrs, slog.String("achieved_consistency", r.AchievedConsistency.Value.String()))
	}
	if r.SpeculationSkipped != SpeculationNotSkipped {
		attrs = append(attrs, slog.String("speculation_skipped", r.SpeculationSkipped.String()))
	}
	if r.diag != nil && len(r.diag.warnings) > 0 {
		attrs = append(attrs, slog.Any("warnings", slices.Clone(r.diag.warnings)))
	}
	if r.diag != nil && len(r.diag.traces) > 0 {
		ids := make([]string, len(r.diag.traces))
		for i, t := range r.diag.traces {
			ids[i] = t.ID.String()
		}
		attrs = append(attrs, slog.Any("trace_ids", ids))
	}
	return slog.GroupValue(attrs...)
}

// own replaces r's diagnostics with a private copy before a change; slices are
// clipped so that appends never write into storage another copy shares.
func (r *Result) own() *resultDiagnostics {
	d := &resultDiagnostics{}
	if r.diag != nil {
		d.warnings = slices.Clip(r.diag.warnings)
		d.traces = slices.Clip(r.diag.traces)
		d.customPayload = slices.Clip(r.diag.customPayload)
	}
	r.diag = d
	return d
}

// AddWarnings appends server warnings.
func (r *Result) addWarnings(warnings ...string) {
	if len(warnings) > 0 {
		d := r.own()
		d.warnings = append(d.warnings, warnings...)
	}
}

// AddCQLTraces appends CQL trace session references.
func (r *Result) addCQLTraces(traces ...CQLTraceRef) {
	if len(traces) > 0 {
		d := r.own()
		d.traces = append(d.traces, traces...)
	}
}

// AddCustomPayload appends custom payload entries.
func (r *Result) addCustomPayload(entries ...PayloadEntry) {
	if len(entries) > 0 {
		d := r.own()
		d.customPayload = append(d.customPayload, entries...)
	}
}

// SetDiagnostics replaces warnings, trace references and custom payload,
// taking ownership of the slices.
func (r *Result) setDiagnostics(warnings []string, traces []CQLTraceRef, customPayload []PayloadEntry) {
	if len(warnings) == 0 && len(traces) == 0 && len(customPayload) == 0 {
		r.diag = nil
		return
	}
	r.diag = &resultDiagnostics{warnings: warnings, traces: traces, customPayload: customPayload}
}

func cloneResult(result Result) Result {
	if result.diag != nil {
		result.diag = &resultDiagnostics{
			warnings:      append([]string(nil), result.diag.warnings...),
			traces:        append([]CQLTraceRef(nil), result.diag.traces...),
			customPayload: append([]PayloadEntry(nil), result.diag.customPayload...),
		}
	}
	return result
}
func mergeResult(dst *Result, src Result) {
	dst.Node = src.Node
	if src.RequestID != 0 {
		dst.RequestID = src.RequestID
	}
	dst.Attempts += src.Attempts
	dst.Retries += src.Retries
	dst.Speculations += src.Speculations
	dst.AttemptLatency += src.AttemptLatency
	dst.FetchedRows += src.FetchedRows
	if src.diag != nil {
		dst.addWarnings(src.diag.warnings...)
		dst.addCQLTraces(src.diag.traces...)
		dst.addCustomPayload(src.diag.customPayload...)
	}
	if src.AchievedConsistency.Set {
		dst.AchievedConsistency = src.AchievedConsistency
	}
	if src.SpeculationSkipped != SpeculationNotSkipped {
		dst.SpeculationSkipped = src.SpeculationSkipped
	}
}

// PageState distinguishes the initial page, a continuation (whose token may be
// empty), and completion. Its zero value starts paging.
//
// A continuation's token is the server's paging state, opaque to the driver:
// the driver sends it back unchanged and does not check where it came from.
// It may reveal partition and clustering key values of the rows around the
// page boundary. Before handing a token to an untrusted client, for example as
// a cursor in a web API, authenticate it, with SealedCursor and
// OpenPageState, which bind it to the statement and user it belongs to, or
// encrypt it; a client could otherwise read key values from it or forge
// one to resume another query's paging. A token resumes the same
// statement with the same parameters on any session of the same cluster and
// protocol version. RunPage rejects a token longer than the session's paging
// state size limit (config.Limits.MaxPagingStateBytes) with an error
// matching cqlerr.ErrPagingStateLimit.
type PageState struct {
	token []byte
	kind  uint8
}

func startPage() PageState { return PageState{} }

// pageStateFromToken copies token into a continuation state. Nil and empty
// inputs both represent an empty continuation.
func pageStateFromToken(token []byte) PageState {
	return PageState{token: append([]byte{}, token...), kind: 1}
}

// More reports whether this state contains a continuation token.
func (p PageState) More() bool { return p.kind == 1 }

// Complete reports whether the server has finished paging.
func (p PageState) Complete() bool { return p.kind == 2 }

// IsZero reports whether this is the start state, the zero PageState:
// neither More nor Complete. A PageState holds a slice, so it cannot be
// compared with ==; Equal compares two states.
func (p PageState) IsZero() bool { return p.kind == 0 }

func completePageState() PageState { return PageState{kind: 2} }

// Format implements fmt.Formatter so that printing a state, or a value
// holding one, never shows its token: every verb prints "start", "complete"
// or "more(<n> bytes)", quoted under %q. Cursor is the encoded form.
func (p PageState) Format(f fmt.State, verb rune) {
	s := p.hidden()
	if verb == 'q' {
		s = strconv.Quote(s)
	}
	_, _ = io.WriteString(f, s)
}

// LogValue implements slog.LogValuer so that logging a state never shows its
// token and reads the same in every handler, which would otherwise print it
// with %+v or as an empty JSON object. It logs the string Format prints,
// "start", "complete" or "more(<n> bytes)".
func (p PageState) LogValue() slog.Value { return slog.StringValue(p.hidden()) }

// hidden is the form Format and LogValue print, without the token.
func (p PageState) hidden() string {
	switch p.kind {
	case 0:
		return "start"
	case 2:
		return "complete"
	default:
		return "more(" + strconv.Itoa(len(p.token)) + " bytes)"
	}
}

// appendBinary appends the whole state to b, start and completion included:
// nothing for the start state, so an absent cursor starts paging, and
// otherwise one byte for its kind, then a continuation's token. parseBinary
// reads it back. Cursor and SealedCursor encode it.
func (p PageState) appendBinary(b []byte) []byte {
	if p.kind == 0 {
		return b
	}
	b = append(b, p.kind)
	if p.kind == 1 {
		b = append(b, p.token...)
	}
	return b
}

// parseBinary decodes a state appendBinary encoded, copying its token:
// empty input is the start state. Any other input is rejected with a
// ValidationError.
func parseBinary(data []byte) (PageState, error) {
	switch {
	case len(data) == 0:
		return PageState{}, nil
	case data[0] == 1:
		return pageStateFromToken(data[1:]), nil
	case data[0] == 2 && len(data) == 1:
		return completePageState(), nil
	case data[0] == 2:
		return PageState{}, typeValidation("page state", "token after a complete state")
	default:
		return PageState{}, typeValidation("page state", "unknown kind %d", data[0])
	}
}

// Cursor returns the state as an opaque string, which ParsePageState reads
// back: the unpadded URL-safe base64 of one byte for the state's kind, then
// a continuation's token. The start state is the empty string, and a
// complete state round-trips as complete, so a client that sends it back
// gets an empty, complete page from RunPage. The cursor carries the server's
// token: hand an untrusted client SealedCursor instead. PageState has no
// MarshalText, so encoding/json does not write the token of a PageState
// field by itself: put the cursor of your choice in a string field.
func (p PageState) Cursor() string {
	return base64.RawURLEncoding.EncodeToString(p.appendBinary(nil))
}

// NextCursor returns Cursor when the state has a next page, and the empty
// string otherwise, so that an endpoint hands out a cursor only when there
// is more to read: a complete state, whose cursor would cost the client an
// empty round trip, and the start state both return "". The empty string
// parses back to the start state, so the client must take "" to mean that
// paging ended, not send it back. NextSealedCursor is its sealed form.
func (p PageState) NextCursor() string {
	if !p.More() {
		return ""
	}
	return p.Cursor()
}

// Equal reports whether p and q are the same state: both the start, both
// complete, or continuations with the same token. A PageState holds a slice,
// so it cannot be compared with ==. A scan that checkpoints once per page
// compares the state of its rows with the last one it saved.
func (p PageState) Equal(q PageState) bool {
	return p.kind == q.kind && bytes.Equal(p.token, q.token)
}
