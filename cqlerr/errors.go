/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
/*
 * Content before git sha 34fdeebefcbf183ed7f916f931aa0586fdaa1b40
 * Copyright (c) 2016, The Gocql authors,
 * provided under the BSD-3-Clause License.
 * See the NOTICE file distributed with this work for additional information.
 */

package cqlerr

import (
	"fmt"
	"net/netip"
	"slices"
	"strings"

	"github.com/scylladb/gocql/v2/cql"
)

// ErrorCode is the code of a server error. As an error it is the code's
// name, and every ServerError matches its own code through errors.Is:
//
//	if errors.Is(err, cqlerr.CodeOverloaded) { ... }
//
// It is a target to match, not a type to extract: errors.As(err, &code) and
// errors.AsType[ErrorCode](err) find only a bare ErrorCode, never the code
// of a ServerError. Read the code of the server error err holds with CodeOf:
//
//	if code, ok := cqlerr.CodeOf(err); ok { ... }
//
// A bare ErrorCode used as an error, as a policy's test may build
// retry.Attempt{Err: cqlerr.CodeOverloaded}, is classified as a server error
// of that code whose fields are zero: KindOf, ExecutionStatusOf, Retryable
// and retry.Safe treat it as they treat such a ServerError.
//
// Its values are the native protocol's, so the zero ErrorCode is CodeServer.
// Servers and later releases may add codes, so a switch over them needs a
// default case; Error prints a code it does not know in hexadecimal.
type ErrorCode uint16

// Server error codes, with their native protocol values. See CQL Binary
// Protocol v5, section 8:
// https://github.com/apache/cassandra/blob/7337fc0/doc/native_protocol_v5.spec#L1246-L1417
const (
	// CodeServer is an unexpected server-side failure.
	CodeServer ErrorCode = 0x0000
	// CodeProtocol is a protocol violation by a client message.
	CodeProtocol ErrorCode = 0x000A
	// CodeBadCredentials is a failed authentication.
	CodeBadCredentials ErrorCode = 0x0100
	// CodeUnavailable: too few replicas were alive to try the request.
	CodeUnavailable ErrorCode = 0x1000
	// CodeOverloaded: the coordinator was overloaded.
	CodeOverloaded ErrorCode = 0x1001
	// CodeBootstrapping: the coordinator was still bootstrapping.
	CodeBootstrapping ErrorCode = 0x1002
	// CodeTruncate is a failed TRUNCATE.
	CodeTruncate ErrorCode = 0x1003
	// CodeWriteTimeout: replicas did not acknowledge a write in time.
	CodeWriteTimeout ErrorCode = 0x1100
	// CodeReadTimeout: replicas did not answer a read in time.
	CodeReadTimeout ErrorCode = 0x1200
	// CodeReadFailure: replicas failed a read.
	CodeReadFailure ErrorCode = 0x1300
	// CodeFunctionFailure: a user-defined function failed.
	CodeFunctionFailure ErrorCode = 0x1400
	// CodeWriteFailure: replicas failed a write.
	CodeWriteFailure ErrorCode = 0x1500
	// CodeCDCWriteFailure: a write to a CDC-enabled table failed.
	CodeCDCWriteFailure ErrorCode = 0x1600
	// CodeCASWriteUnknown: a conditional write timed out with an unknown
	// outcome (Cassandra, protocol 5).
	CodeCASWriteUnknown ErrorCode = 0x1700
	// CodeSyntax is a syntax error in the statement.
	CodeSyntax ErrorCode = 0x2000
	// CodeUnauthorized: the user lacks a permission the request needs.
	CodeUnauthorized ErrorCode = 0x2100
	// CodeInvalid is an invalid statement other than a syntax error.
	CodeInvalid ErrorCode = 0x2200
	// CodeConfig is a configuration error.
	CodeConfig ErrorCode = 0x2300
	// CodeAlreadyExists: a keyspace or table to create already exists.
	CodeAlreadyExists ErrorCode = 0x2400
	// CodeUnprepared: the server does not know the prepared statement ID.
	CodeUnprepared ErrorCode = 0x2500
	// CodeRateLimitReached is ScyllaDB's rate limit error. Its wire value is
	// negotiated per connection; the driver reports it with this code.
	CodeRateLimitReached ErrorCode = 0xF000
)

// Kind returns the Kind that KindOf reports for a server error with code c,
// such as KindUnavailable for CodeUnavailable, and KindServer for a code it
// does not know. CodeRateLimitReached is KindRateLimited, the Kind of the
// RateLimitReachedError that errors.Is matches it with; the driver reports
// a 0xF000 the server did not negotiate as its rate limit code as an
// OtherServerError of unknown meaning, KindServer.
func (c ErrorCode) Kind() Kind {
	if c == CodeRateLimitReached {
		return KindRateLimited
	}
	return codeKind(c)
}

// Error returns the code's name, or "server error 0x" and the code in
// hexadecimal for a code it does not define.
func (c ErrorCode) Error() string {
	if name := c.name(); name != "" {
		return name
	}
	return fmt.Sprintf("server error 0x%04x", uint16(c))
}

func (c ErrorCode) name() string {
	switch c {
	case CodeServer:
		return "server error"
	case CodeProtocol:
		return "protocol error"
	case CodeBadCredentials:
		return "authentication error"
	case CodeUnavailable:
		return "unavailable"
	case CodeOverloaded:
		return "overloaded"
	case CodeBootstrapping:
		return "bootstrapping"
	case CodeTruncate:
		return "truncate error"
	case CodeWriteTimeout:
		return "write timeout"
	case CodeReadTimeout:
		return "read timeout"
	case CodeReadFailure:
		return "read failure"
	case CodeFunctionFailure:
		return "function failure"
	case CodeWriteFailure:
		return "write failure"
	case CodeCDCWriteFailure:
		return "CDC write failure"
	case CodeCASWriteUnknown:
		return "CAS write unknown"
	case CodeSyntax:
		return "syntax error"
	case CodeUnauthorized:
		return "unauthorized"
	case CodeInvalid:
		return "invalid query"
	case CodeConfig:
		return "config error"
	case CodeAlreadyExists:
		return "already exists"
	case CodeUnprepared:
		return "unprepared"
	case CodeRateLimitReached:
		return "rate limit reached"
	}
	return ""
}

// ServerError is implemented by every error a server returns. It is sealed:
// only this package's error types, and types that embed one of them,
// implement it. Find one with
// errors.As, or a specific kind with its concrete type:
//
//	var timeout *cqlerr.WriteTimeoutError
//	if errors.As(err, &timeout) { ... }
type ServerError interface {
	error
	// Code is the error's code.
	Code() ErrorCode
	// Message is the server's description of the error.
	Message() string
	// Warnings are the warnings the server sent with the error.
	Warnings() []string
	// Kind groups the error by what a caller can do about it, as KindOf
	// does.
	Kind() Kind
	setBase(message string, warnings []string)
}

// serverError holds what every server error carries besides its code.
type serverError struct {
	message  string
	warnings []string
}

// Message returns the server's description of the error.
func (e *serverError) Message() string { return e.message }

// Warnings returns the warnings the server sent with the error.
func (e *serverError) Warnings() []string { return e.warnings }

// text renders a server error: the code's name, and the server's message
// when it is not empty.
func (e *serverError) text(code ErrorCode) string {
	if e.message == "" {
		return code.Error()
	}
	return code.Error() + ": " + e.message
}

// textOr renders a server error as text does, or, when the server's message
// is empty, the code's name followed by fields, the error's own detail, in
// parentheses, so that the message still says what went wrong.
func (e *serverError) textOr(code ErrorCode, fields func() string) string {
	if e.message == "" {
		return code.Error() + " (" + fields() + ")"
	}
	return code.Error() + ": " + e.message
}

// UnavailableError reports that too few replicas were alive to try the
// request. Nothing was applied.
//
// The driver returns it filled in; its zero value is an error without detail.
type UnavailableError struct {
	serverError
	// Consistency is the consistency level of the request.
	Consistency cql.Consistency
	// Required is the number of replicas the consistency level needs alive.
	Required int
	// Alive is the number of replicas the coordinator knew to be alive.
	Alive int
}

// Code returns CodeUnavailable.
func (e *UnavailableError) Code() ErrorCode { return CodeUnavailable }

// Error returns the code's name followed by the server's message or, when
// the message is empty, by the consistency and the replicas alive of those
// required in parentheses, as in "unavailable (QUORUM: 1 of 3 alive)".
func (e *UnavailableError) Error() string {
	return e.textOr(CodeUnavailable, func() string { return fmt.Sprintf("%v: %d of %d alive", e.Consistency, e.Alive, e.Required) })
}

// Is reports whether target is CodeUnavailable.
func (e *UnavailableError) Is(target error) bool { return target == CodeUnavailable }

// Kind returns KindUnavailable.
func (e *UnavailableError) Kind() Kind { return KindUnavailable }

// ErrorMap maps the address of each replica that failed to its failure
// reason. An IPv4 replica is keyed by its 4-byte address, even when the
// server sent it IPv4-mapped in 16 bytes.
type ErrorMap map[netip.Addr]FailureReason

// FailureReason is the protocol's code for why a replica failed a request,
// as a ReadFailureError's or WriteFailureError's ErrorMap reports it. The
// zero FailureReason is FailureReasonUnknown. A server may send a code this
// package does not name, such as ScyllaDB's own codes from 0xF000, which
// String prints as a number. Later releases may add values, so a switch over
// them needs a default case.
type FailureReason uint16

// The failure reasons Cassandra and ScyllaDB share.
const (
	// FailureReasonUnknown is a failure the server did not classify.
	FailureReasonUnknown FailureReason = iota
	// FailureReasonReadTooManyTombstones is a read that scanned more
	// tombstones than the server's failure threshold.
	FailureReasonReadTooManyTombstones
	// FailureReasonTimeout is a replica that timed out.
	FailureReasonTimeout
	// FailureReasonIncompatibleSchema is a replica whose schema did not match
	// the request's.
	FailureReasonIncompatibleSchema
	// FailureReasonReadSize is a read whose result exceeded the server's
	// size threshold.
	FailureReasonReadSize
	// FailureReasonNodeDown is a replica that was down.
	FailureReasonNodeDown
	// FailureReasonIndexNotAvailable is a read through a secondary index
	// that was not yet built.
	FailureReasonIndexNotAvailable
	// FailureReasonReadTooManyIndexes is a read that would use more indexes
	// than the server allows.
	FailureReasonReadTooManyIndexes
	// FailureReasonNotCMS is a request for the cluster metadata service sent
	// to a node that is not a member of it.
	FailureReasonNotCMS
	// FailureReasonInvalidRouting is a request sent to a replica that does
	// not own its data.
	FailureReasonInvalidRouting
	// FailureReasonCoordinatorBehind is a coordinator whose cluster metadata
	// was older than a replica's.
	FailureReasonCoordinatorBehind
)

var failureReasonNames = [...]string{
	FailureReasonUnknown:               "UNKNOWN",
	FailureReasonReadTooManyTombstones: "READ_TOO_MANY_TOMBSTONES",
	FailureReasonTimeout:               "TIMEOUT",
	FailureReasonIncompatibleSchema:    "INCOMPATIBLE_SCHEMA",
	FailureReasonReadSize:              "READ_SIZE",
	FailureReasonNodeDown:              "NODE_DOWN",
	FailureReasonIndexNotAvailable:     "INDEX_NOT_AVAILABLE",
	FailureReasonReadTooManyIndexes:    "READ_TOO_MANY_INDEXES",
	FailureReasonNotCMS:                "NOT_CMS",
	FailureReasonInvalidRouting:        "INVALID_ROUTING",
	FailureReasonCoordinatorBehind:     "COORDINATOR_BEHIND",
}

// String returns the server's name of the failure reason, such as
// "READ_TOO_MANY_TOMBSTONES", or FailureReason(0x...) for a code this package
// does not name.
func (r FailureReason) String() string {
	if int(r) < len(failureReasonNames) {
		return failureReasonNames[r]
	}
	return fmt.Sprintf("FailureReason(%#04x)", uint16(r))
}

// WriteType is the kind of write that a WriteTimeoutError or
// WriteFailureError reports. Its values are the protocol's write types; the
// zero WriteType is WriteTypeUnknown, which the driver reports for a write
// type it does not name; the server's text of such a type is not kept. Later
// releases may add values, so a switch over them needs a default case.
type WriteType uint8

// The write types.
const (
	// WriteTypeUnknown is a write type the driver does not name.
	WriteTypeUnknown WriteType = iota
	// WriteTypeSimple is a write that is neither in a batch nor a counter
	// update.
	WriteTypeSimple
	// WriteTypeBatch is a logged batch whose batch log write succeeded.
	WriteTypeBatch
	// WriteTypeUnloggedBatch is an unlogged batch; no batch log write was
	// attempted.
	WriteTypeUnloggedBatch
	// WriteTypeCounter is a counter update, batched or not.
	WriteTypeCounter
	// WriteTypeBatchLog is the batch log write of a logged batch.
	WriteTypeBatchLog
	// WriteTypeCAS is a conditional (LWT) write.
	WriteTypeCAS
	// WriteTypeView is a write that updates a materialized view and could
	// not take the view's lock in time.
	WriteTypeView
	// WriteTypeCDC is a write to a table tracked by change data capture
	// once the CDC log's space is exhausted.
	WriteTypeCDC
)

var writeTypeNames = [...]string{
	WriteTypeUnknown:       "unknown",
	WriteTypeSimple:        "SIMPLE",
	WriteTypeBatch:         "BATCH",
	WriteTypeUnloggedBatch: "UNLOGGED_BATCH",
	WriteTypeCounter:       "COUNTER",
	WriteTypeBatchLog:      "BATCH_LOG",
	WriteTypeCAS:           "CAS",
	WriteTypeView:          "VIEW",
	WriteTypeCDC:           "CDC",
}

// String returns the server's name of the write type, such as "SIMPLE" or
// "BATCH_LOG", "unknown" for WriteTypeUnknown, or WriteType(n) for a value it
// does not define.
func (w WriteType) String() string {
	if int(w) < len(writeTypeNames) {
		return writeTypeNames[w]
	}
	return fmt.Sprintf("WriteType(%d)", uint8(w))
}

// parseWriteType maps the server's name of a write type to its WriteType, and
// a name the driver does not know to WriteTypeUnknown.
func parseWriteType(name string) WriteType {
	for w := WriteTypeSimple; int(w) < len(writeTypeNames); w++ {
		if writeTypeNames[w] == name {
			return w
		}
	}
	return WriteTypeUnknown
}

// WriteTimeoutError reports that replicas did not acknowledge a write in
// time.
//
// The driver returns it filled in; its zero value is an error without detail.
type WriteTimeoutError struct {
	serverError
	// Received is the number of replicas that acknowledged the request.
	Received int
	// BlockFor is the number of acknowledgements the consistency level
	// needs.
	BlockFor int
	// Consistency is the consistency level of the request.
	Consistency cql.Consistency
	// WriteType is the kind of write.
	WriteType WriteType
}

// Code returns CodeWriteTimeout.
func (e *WriteTimeoutError) Code() ErrorCode { return CodeWriteTimeout }

// Error returns the code's name followed by the server's message or, when
// the message is empty, by the consistency, the acknowledgements of those
// required and the write type in parentheses, as in "write timeout (QUORUM:
// 1 of 2 acknowledged, SIMPLE)".
func (e *WriteTimeoutError) Error() string {
	return e.textOr(CodeWriteTimeout, func() string {
		return fmt.Sprintf("%v: %d of %d acknowledged, %v", e.Consistency, e.Received, e.BlockFor, e.WriteType)
	})
}

// Is reports whether target is CodeWriteTimeout.
func (e *WriteTimeoutError) Is(target error) bool { return target == CodeWriteTimeout }

// Kind returns KindTimeout.
func (e *WriteTimeoutError) Kind() Kind { return KindTimeout }

// WriteFailureError reports that replicas failed a write.
//
// The driver returns it filled in; its zero value is an error without detail.
type WriteFailureError struct {
	// ErrorMap holds each failed replica's reason on protocol 5 and later.
	ErrorMap ErrorMap
	serverError
	// Received is the number of replicas that acknowledged the request.
	Received int
	// BlockFor is the number of acknowledgements the consistency level
	// needs.
	BlockFor int
	// NumFailures is the number of replicas that failed.
	NumFailures int
	// Consistency is the consistency level of the request.
	Consistency cql.Consistency
	// WriteType is the kind of write.
	WriteType WriteType
}

// Code returns CodeWriteFailure.
func (e *WriteFailureError) Code() ErrorCode { return CodeWriteFailure }

// Error returns the code's name followed by the server's message or, when
// the message is empty, by the consistency, the acknowledgements of those
// required, the failures and the write type in parentheses, as in "write
// failure (QUORUM: 1 of 2 acknowledged, 1 failed, SIMPLE)".
func (e *WriteFailureError) Error() string {
	return e.textOr(CodeWriteFailure, func() string {
		return fmt.Sprintf("%v: %d of %d acknowledged, %d failed, %v", e.Consistency, e.Received, e.BlockFor, e.NumFailures, e.WriteType)
	})
}

// Is reports whether target is CodeWriteFailure.
func (e *WriteFailureError) Is(target error) bool { return target == CodeWriteFailure }

// Kind returns KindServer.
func (e *WriteFailureError) Kind() Kind { return KindServer }

// ReadTimeoutError reports that replicas did not answer a read in time.
//
// The driver returns it filled in; its zero value is an error without detail.
type ReadTimeoutError struct {
	serverError
	// Received is the number of replicas that answered.
	Received int
	// BlockFor is the number of answers the consistency level needs.
	BlockFor int
	// Consistency is the consistency level of the request.
	Consistency cql.Consistency
	// DataPresent reports whether the replica asked for data answered.
	DataPresent bool
}

// dataText says whether the replica asked for data answered.
func dataText(present bool) string {
	if present {
		return "data present"
	}
	return "data not present"
}

// Code returns CodeReadTimeout.
func (e *ReadTimeoutError) Code() ErrorCode { return CodeReadTimeout }

// Error returns the code's name followed by the server's message or, when
// the message is empty, by the consistency, the responses of those required
// and whether the data was present in parentheses, as in "read timeout
// (QUORUM: 1 of 2 responses, data not present)".
func (e *ReadTimeoutError) Error() string {
	return e.textOr(CodeReadTimeout, func() string {
		return fmt.Sprintf("%v: %d of %d responses, %s", e.Consistency, e.Received, e.BlockFor, dataText(e.DataPresent))
	})
}

// Is reports whether target is CodeReadTimeout.
func (e *ReadTimeoutError) Is(target error) bool { return target == CodeReadTimeout }

// Kind returns KindTimeout.
func (e *ReadTimeoutError) Kind() Kind { return KindTimeout }

// AlreadyExistsError reports that a keyspace or table to create already
// exists. Table is empty for a keyspace.
//
// The driver returns it filled in; its zero value is an error without detail.
type AlreadyExistsError struct {
	// Keyspace is the keyspace that exists, or that holds the table.
	Keyspace string
	// Table is the table that exists, or empty for a keyspace.
	Table string
	serverError
}

// qualified returns keyspace.name, or the one of them that is set.
func qualified(keyspace, name string) string {
	switch {
	case keyspace == "":
		return name
	case name == "":
		return keyspace
	}
	return keyspace + "." + name
}

// Code returns CodeAlreadyExists.
func (e *AlreadyExistsError) Code() ErrorCode { return CodeAlreadyExists }

// Error returns the code's name followed by the server's message or, when
// the message is empty, by the keyspace, or the keyspace and table in
// parentheses, as in "already exists (ks.t)".
func (e *AlreadyExistsError) Error() string {
	return e.textOr(CodeAlreadyExists, func() string { return qualified(e.Keyspace, e.Table) })
}

// Is reports whether target is CodeAlreadyExists.
func (e *AlreadyExistsError) Is(target error) bool { return target == CodeAlreadyExists }

// Kind returns KindInvalid.
func (e *AlreadyExistsError) Kind() Kind { return KindInvalid }

// UnpreparedError reports that the server does not know a prepared
// statement. The driver prepares it again and retries on its own.
//
// The driver returns it filled in; its zero value is an error without detail.
type UnpreparedError struct {
	serverError
	// StatementID is the prepared statement ID the server does not know.
	StatementID []byte
}

// Code returns CodeUnprepared.
func (e *UnpreparedError) Code() ErrorCode { return CodeUnprepared }

// Error returns the code's name, followed by the server's message when it
// is not empty.
func (e *UnpreparedError) Error() string { return e.text(CodeUnprepared) }

// Is reports whether target is CodeUnprepared.
func (e *UnpreparedError) Is(target error) bool { return target == CodeUnprepared }

// Kind returns KindInvalid.
func (e *UnpreparedError) Kind() Kind { return KindInvalid }

// ReadFailureError reports that replicas failed a read.
//
// The driver returns it filled in; its zero value is an error without detail.
type ReadFailureError struct {
	// ErrorMap holds each failed replica's reason on protocol 5 and later.
	ErrorMap ErrorMap
	serverError
	// Received is the number of replicas that answered.
	Received int
	// BlockFor is the number of answers the consistency level needs.
	BlockFor int
	// NumFailures is the number of replicas that failed.
	NumFailures int
	// Consistency is the consistency level of the request.
	Consistency cql.Consistency
	// DataPresent reports whether the replica asked for data answered.
	DataPresent bool
}

// Code returns CodeReadFailure.
func (e *ReadFailureError) Code() ErrorCode { return CodeReadFailure }

// Error returns the code's name followed by the server's message or, when
// the message is empty, by the consistency, the responses of those required,
// the failures and whether the data was present in parentheses, as in "read
// failure (QUORUM: 1 of 2 responses, 1 failed, data not present)".
func (e *ReadFailureError) Error() string {
	return e.textOr(CodeReadFailure, func() string {
		return fmt.Sprintf("%v: %d of %d responses, %d failed, %s", e.Consistency, e.Received, e.BlockFor, e.NumFailures, dataText(e.DataPresent))
	})
}

// Is reports whether target is CodeReadFailure.
func (e *ReadFailureError) Is(target error) bool { return target == CodeReadFailure }

// Kind returns KindServer.
func (e *ReadFailureError) Kind() Kind { return KindServer }

// FunctionFailureError reports that a user-defined function failed.
//
// The driver returns it filled in; its zero value is an error without detail.
type FunctionFailureError struct {
	serverError
	// Keyspace is the function's keyspace.
	Keyspace string
	// Function is the function's name.
	Function string
	// ArgumentTypes lists the CQL types of the function's arguments.
	ArgumentTypes []string
}

// Code returns CodeFunctionFailure.
func (e *FunctionFailureError) Code() ErrorCode { return CodeFunctionFailure }

// Error returns the code's name followed by the server's message or, when
// the message is empty, by the function and its argument types in
// parentheses, as in "function failure (ks.f(int))".
func (e *FunctionFailureError) Error() string {
	return e.textOr(CodeFunctionFailure, func() string {
		return qualified(e.Keyspace, e.Function) + "(" + strings.Join(e.ArgumentTypes, ", ") + ")"
	})
}

// Is reports whether target is CodeFunctionFailure.
func (e *FunctionFailureError) Is(target error) bool { return target == CodeFunctionFailure }

// Kind returns KindServer: the function failed while the server executed
// the request, which is not a fault of the request's form or values that
// KindInvalid reports.
func (e *FunctionFailureError) Kind() Kind { return KindServer }

// CASWriteUnknownError reports that a conditional write timed out with an
// unknown outcome. Cassandra sends it on protocol 5; on protocol 4, and on
// ScyllaDB, the same outcome is a WriteTimeoutError of WriteTypeCAS.
// ConditionalUnknown covers both, and every other way an LWT's outcome is
// left unknown.
//
// The driver returns it filled in; its zero value is an error without detail.
type CASWriteUnknownError struct {
	serverError
	// Consistency is the consistency level of the request.
	Consistency cql.Consistency
	// Received is the number of replicas that acknowledged the request.
	Received int
	// BlockFor is the number of acknowledgements the consistency level
	// needs.
	BlockFor int
}

// Code returns CodeCASWriteUnknown.
func (e *CASWriteUnknownError) Code() ErrorCode { return CodeCASWriteUnknown }

// Error returns the code's name followed by the server's message or, when
// the message is empty, by the consistency and the acknowledgements of those
// required in parentheses, as in "CAS write unknown (SERIAL: 1 of 2
// acknowledged)".
func (e *CASWriteUnknownError) Error() string {
	return e.textOr(CodeCASWriteUnknown, func() string { return fmt.Sprintf("%v: %d of %d acknowledged", e.Consistency, e.Received, e.BlockFor) })
}

// Is reports whether target is CodeCASWriteUnknown.
func (e *CASWriteUnknownError) Is(target error) bool { return target == CodeCASWriteUnknown }

// Kind returns KindTimeout.
func (e *CASWriteUnknownError) Kind() Kind { return KindTimeout }

// OpType is the kind of operation a rate limit rejected. Its values are
// ScyllaDB's, so the zero OpType is OpTypeRead. Later releases may add values,
// so a switch over them needs a default case.
type OpType uint8

// Operation types of a RateLimitReachedError.
const (
	// OpTypeRead is a rejected read.
	OpTypeRead OpType = 0
	// OpTypeWrite is a rejected write.
	OpTypeWrite OpType = 1
)

// String returns the operation name, or OpType(n) for a value it does not
// define.
func (o OpType) String() string {
	switch o {
	case OpTypeRead:
		return "read"
	case OpTypeWrite:
		return "write"
	default:
		return fmt.Sprintf("OpType(%d)", uint8(o))
	}
}

// RateLimitReachedError reports that a request exceeded ScyllaDB's
// per-partition rate limit.
//
// The driver returns it filled in; its zero value is an error without detail.
type RateLimitReachedError struct {
	serverError
	// OpType is the kind of operation the limit rejected.
	OpType OpType
	// RejectedByCoordinator reports that the coordinator rejected the
	// request before sending it to any replica, so nothing was applied.
	RejectedByCoordinator bool
}

// Code returns CodeRateLimitReached.
func (e *RateLimitReachedError) Code() ErrorCode { return CodeRateLimitReached }

// Error returns the code's name followed by the server's message or, when
// the message is empty, by the operation and whether the coordinator
// rejected it in parentheses, as in "rate limit reached (write, rejected by
// coordinator)".
func (e *RateLimitReachedError) Error() string {
	return e.textOr(CodeRateLimitReached, func() string { return rateLimitText(e) })
}

// Is reports whether target is CodeRateLimitReached.
func (e *RateLimitReachedError) Is(target error) bool { return target == CodeRateLimitReached }

func rateLimitText(e *RateLimitReachedError) string {
	if e.RejectedByCoordinator {
		return e.OpType.String() + ", rejected by coordinator"
	}
	return e.OpType.String()
}

// Kind returns KindRateLimited.
func (e *RateLimitReachedError) Kind() Kind { return KindRateLimited }

// OtherServerError is a server error whose code carries no fields of its
// own: Server, Protocol, BadCredentials, Overloaded, Bootstrapping, Truncate,
// CDCWriteFailure, Syntax, Unauthorized, Invalid and Config, and any code the
// driver does not know.
//
// The driver returns it filled in; its zero value is an error without detail.
type OtherServerError struct {
	serverError
	code ErrorCode
}

// NewOtherServerError returns the server error with code and message, for
// codes without an error type of their own. Tests of a retry.Policy can use
// it to build the server errors the policy sees.
//
// It panics for a code that has an error type of its own, such as
// CodeUnavailable (UnavailableError): the driver never reports such a code
// as an OtherServerError, so a test built with one would not see what the
// driver reports. Build that type instead, with WithServerMessage for its
// message. CodeRateLimitReached panics too: the rate limit error the driver
// reports is a RateLimitReachedError, so a test builds
// &RateLimitReachedError{OpType: OpTypeWrite, RejectedByCoordinator: true}.
func NewOtherServerError(code ErrorCode, message string) *OtherServerError {
	if typedCode(code) {
		panic("cqlerr: NewOtherServerError: " + code.Error() + " has an error type of its own")
	}
	return &OtherServerError{serverError: serverError{message: message}, code: code}
}

// typedCode reports whether the driver always decodes code into an error
// type of its own: the codes of decodeServerError's switch, and
// CodeRateLimitReached, which it decodes as a RateLimitReachedError when the
// server negotiated it.
func typedCode(code ErrorCode) bool {
	switch code {
	case CodeUnavailable, CodeWriteTimeout, CodeReadTimeout, CodeAlreadyExists,
		CodeUnprepared, CodeReadFailure, CodeWriteFailure, CodeFunctionFailure,
		CodeCASWriteUnknown, CodeRateLimitReached:
		return true
	}
	return false
}

// WithServerMessage sets the message and the warnings e reports, as the
// server's response would, and returns e. Tests of code that reads a server
// error's Message or Warnings can use it to build one, typed or not:
//
//	err := cqlerr.WithServerMessage(&cqlerr.WriteTimeoutError{WriteType: cqlerr.WriteTypeSimple}, "timed out", "slow replica")
//
// It changes e in place, so e must not be nil; the driver's errors are
// pointers. It keeps its own copy of warnings.
func WithServerMessage[T ServerError](e T, message string, warnings ...string) T {
	e.setBase(message, slices.Clone(warnings))
	return e
}

// Code returns the error's code.
func (e *OtherServerError) Code() ErrorCode { return e.code }

// Error returns the code's name, followed by the server's message when it
// is not empty.
func (e *OtherServerError) Error() string { return e.text(e.code) }

// Is reports whether target is the error's code. For a CodeInvalid or
// CodeConfig error it also reports, on a best-effort reading of the server's
// message, whether target is ErrNoKeyspace for a keyspace that does not exist
// or ErrNoTable for a table that does not exist; see ErrNoKeyspace.
func (e *OtherServerError) Is(target error) bool {
	switch target {
	case e.code:
		return true
	case ErrNoKeyspace, ErrNoTable:
		if e.code != CodeInvalid && e.code != CodeConfig {
			return false
		}
		return missingSchema(e.message) == target
	}
	return false
}

// Kind returns the Kind that KindOf assigns to the error's code.
func (e *OtherServerError) Kind() Kind { return codeKind(e.code) }

// CodeKind classifies a code the way KindOf classifies the server errors that
// carry it.
func codeKind(c ErrorCode) Kind {
	switch c {
	case CodeReadTimeout, CodeWriteTimeout, CodeCASWriteUnknown:
		return KindTimeout
	case CodeUnavailable:
		return KindUnavailable
	case CodeOverloaded, CodeBootstrapping:
		return KindOverloaded
	case CodeSyntax, CodeInvalid, CodeAlreadyExists, CodeConfig, CodeUnprepared:
		return KindInvalid
	case CodeUnauthorized, CodeBadCredentials:
		return KindUnauthorized
	case CodeProtocol:
		return KindProtocol
	default:
		return KindServer
	}
}

// CodeOf returns the code of the first server error in err's tree, in the
// order errors.As searches it: a ServerError's Code, or a bare ErrorCode
// itself. It reports false when err holds neither. Unlike errors.As into an
// ErrorCode, which never matches a ServerError, it finds the code whatever
// type carries it:
//
//	if code, ok := cqlerr.CodeOf(err); ok && code == cqlerr.CodeInvalid { ... }
//
// For an ExecutionError it reads the error the request stopped with, as
// errors.As does; an earlier attempt's code is found with AttemptAs or
// AttemptIs.
func CodeOf(err error) (ErrorCode, bool) {
	for err != nil {
		switch e := err.(type) { //nolint:errorlint // walks the tree itself, as errors.As does
		case ServerError:
			return e.Code(), true
		case ErrorCode:
			return e, true
		}
		switch wrapper := err.(type) { //nolint:errorlint // unwraps one level, as errors.As does
		case interface{ Unwrap() error }:
			err = wrapper.Unwrap()
		case interface{ Unwrap() []error }:
			for _, inner := range wrapper.Unwrap() {
				if code, ok := CodeOf(inner); ok {
					return code, true
				}
			}
			return 0, false
		default:
			return 0, false
		}
	}
	return 0, false
}

// serverErrorExecutionStatus reports what a request that failed with err
// may have done on the cluster. It and codeExecutionStatus are the single
// classification of server error codes by execution outcome.
func serverErrorExecutionStatus(err ServerError) ExecutionStatus {
	switch e := err.(type) {
	case *WriteTimeoutError:
		return writeExecution(e.Received, e.WriteType)
	case *WriteFailureError:
		return writeExecution(e.Received, e.WriteType)
	case *RateLimitReachedError:
		if e.RejectedByCoordinator {
			return NotExecuted
		}
		return MaybeExecuted
	}
	return codeExecutionStatus(err.Code())
}

// codeExecutionStatus reports what a request that failed with a server error
// of code may have done on the cluster, when the error carries nothing else
// to tell: a bare ErrorCode, or a server error of a type that reports no
// acknowledgements.
func codeExecutionStatus(code ErrorCode) ExecutionStatus {
	switch code {
	case CodeUnavailable, CodeOverloaded, CodeBootstrapping, CodeSyntax,
		CodeInvalid, CodeUnauthorized, CodeBadCredentials, CodeConfig,
		CodeProtocol, CodeAlreadyExists, CodeUnprepared, CodeFunctionFailure:
		return NotExecuted
	default:
		return MaybeExecuted
	}
}

// writeExecution classifies a write that some replicas acknowledged. Batch log
// and Paxos acknowledgements do not mean the data itself was applied. A
// logged batch (WriteTypeBatch) failed after its batch log was written, which
// the server replays until every statement is applied, so it is not left in
// part: its outcome is MaybeExecuted until the replay completes.
func writeExecution(received int, writeType WriteType) ExecutionStatus {
	if received <= 0 {
		return MaybeExecuted
	}
	switch writeType {
	case WriteTypeSimple, WriteTypeUnloggedBatch, WriteTypeCounter, WriteTypeView, WriteTypeCDC:
		return PartiallyExecuted
	default:
		return MaybeExecuted
	}
}

// errorBody reads the fields of an ERROR response body.
type errorBody interface {
	I32() int
	U16() uint16
	U8() byte
	Str() string
	Strings() []string
	ShortBytes() []byte
	ReadErrorMap() ErrorMap
}

// decodeServerError decodes an ERROR response body into its typed error.
// It is the only decoder of server errors.
func decodeServerError(r errorBody, warnings []string, failureReasonMap bool, rateLimitCode int) ServerError {
	wire, msg := r.I32(), r.Str()
	base := serverError{message: msg, warnings: warnings}
	// Every code with fields of its own fits in 16 bits. A wider code is
	// unknown and keeps its low 16 bits.
	code := ErrorCode(wire)
	if int(code) == wire {
		switch code {
		case CodeUnavailable:
			return &UnavailableError{serverError: base, Consistency: cql.Consistency(r.U16()), Required: r.I32(), Alive: r.I32()}
		case CodeWriteTimeout:
			return &WriteTimeoutError{serverError: base, Consistency: cql.Consistency(r.U16()), Received: r.I32(), BlockFor: r.I32(), WriteType: parseWriteType(r.Str())}
		case CodeReadTimeout:
			return &ReadTimeoutError{serverError: base, Consistency: cql.Consistency(r.U16()), Received: r.I32(), BlockFor: r.I32(), DataPresent: r.U8() != 0}
		case CodeAlreadyExists:
			return &AlreadyExistsError{serverError: base, Keyspace: r.Str(), Table: r.Str()}
		case CodeUnprepared:
			return &UnpreparedError{serverError: base, StatementID: r.ShortBytes()}
		case CodeReadFailure:
			e := &ReadFailureError{serverError: base, Consistency: cql.Consistency(r.U16()), Received: r.I32(), BlockFor: r.I32()}
			if failureReasonMap {
				e.ErrorMap = r.ReadErrorMap()
				e.NumFailures = len(e.ErrorMap)
			} else {
				e.NumFailures = r.I32()
			}
			e.DataPresent = r.U8() != 0
			return e
		case CodeWriteFailure:
			e := &WriteFailureError{serverError: base, Consistency: cql.Consistency(r.U16()), Received: r.I32(), BlockFor: r.I32()}
			if failureReasonMap {
				e.ErrorMap = r.ReadErrorMap()
				e.NumFailures = len(e.ErrorMap)
			} else {
				e.NumFailures = r.I32()
			}
			e.WriteType = parseWriteType(r.Str())
			return e
		case CodeFunctionFailure:
			return &FunctionFailureError{serverError: base, Keyspace: r.Str(), Function: r.Str(), ArgumentTypes: r.Strings()}
		case CodeCASWriteUnknown:
			return &CASWriteUnknownError{serverError: base, Consistency: cql.Consistency(r.U16()), Received: r.I32(), BlockFor: r.I32()}
		}
	}
	if rateLimitCode != 0 && wire == rateLimitCode {
		return &RateLimitReachedError{serverError: base, OpType: OpType(r.U8()), RejectedByCoordinator: r.U8() != 0}
	}
	return &OtherServerError{serverError: base, code: code}
}
