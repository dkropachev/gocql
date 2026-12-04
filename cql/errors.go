// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"

	"github.com/scylladb/gocql/v2/internal/link"
)

// ErrReleased reports use of a borrowed view, such as Bytes or Text, after the
// response storage it borrows was released.
var ErrReleased error = errors.New("gocql: borrowed value has been released")

// ErrNull reports a CQL NULL read into a destination that cannot hold one,
// such as a Value accessor, a codec the application chose, as in
// OneColumn(Int64Codec), OneColumnOf[int64] under NullAsError, or a struct
// field under NullAsError or a `cql:"name,notnull"` tag (which rejects
// NULL for a field of any type, pointer and Nullable included); OneColumnOf,
// RowOf and StreamRowOf otherwise read NULL into such a destination as its
// zero value, as v1 did. A codec CodecOf returns is strict, as every Codec
// is: decoding a NULL its type cannot hold fails with ErrNull. To tell NULL apart, decode it
// into a *T (nil for NULL) or a Nullable[T] (unset for NULL).
var ErrNull error = errors.New("gocql: value is null")

// errNullWord is ErrNull spelled "null", for a message that has its own
// "gocql:" prefix, such as a ValidationError's.
var errNullWord error = nullWord{}

type nullWord struct{}

func (nullWord) Error() string { return "null" }

// Unwrap returns ErrNull.
func (nullWord) Unwrap() error { return ErrNull }

// nullCellError is the failure of decoding NULL into a non-nullable value.
type nullCellError struct {
	// goType is the Go type that cannot hold NULL, or nil when the decoder
	// that failed does not know it.
	goType reflect.Type
	kind   Kind
}

func (e nullCellError) Error() string {
	if e.goType == nil {
		return fmt.Sprintf("gocql: cannot decode NULL %s into a non-nullable value", e.kind)
	}
	return fmt.Sprintf("gocql: cannot decode NULL %s into %s", e.kind, e.goType)
}

// nullError returns the nullCellError of kind and goType, boxed once per
// pair: a struct mapping reads NULL as zero by catching it, and must not
// allocate per cell.
func nullError(kind Kind, goType reflect.Type) error {
	key := nullCellError{kind: kind, goType: goType}
	if err, ok := nullErrors.Load(key); ok {
		return err.(error)
	}
	err, _ := nullErrors.LoadOrStore(key, error(key))
	return err.(error)
}

// nullErrors maps a nullCellError to its boxed error.
var nullErrors sync.Map

// nullAs names t as the Go type of err when err is a nullCellError that
// names none.
//
//go:noinline
func nullAs(err error, t reflect.Type) error {
	if n, ok := err.(nullCellError); ok && n.goType == nil { //nolint:errorlint // bare value from requirePresent
		return nullError(n.kind, t)
	}
	return err
}

// nullInto is nullAs for the Go type T.
//
//go:noinline
func nullInto[T any](err error) error {
	return nullAs(err, reflect.TypeFor[T]())
}

// Unwrap returns ErrNull.
func (nullCellError) Unwrap() error { return ErrNull }

// ValidationError describes an invalid API argument or type descriptor: a
// mistake of the caller's, which trying again does not fix. A race the
// driver loses inside, such as a connection opened for a pool or route the
// topology has since replaced, is a transient connection error instead.
//
// The driver returns it filled in; its zero value is an error without detail.
type ValidationError struct {
	// Err says what is invalid.
	Err error
	// Field names the invalid argument or part of the descriptor. It is
	// diagnostic text, which may change between releases, except where a
	// doc names the value an error carries, such as "consistency" for
	// ParseConsistency or a config setter's name, such as "WithPool", for
	// config.Builder.Build; match only on those.
	Field string
}

// Error names the invalid field and the reason. When Err is a
// *cqlerr.UnsupportedSettingError for the setting Field names, it returns
// Err's text alone, which names the setting and the reason, rather than
// naming the setting twice.
func (e *ValidationError) Error() string {
	if setting, ok := link.Lookup[func(error) (string, bool)](link.UnsupportedSetting); ok {
		if name, ok := setting(e.Err); ok && name == e.Field {
			return e.Err.Error()
		}
	}
	return fmt.Sprintf("gocql: invalid %s: %v", e.Field, e.Err)
}

// Unwrap returns Err.
func (e *ValidationError) Unwrap() error { return e.Err }

// Validator is implemented by a value plugged into a configuration that can
// tell it is wrong before it is used: an auth.Provider, endpoint.Translator,
// endpoint.Dialer, endpoint.Resolver, endpoint.ReconnectPolicy,
// endpoint.ConvictionPolicy or endpoint.TLSSource. config.Builder.Build
// calls Validate once on each such value it holds and fails with its error,
// as a *ValidationError whose Field names the setter, such as "WithAuth" or
// "WithAddressTranslator", unless the error is a *ValidationError already.
// auth.Password, auth.PasswordFunc, endpoint.MapTranslator,
// endpoint.MapAddrPortTranslator, endpoint.Backoff, retry.Backoff and
// retry.FixedSpeculation implement it. A retry or speculation policy is
// checked in the execution defaults, at Build, with the Field
// "WithDefaults.RetryPolicy" or "WithDefaults.SpeculationPolicy", and in
// execopt.Options, with "RetryPolicy" or "SpeculationPolicy".
type Validator interface {
	// Validate reports why the value cannot work, or nil.
	Validate() error
}

// CodecStage is the step a CodecError failed in. Later releases may add
// values, so a switch over them needs a default case.
type CodecStage string

const (
	// CodecStageCompile: the codec rejected the column's type.
	CodecStageCompile CodecStage = "compile"
	// CodecStageEncode: a parameter value did not encode.
	CodecStageEncode CodecStage = "encode"
	// CodecStageDecode: a column value did not decode.
	CodecStageDecode CodecStage = "decode"
	// CodecStageStreamCompile: a streaming decoder rejected the column's
	// type.
	CodecStageStreamCompile CodecStage = "stream compile"
	// CodecStageStreamDecode: a streaming decoder failed on a column value.
	CodecStageStreamDecode CodecStage = "stream decode"
)

// CodecError records the physical column and nested path of a codec failure.
// Every codec failure of a parameter or result column is one: typed and
// struct row decoders, parameter encoders, dynamic rows and streams.
//
// The driver returns it filled in; its zero value is an error without detail.
type CodecError struct {
	// Err is the codec's failure.
	Err error
	// Column is the name of the failing column, or of the parameter's bind
	// marker.
	Column string
	// Path locates a failing tuple or UDT member inside the column's value,
	// such as "[1]" for the second tuple member or ".address.zip" for a
	// nested UDT field. It is empty when the column's value itself failed,
	// and when the member is inside a collection element or decoded by a
	// streaming decoder; the message still names the member then.
	Path string
	// Stage is where the failure happened.
	Stage CodecStage
	// GoField is the Go field a struct mapping (ParamsOf, RowOf or
	// StreamRowOf) maps the column or parameter to, as its type and field
	// path, such as "main.User.Name" or "main.User.Audit.CreatedAt" for a
	// field of an embedded struct. It is empty for any other mapping.
	GoField string
	// Index is the zero-based position of the column, or of the parameter.
	// DynamicRow.At reports the position in the DynamicRow, which is the
	// right-hand part of the row when it is decoded by PairRows. It is -1,
	// with Column empty, for a failure of the whole row or parameter set,
	// such as a ConvertRows or ConvertParams mapping, and for a struct
	// mapping's field that does not map whatever the columns, such as one
	// with a bad tag or a type without a codec: then Stage is
	// CodecStageCompile, GoField names the field and Err holds a
	// ValidationError whose Field is "tag" or "type", or the option's name.
	Index int
}

// Error names the stage, the column's index and name, or for an Index of -1
// the Go field, or else the row or parameters, the member's path, the Go
// field and the failure, whose own "gocql: " prefix it drops.
func (e *CodecError) Error() string {
	cause := nestedErrorText(e.Err)
	if e.Index < 0 && e.Column == "" {
		if e.GoField != "" {
			return fmt.Sprintf("gocql: %s field %s%s: %s", e.Stage, e.GoField, e.Path, cause)
		}
		what := "row"
		if e.Stage == CodecStageEncode {
			what = "parameters"
		}
		return fmt.Sprintf("gocql: %s %s%s: %s", e.Stage, what, e.Path, cause)
	}
	if e.GoField != "" {
		return fmt.Sprintf("gocql: %s column %d (%s)%s, field %s: %s", e.Stage, e.Index, e.Column, e.Path, e.GoField, cause)
	}
	return fmt.Sprintf("gocql: %s column %d (%s)%s: %s", e.Stage, e.Index, e.Column, e.Path, cause)
}

// nestedErrorText returns err's message without its "gocql: " prefix, for
// an enclosing message that starts with its own, or "<nil>".
func nestedErrorText(err error) string {
	if err == nil {
		return "<nil>"
	}
	return strings.TrimPrefix(err.Error(), "gocql: ")
}

// withGoField returns err naming goField, the Go field of a struct mapping,
// when it is a CodecError without one; the CodecError is copied, so an
// error kept by a mapping is not changed.
func withGoField(err error, goField string) error {
	e, ok := err.(*CodecError) //nolint:errorlint // only the plan's own CodecError names its column
	if !ok || goField == "" || e.GoField != "" {
		return err
	}
	named := *e
	named.GoField = goField
	return &named
}

// Unwrap returns Err.
func (e *CodecError) Unwrap() error { return e.Err }

// MappingError reports every problem one build or compile of a mapping
// found, rather than the first: each result column or bind marker no field
// maps, each field whose type does not decode its column's, and each field
// a struct mapping cannot map, such as one with a bad tag, in column order
// after the fields that fail whatever the columns. A mapping with a single problem returns that *CodecError itself.
// errors.As with a *CodecError finds the first problem, and errors.Is
// matches any.
//
// The zero MappingError holds no problem; the driver never returns one.
type MappingError struct {
	// Problems holds each problem, at least two.
	Problems []*CodecError
}

// Error counts the problems and lists each, without its "gocql: " prefix.
func (e *MappingError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "gocql: %d mapping problems", len(e.Problems))
	for i, p := range e.Problems {
		fmt.Fprintf(&b, "; (%d) %s", i+1, nestedErrorText(p))
	}
	return b.String()
}

// Unwrap returns the problems.
func (e *MappingError) Unwrap() []error {
	out := make([]error, len(e.Problems))
	for i, p := range e.Problems {
		out[i] = p
	}
	return out
}

// mappingProblems collects the problems of one build or compile of a
// mapping (see MappingError).
type mappingProblems []*CodecError

// add records err, a *CodecError or a *MappingError, and returns nil; it
// returns any other error, which ends the compile, as it is.
func (p *mappingProblems) add(err error) error {
	switch e := err.(type) { //nolint:errorlint // only the problems themselves are collected
	case *CodecError:
		*p = append(*p, e)
		return nil
	case *MappingError:
		*p = append(*p, e.Problems...)
		return nil
	}
	return err
}

// err returns nil, the one problem, or a MappingError of them all.
func (p mappingProblems) err() error {
	switch len(p) {
	case 0:
		return nil
	case 1:
		return p[0]
	}
	problems := append([]*CodecError(nil), p...)
	slices.SortStableFunc(problems, func(a, b *CodecError) int { return a.Index - b.Index })
	return &MappingError{Problems: problems}
}

// ProtocolError reports that a peer violated the CQL protocol: a frame the
// driver cannot accept, or data that does not decode.
//
// The driver returns it filled in; its zero value is an error without detail.
type ProtocolError struct {
	// Err is the violation.
	Err error
	// Stage names where the violation was found. A violation of the frame
	// itself, such as an unknown opcode or an unexpected response, has
	// Stage "frame".
	Stage string
	// Offset is the byte offset of the invalid data, or -1 when the
	// violation has no position, as for a frame violation.
	Offset int64
}

// Error names the stage, the byte offset when it is known, and the failure.
func (e *ProtocolError) Error() string {
	if e.Offset < 0 {
		return fmt.Sprintf("gocql: %s: %v", e.Stage, e.Err)
	}
	return fmt.Sprintf("gocql: %s at byte %d: %v", e.Stage, e.Offset, e.Err)
}

// Unwrap returns Err.
func (e *ProtocolError) Unwrap() error { return e.Err }

// Text content errors, which invalidText wraps when a value is encoded and
// malformedText when a cell is decoded.
var (
	errInvalidUTF8   = errors.New("invalid UTF-8")
	errInvalidASCII  = errors.New("invalid ASCII")
	errTruncatedUTF8 = errors.New("truncated UTF-8")
)

// invalidValue is the ValidationError of a value that its codec or
// constructor cannot encode, such as an int out of range for a smallint
// column, or of a valid cell that the destination cannot hold, such as a
// bigint too large for an int.
//
//go:noinline
func invalidValue(format string, args ...any) error {
	return typeValidation("value", format, args...)
}

// malformedValue is the ProtocolError of a cell body that is not a value of
// its type, such as a boolean other than 0 or 1 or an int of three bytes.
//
//go:noinline
func malformedValue(format string, args ...any) error {
	return &ProtocolError{Stage: "value", Offset: -1, Err: fmt.Errorf(format, args...)}
}

// isTextContent reports whether err is one of the text content errors.
func isTextContent(err error) bool {
	return err == errInvalidUTF8 || err == errInvalidASCII || err == errTruncatedUTF8 //nolint:errorlint // the unwrapped sentinels validateText returns
}

// invalidText wraps a text content error of a value being encoded in a
// ValidationError; it returns any other error, nil included, as it is.
//
//go:noinline
func invalidText(err error) error {
	if isTextContent(err) {
		return &ValidationError{Field: "value", Err: err}
	}
	return err
}

// malformedText wraps a text content error of a decoded cell in a
// ProtocolError; it returns any other error, nil included, as it is.
//
//go:noinline
func malformedText(err error) error {
	if isTextContent(err) {
		return &ProtocolError{Stage: "value", Offset: -1, Err: err}
	}
	return err
}

// columnError names column index of a codec failure at stage. An error that
// already is a CodecError names its column and is returned as it is.
//
// A memberError, the failure of a tuple or UDT member inside the column, is
// reported as the column's CodecError with the member's path.
func columnError(stage CodecStage, index int, name string, err error) error {
	switch e := err.(type) { //nolint:errorlint // only the outermost error names the column or a member path
	case *CodecError:
		return err
	case *memberError:
		if e.stage != "" {
			stage = e.stage
		}
		return &CodecError{Err: e.err, Column: name, Stage: stage, Index: index, Path: e.path}
	}
	return &CodecError{Err: err, Column: name, Stage: stage, Index: index}
}

// nestedError is the failure of a part of a value or mapping, such as
// "element 2" of a list or "map key 0": Unwrap returns the part's error,
// and Error names the part before it with one gocql: prefix, though the
// part's error has its own.
type nestedError struct {
	err  error
	part string
}

func (e *nestedError) Error() string {
	return "gocql: " + e.part + ": " + strings.TrimPrefix(e.err.Error(), "gocql: ")
}

func (e *nestedError) Unwrap() error { return e.err }

// nestedErr is the nestedError of err in the part that format and args
// name.
//
//go:noinline
func nestedErr(err error, format string, args ...any) error {
	return &nestedError{err: err, part: fmt.Sprintf(format, args...)}
}

// memberError is the failure of a member of a tuple or UDT value: its path,
// such as "[1]" or ".street", and the error. The CodecError of the column
// that holds the value reports it with Path set.
type memberError struct {
	err   error
	path  string
	stage CodecStage // the member's stage, such as "compile" for a lazily compiled codec
}

func (e *memberError) Error() string {
	return "gocql: member " + e.path + ": " + strings.TrimPrefix(e.err.Error(), "gocql: ")
}

func (e *memberError) Unwrap() error { return e.err }

// recordMemberError turns the CodecError of a tuple (kind KindTuple) or UDT
// member into a memberError, so that the enclosing column names the member
// by its path instead of being hidden by it.
func recordMemberError(kind Kind, err error) error {
	e, ok := err.(*CodecError) //nolint:errorlint // only the member plan's own CodecError names a member; a wrapped one belongs to a deeper value
	if !ok {
		return err
	}
	path := fmt.Sprintf("[%d]", e.Index)
	if kind == KindUDT {
		path = "." + e.Column
	}
	return &memberError{err: e.Err, path: path + e.Path, stage: e.Stage}
}

// rebaseColumnError shifts the column index of a CodecError reported by a
// plan that decoded or encoded a slice of the columns starting at offset.
func rebaseColumnError(err error, offset int) error {
	if e, ok := err.(*CodecError); ok && offset != 0 { //nolint:errorlint // only the sub-plan's own CodecError indexes its columns
		shifted := *e
		shifted.Index += offset
		return &shifted
	}
	return err
}
