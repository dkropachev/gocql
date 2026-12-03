// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"net/netip"
	"reflect"
	"strings"
	"unicode/utf8"

	"github.com/scylladb/gocql/v2/internal/wire"
)

// scalarCodec contains immutable operations shared by all calls to a codec.
type scalarCodec[T any] struct {
	encode    func(*ValueWriter, T) error
	decode    func(ValueReader) (T, error)
	decodeRow func(*RowReader, Kind, Kind, bool) (T, error)
	clone     func(T) T
	// narrow returns the codec for a narrower column kind the codec widens
	// from, such as Int64Codec for an int column, or false. It is nil for
	// a codec that accepts only its own kinds.
	narrow func(Kind) (scalarCodec[T], bool)
	// name is the exported name of a built-in codec, which its type errors
	// print.
	name        string
	kind        Kind
	alternative Kind
	compiled    bool
}

// integerKindWidth returns the width in bytes of an integer kind, or 0.
func integerKindWidth(kind Kind) int64 {
	switch kind {
	case KindTinyInt:
		return 1
	case KindSmallInt:
		return 2
	case KindInt:
		return 4
	case KindBigInt, KindCounter:
		return 8
	}
	return 0
}

// narrowed returns the codec for t when t is a narrower kind c widens from.
func (c scalarCodec[T]) narrowed(t DataType) (scalarCodec[T], bool) {
	if c.narrow == nil {
		return scalarCodec[T]{}, false
	}
	k := t.Kind()
	if k == c.kind || c.alternative != 0 && k == c.alternative {
		return scalarCodec[T]{}, false
	}
	return c.narrow(k)
}

func checkScalarType(t DataType, kind, alternative Kind) error {
	if k := t.Kind(); k != kind && (alternative == 0 || k != alternative) {
		return scalarTypeError(kind, alternative, t)
	}
	return nil
}

// scalarTypeError is the type error of a codec known only by its kinds.
//
//go:noinline
func scalarTypeError(kind, alternative Kind, got DataType) error {
	kinds := []Kind{kind}
	if alternative != 0 {
		kinds = append(kinds, alternative)
	}
	return &ValidationError{Field: "type", Err: kindMismatch{error: codecTypeReason("", kinds, got), got: got}}
}

// kindMismatch is the type error of a codec known only by its kinds, which
// rowError rewrites in the words of the codec that read the row.
type kindMismatch struct {
	error
	got DataType
}

// rowError is the error of a row path that reads c's column directly,
// in the words c's Decode would use: the Go type of a NULL failure, and,
// before c is compiled, its own type error.
//
//go:noinline
func (c scalarCodec[T]) rowError(err error) error {
	if verr, ok := err.(*ValidationError); ok && !c.compiled { //nolint:errorlint // bare value from scalarColumn
		if mismatch, ok := verr.Err.(kindMismatch); ok { //nolint:errorlint // set by scalarTypeError
			return c.typeError(mismatch.got)
		}
	}
	return nullInto[T](err)
}

// codecTypeError is the CheckType failure of a built-in codec: the codec
// named codec maps the kinds accepts, not got. Every built-in codec reports
// a type it does not map with it, as a ValidationError of Field "type". An
// empty codec names the codec by its first kind.
//
//go:noinline
func codecTypeError(codec string, accepts []Kind, got DataType) error {
	return &ValidationError{Field: "type", Err: codecTypeReason(codec, accepts, got)}
}

// codecTypeReason is the Err of codecTypeError.
func codecTypeReason(codec string, accepts []Kind, got DataType) error {
	if codec == "" && len(accepts) > 0 {
		codec = "the " + accepts[0].String() + " codec"
	}
	names := make([]string, len(accepts))
	for i, k := range accepts {
		names[i] = k.String()
	}
	return fmt.Errorf("%s maps %s; column is %s", codec, strings.Join(names, ", "), got)
}

// scalarKinds are the kinds a scalar codec may map, in the order a type
// error lists the narrower ones.
var scalarKinds = [...]Kind{KindASCII, KindText, KindBlob, KindCustom, KindBoolean,
	KindTinyInt, KindSmallInt, KindInt, KindBigInt, KindCounter, KindVarint,
	KindDecimal, KindFloat, KindDouble, KindTimestamp, KindDate, KindTime,
	KindDuration, KindUUID, KindTimeUUID, KindInet}

// accepts lists the kinds c maps: its own, then the ones it widens from.
func (c scalarCodec[T]) accepts() []Kind {
	kinds := []Kind{c.kind}
	if c.alternative != 0 {
		kinds = append(kinds, c.alternative)
	}
	if c.narrow != nil {
		for _, k := range scalarKinds {
			if k == c.kind || k == c.alternative {
				continue
			}
			if _, ok := c.narrow(k); ok {
				kinds = append(kinds, k)
			}
		}
	}
	return kinds
}

// typeError is the error of c's CheckType for t.
//
//go:noinline
func (c scalarCodec[T]) typeError(t DataType) error {
	name := c.name
	if name == "" {
		name = "the " + reflect.TypeFor[T]().String() + " codec"
	}
	return codecTypeError(name, c.accepts(), t)
}

// named returns the built-in scalar codec c with the exported name its type
// errors print.
func named[T any](name string, c Codec[T]) Codec[T] {
	s := c.(scalarCodec[T])
	s.name = name
	return s
}

func (c scalarCodec[T]) CheckType(t DataType) error {
	perfCheckType()

	// A narrower kind is checked before building the mismatch error, which
	// allocates.
	k := t.Kind()
	if k == c.kind || c.alternative != 0 && k == c.alternative {
		return nil
	}
	if _, ok := c.narrowed(t); ok {
		return nil
	}
	return c.typeError(t)
}

func (c scalarCodec[T]) Encode(w *ValueWriter, v T) error {
	if err := c.typeGuard(w.Type()); err != nil {
		return err
	}
	if n, ok := c.narrowed(w.Type()); ok {
		return n.Encode(w, v)
	}
	return c.encode(w, v)
}
func (c scalarCodec[T]) Decode(r ValueReader) (T, error) {
	var zero T
	if err := c.typeGuard(r.Type()); err != nil {
		return zero, err
	}
	if n, ok := c.narrowed(r.Type()); ok {
		return n.Decode(r)
	}
	if err := requirePresent(r); err != nil {
		return zero, nullInto[T](err)
	}
	return c.decode(r)
}
func (c scalarCodec[T]) Clone(v T) T {
	if c.clone != nil {
		return c.clone(v)
	}
	return v
}

func requirePresent(r ValueReader) error {
	if r.err != nil {
		return r.err
	}
	if r.state != CellPresent {
		return cellStateError(r)
	}
	if !r.lease.IsZero() && !r.lease.Alive() {
		return ErrReleased
	}
	return nil
}

//go:noinline
func cellStateError(r ValueReader) error {
	if r.state == CellNull {
		return nullError(r.typ.Kind(), nil)
	}
	return fmt.Errorf("gocql: nonnullable %s cannot decode cell state %v", r.typ.Kind(), r.state)
}

// fixedValue loads a contiguous fixed-width body without building a cursor.
// Callers run after requirePresent, which checked the lease.
func fixedValue(r ValueReader, width int) (uint64, bool) {
	data, ok := r.body.Contiguous()
	if !ok || len(data) != width {
		return 0, false
	}
	switch width {
	case 1:
		return uint64(data[0]), true
	case 2:
		return uint64(binary.BigEndian.Uint16(data)), true
	case 4:
		return uint64(binary.BigEndian.Uint32(data)), true
	default:
		return binary.BigEndian.Uint64(data), true
	}
}

func fixedCursor(r ValueReader, width int64) (c ValueCursor, err error) {
	if n := r.body.Len(); n != width {
		return ValueCursor{}, fixedWidthError(r.typ, width, n)
	}
	c = cursorFor(&r)
	return c, nil
}

//go:noinline
func fixedWidthError(typ DataType, width, got int64) error {
	if got == 0 && emptySupported(typ) {
		return invalidValue("%s requires %d bytes, got an empty value; decode it into a cql.MaybeEmpty", typ.Kind(), width)
	}
	return malformedValue("%s requires %d bytes, got %d", typ.Kind(), width, got)
}

type signedScalar interface {
	~int8 | ~int16 | ~int32 | ~int64
}

// integerColumn decodes a signed integer cell of width bytes from the row,
// sign-extended. Row plans call it directly for built-in integer codecs.
func integerColumn(r *RowReader, kind, alternative Kind, compiled bool, width int64) (int64, error) {
	if _, err := r.scalarColumn(kind, alternative, compiled, width); err != nil {
		return 0, err
	}
	// scalarColumn checked the lease for this present cell; the body is
	// loaded without a second check.
	if body, ok := r.cursor.HeadBytes(int(width)); ok {
		r.cursor.AdvanceHead(int(width))
		switch width {
		case 1:
			return int64(int8(body[0])), nil
		case 2:
			return int64(int16(binary.BigEndian.Uint16(body))), nil
		case 4:
			return int64(int32(binary.BigEndian.Uint32(body))), nil
		default:
			return int64(binary.BigEndian.Uint64(body)), nil
		}
	}
	switch width {
	case 1:
		v, err := r.cursor.Uint8()
		return int64(int8(v)), err
	case 2:
		v, err := r.cursor.Uint16()
		return int64(int16(v)), err
	case 4:
		v, err := r.cursor.Uint32()
		return int64(int32(v)), err
	default:
		v, err := r.cursor.Uint64()
		return int64(v), err
	}
}

// blobColumn decodes a blob cell as a view borrowing the row's lease.
func blobColumn(r *RowReader, kind, alternative Kind, compiled bool) (Bytes, error) {
	length, err := r.scalarColumn(kind, alternative, compiled, 0)
	if err != nil {
		return Bytes{}, err
	}
	body, err := r.cursor.Take(length)
	if err != nil {
		return Bytes{}, err
	}
	return bytesView(body, r.lease), nil
}

// textColumn decodes a text or ascii cell like textCodec.Decode, validating
// the view it borrows from the response for the column's kind.
func textColumn(r *RowReader, compiled bool) (Text, error) {
	ascii := false
	if r != nil {
		if column, ok := r.columns.At(r.index); ok {
			ascii = column.Type.Kind() == KindASCII
		}
	}
	v, err := blobColumn(r, KindText, KindASCII, compiled)
	if err != nil {
		return Text{}, err
	}
	if err := validateText(v, ascii); err != nil {
		return Text{}, malformedText(err)
	}
	return textView(v), nil
}

// counterCodec is the int64 codec, which also accepts counter: a counter is a
// bigint the server only adds to.
func counterCodec() Codec[int64] {
	c := integerCodec[int64](KindBigInt, 8).(scalarCodec[int64])
	c.alternative = KindCounter
	return c
}

// intCodec is IntCodec: Int64Codec with a range check on decode.
func intCodec() Codec[int] {
	return intFrom(counterCodec().(scalarCodec[int64]), true)
}

// intFrom adapts the int64 codec base to int, with base's kinds and, when
// widen is set, the narrower integer kinds.
func intFrom(base scalarCodec[int64], widen bool) scalarCodec[int] {
	c := scalarCodec[int]{kind: base.kind, alternative: base.alternative,
		encode: func(w *ValueWriter, v int) error { return base.encode(w, int64(v)) },
		decode: func(r ValueReader) (int, error) {
			v, err := base.decode(r)
			if err != nil {
				return 0, err
			}
			if int64(int(v)) != v {
				return 0, invalidValue("bigint %d overflows int", v)
			}
			return int(v), nil
		},
	}
	if widen {
		c.narrow = func(k Kind) (scalarCodec[int], bool) {
			n, ok := base.narrow(k)
			if !ok {
				return scalarCodec[int]{}, false
			}
			return intFrom(n, false), true
		}
	}
	return c
}

// integerCodec maps the kind of width bytes to T and, for an integer kind,
// widens the narrower integer kinds: decoding one is lossless, and encoding into one
// fails for a value outside its range. An integer kind also maps varint,
// which holds every T: encoding into it is lossless, and decoding fails for
// a value outside T's range.
func integerCodec[T signedScalar](kind Kind, width int64) Codec[T] {
	c := exactIntegerCodec[T](kind, width)
	if integerKindWidth(kind) == 0 {
		// A timestamp is an integer on the wire but not a wider integer.
		return c
	}
	c.narrow = func(k Kind) (scalarCodec[T], bool) {
		if k == KindVarint {
			return varintIntegerCodec[T](kind, width), true
		}
		w := integerKindWidth(k)
		if w == 0 || w >= width || k == KindCounter {
			return scalarCodec[T]{}, false
		}
		n := exactIntegerCodec[T](k, w)
		encode := n.encode
		n.encode = func(wr *ValueWriter, v T) error {
			if !integerFits(int64(v), w) {
				return integerRangeError(int64(v), k)
			}
			return encode(wr, v)
		}
		return n, true
	}
	return c
}

// varintIntegerCodec maps varint to T, the Go type of integer kind of
// width bytes: it encodes losslessly and decodes checking T's range.
func varintIntegerCodec[T signedScalar](kind Kind, width int64) scalarCodec[T] {
	return scalarCodec[T]{kind: KindVarint,
		encode: func(w *ValueWriter, v T) error { return encodeVarint(w, VarintFromInt64(int64(v))) },
		decode: func(r ValueReader) (T, error) {
			v, err := decodeVarint(r)
			if err != nil {
				return 0, err
			}
			n, err := v.Int64()
			if err != nil || !integerFits(n, width) {
				return 0, varintRangeError(v, kind)
			}
			return T(n), nil
		},
	}
}

//go:noinline
func varintRangeError(v Varint, kind Kind) error {
	return typeValidation("varint", "%s is out of range for %s", v, kind)
}

// integerFits reports whether v fits a signed integer of width bytes.
func integerFits(v int64, width int64) bool {
	if width >= 8 {
		return true
	}
	limit := int64(1) << (8*width - 1)
	return v >= -limit && v < limit
}

//go:noinline
func integerRangeError(v int64, kind Kind) error {
	return invalidValue("%d is out of range for %s", v, kind)
}

// exactIntegerCodec maps only the integer kind of width bytes to T.
func exactIntegerCodec[T signedScalar](kind Kind, width int64) scalarCodec[T] {
	return scalarCodec[T]{kind: kind,
		decodeRow: func(r *RowReader, kind, alternative Kind, compiled bool) (T, error) {
			v, err := integerColumn(r, kind, alternative, compiled, width)
			return T(v), err
		},
		encode: func(w *ValueWriter, v T) error {
			switch width {
			case 1:
				return w.Uint8(uint8(v))
			case 2:
				return w.Uint16(uint16(v))
			case 4:
				return w.Uint32(uint32(v))
			default:
				return w.Uint64(uint64(v))
			}
		},
		decode: func(r ValueReader) (T, error) {
			if v, ok := fixedValue(r, int(width)); ok {
				switch width {
				case 1:
					return T(int8(v)), nil
				case 2:
					return T(int16(v)), nil
				case 4:
					return T(int32(v)), nil
				default:
					return T(int64(v)), nil
				}
			}
			c, err := fixedCursor(r, width)
			if err != nil {
				return 0, err
			}
			switch width {
			case 1:
				v, e := c.Uint8()
				return T(int8(v)), e
			case 2:
				v, e := c.Uint16()
				return T(int16(v)), e
			case 4:
				v, e := c.Uint32()
				return T(int32(v)), e
			default:
				v, e := c.Uint64()
				return T(int64(v)), e
			}
		},
	}
}

// Codecs of the scalar CQL types. Each accepts the CQL types its doc
// names: every integer codec also maps the narrower integer kinds it
// widens and varint, Int64Codec and IntCodec also counter, Float64Codec
// also float, UUIDCodec also timeuuid, and StringCodec and TextViewCodec
// text and ascii. Each decodes a value without borrowing response storage
// unless its Go type is a view (Text, Bytes).
var (
	// BoolCodec maps boolean to bool.
	BoolCodec Codec[bool] = scalarCodec[bool]{name: "BoolCodec", kind: KindBoolean, encode: encodeBool, decode: decodeBool}

	// Int8Codec maps tinyint to int8. Like every integer codec, it also
	// maps varint: it encodes into one losslessly, and decoding fails with
	// a ValidationError for a value outside its range.
	Int8Codec Codec[int8] = named("Int8Codec", integerCodec[int8](KindTinyInt, 1))

	// Int16Codec maps smallint to int16, and widens tinyint.
	Int16Codec Codec[int16] = named("Int16Codec", integerCodec[int16](KindSmallInt, 2))

	// Int32Codec maps int to int32, and widens smallint and tinyint: it
	// decodes them losslessly and encodes into them checking the range.
	Int32Codec Codec[int32] = named("Int32Codec", integerCodec[int32](KindInt, 4))

	// Int64Codec maps bigint and counter to int64, and widens the narrower
	// integer kinds.
	Int64Codec Codec[int64] = named("Int64Codec", counterCodec())

	// IntCodec maps bigint and counter to int, as Int64Codec does to int64.
	// Decoding fails for a value that does not fit an int, which only a
	// 32-bit platform has.
	IntCodec Codec[int] = named("IntCodec", intCodec())

	// Float32Codec maps float to float32.
	Float32Codec Codec[float32] = float32Scalar

	// Float64Codec maps double to float64, and widens float: decoding a
	// float is lossless, and encoding into one rounds to the nearest float32
	// and fails for a finite value beyond float32's range.
	Float64Codec Codec[float64] = float64Scalar

	// UUIDCodec maps uuid and timeuuid to UUID. It rejects encoding a UUID
	// that is not version 1 into a timeuuid; decoding a timeuuid returns its
	// UUID as is.
	UUIDCodec Codec[UUID] = scalarCodec[UUID]{name: "UUIDCodec", kind: KindUUID, alternative: KindTimeUUID, encode: encodeAnyUUID, decode: decodeUUID}

	// TimeUUIDCodec maps timeuuid and uuid to TimeUUID, rejecting a UUID
	// that is not version 1: a version 1 UUID is a valid uuid value, so a
	// uuid column of time-based IDs binds and reads a TimeUUID. Decoding
	// another version from a uuid column fails with a ValidationError;
	// decode such a column into UUID.
	TimeUUIDCodec Codec[TimeUUID] = scalarCodec[TimeUUID]{name: "TimeUUIDCodec", kind: KindTimeUUID, alternative: KindUUID, encode: encodeTimeUUID, decode: decodeTimeUUID}

	// AddrCodec maps inet to netip.Addr, as a 4- or 16-byte address.
	AddrCodec Codec[netip.Addr] = scalarCodec[netip.Addr]{name: "AddrCodec", kind: KindInet, encode: encodeInet, decode: decodeInet}

	// StringCodec maps text and ascii to string. It decodes into a newly
	// allocated string that stays valid after the row is released; use
	// TextViewCodec to decode without copying. A value must be valid UTF-8 for
	// text and ASCII for ascii, both when it is encoded and decoded.
	StringCodec Codec[string] = stringCodec{}

	// TextViewCodec maps text and ascii to Text, validating UTF-8 for text and
	// ASCII for ascii. A decoded Text borrows the response; Clone or
	// StringCodec detach it.
	TextViewCodec Codec[Text] = textCodec{}

	// BytesViewCodec maps blob to Bytes. A decoded Bytes borrows the response, and
	// encoding borrows the Bytes as ValueWriter.BorrowBytes does; Clone
	// detaches it. It also reads and writes a custom type (see CustomType)
	// as its opaque bytes.
	BytesViewCodec Codec[Bytes] = named[Bytes]("BytesViewCodec", bytesViewCodec(KindBlob))
)

func encodeBool(w *ValueWriter, v bool) error {
	if v {
		return w.Uint8(1)
	}
	return w.Uint8(0)
}
func decodeBool(r ValueReader) (bool, error) {
	v, ok := fixedValue(r, 1)
	if !ok {
		c, e := fixedCursor(r, 1)
		if e != nil {
			return false, e
		}
		b, e := c.Uint8()
		if e != nil {
			return false, e
		}
		v = uint64(b)
	}
	if v > 1 {
		return false, malformedValue("boolean must be 0 or 1, got %d", v)
	}
	return v == 1, nil
}
func encodeUUID(w *ValueWriter, v UUID) error {
	p, e := w.scalarBytes(16)
	if e != nil {
		return e
	}
	copy(p, v[:])
	return nil
}
func decodeUUID(r ValueReader) (UUID, error) {
	var v UUID
	if data, ok := r.body.Contiguous(); ok && len(data) == 16 {
		copy(v[:], data)
		return v, nil
	}
	c, e := fixedCursor(r, 16)
	if e != nil {
		return v, e
	}
	hi, e := c.Uint64()
	if e != nil {
		return v, e
	}
	lo, e := c.Uint64()
	if e != nil {
		return v, e
	}
	binary.BigEndian.PutUint64(v[:8], hi)
	binary.BigEndian.PutUint64(v[8:], lo)
	return v, nil
}

// encodeAnyUUID writes a UUID into a uuid or a timeuuid, which must hold a
// version 1 UUID.
func encodeAnyUUID(w *ValueWriter, v UUID) error {
	if w.Type().Kind() == KindTimeUUID {
		if err := timeUUIDVersionError(v, "cql.UUID"); err != nil {
			return err
		}
	}
	return encodeUUID(w, v)
}
func encodeTimeUUID(w *ValueWriter, v TimeUUID) error {
	if err := timeUUIDVersionError(UUID(v), "cql.TimeUUID"); err != nil {
		return err
	}
	return encodeUUID(w, UUID(v))
}

// timeUUIDVersionError returns the ValidationError of binding u, of Go type
// goType, to a timeuuid when u is not version 1, with its own message for
// the zero value, which is almost always a field the application forgot to
// set, as TimestampTimeCodec has for the zero time.Time.
func timeUUIDVersionError(u UUID, goType string) error {
	switch {
	case u == UUID{}:
		return invalidValue("zero %s; bind a Nullable or a nil pointer for NULL, BindUnset to keep the column unchanged, or NewTimeUUID for a new value", goType)
	case u.Version() != 1:
		return invalidValue("timeuuid must have version 1, got %d", u.Version())
	}
	return nil
}
func decodeTimeUUID(r ValueReader) (TimeUUID, error) {
	v, e := decodeUUID(r)
	if e != nil {
		return TimeUUID{}, e
	}
	return timeUUIDOf(r.Type().Kind(), v)
}

// timeUUIDOf returns v, decoded from a column of kind k, as a TimeUUID: a
// timeuuid that is not version 1 is malformed, and a uuid one a value
// TimeUUID does not hold.
func timeUUIDOf(k Kind, v UUID) (TimeUUID, error) {
	switch {
	case v.Version() == 1:
		return TimeUUID(v), nil
	case k == KindUUID:
		return TimeUUID{}, invalidValue("uuid %s has version %d, and a cql.TimeUUID holds only version 1; decode the column into cql.UUID", v, v.Version())
	}
	return TimeUUID{}, malformedValue("timeuuid must have version 1, got %d", v.Version())
}
func encodeInet(w *ValueWriter, v netip.Addr) error {
	if !v.IsValid() || v.Zone() != "" {
		return invalidValue("inet requires a valid address without a zone")
	}
	if v.Is4() {
		a := v.As4()
		return w.Uint32(binary.BigEndian.Uint32(a[:]))
	}
	a := v.As16()
	p, e := w.scalarBytes(16)
	if e != nil {
		return e
	}
	copy(p, a[:])
	return nil
}
func decodeInet(r ValueReader) (netip.Addr, error) {
	c := r.cursorValue()
	switch r.Bytes().Len() {
	case 4:
		v, e := c.Uint32()
		if e != nil {
			return netip.Addr{}, e
		}
		var a [4]byte
		binary.BigEndian.PutUint32(a[:], v)
		return netip.AddrFrom4(a), nil
	case 16:
		hi, e := c.Uint64()
		if e != nil {
			return netip.Addr{}, e
		}
		lo, e := c.Uint64()
		if e != nil {
			return netip.Addr{}, e
		}
		var a [16]byte
		binary.BigEndian.PutUint64(a[:8], hi)
		binary.BigEndian.PutUint64(a[8:], lo)
		return netip.AddrFrom16(a), nil
	default:
		return netip.Addr{}, malformedValue("inet requires 4 or 16 bytes, got %d", r.Bytes().Len())
	}
}

type stringCodec struct{ compiled bool }

// checkTextType accepts text and ascii, failing with the type error of the
// codec named codec.
func checkTextType(codec string, t DataType) error {
	if k := t.Kind(); k == KindText || k == KindASCII {
		return nil
	}
	return codecTypeError(codec, textKinds, t)
}

// textKinds are the kinds the text codecs map.
var textKinds = []Kind{KindText, KindASCII}

func (c stringCodec) CheckType(t DataType) error {
	perfCheckType()
	return checkTextType("StringCodec", t)
}
func (c stringCodec) Encode(w *ValueWriter, v string) error {
	if e := c.typeGuard(w.Type()); e != nil {
		return e
	}
	if w.Type().Kind() == KindASCII {
		for i := 0; i < len(v); i++ {
			if v[i] >= utf8.RuneSelf {
				return invalidText(errInvalidASCII)
			}
		}
	} else if !utf8.ValidString(v) {
		return invalidText(errInvalidUTF8)
	}
	_, err := w.WriteString(v)
	return err
}

// Decode copies the text value into a new string.
func (c stringCodec) Decode(r ValueReader) (string, error) {
	if r.err == nil && r.state == CellNull {
		if e := c.typeGuard(r.Type()); e != nil {
			return "", e
		}
		return "", nullInto[string](requirePresent(r))
	}
	t, err := textCodec(c).Decode(r)
	if err != nil {
		return "", err
	}
	return t.Copy()
}
func (stringCodec) Clone(v string) string { return v }
func (c stringCodec) compileValueDecoder(t DataType) (Decoder[string], error) {
	if e := c.CheckType(t); e != nil {
		return nil, e
	}
	c.compiled = true
	return c, nil
}

type textCodec struct{ compiled bool }

func (c textCodec) CheckType(t DataType) error {
	perfCheckType()
	return checkTextType("TextViewCodec", t)
}
func (c textCodec) Encode(w *ValueWriter, v Text) error {
	if e := c.typeGuard(w.Type()); e != nil {
		return e
	}
	if e := validateText(v.Bytes(), w.Type().Kind() == KindASCII); e != nil {
		return invalidText(e)
	}
	return w.borrowView(v.Bytes())
}
func (c textCodec) Decode(r ValueReader) (Text, error) {
	if e := c.typeGuard(r.Type()); e != nil {
		return Text{}, e
	}
	if e := requirePresent(r); e != nil {
		return Text{}, nullInto[Text](e)
	}
	if e := validateText(r.Bytes(), r.Type().Kind() == KindASCII); e != nil {
		return Text{}, malformedText(e)
	}
	return textView(r.Bytes()), nil
}
func (textCodec) Clone(v Text) Text { return v.Clone() }

// textValidation shares incremental UTF-8/ASCII rules between borrowed spans
// and final-storage streaming. It never constructs a string or retains a chunk.
type textValidation struct {
	remaining int
	ascii     bool
	low, high byte
}

func newTextValidation(ascii bool) textValidation {
	return textValidation{ascii: ascii, low: 0x80, high: 0xbf}
}
func (v *textValidation) write(b []byte) error {
	for _, c := range b {
		if v.ascii {
			if c >= utf8.RuneSelf {
				return errInvalidASCII
			}
			continue
		}
		if v.remaining > 0 {
			if c < v.low || c > v.high {
				return errInvalidUTF8
			}
			v.remaining--
			v.low, v.high = 0x80, 0xbf
			continue
		}
		switch {
		case c < 0x80:
		case c >= 0xc2 && c <= 0xdf:
			v.remaining = 1
		case c >= 0xe0 && c <= 0xef:
			v.remaining = 2
			if c == 0xe0 {
				v.low = 0xa0
			}
			if c == 0xed {
				v.high = 0x9f
			}
		case c >= 0xf0 && c <= 0xf4:
			v.remaining = 3
			if c == 0xf0 {
				v.low = 0x90
			}
			if c == 0xf4 {
				v.high = 0x8f
			}
		default:
			return errInvalidUTF8
		}
	}
	return nil
}
func (v *textValidation) finish() error {
	if v.remaining != 0 {
		return errTruncatedUTF8
	}
	return nil
}
func validateText(b Bytes, ascii bool) error {
	if e := checkBytesAlive(b); e != nil {
		return e
	}
	if data, ok := bytesChain(b).Contiguous(); ok {
		if !ascii {
			if !utf8.Valid(data) {
				return errInvalidUTF8
			}
			return nil
		}
		for _, c := range data {
			if c >= utf8.RuneSelf {
				return errInvalidASCII
			}
		}
		return nil
	}
	v := newTextValidation(ascii)
	if err := eachBytes(b, func(s wire.Span) error { return v.write(s.Bytes()) }); err != nil {
		return err
	}
	return v.finish()
}

// NullableCodec adds NULL encoding and decoding to base.
func NullableCodec[T any](base Codec[T]) Codec[Nullable[T]] {
	return nullableCodec[T]{nullableEncoder[T]{base: base}, nullableDecoder[T]{base: base}}
}

// NullableEncoder encodes invalid Nullable values as NULL and valid values with base.
func NullableEncoder[T any](base Encoder[T]) Encoder[Nullable[T]] {
	return nullableEncoder[T]{base: base}
}

// NullableDecoder preserves NULL separately from the decoded zero value.
func NullableDecoder[T any](base Decoder[T]) Decoder[Nullable[T]] {
	return nullableDecoder[T]{base: base}
}

type nullableEncoder[T any] struct {
	base Encoder[T]
	typ  DataType
}

func (c nullableEncoder[T]) CheckType(t DataType) error {
	perfCheckType()

	if descriptorOf(c.typ) != nil {
		if c.typ.Equal(t) {
			return nil
		}
		return typeValidation("type", "compiled wrapper metadata changed")
	}
	if c.base == nil {
		return errors.New("gocql: nil nullable encoder")
	}
	return c.base.CheckType(t)
}
func (c nullableEncoder[T]) Encode(w *ValueWriter, v Nullable[T]) error {
	if e := c.typeGuard(w.Type()); e != nil {
		return e
	}
	if !v.Valid {
		return w.Null()
	}
	return c.base.Encode(w, v.Value)
}

type nullableDecoder[T any] struct {
	base Decoder[T]
	typ  DataType
}

func (c nullableDecoder[T]) CheckType(t DataType) error {
	perfCheckType()

	if descriptorOf(c.typ) != nil {
		if c.typ.Equal(t) {
			return nil
		}
		return typeValidation("type", "compiled wrapper metadata changed")
	}
	if c.base == nil {
		return errors.New("gocql: nil nullable decoder")
	}
	return c.base.CheckType(t)
}
func (c nullableDecoder[T]) Decode(r ValueReader) (Nullable[T], error) {
	if e := c.typeGuard(r.Type()); e != nil {
		return Nullable[T]{}, e
	}
	if r.err != nil {
		return Nullable[T]{}, r.err
	}
	if r.State() == CellNull {
		if e := checkBytesAlive(r.Bytes()); e != nil {
			return Nullable[T]{}, e
		}
		return Nullable[T]{}, nil
	}
	v, e := c.base.Decode(r)
	if e != nil {
		return Nullable[T]{}, e
	}
	return Nullable[T]{Value: v, Valid: true}, nil
}
func (c nullableDecoder[T]) Clone(v Nullable[T]) Nullable[T] {
	if v.Valid {
		v.Value = c.base.Clone(v.Value)
		return v
	}
	return Nullable[T]{}
}

type nullableCodec[T any] struct {
	nullableEncoder[T]
	nullableDecoder[T]
}

func (c nullableCodec[T]) CheckType(t DataType) error {
	perfCheckType()
	return c.nullableEncoder.CheckType(t)
}

// BindEncoder wraps base to encode CellPresent, CellNull and CellUnset parameter states.
func BindEncoder[T any](base Encoder[T]) Encoder[BindValue[T]] {
	return bindEncoder[T]{base: base}
}

// BindDecoder wraps base to decode a value as Bind(v) and NULL as
// BindNull, so a struct whose BindValue fields ParamsOf binds reads back
// through RowOf; a cell is never UNSET, so only a field whose column is not
// selected stays UNSET, BindValue's zero value.
func BindDecoder[T any](base Decoder[T]) Decoder[BindValue[T]] {
	return bindDecoder[T]{inner: nullableDecoder[T]{base: base}}
}

// bindDecoder decodes a BindValue as the Nullable its inner decoder
// decodes.
type bindDecoder[T any] struct{ inner Decoder[Nullable[T]] }

func bindOf[T any](n Nullable[T]) BindValue[T] {
	if n.Valid {
		return Bind(n.Value)
	}
	return BindNull[T]()
}

func nullableOf[T any](b BindValue[T]) Nullable[T] {
	return Nullable[T]{Value: b.value, Valid: b.state == bindPresent}
}

func (c bindDecoder[T]) CheckType(t DataType) error { return c.inner.CheckType(t) }
func (c bindDecoder[T]) Decode(r ValueReader) (BindValue[T], error) {
	n, err := c.inner.Decode(r)
	if err != nil {
		return BindValue[T]{}, err
	}
	return bindOf(n), nil
}
func (c bindDecoder[T]) Clone(v BindValue[T]) BindValue[T] {
	if v.state != bindPresent {
		return BindValue[T]{state: v.state}
	}
	return bindOf(c.inner.Clone(nullableOf(v)))
}

// DecodeNull returns BindNull.
func (c bindDecoder[T]) DecodeNull(DataType) (BindValue[T], error) { return BindNull[T](), nil }

func (c bindDecoder[T]) compileValueDecoder(t DataType) (Decoder[BindValue[T]], error) {
	inner, err := compileValueDecoder(c.inner, t)
	if err != nil {
		return nil, err
	}
	c.inner = inner
	return c, nil
}

func (c bindDecoder[T]) detachValue(dst *BindValue[T]) {
	if dst.state == bindPresent {
		n := nullableOf(*dst)
		detachValue(c.inner, &n)
		*dst = bindOf(n)
	}
}

type bindEncoder[T any] struct {
	base Encoder[T]
	typ  DataType
}

func (c bindEncoder[T]) CheckType(t DataType) error {
	perfCheckType()

	if descriptorOf(c.typ) != nil {
		if c.typ.Equal(t) {
			return nil
		}
		return typeValidation("type", "compiled wrapper metadata changed")
	}
	if c.base == nil {
		return errors.New("gocql: nil bind encoder")
	}
	return c.base.CheckType(t)
}
func (c bindEncoder[T]) Encode(w *ValueWriter, v BindValue[T]) error {
	if e := c.typeGuard(w.Type()); e != nil {
		return e
	}
	switch v.state {
	case bindPresent:
		return c.base.Encode(w, v.value)
	case bindNull:
		return w.Null()
	default:
		return w.Unset()
	}
}

// MaybeEmptyCodec adds the explicit empty-cell state to base; it does not add NULL support.
func MaybeEmptyCodec[T any](base Codec[T]) Codec[MaybeEmpty[T]] {
	return emptyCodec[T]{emptyEncoder[T]{base: base}, emptyDecoder[T]{base: base}}
}

// MaybeEmptyEncoder adds the explicit empty-cell state to base, an encoder
// alone: it writes an empty cell for a MaybeEmpty with Empty set and base's
// encoding of Value otherwise, as MaybeEmptyCodec does.
func MaybeEmptyEncoder[T any](base Encoder[T]) Encoder[MaybeEmpty[T]] {
	return emptyEncoder[T]{base: base}
}

// MaybeEmptyDecoder adds the explicit empty-cell state to base, a decoder
// alone: it reads an empty cell as a MaybeEmpty with Empty set and any
// other cell with base, as MaybeEmptyCodec does.
func MaybeEmptyDecoder[T any](base Decoder[T]) Decoder[MaybeEmpty[T]] {
	return emptyDecoder[T]{base: base}
}

type emptyEncoder[T any] struct {
	base Encoder[T]
	typ  DataType
}

type emptyDecoder[T any] struct {
	base Decoder[T]
	typ  DataType
}

type emptyCodec[T any] struct {
	emptyEncoder[T]
	emptyDecoder[T]
}

func emptySupported(t DataType) bool {
	switch t.Kind() {
	case KindBoolean, KindTinyInt, KindSmallInt, KindInt, KindBigInt, KindFloat, KindDouble, KindDate, KindTime, KindTimestamp, KindUUID, KindTimeUUID, KindInet, KindVarint, KindDecimal, KindTuple:
		return true
	}
	return false
}

// checkEmptyType is the CheckType of an empty wrapper of base, compiled for
// typ when typ is valid.
func checkEmptyType(typ DataType, base interface{ CheckType(DataType) error }, nilBase bool, t DataType) error {
	perfCheckType()

	if descriptorOf(typ) != nil {
		if typ.Equal(t) {
			return nil
		}
		return typeValidation("type", "compiled wrapper metadata changed")
	}
	if nilBase {
		return typeValidation("codec", "nil empty codec")
	}
	if e := base.CheckType(t); e != nil {
		return e
	}
	if !emptySupported(t) {
		return typeValidation("type", "%s does not support Empty", t.Kind())
	}
	return nil
}

func (c emptyEncoder[T]) CheckType(t DataType) error {
	return checkEmptyType(c.typ, c.base, c.base == nil, t)
}

func (c emptyDecoder[T]) CheckType(t DataType) error {
	return checkEmptyType(c.typ, c.base, c.base == nil, t)
}

func (c emptyCodec[T]) CheckType(t DataType) error { return c.emptyEncoder.CheckType(t) }

func (c emptyEncoder[T]) Encode(w *ValueWriter, v MaybeEmpty[T]) error {
	if e := c.typeGuard(w.Type()); e != nil {
		return e
	}
	if v.Empty {
		return w.emptyValue()
	}
	return c.base.Encode(w, v.Value)
}
func (c emptyDecoder[T]) Decode(r ValueReader) (MaybeEmpty[T], error) {
	if e := c.typeGuard(r.Type()); e != nil {
		return MaybeEmpty[T]{}, e
	}
	if r.err != nil {
		return MaybeEmpty[T]{}, r.err
	}
	if r.State() == CellPresent && r.Bytes().Len() == 0 {
		if e := checkBytesAlive(r.Bytes()); e != nil {
			return MaybeEmpty[T]{}, e
		}
		return MaybeEmpty[T]{Empty: true}, nil
	}
	v, e := decodeCell(c.base, r)
	if e != nil {
		return MaybeEmpty[T]{}, e
	}
	return MaybeEmpty[T]{Value: v}, nil
}
func (c emptyDecoder[T]) Clone(v MaybeEmpty[T]) MaybeEmpty[T] {
	if !v.Empty {
		v.Value = c.base.Clone(v.Value)
		return v
	}
	return MaybeEmpty[T]{Empty: true}
}

func (c nullableEncoder[T]) compileValueEncoder(t DataType) (Encoder[Nullable[T]], error) {
	base, err := compileValueEncoder(c.base, t)
	if err != nil {
		return nil, err
	}
	c.base, c.typ = base, t
	return c, nil
}
func (c nullableDecoder[T]) compileValueDecoder(t DataType) (Decoder[Nullable[T]], error) {
	base, err := compileValueDecoder(c.base, t)
	if err != nil {
		return nil, err
	}
	c.base, c.typ = base, t
	return c, nil
}
func (c nullableDecoder[T]) DecodeInto(r ValueReader, dst *Nullable[T]) error {
	if dst == nil {
		return typeValidation("destination", "nil nullable destination")
	}
	*dst = Nullable[T]{}
	if err := c.typeGuard(r.Type()); err != nil {
		return err
	}
	if r.err != nil {
		return r.err
	}
	if r.State() == CellNull {
		return checkBytesAlive(r.Bytes())
	}
	if err := decodeValueInto(c.base, r, &dst.Value); err != nil {
		return err
	}
	dst.Valid = true
	return nil
}
func (c bindEncoder[T]) compileValueEncoder(t DataType) (Encoder[BindValue[T]], error) {
	base, err := compileValueEncoder(c.base, t)
	if err != nil {
		return nil, err
	}
	c.base, c.typ = base, t
	return c, nil
}
func (c emptyEncoder[T]) compileValueEncoder(t DataType) (Encoder[MaybeEmpty[T]], error) {
	if err := c.CheckType(t); err != nil {
		return nil, err
	}
	base, err := compileValueEncoder(c.base, t)
	if err != nil {
		return nil, err
	}
	c.base, c.typ = base, t
	return c, nil
}
func (c emptyDecoder[T]) compileValueDecoder(t DataType) (Decoder[MaybeEmpty[T]], error) {
	if err := c.CheckType(t); err != nil {
		return nil, err
	}
	base, err := compileValueDecoder(c.base, t)
	if err != nil {
		return nil, err
	}
	c.base, c.typ = base, t
	return c, nil
}
func (c emptyDecoder[T]) DecodeInto(r ValueReader, dst *MaybeEmpty[T]) error {
	if dst == nil {
		return typeValidation("destination", "nil empty destination")
	}
	*dst = MaybeEmpty[T]{}
	if err := c.typeGuard(r.Type()); err != nil {
		return err
	}
	if r.err != nil {
		return r.err
	}
	if r.State() == CellPresent && r.Bytes().Len() == 0 {
		if err := checkBytesAlive(r.Bytes()); err != nil {
			return err
		}
		dst.Empty = true
		return nil
	}
	return decodeValueInto(c.base, r, &dst.Value)
}

// Compiled scalar codecs retain constant metadata safety guards while moving
// the CheckType contract to compilation. They still check state/lease/width and
// content exactly as the standalone public codecs do.
func (c scalarCodec[T]) typeGuard(t DataType) error {
	if c.compiled {
		return checkScalarType(t, c.kind, c.alternative)
	}
	return c.CheckType(t)
}
func (c scalarCodec[T]) compileValueDecoder(t DataType) (Decoder[T], error) {
	if e := c.CheckType(t); e != nil {
		return nil, e
	}
	if n, ok := c.narrowed(t); ok {
		c = n
	}
	c.compiled = true
	return c, nil
}
func (c scalarCodec[T]) compileValueEncoder(t DataType) (Encoder[T], error) {
	if e := c.CheckType(t); e != nil {
		return nil, e
	}
	if n, ok := c.narrowed(t); ok {
		c = n
	}
	c.compiled = true
	return c, nil
}

// narrowCustomBytes is BytesViewCodec for a custom type.
func narrowCustomBytes(k Kind) (scalarCodec[Bytes], bool) {
	if k != KindCustom {
		return scalarCodec[Bytes]{}, false
	}
	return bytesViewCodec(KindCustom), true
}

// bytesViewCodec is BytesViewCodec for kind: a blob, which widens to a
// custom type, or a custom type.
func bytesViewCodec(kind Kind) scalarCodec[Bytes] {
	c := scalarCodec[Bytes]{kind: kind,
		decodeRow: blobColumn,
		encode:    func(w *ValueWriter, v Bytes) error { return w.borrowView(v) },
		decode:    func(r ValueReader) (Bytes, error) { return r.Bytes(), nil },
		clone:     func(v Bytes) Bytes { return v.Clone() },
	}
	if kind == KindBlob {
		c.narrow = narrowCustomBytes
	}
	return c
}

// narrowFloat is Float64Codec for a float column.
func narrowFloat(k Kind) (scalarCodec[float64], bool) {
	if k != KindFloat {
		return scalarCodec[float64]{}, false
	}
	base := float32Scalar
	return scalarCodec[float64]{kind: KindFloat,
		encode: func(w *ValueWriter, v float64) error {
			if !math.IsInf(v, 0) && !math.IsNaN(v) && math.Abs(v) > math.MaxFloat32 {
				return invalidValue("%g is out of range for float", v)
			}
			return base.encode(w, float32(v))
		},
		decode: func(r ValueReader) (float64, error) {
			v, err := base.decode(r)
			return float64(v), err
		},
	}, true
}
func (c textCodec) typeGuard(t DataType) error {
	if c.compiled {
		return checkTextType("TextViewCodec", t)
	}
	return c.CheckType(t)
}
func (c textCodec) compileValueDecoder(t DataType) (Decoder[Text], error) {
	if e := c.CheckType(t); e != nil {
		return nil, e
	}
	c.compiled = true
	return c, nil
}
func (c textCodec) compileValueEncoder(t DataType) (Encoder[Text], error) {
	if e := c.CheckType(t); e != nil {
		return nil, e
	}
	c.compiled = true
	return c, nil
}
func (c stringCodec) typeGuard(t DataType) error {
	if c.compiled {
		return checkTextType("StringCodec", t)
	}
	return c.CheckType(t)
}
func (c stringCodec) compileValueEncoder(t DataType) (Encoder[string], error) {
	if e := c.CheckType(t); e != nil {
		return nil, e
	}
	c.compiled = true
	return c, nil
}

func (c nullableEncoder[T]) typeGuard(t DataType) error {
	if descriptorOf(c.typ) == nil {
		return c.CheckType(t)
	}
	if !c.typ.Equal(t) {
		return typeValidation("type", "compiled wrapper metadata changed")
	}
	return nil
}

func (c nullableDecoder[T]) typeGuard(t DataType) error {
	if descriptorOf(c.typ) == nil {
		return c.CheckType(t)
	}
	if !c.typ.Equal(t) {
		return typeValidation("type", "compiled wrapper metadata changed")
	}
	return nil
}

func (c bindEncoder[T]) typeGuard(t DataType) error {
	if descriptorOf(c.typ) == nil {
		return c.CheckType(t)
	}
	if !c.typ.Equal(t) {
		return typeValidation("type", "compiled wrapper metadata changed")
	}
	return nil
}

func (c emptyEncoder[T]) typeGuard(t DataType) error {
	if descriptorOf(c.typ) == nil {
		return c.CheckType(t)
	}
	if !c.typ.Equal(t) {
		return typeValidation("type", "compiled wrapper metadata changed")
	}
	return nil
}

func (c emptyDecoder[T]) typeGuard(t DataType) error {
	if descriptorOf(c.typ) == nil {
		return c.CheckType(t)
	}
	if !c.typ.Equal(t) {
		return typeValidation("type", "compiled wrapper metadata changed")
	}
	return nil
}

func (c scalarCodec[T]) decodeCompiled(r ValueReader) (T, error) {
	if n, ok := c.narrowed(r.Type()); ok {
		c = n
	}
	c.compiled = true
	return c.Decode(r)
}
func (c scalarCodec[T]) encodeCompiled(w *ValueWriter, v T) error {
	if n, ok := c.narrowed(w.Type()); ok {
		c = n
	}
	c.compiled = true
	return c.Encode(w, v)
}
func (c textCodec) decodeCompiled(r ValueReader) (Text, error) {
	c.compiled = true
	return c.Decode(r)
}
func (c textCodec) encodeCompiled(w *ValueWriter, v Text) error {
	c.compiled = true
	return c.Encode(w, v)
}

// float32Scalar is Float32Codec.
var float32Scalar = scalarCodec[float32]{name: "Float32Codec", kind: KindFloat,
	encode: func(w *ValueWriter, v float32) error { return w.Uint32(math.Float32bits(v)) },
	decode: func(r ValueReader) (float32, error) {
		if v, ok := fixedValue(r, 4); ok {
			return math.Float32frombits(uint32(v)), nil
		}
		c, e := fixedCursor(r, 4)
		if e != nil {
			return 0, e
		}
		v, e := c.Uint32()
		return math.Float32frombits(v), e
	},
}

// float64Scalar is Float64Codec.
var float64Scalar = scalarCodec[float64]{name: "Float64Codec", kind: KindDouble, narrow: narrowFloat,
	encode: func(w *ValueWriter, v float64) error { return w.Uint64(math.Float64bits(v)) },
	decode: func(r ValueReader) (float64, error) {
		if v, ok := fixedValue(r, 8); ok {
			return math.Float64frombits(v), nil
		}
		c, e := fixedCursor(r, 8)
		if e != nil {
			return 0, e
		}
		v, e := c.Uint64()
		return math.Float64frombits(v), e
	},
}
