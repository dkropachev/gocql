// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"fmt"
	"math"
	"unicode/utf8"
	"unsafe"

	"github.com/scylladb/gocql/v2/internal/wire"
)

// A field of a built-in codec is compiled into a direct op: the row and
// parameter plans switch on its kind and call the codec's code statically,
// instead of calling the field, the codec and the codec's function value
// through interfaces. Any other field keeps its interface.
type directKind uint8

const (
	directNone      directKind = iota
	directInt                  // a built-in signed integer codec of width bytes, widening colWidth
	directBlob                 // BytesViewCodec: a view borrowing the response
	directText                 // TextViewCodec: a validated view borrowing the response
	directOwnedBlob            // ByteSliceCodec: a copy into the field's capacity
	directBytes                // ByteSliceCodec
	directString               // StringCodec
)

// funcPointer returns a func value's pointer. A func value is one pointer
// to its closure, and funcs whose parameters and results have the same
// layouts are called the same way, so a direct op can call an accessor
// returning *V as one returning unsafe.Pointer, or a getter returning V as
// one returning the integer of V's width.
//
// unsafe: every reinterpreting call in this file uses a func type whose
// result has V's exact underlying type: integerWidth matches only int8,
// int16, int32 and int64, and the blob, text, []byte and string
// kinds are chosen by the codec's dynamic type, which fixes V. The closure
// pointer is held as an unsafe.Pointer, which the GC follows. A field's
// compile rejects a nil accessor, and ops are built only from compiled
// fields.
func funcPointer[F any](f *F) unsafe.Pointer { return *(*unsafe.Pointer)(unsafe.Pointer(f)) }

// integerWidth returns the width of V when it is a signed integer type, or 0.
func integerWidth[V any]() int64 {
	switch any((*V)(nil)).(type) {
	case *int8, *int16, *int32, *int64:
		// unsafe: Sizeof is a compile-time constant.
		var v V
		return int64(unsafe.Sizeof(v))
	}
	return 0
}

// directRowField and directParamField are the fields that may compile into
// direct ops.
type directRowField[R any] interface {
	directRowOp() (rowOp[R], bool)
}
type directParamField[P any] interface {
	directParamOp() (paramOp[P], bool)
}

// rowOps returns the ops of a row plan's compiled fields. A nullZeroField
// becomes its field's op, which leaves the field zero for a NULL its
// decoder rejects, and a notNullField its field's op, which rejects every
// NULL.
func rowOps[R any](ordered []ColumnField[R]) []rowOp[R] {
	ops := make([]rowOp[R], len(ordered))
	for i, field := range ordered {
		null := nullStrict
		if z, ok := field.(nullZeroField[R]); ok {
			field, null = z.ColumnField, nullAbsorb
		} else if z, ok := field.(notNullField[R]); ok {
			field, null = z.ColumnField, nullReject
		}
		ops[i] = rowOp[R]{field: field, null: null}
		if d, ok := field.(directRowField[R]); ok {
			if op, ok := d.directRowOp(); ok {
				op.null = null
				ops[i] = op
			}
		}
	}
	return ops
}

// nullMode is how a row op treats a NULL cell.
type nullMode uint8

const (
	// nullStrict decodes it, and fails when the decoder rejects it.
	nullStrict nullMode = iota
	// nullAbsorb decodes it, and leaves the field zero when the decoder
	// rejects it with ErrNull: a struct mapping's default.
	nullAbsorb
	// nullSkip leaves the field zero without decoding: a UDT's fields.
	nullSkip
	// nullReject fails without decoding, with an error matching ErrNull:
	// a struct field tagged notnull.
	nullReject
)

// paramOps returns the ops of a parameter plan's compiled fields.
func paramOps[P any](ordered []ParamField[P]) []paramOp[P] {
	ops := make([]paramOp[P], len(ordered))
	for i, field := range ordered {
		ops[i] = paramOp[P]{field: field}
		if d, ok := field.(directParamField[P]); ok {
			if op, ok := d.directParamOp(); ok {
				ops[i] = op
			}
		}
	}
	return ops
}

// rowOp is one compiled result field.
type rowOp[R any] struct {
	field ColumnField[R] // directNone: the field itself
	// rowError rewrites an error of the direct path in the codec's words
	// (scalarCodec.rowError); nil keeps it.
	rowError        func(error) error
	access          unsafe.Pointer // the field accessor, a func(*R) *V
	width           int64          // directInt: the field's width
	colWidth        int64          // directInt: the column's width, at most width
	columnKind, alt Kind
	kind            directKind
	compiled        bool
	null            nullMode
}

// directRowOp compiles f, already compiled for its column, into a direct op
// when its codec is a built-in one, and reports whether it did.
func (f columnField[R, V]) directRowOp() (rowOp[R], bool) {
	op := rowOp[R]{access: funcPointer(&f.field)}
	switch c := any(f.codec).(type) {
	case scalarCodec[V]:
		if c.decodeRow == nil {
			return rowOp[R]{}, false
		}
		if width, colWidth := integerWidth[V](), integerKindWidth(c.kind); width > 0 && colWidth > 0 && colWidth <= width {
			op.kind, op.width, op.colWidth = directInt, width, colWidth
		} else if _, blob := any(f.codec).(scalarCodec[Bytes]); blob && c.kind == KindBlob {
			op.kind = directBlob
		} else {
			return rowOp[R]{}, false
		}
		op.columnKind, op.alt, op.compiled = c.kind, c.alternative, c.compiled
		op.rowError = c.rowError
	case byteSliceCodec:
		op.kind = directOwnedBlob
	case textCodec:
		// The field stays for columns of another kind, whose type error the
		// codec reports in its own words.
		op.kind, op.field, op.compiled = directText, f, c.compiled
		op.columnKind, op.alt = KindText, KindASCII
		op.rowError = nullInto[Text]
	default:
		return rowOp[R]{}, false
	}
	return op, true
}

// decodeDirect decodes op's column into dst like columnField.decode, calling
// the codec's row decoder statically.
func (op *rowOp[R]) decodeDirect(reader *RowReader, dst *R) error {
	access := op.access
	ptr := (*(*func(*R) unsafe.Pointer)(unsafe.Pointer(&access)))(dst)
	if ptr == nil {
		return fmt.Errorf("gocql: output field accessor returned nil")
	}
	switch op.kind {
	case directInt:
		v, err := integerColumn(reader, op.columnKind, op.alt, op.compiled, op.colWidth)
		if err != nil {
			return op.rowError(err)
		}
		switch op.width {
		case 1:
			*(*int8)(ptr) = int8(v)
		case 2:
			*(*int16)(ptr) = int16(v)
		case 4:
			*(*int32)(ptr) = int32(v)
		default:
			*(*int64)(ptr) = v
		}
		return nil
	case directBlob:
		v, err := blobColumn(reader, op.columnKind, op.alt, op.compiled)
		if err != nil {
			return op.rowError(err)
		}
		*(*Bytes)(ptr) = v
		return nil
	case directText:
		return op.decodeText(reader, dst, ptr)
	default: // directOwnedBlob
		return byteSliceCodec{}.decodeColumnInto(reader, (*[]byte)(ptr))
	}
}

// decodeText is decodeDirect's directText case, kept out of line so the
// integer and blob cases keep their code layout.
//
//go:noinline
func (op *rowOp[R]) decodeText(reader *RowReader, dst *R, ptr unsafe.Pointer) error {
	if column, ok := reader.columns.At(reader.index); ok && column.Type.Kind() != op.columnKind && column.Type.Kind() != op.alt {
		return op.field.decode(reader, dst)
	}
	v, err := textColumn(reader, op.compiled)
	if err != nil {
		return op.rowError(err)
	}
	*(*Text)(ptr) = v
	return nil
}

// paramOp is one compiled parameter field.
type paramOp[P any] struct {
	field           ParamField[P]  // directNone, or a precondition the op does not cover
	get             unsafe.Pointer // the field getter, a func(P) V
	width           int64          // directInt: the field's width
	colWidth        int64          // directInt: the column's width, at most width
	columnKind, alt Kind           // directInt: the codec's types
	kind            directKind
	// erased: get is a func(*erasedBase) V of a struct mapping's field,
	// called with the parameter struct's address (erasedParam).
	erased bool
}

// directGet calls op's getter on *value and returns the field as V.
func directGet[V, P any](op *paramOp[P], value *P) V {
	get := op.get
	if op.erased {
		return (*(*func(*erasedBase) V)(unsafe.Pointer(&get)))(structAddr(value))
	}
	return (*(*func(P) V)(unsafe.Pointer(&get)))(*value)
}

// directParamOp compiles f, already compiled for its column, into a direct op
// when its codec is a built-in one, and reports whether it did.
func (f paramField[P, V]) directParamOp() (paramOp[P], bool) {
	op := paramOp[P]{get: funcPointer(&f.get), field: f}
	switch c := any(f.codec).(type) {
	case scalarCodec[V]:
		width, colWidth := integerWidth[V](), integerKindWidth(c.kind)
		if width == 0 || colWidth == 0 || colWidth > width || !c.compiled {
			return paramOp[P]{}, false
		}
		op.kind, op.width, op.colWidth, op.columnKind, op.alt = directInt, width, colWidth, c.kind, c.alternative
	case byteSliceCodec:
		if !c.compiled {
			return paramOp[P]{}, false
		}
		op.kind = directBytes
	case stringCodec:
		if !c.compiled {
			return paramOp[P]{}, false
		}
		op.kind = directString
	default:
		return paramOp[P]{}, false
	}
	return op, true
}

// encodeDirect writes op's parameter like WriteParam with the field's codec,
// writing the cell itself. A writer state the op does not cover, such as an
// invalid column type, goes through WriteParam for its exact errors.
func (op *paramOp[P]) encodeDirect(w *ParamWriter, value P) error {
	column, ok := w.columns.At(w.index)
	if !ok || w.builder == nil || validateDataType(column.Type) != nil || w.capture != nil && w.index >= len(w.capture) {
		return op.field.encode(w, value)
	}
	start := w.builder.Len()
	switch op.kind {
	case directInt:
		if checkScalarType(column.Type, op.columnKind, op.alt) != nil {
			return op.field.encode(w, value)
		}
		var v int64
		switch op.width {
		case 1:
			v = int64(directGet[int8](op, &value))
		case 2:
			v = int64(directGet[int16](op, &value))
		case 4:
			v = int64(directGet[int32](op, &value))
		default:
			v = directGet[int64](op, &value)
		}
		if op.colWidth < op.width && !integerFits(v, op.colWidth) {
			// The field's codec reports the range error.
			return op.field.encode(w, value)
		}
		p, err := w.builder.ScalarBytes(4 + int(op.colWidth))
		if err != nil {
			return op.field.encode(w, value)
		}
		p[0], p[1], p[2], p[3] = 0, 0, 0, byte(op.colWidth)
		u := uint64(v)
		for i := int64(0); i < op.colWidth; i++ {
			p[4+i] = byte(u >> (8 * (op.colWidth - 1 - i)))
		}
	case directBytes:
		if column.Type.Kind() != KindBlob {
			return op.field.encode(w, value)
		}
		b := directGet[[]byte](op, &value)
		if b == nil {
			// The codec writes the NULL a nil slice binds.
			return op.field.encode(w, value)
		}
		if err := op.writeBody(w, b, ""); err != nil {
			return err
		}
	default: // directString
		if checkTextType("", column.Type) != nil {
			return op.field.encode(w, value)
		}
		s := directGet[string](op, &value)
		if column.Type.Kind() == KindASCII {
			for i := 0; i < len(s); i++ {
				if s[i] >= utf8.RuneSelf {
					return columnError(CodecStageEncode, w.index, column.Name, invalidText(errInvalidASCII))
				}
			}
		} else if !utf8.ValidString(s) {
			return columnError(CodecStageEncode, w.index, column.Name, invalidText(errInvalidUTF8))
		}
		if err := op.writeBody(w, nil, s); err != nil {
			return err
		}
	}
	if w.capture != nil {
		w.capture[w.index] = paramCell{Start: start + 4, End: w.builder.Len(), State: CellPresent}
	}
	w.index++
	return nil
}

// writeBody writes a present cell holding b, or s when b is nil, borrowing
// or copying it as ValueWriter.BorrowBytes and WriteString do.
func (op *paramOp[P]) writeBody(w *ParamWriter, b []byte, s string) error {
	n := len(b)
	if op.kind == directString {
		n = len(s)
	}
	if int64(n) > math.MaxInt32 {
		column, _ := w.columns.At(w.index)
		return columnError(CodecStageEncode, w.index, column.Name, typeValidation("value", "cell length %d is outside signed 32-bit range", n))
	}
	mark := w.builder.Mark()
	if err := w.builder.Uint32(uint32(n)); err != nil {
		w.builder.Rollback(mark)
		return op.wrap(w, err)
	}
	var err error
	switch {
	case op.kind != directString && w.ownBorrowed:
		err = w.builder.Borrow(wire.Borrow(append([]byte(nil), b...)))
	case op.kind != directString:
		err = w.builder.Borrow(wire.Borrow(b))
	case w.ownBorrowed:
		err = w.builder.Borrow(wire.Borrow([]byte(s)))
	default:
		err = w.builder.Borrow(wire.BorrowString(s))
	}
	if err != nil {
		w.builder.Rollback(mark)
		return op.wrap(w, err)
	}
	return nil
}

func (op *paramOp[P]) wrap(w *ParamWriter, err error) error {
	column, _ := w.columns.At(w.index)
	return columnError(CodecStageEncode, w.index, column.Name, err)
}
