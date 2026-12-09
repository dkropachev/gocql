// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

// CASRow is a row of a conditional statement's result: Applied reports
// whether the statement applied, and Previous holds the existing row the server
// returned with it, if any. Its zero value did not apply and holds no row.
type CASRow[R any] struct { //nolint:govet // Applied first, as callers read it, not memory layout
	// Applied reports whether the statement applied.
	Applied bool
	// Previous holds the existing row the server returned, if any. What the
	// server returns differs: ScyllaDB returns the existing row whether or
	// not the statement applied, its columns null when there was no row
	// (which leaves Previous unset), so an applied statement can still set
	// Previous; Cassandra returns the existing row only when the statement
	// did not apply, and then only the condition's columns (every column for
	// IF EXISTS and IF NOT EXISTS), so Previous is unset whenever Applied is
	// true. Code that runs on both reads Previous only when Applied is
	// false.
	Previous Option[R]
}
type casRows[R any] struct{ decoder RowDecoder[R] }
type compiledCASRow[R any] struct {
	previous CompiledRow[R]
	columns  Columns
}

// lenientRowDecoder is a field-mapped decoder that can compile a plan which
// skips columns it has no field for and leaves fields without a column zero.
type lenientRowDecoder[R any] interface {
	compileLenient(columns Columns) (CompiledRow[R], error)
}

// CASRows decodes the [applied] column, and the existing row the server
// returns with it, if any, with decoder into Previous. A nil decoder skips
// those columns, so Previous is never set; CASApplied is that decoder.
// It makes its statement conditional, so it decodes only an INSERT, UPDATE,
// DELETE or BATCH: any other statement, a SELECT included, is rejected
// before it is sent. Prepare fails when the server's prepared metadata
// lacks the leading boolean [applied] column; the existing row's columns,
// which differ between outcomes, are checked against each result.
func CASRows[R any](decoder RowDecoder[R]) RowDecoder[CASRow[R]] {
	return casRows[R]{decoder: decoder}
}

// CASApplied decodes only the [applied] column of a conditional statement's
// result, skipping the existing row: it is CASRows[EmptyRow](nil). The driver
// does not read this variable; it uses its own copy, so reassigning it
// changes only code that reads it.
var CASApplied RowDecoder[CASRow[EmptyRow]] = casApplied

// casApplied is the driver's own CASApplied.
var casApplied = CASRows[EmptyRow](nil)

// conditionalRows marks a CASRows decoder, which makes a statement of
// UnknownStatement conditional.
func (casRows[R]) conditionalRows() {}

func (c casRows[R]) Compile(columns Columns) (CompiledRow[CASRow[R]], error) {
	first, ok := columns.At(0)
	if !ok || first.Name != "[applied]" {
		return nil, typeValidation("CAS result", "first column must be [applied]: statement is not conditional")
	}
	if err := builtinBool.CheckType(first.Type); err != nil {
		return nil, columnError(CodecStageCompile, 0, first.Name, err)
	}
	_, previous, err := splitColumns(columns, 1)
	if err != nil {
		return nil, err
	}
	p := compiledCASRow[R]{columns: previous}
	if previous.Len() > 0 && c.decoder != nil {
		// The previous row's columns differ between Cassandra and ScyllaDB
		// and between outcomes, so a field-mapped decoder compiles leniently.
		if lenient, ok := c.decoder.(lenientRowDecoder[R]); ok {
			p.previous, err = lenient.compileLenient(previous)
		} else {
			p.previous, err = compileRow(c.decoder, previous)
		}
		if err != nil {
			return nil, rebaseColumnError(err, 1)
		}
	}
	return p, nil
}
func (p compiledCASRow[R]) DecodeInto(reader *RowReader, dst *CASRow[R]) error {
	if dst == nil {
		return typeValidation("destination", "nil CAS destination")
	}
	*dst = CASRow[R]{}
	at := reader.index
	if err := readColumnInto(reader, builtinBool, &dst.Applied); err != nil {
		column, _ := reader.columns.At(at)
		return columnError(CodecStageDecode, at, column.Name, err)
	}
	if p.previous == nil {
		for range p.columns.Len() {
			if err := reader.SkipColumn(); err != nil {
				return err
			}
		}
		return nil
	}
	if skipNullPrevious(reader, p.columns.Len()) {
		return nil
	}
	columns, index := reader.columns, reader.index
	reader.columns, reader.index = p.columns, 0
	err := p.previous.DecodeInto(reader, &dst.Previous.Value)
	if err == nil {
		err = finishRowReader(reader)
	}
	reader.columns, reader.index = columns, index
	if err != nil {
		return rebaseColumnError(err, index)
	}
	reader.index += p.columns.Len()
	dst.Previous.Set = true
	return nil
}
func (c casRows[R]) Clone(value CASRow[R]) CASRow[R] {
	if value.Previous.Set {
		value.Previous.Value = c.decoder.Clone(value.Previous.Value)
	}
	return value
}

// skipNullPrevious consumes the previous-row cells of a conditional result
// when all of them are null, and reports whether it did. ScyllaDB sends the
// previous row's columns whatever the outcome; all null, they mean there was
// no previous row, which a decoder with non-nullable fields could not decode.
func skipNullPrevious(reader *RowReader, n int) bool {
	if reader.cursor == nil || reader.cursor.Remaining() == 0 {
		return false
	}
	scan := *reader.cursor
	for range n {
		prefix, err := scan.Uint32()
		if err != nil || int32(prefix) != -1 {
			return false
		}
	}
	*reader.cursor = scan
	reader.index += n
	return true
}
