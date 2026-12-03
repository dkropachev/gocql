// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"errors"
	"fmt"
	"strings"

	"github.com/scylladb/gocql/v2/internal/wire"
)

// EmptyRow is the row type of a statement without result columns.
//
// It has no fields, so its zero value is its only value.
type EmptyRow struct{}

// Pair composes two independently typed parameter or row values.
//
// Its zero value holds the zero A and B.
type Pair[A, B any] struct {
	// First is the first value.
	First A
	// Second is the second value.
	Second B
}

// CompiledParams encodes typed parameters in server order using ParamWriter.
type CompiledParams[P any] interface {
	// Encode writes every parameter, in server order, with
	// ParamWriter.WriteParam.
	Encode(*ParamWriter, P) error
}

// CompiledRow decodes checked rows into caller destinations. The
// RowDecoder that compiled it detaches what it decodes (RowDecoder.Clone).
type CompiledRow[R any] interface {
	// DecodeInto decodes one row into dst, which the driver clears first.
	DecodeInto(*RowReader, *R) error
}

// ParamWriter writes parameters in server order. It is confined to one binding.
//
// The driver passes one to a parameter encoder; a zero ParamWriter rejects
// writes with a ValidationError.
type ParamWriter struct {
	builder     *wire.Builder
	columns     Columns
	capture     []paramCell
	cell        ValueWriter // reused for each parameter; never retained by encoders
	index       int
	allowUnset  bool
	ownBorrowed bool
}

// ParamCell records framing while encoding, avoiding a second parse of the
// request. Offsets refer to the final contiguous owned parameter buffer.
type paramCell struct {
	Start, End int64
	State      CellState
}

// CaptureParamCells enables framing capture into exactly one slot per column.
func captureParamCells(w *ParamWriter, cells []paramCell) { w.capture = cells }

func newParamWriter(builder *wire.Builder, columns Columns, allowUnset bool) *ParamWriter {
	return &ParamWriter{builder: builder, columns: columns, allowUnset: allowUnset}
}

// ResetParamWriter prepares caller-owned writer storage for a new binding, so a
// reusable binding allocates no writer.
func resetParamWriter(w *ParamWriter, builder *wire.Builder, columns Columns, allowUnset bool) {
	*w = ParamWriter{builder: builder, columns: columns, allowUnset: allowUnset}
}

func finishParamWriter(w *ParamWriter) error {
	if w.index != w.columns.Len() {
		return fmt.Errorf("gocql: encoded %d parameters, expected %d", w.index, w.columns.Len())
	}
	return nil
}

// WriteParam encodes one typed parameter with transactional cell framing.
func (w *ParamWriter) WriteParam[T any](encoder Encoder[T], value T) error {
	if w == nil || w.builder == nil || encoder == nil {
		return typeValidation("writer", "nil or zero parameter writer, or nil encoder")
	}
	column, ok := w.columns.At(w.index)
	if !ok {
		return fmt.Errorf("gocql: too many parameters: index %d", w.index)
	}
	// The cell lives in the writer: passing it to an interface encoder would
	// otherwise move a fresh ValueWriter to the heap for every parameter.
	cell := &w.cell
	initValueWriter(cell, w.builder, column.Type, w.allowUnset)
	cell.ownBorrowed = w.ownBorrowed
	if err := encoder.Encode(cell, value); err != nil {
		abortValueWriter(cell)
		return columnError(CodecStageEncode, w.index, column.Name, err)
	}
	if err := finishValueWriter(cell); err != nil {
		abortValueWriter(cell)
		return columnError(CodecStageEncode, w.index, column.Name, err)
	}
	if w.capture != nil {
		if w.index >= len(w.capture) {
			return fmt.Errorf("gocql: missing parameter capture slot")
		}
		state := cell.state
		if state == CellEmpty {
			state = CellPresent
		} // empty has a zero-length present wire body
		w.capture[w.index] = paramCell{Start: cell.start + 4, End: w.builder.Len(), State: state}
	}
	w.index++
	return nil
}

// RowReader consumes physical columns without tuple expansion or reflection.
//
// The driver passes one to a row decoder; a zero RowReader rejects reads with a
// ValidationError.
type RowReader struct {
	cursor       *wire.Cursor
	lease        wire.Ref
	columns      Columns
	index        int
	allowMissing bool
}

func newRowReader(columns Columns, body wire.Chain, lease *wire.Lease) *RowReader {
	return &RowReader{columns: columns, cursor: wire.NewCursor(body), lease: wire.RefOf(lease)}
}

func finishRowReader(r *RowReader) error {
	if r.index != r.columns.Len() {
		return fmt.Errorf("gocql: decoded %d columns, expected %d", r.index, r.columns.Len())
	}
	return nil
}

func (r *RowReader) nextValue() (ValueReader, error) {
	if r == nil || r.cursor == nil {
		return ValueReader{}, typeValidation("reader", "nil or zero row reader")
	}
	column, ok := r.columns.At(r.index)
	if !ok {
		return ValueReader{}, fmt.Errorf("gocql: too many columns: index %d", r.index)
	}
	if r.allowMissing && r.cursor.Remaining() == 0 {
		r.index++
		return newValueReader(column.Type, CellNull, wire.Chain{}, r.lease), nil
	}
	v, err := readFramedValue(r.cursor, column.Type, r.lease, false, false)
	if err != nil {
		return ValueReader{}, columnError(CodecStageDecode, r.index, column.Name, err)
	}
	r.index++
	return v, nil
}

// ReadColumn decodes the next column with decoder.
func (r *RowReader) ReadColumn[T any](decoder Decoder[T]) (T, error) {
	var zero T
	if decoder == nil {
		return zero, fmt.Errorf("gocql: nil column decoder")
	}
	value, err := r.nextValue()
	if err != nil {
		return zero, err
	}
	result, err := decodeCell(decoder, value)
	if err != nil {
		column, _ := r.columns.At(r.index - 1)
		return zero, columnError(CodecStageDecode, r.index-1, column.Name, err)
	}
	return result, nil
}

// skipNullCell advances past the next column and reports true when its cell
// is NULL, or missing from a tuple or UDT value that predates its type's
// last field; otherwise it leaves the reader as it is.
func (r *RowReader) skipNullCell() bool {
	if r == nil || r.cursor == nil || r.index >= r.columns.Len() {
		return false
	}
	if r.allowMissing && r.cursor.Remaining() == 0 {
		r.index++
		return true
	}
	prefix, ok := r.cursor.PeekHeadUint32()
	if !ok {
		c := *r.cursor
		v, err := c.Uint32()
		if err != nil || int32(v) != -1 {
			return false
		}
		*r.cursor = c
		r.index++
		return true
	}
	if int32(prefix) != -1 {
		return false
	}
	r.cursor.AdvanceHead(4)
	r.index++
	return true
}

// nullCellNext reports whether the next column's cell is NULL, or missing
// from a tuple or UDT value that predates its type's last field, without
// advancing the reader.
func (r *RowReader) nullCellNext() bool {
	if r == nil || r.cursor == nil || r.index >= r.columns.Len() {
		return false
	}
	if r.allowMissing && r.cursor.Remaining() == 0 {
		return true
	}
	prefix, ok := r.cursor.PeekHeadUint32()
	if !ok {
		c := *r.cursor
		v, err := c.Uint32()
		return err == nil && int32(v) == -1
	}
	return int32(prefix) == -1
}

// SkipColumn advances past the next column without decoding it.
func (r *RowReader) SkipColumn() error {
	_, err := r.nextValue()
	return err
}

type fieldLocation struct {
	name       string
	index      int
	positional bool
}

// ParamField is constructed with Param or ParamAt; it never boxes a field value.
type ParamField[P any] interface {
	location() fieldLocation
	compile(DataType) (ParamField[P], error)
	encode(*ParamWriter, P) error
}

type paramField[P, V any] struct {
	codec Encoder[V]
	get   func(P) V
	loc   fieldLocation
}

// Param maps a named bind marker with encoder from the value returned by get.
func Param[P, V any](name string, encoder Encoder[V], get func(P) V) ParamField[P] {
	return paramField[P, V]{loc: fieldLocation{name: name}, codec: encoder, get: get}
}

// ParamAt maps a zero-based bind marker with encoder from get.
func ParamAt[P, V any](index int, encoder Encoder[V], get func(P) V) ParamField[P] {
	return paramField[P, V]{loc: fieldLocation{index: index, positional: true}, codec: encoder, get: get}
}

func (f paramField[P, V]) location() fieldLocation { return f.loc }
func (f paramField[P, V]) compile(typ DataType) (ParamField[P], error) {
	if f.codec == nil || f.get == nil {
		return nil, fmt.Errorf("gocql: nil input codec or accessor")
	}
	codec, err := compileValueEncoder(f.codec, typ)
	if err != nil {
		return nil, err
	}
	f.codec = codec
	return f, nil
}
func (f paramField[P, V]) encode(w *ParamWriter, value P) error {
	return w.WriteParam(f.codec, f.get(value))
}

type paramsCodec[P any] struct {
	err      error // a struct mapping that failed to build (ParamsOf)
	fields   []ParamField[P]
	info     structInfo // the struct of ParamsOf
	optional bool       // fields without a column are skipped (struct mappings)
}
type compiledParams[P any] struct {
	ordered  []ParamField[P]
	ops      []paramOp[P] // ordered, with built-in codecs as direct ops
	goFields []string     // the Go field of each marker, for a struct mapping
}

// Params builds a typed parameter encoder from field mappings. Every bind marker must be mapped.
func Params[P any](fields ...ParamField[P]) ParamEncoder[P] {
	return paramsCodec[P]{fields: append([]ParamField[P](nil), fields...)}
}

// mapFields resolves names/positions once. Parameters may repeat one named input;
// result columns require an explicit positional accessor for duplicate aliases.
// With optional, a field without a column is skipped instead of rejected, so
// one struct mapping serves statements that use a subset of its fields; every
// column still needs a field.
func mapFields(columns Columns, locations []fieldLocation, repeatedNames, optional bool, owner string, problems *mappingProblems) ([]int, error) {
	return mapColumnFields(columns, locations, columnPolicy{repeatedNames: repeatedNames, optional: optional, owner: owner, markers: true}, problems)
}

// columnPolicy is how mapColumnFields maps columns to fields.
type columnPolicy struct {
	// ignore holds the columns IgnoreColumns skips.
	ignore map[string]bool
	// owner names the struct of a struct mapping, for the error of a
	// column, or with markers a bind marker, that no field maps.
	owner string
	// skip names the field that skips a column in an explicit mapping, for
	// the error of a column no field maps: cql.SkipColumn, or
	// cql.StreamSkipColumn for a streamed row.
	skip                                    string
	repeatedNames, optional, extra, markers bool
}

// mapColumnFields is shared by buffered and streaming row/record compilation.
// Missing application fields and extra database columns are independent
// policies. A column no field maps, or that two fields map, is a problem it
// adds to problems, and goes on; the error it returns ends the compile.
func mapColumnFields(columns Columns, locations []fieldLocation, policy columnPolicy, problems *mappingProblems) ([]int, error) {
	perfNameMap()
	ordered := make([]int, columns.Len())
	for i := range ordered {
		ordered[i] = -1
	}
	// A field whose column is x also binds the marker of x IN ?, which the
	// server names in(x), unless a field is named in(x) itself.
	var named map[string]bool
	if policy.markers {
		named = map[string]bool{}
		for _, l := range locations {
			if !l.positional {
				named[l.name] = true
			}
		}
	}
	for i, location := range locations {
		matches := 0
		if !location.positional && location.name == "" {
			return nil, typeValidation("field", "empty field name")
		}
		for j := 0; j < columns.Len(); j++ {
			column, _ := columns.At(j)
			match := location.positional && location.index == j || !location.positional && location.name == column.Name
			if !match && !location.positional && policy.markers && !named[column.Name] {
				inner, ok := inMarkerColumn(column.Name)
				match = ok && inner == location.name
			}
			if !match {
				continue
			}
			matches++
			if ordered[j] != -1 {
				if err := problems.add(columnError(CodecStageCompile, j, column.Name, errors.New("multiple accessors for the column"))); err != nil {
					return nil, err
				}
				continue
			}
			ordered[j] = i
		}
		if matches == 0 {
			if policy.optional {
				continue
			}
			return nil, typeValidation("field", "field %q at index %d has no database column", location.name, location.index)
		}
		if matches > 1 && !policy.repeatedNames {
			return nil, typeValidation("field", "duplicate result name %q requires positional mapping", location.name)
		}
	}
	for i, field := range ordered {
		if field >= 0 || policy.extra {
			continue
		}
		column, _ := columns.At(i)
		if policy.ignore[column.Name] {
			continue
		}
		var err error
		switch {
		case policy.markers && policy.owner == "":
			err = fmt.Errorf("bind marker %q has no field; map it with cql.Param(%q, ...) or cql.ParamAt(%d, ...)%s", column.Name, column.Name, i, serverMarkerHint(column.Name, ""))
		case policy.owner == "":
			skip := policy.skip
			if skip == "" {
				skip = "cql.SkipColumn"
			}
			err = fmt.Errorf("no accessor for the column; map it with a field, or skip it with %s(%q)", skip, column.Name)
		case policy.markers:
			err = fmt.Errorf("bind marker %q has no field in %s%s%s", column.Name, policy.owner, caseHint(column.Name, locations), serverMarkerHint(column.Name, policy.owner))
		default:
			err = fmt.Errorf("result column %q has no field in %s%s; add one, or pass cql.IgnoreColumns(%q) or cql.IgnoreUnknownFields()", column.Name, policy.owner, caseHint(column.Name, locations), column.Name)
		}
		if err := problems.add(columnError(CodecStageCompile, i, column.Name, err)); err != nil {
			return nil, err
		}
	}
	return ordered, nil
}

// caseHint returns a hint naming the field of locations whose name differs
// from column's only in case, or "": a field's name, from its `cql` tag or
// its Go name in snake_case, must match the column's exactly, and the
// server folds an unquoted name in CQL to lower case.
func caseHint(column string, locations []fieldLocation) string {
	for _, l := range locations {
		if !l.positional && l.name != column && strings.EqualFold(l.name, column) {
			return fmt.Sprintf(" (field %q differs only in case: names match exactly, and the server folds an unquoted name to lower case; tag the field `cql:%q`)", l.name, column)
		}
	}
	return ""
}

// serverMarkers are the names the server gives the ? markers it does not
// name after a column, with the clause each stands for and the Go type of
// its value.
var serverMarkers = map[string]struct{ clause, named, goType string }{
	"[ttl]":                 {"USING TTL ?", "USING TTL :ttl", "int32"},
	"[timestamp]":           {"USING TIMESTAMP ?", "USING TIMESTAMP :ts", "int64"},
	"[limit]":               {"LIMIT ?", "LIMIT :lim", "int32"},
	"[per_partition_limit]": {"PER PARTITION LIMIT ?", "PER PARTITION LIMIT :ppl", "int32"},
	"[json]":                {"INSERT ... JSON ?", "JSON :doc", "string"},
}

// inMarkerColumn returns x for the marker name in(x), which the server
// gives the marker of x IN ?.
func inMarkerColumn(name string) (string, bool) {
	inner, ok := strings.CutPrefix(name, "in(")
	if !ok {
		return "", false
	}
	return strings.CutSuffix(inner, ")")
}

// serverMarkerHint returns a hint for a bind marker named by the server
// rather than after a column, which a struct field maps only when tagged
// with that name, or "". owner is the struct of a struct mapping, or "".
func serverMarkerHint(name, owner string) string {
	if column, ok := inMarkerColumn(name); ok {
		return fmt.Sprintf(" (the server names the marker of %s IN ? %s, and a field of column %s binds it: add a slice field for %s, tag one `cql:%q`, or name the marker, as in %s IN :%s)", column, name, column, column, name, column, column)
	}
	m, ok := serverMarkers[name]
	if !ok {
		return ""
	}
	pair := ""
	if owner != "" {
		pair = fmt.Sprintf(", or, when it is the last marker, bind the struct with cql.PairParams(cql.ParamsOf[%s](), cql.OneParamOf[%s]())", owner, m.goType)
	}
	return fmt.Sprintf(" (%s is the server's name for the marker of %s: tag a field `cql:%q`, name the marker, as in %s%s)", name, m.clause, name, m.named, pair)
}

// checkRepeatedMarkers rejects one named field mapping two bind markers that
// the server named alike after their column, as it names both markers of
// WHERE a > ? AND a < ?: the statement never asked for one value twice, so
// binding one field to both would silently bind the wrong value.
func checkRepeatedMarkers[P any](columns Columns, mapping []int, fields []ParamField[P]) error {
	first := map[int]int{}
	for index, field := range mapping {
		if field < 0 || fields[field].location().positional {
			continue
		}
		if prev, ok := first[field]; ok {
			column, _ := columns.At(index)
			return columnError(CodecStageCompile, index, column.Name, typeValidation("bind marker",
				"markers %d and %d are both named %q by the server, which names a ? marker after its column, so one field would bind both; name them, as in :low and :high, or bind them by position with ParamAt", prev, index, column.Name))
		}
		first[field] = index
	}
	return nil
}

// repeatedMarkers rejects a named field that maps two of markers, named by
// the server after their columns because the statement uses ? markers.
// Compile reports a mapping that fails otherwise.
func (c paramsCodec[P]) repeatedMarkers(markers Columns) error {
	locations := make([]fieldLocation, len(c.fields))
	for i, field := range c.fields {
		if field == nil {
			return nil
		}
		locations[i] = field.location()
	}
	if c.info.byPosition {
		return nil
	}
	var problems mappingProblems
	mapping, err := mapFields(markers, locations, true, c.optional, c.info.name, &problems)
	if err != nil || len(problems) != 0 {
		return nil
	}
	return checkRepeatedMarkers(markers, mapping, c.fields)
}

func (c paramsCodec[P]) Compile(columns Columns) (CompiledParams[P], error) {
	if c.err != nil {
		return nil, c.err
	}
	locations := make([]fieldLocation, len(c.fields))
	for i, field := range c.fields {
		if field == nil {
			return nil, fmt.Errorf("gocql: nil parameter field at index %d", i)
		}
		locations[i] = field.location()
	}
	optional := c.optional
	if c.info.byPosition {
		if err := c.info.checkArity(columns.Len(), "bind markers"); err != nil {
			return nil, err
		}
		locations, optional = positionalLocations(len(locations)), false
	}
	var problems mappingProblems
	mapping, err := mapFields(columns, locations, true, optional, c.info.name, &problems)
	if err != nil {
		return nil, err
	}
	plan := compiledParams[P]{ordered: make([]ParamField[P], len(mapping))}
	if c.info.name != "" {
		plan.goFields = make([]string, len(mapping))
	}
	for index, field := range mapping {
		if field < 0 {
			continue // a problem already
		}
		column, _ := columns.At(index)
		if plan.goFields != nil {
			plan.goFields[index] = c.info.goField(field)
		}
		compiled, err := c.fields[field].compile(column.Type)
		if err != nil {
			if err := problems.add(withGoField(columnError(CodecStageCompile, index, column.Name, err), c.info.goField(field))); err != nil {
				return nil, err
			}
			continue
		}
		plan.ordered[index] = compiled
	}
	if err := problems.err(); err != nil {
		return nil, err
	}
	plan.ops = paramOps(plan.ordered)
	return plan, nil
}

func (p compiledParams[P]) Encode(w *ParamWriter, value P) error {
	mark := w.builder.Mark()
	start := w.index
	for i := range p.ops {
		op := &p.ops[i]
		var err error
		if op.kind == directNone {
			err = op.field.encode(w, value)
		} else {
			err = op.encodeDirect(w, value)
		}
		if err != nil {
			w.builder.Rollback(mark)
			w.index = start
			if p.goFields != nil {
				err = withGoField(err, p.goFields[i])
			}
			return err
		}
	}
	return nil
}

// ColumnField contains a typed field address accessor used for decoding and Clone.
type ColumnField[R any] interface {
	location() fieldLocation
	compile(DataType) (ColumnField[R], error)
	decode(*RowReader, *R) error
	clone(dst, source *R)
	detachField(*R)
}

type columnField[R, V any] struct {
	codec Decoder[V]
	field func(*R) *V
	// Set by compile: the codec's optional decode paths, resolved once
	// instead of by a type assertion per cell.
	rowInto  rowValueIntoDecoder[V]
	into     valueIntoDecoder[V]
	loc      fieldLocation
	resolved bool
}

// Column maps the named result column with decoder into the address returned by field.
// The accessor must return a non-nil address within the destination and must not retain it.
func Column[R, V any](name string, decoder Decoder[V], field func(*R) *V) ColumnField[R] {
	return columnField[R, V]{loc: fieldLocation{name: name}, codec: decoder, field: field}
}

// ColumnAt maps the zero-based result column with decoder into field.
func ColumnAt[R, V any](index int, decoder Decoder[V], field func(*R) *V) ColumnField[R] {
	return columnField[R, V]{loc: fieldLocation{index: index, positional: true}, codec: decoder, field: field}
}
func (f columnField[R, V]) location() fieldLocation { return f.loc }
func (f columnField[R, V]) compile(typ DataType) (ColumnField[R], error) {
	if f.codec == nil || f.field == nil {
		return nil, fmt.Errorf("gocql: nil output codec or accessor")
	}
	codec, err := compileValueDecoder(f.codec, typ)
	if err != nil {
		return nil, err
	}
	f.codec = codec
	f.rowInto, _ = codec.(rowValueIntoDecoder[V])
	f.into, _ = codec.(valueIntoDecoder[V])
	f.resolved = true
	return f, nil
}
func (f columnField[R, V]) decode(reader *RowReader, row *R) error {
	field := f.field(row)
	if field == nil {
		return fmt.Errorf("gocql: output field accessor returned nil")
	}
	if !f.resolved {
		return readColumnInto(reader, f.codec, field)
	}
	if f.rowInto != nil {
		return f.rowInto.decodeColumnInto(reader, field)
	}
	value, err := reader.nextValue()
	if err != nil {
		return err
	}
	return decodeResolved(f.codec, f.into, value, field)
}
func (f columnField[R, V]) clone(dst, source *R) {
	*f.field(dst) = f.codec.Clone(*f.field(source))
}

type ignoredField[R any] struct{ loc fieldLocation }

// SkipColumn consumes the named result column without storing it.
func SkipColumn[R any](name string) ColumnField[R] {
	return ignoredField[R]{loc: fieldLocation{name: name}}
}
func (f ignoredField[R]) location() fieldLocation                  { return f.loc }
func (f ignoredField[R]) compile(DataType) (ColumnField[R], error) { return f, nil }
func (f ignoredField[R]) decode(r *RowReader, _ *R) error          { return r.SkipColumn() }
func (f ignoredField[R]) clone(dst, source *R)                     {}

type rowCodec[R any] struct {
	err      error // a struct mapping that failed to build (RowOf)
	reset    func(*R)
	ignore   map[string]bool // columns without a field that are skipped (IgnoreColumns)
	fields   []ColumnField[R]
	info     structInfo // the struct of RowOf
	optional bool       // fields without a column are skipped (struct mappings)
	extra    bool       // columns without a field are skipped (IgnoreUnknownFields)
}
type compiledRow[R any] struct {
	reset    func(*R)
	ordered  []ColumnField[R]
	ops      []rowOp[R] // ordered, with built-in codecs as direct ops
	goFields []string   // the Go field of each column, for a struct mapping
}

// Row builds a row decoder from field mappings. Borrowed fields follow the execution lifetime;
// One detaches them, Each lends them during its callback, and cursors lend them until advancement.
func Row[R any](fields ...ColumnField[R]) RowDecoder[R] {
	return rowCodec[R]{fields: append([]ColumnField[R](nil), fields...)}
}

// RowWithReset maps columns into the actual destination after calling reset. The
// callback clears application state and may preserve owned slices for reuse.
// Borrowed fields follow the execution's normal lifetime; One detaches them.
func RowWithReset[R any](reset func(*R), fields ...ColumnField[R]) RowDecoder[R] {
	return rowCodec[R]{fields: append([]ColumnField[R](nil), fields...), reset: reset}
}
func (p compiledRow[R]) preserveDestination() bool { return p.reset != nil }

// rowDestinationManager marks a built-in row plan whose DecodeInto zeroes, or
// resets, the whole destination before it decodes, so the caller need not
// clear the destination before each row. The method is unexported: an
// application plan cannot claim it and is always handed a cleared row.
type rowDestinationManager interface{ managesRowDestination() }

// ManagedRowDestination gives a built-in row plan outside this package the
// rowDestinationManager marker when embedded. Embed it only in a plan whose
// DecodeInto overwrites the whole destination.
type managedRowDestination struct{}

func (managedRowDestination) managesRowDestination() {}

func (compiledRow[R]) managesRowDestination()          {}
func (singleColumnPlan[T]) managesRowDestination()     {}
func (compiledMappedRow[A, B]) managesRowDestination() {}
func (compiledPairedRow[A, B]) managesRowDestination() {}
func (compiledCASRow[R]) managesRowDestination()       {}
func (dynamicRowsPlan) managesRowDestination()         {}
func (c rowCodec[R]) Clone(source R) R {
	dst := source
	for _, field := range c.fields {
		// Compile rejects a nil field, so such a decoder never produced
		// source; there is nothing of the field's to detach.
		if field == nil {
			continue
		}
		field.clone(&dst, &source)
	}
	return dst
}
func (c rowCodec[R]) Compile(columns Columns) (CompiledRow[R], error) {
	return c.compile(columns, c.optional, c.extra)
}

// compileLenient compiles the previous-row plan of a conditional result,
// whose columns differ by server and outcome: a field without a column is
// left at its zero value and a column without a field is skipped.
func (c rowCodec[R]) compileLenient(columns Columns) (CompiledRow[R], error) {
	return c.compile(columns, true, true)
}

func (c rowCodec[R]) compile(columns Columns, optional, extra bool) (CompiledRow[R], error) {
	if c.err != nil {
		return nil, c.err
	}
	locations := make([]fieldLocation, len(c.fields))
	for i, field := range c.fields {
		if field == nil {
			return nil, fmt.Errorf("gocql: nil result field at index %d", i)
		}
		locations[i] = field.location()
	}
	if c.info.byPosition {
		if err := c.info.checkArity(columns.Len(), "result columns"); err != nil {
			return nil, err
		}
		locations, optional, extra = positionalLocations(len(locations)), false, false
	}
	var problems mappingProblems
	mapping, err := mapColumnFields(columns, locations, columnPolicy{optional: optional, extra: extra, owner: c.info.name, ignore: c.ignore}, &problems)
	if err != nil {
		return nil, err
	}
	plan := compiledRow[R]{reset: c.reset, ordered: make([]ColumnField[R], len(mapping))}
	if c.info.name != "" {
		plan.goFields = make([]string, len(mapping))
	}
	for index, field := range mapping {
		column, _ := columns.At(index)
		if field < 0 {
			plan.ordered[index] = ignoredField[R]{loc: fieldLocation{name: column.Name}}
			continue
		}
		if plan.goFields != nil {
			plan.goFields[index] = c.info.goField(field)
		}
		compiled, err := c.fields[field].compile(column.Type)
		if err != nil {
			if err := problems.add(withGoField(columnError(CodecStageCompile, index, column.Name, err), c.info.goField(field))); err != nil {
				return nil, err
			}
			continue
		}
		plan.ordered[index] = compiled
	}
	if err := problems.err(); err != nil {
		return nil, err
	}
	plan.ops = rowOps(plan.ordered)
	return plan, nil
}
func (p compiledRow[R]) DecodeInto(reader *RowReader, dst *R) error {
	if dst == nil {
		return typeValidation("destination", "nil row destination")
	}
	if p.reset != nil {
		p.reset(dst)
	} else {
		var zero R
		*dst = zero
	}
	for i := range p.ops {
		op := &p.ops[i]
		at := reader.index
		null := false
		switch op.null {
		case nullSkip:
			if reader.skipNullCell() {
				continue
			}
		case nullAbsorb:
			null = reader.nullCellNext()
		case nullReject:
			if reader.nullCellNext() {
				column, _ := reader.columns.At(at)
				err := columnError(CodecStageDecode, at, column.Name, notNullError{})
				if p.goFields != nil {
					err = withGoField(err, p.goFields[i])
				}
				return err
			}
		}
		var err error
		if op.kind == directNone {
			err = op.field.decode(reader, dst)
		} else {
			err = op.decodeDirect(reader, dst)
		}
		if err != nil {
			// A NULL the field's decoder rejects leaves it zero.
			if null && reader.index == at+1 && errors.Is(err, ErrNull) {
				continue
			}
			column, _ := reader.columns.At(at)
			err = columnError(CodecStageDecode, at, column.Name, err)
			if p.goFields != nil {
				err = withGoField(err, p.goFields[i])
			}
			return err
		}
	}
	return nil
}

// OneParam encodes one positional bind marker using encoder. OneParamOf
// derives the encoder from the value type instead.
func OneParam[T any](encoder Encoder[T]) ParamEncoder[T] {
	return Params(ParamAt(0, encoder, func(value T) T { return value }))
}

// OneColumn decodes exactly one result column using decoder. OneColumnOf
// derives the decoder from the value type instead.
func OneColumn[T any](decoder Decoder[T]) RowDecoder[T] {
	return singleColumnRows[T]{decoder: decoder}
}

type singleColumnRows[T any] struct {
	decoder Decoder[T]
	// nullZero leaves the value zero for a NULL its decoder rejects with
	// ErrNull (OneColumnOf without NullAsError).
	nullZero bool
}
type singleColumnPlan[T any] struct {
	decoder  Decoder[T]
	nullZero bool
}

func (c singleColumnRows[T]) Compile(columns Columns) (CompiledRow[T], error) {
	if columns.Len() != 1 {
		return nil, oneColumnShapeError("OneColumnOf or OneColumn", columns)
	}
	column, _ := columns.At(0)
	decoder, err := compileValueDecoder(c.decoder, column.Type)
	if err != nil {
		return nil, columnError(CodecStageCompile, 0, column.Name, err)
	}
	return singleColumnPlan[T]{decoder: decoder, nullZero: c.nullZero}, nil
}
func (c singleColumnRows[T]) Clone(value T) T { return c.decoder.Clone(value) }
func (p singleColumnPlan[T]) DecodeInto(reader *RowReader, dst *T) error {
	if dst == nil {
		return typeValidation("destination", "nil row destination")
	}
	var zero T
	*dst = zero
	at := reader.index
	null := p.nullZero && reader.nullCellNext()
	if err := readColumnInto(reader, p.decoder, dst); err != nil {
		if null && reader.index == at+1 && errors.Is(err, ErrNull) {
			*dst = zero
			return nil
		}
		column, _ := reader.columns.At(at)
		return columnError(CodecStageDecode, at, column.Name, err)
	}
	return nil
}

// emptyParams and emptyRows are the encoder and decoder of a statement
// without bind markers or result columns.
var (
	emptyParams = Params[EmptyParams]()
	emptyRows   = Row[EmptyRow]()
)

type mappedParams[A, B any] struct {
	codec    ParamEncoder[B]
	mapValue func(A) (B, error)
}
type compiledMappedParams[A, B any] struct {
	plan     CompiledParams[B]
	mapValue func(A) (B, error)
}

// ConvertParams adapts the params encoder for B to input A by converting each
// A to a B with mapValue before encoding it. An error from mapValue fails the encode
// with a CodecError whose Index is -1, as it is not of one parameter.
func ConvertParams[A, B any](params ParamEncoder[B], mapValue func(A) (B, error)) ParamEncoder[A] {
	return mappedParams[A, B]{codec: params, mapValue: mapValue}
}
func (c mappedParams[A, B]) Compile(columns Columns) (CompiledParams[A], error) {
	if c.codec == nil || c.mapValue == nil {
		return nil, fmt.Errorf("gocql: nil parameter mapping")
	}
	plan, err := compileParams(c.codec, columns)
	if err != nil {
		return nil, err
	}
	return compiledMappedParams[A, B]{plan: plan, mapValue: c.mapValue}, nil
}
func (p compiledMappedParams[A, B]) Encode(w *ParamWriter, value A) error {
	b, err := p.mapValue(value)
	if err != nil {
		return &CodecError{Err: err, Stage: CodecStageEncode, Index: -1}
	}
	return p.plan.Encode(w, b)
}

type mappedRows[A, B any] struct {
	codec      RowDecoder[A]
	mapValue   func(A) (B, error)
	cloneValue func(B) B
}
type compiledMappedRow[A, B any] struct {
	plan       CompiledRow[A]
	codec      RowDecoder[A]
	mapValue   func(A) (B, error)
	cloneValue func(B) B
}

// ConvertRows decodes A rows with rows and converts each to a B with
// mapValue. An error from mapValue fails the decode with a CodecError whose
// Index is -1, as it is not of one column. cloneValue must recursively detach
// borrowed data in B. When it is nil, each row's A is detached with
// rows.Clone before mapValue converts it, so a B never borrows and Clone
// returns it as it is; that costs a copy of every row, which a cloneValue
// that copies only what B keeps avoids.
func ConvertRows[A, B any](rows RowDecoder[A], mapValue func(A) (B, error), cloneValue func(B) B) RowDecoder[B] {
	return mappedRows[A, B]{codec: rows, mapValue: mapValue, cloneValue: cloneValue}
}
func (c mappedRows[A, B]) Clone(value B) B {
	// Without cloneValue, a decoded B holds no borrowed storage.
	if c.cloneValue == nil {
		return value
	}
	return c.cloneValue(value)
}
func (c mappedRows[A, B]) Compile(columns Columns) (CompiledRow[B], error) {
	if c.codec == nil || c.mapValue == nil {
		return nil, fmt.Errorf("gocql: nil row mapping")
	}
	plan, err := compileRow(c.codec, columns)
	if err != nil {
		return nil, err
	}
	return compiledMappedRow[A, B]{plan: plan, codec: c.codec, mapValue: c.mapValue, cloneValue: c.cloneValue}, nil
}
func (p compiledMappedRow[A, B]) DecodeInto(reader *RowReader, dst *B) error {
	if dst == nil {
		return typeValidation("destination", "nil row destination")
	}
	var zero B
	*dst = zero
	var value A
	if err := p.plan.DecodeInto(reader, &value); err != nil {
		return err
	}
	if p.cloneValue == nil {
		value = p.codec.Clone(value)
	}
	b, err := p.mapValue(value) // Explicit value-returning application mapping.
	if err != nil {
		return &CodecError{Err: err, Stage: CodecStageDecode, Index: -1}
	}
	*dst = b
	return nil
}

func splitColumns(columns Columns, split int) (Columns, Columns, error) {
	if split < 0 || split > columns.Len() {
		return Columns{}, Columns{}, fmt.Errorf("gocql: invalid column split %d/%d", split, columns.Len())
	}
	left, right := make([]ColumnSpec, split), make([]ColumnSpec, columns.Len()-split)
	for i := range left {
		left[i], _ = columns.At(i)
	}
	for i := range right {
		right[i], _ = columns.At(split + i)
	}
	return NewColumns(left...), NewColumns(right...), nil
}

// fixedArity reports how many columns codec, a ParamEncoder or RowDecoder,
// covers whatever the metadata: 1 for OneParam and OneColumn, the highest
// index plus one for Params, Row and RowWithReset built only from ParamAt or
// ColumnAt, the number of fields of a struct mapping with ByPosition, and
// the sum of both sides for a pair. Any other codec, such as a named field
// or a struct mapping by name, has none.
func fixedArity(codec any) (int, bool) {
	c, ok := codec.(interface{ fixedArity() (int, bool) })
	if !ok {
		return 0, false
	}
	return c.fixedArity()
}

func positionalArity[F interface{ location() fieldLocation }](fields []F) (int, bool) {
	n := 0
	for _, field := range fields {
		loc := field.location()
		if !loc.positional || loc.index < 0 {
			return 0, false
		}
		n = max(n, loc.index+1)
	}
	return n, true
}

func (c paramsCodec[P]) fixedArity() (int, bool) {
	if c.info.byPosition && c.err == nil {
		return len(c.fields), true
	}
	if c.optional {
		return 0, false
	}
	return positionalArity(c.fields)
}
func (c rowCodec[R]) fixedArity() (int, bool) {
	if c.info.byPosition && c.err == nil {
		return len(c.fields), true
	}
	if c.optional {
		return 0, false
	}
	return positionalArity(c.fields)
}
func (singleColumnRows[T]) fixedArity() (int, bool)  { return 1, true }
func (c pairedParams[A, B]) fixedArity() (int, bool) { return pairArity(c.a, c.b) }
func (c pairedRows[A, B]) fixedArity() (int, bool)   { return pairArity(c.a, c.b) }

func pairArity(a, b any) (int, bool) {
	left, ok := fixedArity(a)
	if !ok {
		return 0, false
	}
	right, ok := fixedArity(b)
	return left + right, ok
}

// pairSplit returns the columns of a pair's left side, a, and its right
// side, b: a covers its fixed arity and b the rest or, when only b has a
// fixed arity, b covers the trailing columns and a the rest. rows tells
// PairRows from PairParams, for the error when neither side has one.
func pairSplit(a, b any, columns Columns, rows bool) (Columns, Columns, error) {
	if split, ok := fixedArity(a); ok {
		return splitColumns(columns, split)
	}
	if right, ok := fixedArity(b); ok {
		if right > columns.Len() {
			return Columns{}, Columns{}, fmt.Errorf("gocql: pair right side covers %d columns, only %d given", right, columns.Len())
		}
		return splitColumns(columns, columns.Len()-right)
	}
	if rows {
		return Columns{}, Columns{}, typeValidation("PairRows", "neither side has a fixed number of columns; make one side OneColumn, OneColumnOf, a Row of ColumnAt fields, RowOf with ByPosition, or a PairRows of them")
	}
	return Columns{}, Columns{}, typeValidation("PairParams", "neither side has a fixed number of bind markers; make one side OneParam, OneParamOf, Params of ParamAt fields, ParamsOf with ByPosition, or a PairParams of them")
}

type pairedParams[A, B any] struct {
	a ParamEncoder[A]
	b ParamEncoder[B]
}
type compiledPairedParams[A, B any] struct {
	a           CompiledParams[A]
	b           CompiledParams[B]
	left, right Columns
}

// PairParams combines two encoders: a binds the leading parameters and b the
// rest. One side must cover a fixed number of parameters: OneParam and
// OneParamOf cover one, Params built only from ParamAt fields the highest
// index plus one, ParamsOf with ByPosition its fields, and a PairParams the
// sum of its sides. When a has one, b binds the markers after it; otherwise
// b binds the trailing markers and a the leading rest. Compile rejects a
// pair neither side of which has one, such as named fields or ParamsOf by
// name on both sides.
func PairParams[A, B any](a ParamEncoder[A], b ParamEncoder[B]) ParamEncoder[Pair[A, B]] {
	return pairedParams[A, B]{a: a, b: b}
}
func (c pairedParams[A, B]) Compile(columns Columns) (CompiledParams[Pair[A, B]], error) {
	if c.a == nil || c.b == nil {
		return nil, fmt.Errorf("gocql: nil paired parameter codec")
	}
	left, right, err := pairSplit(c.a, c.b, columns, false)
	if err != nil {
		return nil, err
	}
	a, err := compileParams(c.a, left)
	if err != nil {
		return nil, err
	}
	b, err := compileParams(c.b, right)
	if err != nil {
		return nil, rebaseColumnError(err, left.Len())
	}
	return compiledPairedParams[A, B]{left: left, right: right, a: a, b: b}, nil
}
func (p compiledPairedParams[A, B]) Encode(w *ParamWriter, value Pair[A, B]) error {
	mark := w.builder.Mark()
	columns, index := w.columns, w.index
	completed := false
	defer func() {
		w.columns, w.index = columns, index
		if completed {
			w.index += p.left.Len() + p.right.Len()
		}
	}()
	w.columns, w.index = p.left, 0
	err := p.a.Encode(w, value.First)
	if err == nil {
		err = finishParamWriter(w)
	}
	if err != nil {
		err = rebaseColumnError(err, index)
	} else {
		w.columns, w.index = p.right, 0
		err = p.b.Encode(w, value.Second)
		if err == nil {
			err = finishParamWriter(w)
		}
		err = rebaseColumnError(err, index+p.left.Len())
	}
	if err != nil {
		w.builder.Rollback(mark)
		return err
	}
	completed = true
	return nil
}

type pairedRows[A, B any] struct {
	a RowDecoder[A]
	b RowDecoder[B]
}
type compiledPairedRow[A, B any] struct {
	a           CompiledRow[A]
	b           CompiledRow[B]
	decoders    pairedRows[A, B] // detach a and b when they are not built in
	left, right Columns
}

// PairRows combines two decoders: a decodes the leading columns and b the
// rest. One side must cover a fixed number of columns: OneColumn and
// OneColumnOf cover one, Row or RowWithReset built only from ColumnAt fields
// the highest index plus one, RowOf with ByPosition its fields, and a
// PairRows the sum of its sides. When a has one, b decodes the columns after
// it; otherwise b decodes the trailing columns and a the leading rest, as in
// PairRows(RowOf[User](), OneColumn(Int64Codec)) for SELECT id, name,
// writetime(name), whose last column is a bigint.
// Compile rejects a pair neither side of which has one, such as named
// fields or RowOf by name on both sides.
func PairRows[A, B any](a RowDecoder[A], b RowDecoder[B]) RowDecoder[Pair[A, B]] {
	return pairedRows[A, B]{a: a, b: b}
}
func (c pairedRows[A, B]) Clone(value Pair[A, B]) Pair[A, B] {
	return Pair[A, B]{First: c.a.Clone(value.First), Second: c.b.Clone(value.Second)}
}
func (c pairedRows[A, B]) Compile(columns Columns) (CompiledRow[Pair[A, B]], error) {
	if c.a == nil || c.b == nil {
		return nil, fmt.Errorf("gocql: nil paired row codec")
	}
	left, right, err := pairSplit(c.a, c.b, columns, true)
	if err != nil {
		return nil, err
	}
	a, err := compileRow(c.a, left)
	if err != nil {
		return nil, err
	}
	b, err := compileRow(c.b, right)
	if err != nil {
		return nil, rebaseColumnError(err, left.Len())
	}
	return compiledPairedRow[A, B]{left: left, right: right, a: a, b: b, decoders: c}, nil
}
func (p compiledPairedRow[A, B]) DecodeInto(r *RowReader, dst *Pair[A, B]) error {
	if dst == nil {
		return typeValidation("destination", "nil row destination")
	}
	*dst = Pair[A, B]{}
	columns, index := r.columns, r.index
	completed := false
	defer func() {
		r.columns, r.index = columns, index
		if completed {
			r.index += p.left.Len() + p.right.Len()
		}
	}()
	r.columns, r.index = p.left, 0
	err := p.a.DecodeInto(r, &dst.First)
	if err == nil {
		err = finishRowReader(r)
	}
	if err != nil {
		return rebaseColumnError(err, index)
	}
	r.columns, r.index = p.right, 0
	err = p.b.DecodeInto(r, &dst.Second)
	if err == nil {
		err = finishRowReader(r)
	}
	if err != nil {
		return rebaseColumnError(err, index+p.left.Len())
	}
	completed = true
	return nil
}

// Composite codecs can bind nested field plans once with the enclosing plan.
// The returned codec must be immutable and safe for concurrent use.
type compiledValueDecoder[T any] interface {
	compileValueDecoder(DataType) (Decoder[T], error)
}
type compiledValueEncoder[T any] interface {
	compileValueEncoder(DataType) (Encoder[T], error)
}

func compileValueDecoder[T any](decoder Decoder[T], typ DataType) (Decoder[T], error) {
	perfCompile()
	if decoder == nil {
		return nil, fmt.Errorf("gocql: nil value decoder")
	}
	if compiled, ok := decoder.(compiledValueDecoder[T]); ok {
		value, err := compiled.compileValueDecoder(typ)
		if err == nil && value == nil {
			err = typeValidation("decoder", "Compile returned a nil value decoder")
		}
		return value, err
	}
	if err := decoder.CheckType(typ); err != nil {
		return nil, err
	}
	// Only this package's decoders implement compiledValueDecoder, and they
	// handle a NULL cell themselves; any other decoder gets the NULL rule.
	return checkNulls(decoder), nil
}
func compileValueEncoder[T any](encoder Encoder[T], typ DataType) (Encoder[T], error) {
	perfCompile()
	if encoder == nil {
		return nil, fmt.Errorf("gocql: nil value encoder")
	}
	if compiled, ok := encoder.(compiledValueEncoder[T]); ok {
		value, err := compiled.compileValueEncoder(typ)
		if err == nil && value == nil {
			err = typeValidation("encoder", "Compile returned a nil value encoder")
		}
		return value, err
	}
	if err := encoder.CheckType(typ); err != nil {
		return nil, err
	}
	return encoder, nil
}

// Aggregate codecs propagate an actual field address; scalar decoders return
// only their scalar value. This is deliberately not an entire-row adapter.
type valueIntoDecoder[T any] interface{ DecodeInto(ValueReader, *T) error }

func decodeValueInto[T any](decoder Decoder[T], reader ValueReader, dst *T) error {
	if dst == nil {
		return typeValidation("destination", "nil value destination")
	}
	// A NULL cell reaches only this package's DecodeInto; decodeCell
	// applies the NULL rule to any other decoder.
	if direct, ok := decoder.(valueIntoDecoder[T]); ok {
		if _, builtin := decoder.(compiledValueDecoder[T]); builtin || reader.state != CellNull {
			return direct.DecodeInto(reader, dst)
		}
	}
	value, err := decodeCell(decoder, reader)
	if err == nil {
		*dst = value
	}
	return err
}

// decodeResolved is decodeValueInto for a non-nil dst, with the decoder's
// DecodeInto already resolved into into (nil when it has none).
func decodeResolved[T any](decoder Decoder[T], into valueIntoDecoder[T], reader ValueReader, dst *T) error {
	if into != nil {
		return into.DecodeInto(reader, dst)
	}
	value, err := decoder.Decode(reader)
	if err == nil {
		*dst = value
	}
	return err
}
func readColumnInto[T any](r *RowReader, decoder Decoder[T], dst *T) error {
	if decoder == nil {
		return typeValidation("decoder", "nil column decoder")
	}
	if direct, ok := decoder.(rowValueIntoDecoder[T]); ok && dst != nil {
		return direct.decodeColumnInto(r, dst)
	}
	value, err := r.nextValue()
	if err == nil {
		err = decodeValueInto(decoder, value, dst)
	}
	return err
}

func compileRow[R any](decoder RowDecoder[R], columns Columns) (CompiledRow[R], error) {
	if decoder == nil {
		return nil, typeValidation("decoder", "nil row decoder")
	}
	plan, err := decoder.Compile(columns)
	if err == nil && plan == nil {
		err = typeValidation("decoder", "Compile returned a nil row plan")
	}
	return plan, err
}
func compileParams[P any](encoder ParamEncoder[P], columns Columns) (CompiledParams[P], error) {
	if encoder == nil {
		return nil, typeValidation("encoder", "nil parameter encoder")
	}
	plan, err := encoder.Compile(columns)
	if err == nil && plan == nil {
		err = typeValidation("encoder", "Compile returned a nil parameter plan")
	}
	return plan, err
}

// oneColumnShapeError is the error of a one-column decoder, what, compiled for
// columns, which are not one column: it names them, up to a few.
func oneColumnShapeError(what string, columns Columns) error {
	names := make([]string, 0, min(columns.Len(), 8))
	for i, c := range columnSlice(columns) {
		if i == 8 {
			names = append(names, "...")
			break
		}
		names = append(names, c.Name)
	}
	hint := "; select only the column it decodes, or decode the row with RowOf or a struct when the statement selects several, as SELECT * does"
	if columns.Len() == 0 {
		hint = "; the statement selects no column"
	}
	return typeValidation("columns", "%s decodes exactly one column, the result has %d (%s)%s", what, columns.Len(), strings.Join(names, ", "), hint)
}
