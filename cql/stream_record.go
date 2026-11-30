// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"fmt"
	"reflect"
	"unsafe"

	"github.com/scylladb/gocql/v2/internal/structmap"
)

// streamDeriver resolves the streamed fields of StreamRowOf, and of the
// structs it maps as a UDT or a tuple (see deriver.record), built for
// erasedBase.
type streamDeriver struct {
	options  map[reflect.Type]erasedStreamBuiltin
	builtins []erasedStreamBuiltin
}

func (b erasedStreamBuiltin) meta() structmap.BuiltinFieldType { return b.BuiltinFieldType }

func newStreamDeriver(options map[reflect.Type]erasedStreamEntry) *streamDeriver {
	s := &streamDeriver{builtins: erasedStreamBuiltins(), options: map[reflect.Type]erasedStreamBuiltin{}}
	for typ, e := range options {
		s.options[typ] = erasedStreamBuiltin{erasedStreamEntry: e}
	}
	return s
}

// field returns the builder of a streamed field of type typ with tag: a
// built-in its `stream=` tag names, then an option for its type, then the
// built-in default, or for a struct with neither a record of its fields. A
// type with a CQLCodec method needs a stream decoder: its codec decodes
// whole values, not streams. The field resets for a NULL its decoder
// rejects unless its tag has notnull or nullError is set (NullAsError).
func (s *streamDeriver) field(typ reflect.Type, tag structmap.FieldTag, nullError bool) (func(string, uintptr) StreamOutputField[erasedBase], error) {
	column, err := s.resolve(typ, tag.Stream)
	if err != nil || !nullAsZero(tag, nullError) {
		return column, err
	}
	return func(name string, offset uintptr) StreamOutputField[erasedBase] {
		return nullZeroStream(column(name, offset))
	}, nil
}

func (s *streamDeriver) resolve(typ reflect.Type, stream string) (func(string, uintptr) StreamOutputField[erasedBase], error) {
	if _, ok := s.options[typ]; !ok && stream == "" {
		if hasCQLCodec(typ) {
			return nil, fmt.Errorf("type %s has a CQLCodec method, which StreamRowOf cannot use; pass cql.WithStreamDecoder for %s", typ, typ)
		}
		if recordStruct(typ) && len(builtinsFor(s.builtins, typ)) == 0 {
			column, ok, err := s.record(typ)
			if ok || err != nil {
				return column, err
			}
		}
	}
	entry, err := resolveStreamField(s.builtins, s.options, typ, stream, "cql.WithStreamDecoder")
	if err != nil {
		switch typ.Kind() {
		case reflect.Slice, reflect.Array, reflect.Pointer, reflect.Map:
			if recordStruct(typ.Elem()) {
				return nil, fmt.Errorf("%w; StreamRowOf maps a struct as a UDT or a tuple only as a field's own type, so build the decoder of %s from StreamUDT or StreamTuple", err, typ)
			}
		}
		return nil, err
	}
	return entry.column, nil
}

// record returns the builder of a struct field of type t that decodes a
// UDT or a tuple, whichever the column is, or false when t has no mapped
// field.
func (s *streamDeriver) record(t reflect.Type) (func(string, uintptr) StreamOutputField[erasedBase], bool, error) {
	var dec streamRecordAuto
	dec.typ = t
	err := eachStructField(t, func(sf reflect.StructField, tag structmap.FieldTag) error {
		column, err := s.field(sf.Type, tag, false)
		if err != nil {
			return err
		}
		named := column(tag.Column, sf.Offset).streamDeclaration()
		positional := *named
		positional.loc = fieldLocation{index: len(dec.positional.fields), positional: true}
		dec.named.fields = append(dec.named.fields, named)
		dec.positional.fields = append(dec.positional.fields, &positional)
		return nil
	})
	if err != nil || len(dec.named.fields) == 0 {
		return nil, false, err
	}
	return func(name string, offset uintptr) StreamOutputField[erasedBase] {
		return StreamColumn(name, StreamDecoder[erasedBase](dec), func(base *erasedBase) *erasedBase {
			return (*erasedBase)(unsafe.Add(unsafe.Pointer(base), offset))
		})
	}, true, nil
}

// streamRecordAuto decodes a struct as a UDT, by field name, or a tuple, by
// position, whichever the column is, as StreamUDT and StreamTuple do.
type streamRecordAuto struct {
	typ               reflect.Type
	named, positional streamRowsCodec[erasedBase]
}

func (c streamRecordAuto) Compile(t DataType) (CompiledStreamValue[erasedBase], error) {
	switch t.Kind() {
	case KindUDT:
		return streamRecordCodec[erasedBase]{kind: KindUDT, decoder: c.named}.Compile(t)
	case KindTuple:
		return streamRecordCodec[erasedBase]{kind: KindTuple, decoder: c.positional}.Compile(t)
	}
	return nil, typeValidation("type", "struct %s maps a UDT or a tuple, not %s; decode a struct's fields as separate columns with StreamRowOf", c.typ, t)
}

func (c streamRecordAuto) Reset(dst *erasedBase) { c.named.Reset(dst) }
