// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"fmt"
	"go/token"
	"reflect"
	"sync"

	"github.com/scylladb/gocql/v2/internal/structmap"
)

// streamDeriver resolves the streamed fields of StreamRowOf, and of the
// structs it maps as a UDT or a tuple (see deriver.record), built for
// erasedBase.
type streamDeriver struct {
	options map[reflect.Type]erasedStreamBuiltin
	records map[reflect.Type]bool // the structs being derived
	// named holds the `codec=` names WithNamedCodec gives in a Types
	// group, which StreamRowOf accepts beside a `stream=` tag.
	named map[string]bool
	// codecs and namedCodecs hold the buffered codecs WithCodec,
	// WithDecoder and WithNamedCodec give, which StreamRowOf decodes
	// through StreamDecoderOf.
	codecs      map[reflect.Type]derived
	namedCodecs namedCodecs
	builtins    []erasedStreamBuiltin
	// ignoreUnknown makes the structs decoded as a UDT skip UDT fields no
	// struct field maps, at any depth: StreamRowOf's IgnoreUnknownFields.
	ignoreUnknown bool
}

func (b erasedStreamBuiltin) meta() structmap.BuiltinFieldType { return b.BuiltinFieldType }

func newStreamDeriver[R any](config structConfig[R]) *streamDeriver {
	s := &streamDeriver{builtins: erasedStreamBuiltins(), options: map[reflect.Type]erasedStreamBuiltin{}, records: map[reflect.Type]bool{},
		named: config.tagNames, codecs: config.codecs, namedCodecs: config.named, ignoreUnknown: config.udt.allowExtra}
	for typ, e := range config.erasedStreams {
		s.options[typ] = erasedStreamBuiltin{erasedStreamEntry: e}
	}
	return s
}

// streamNames holds the names a `stream=` tag gives a built-in stream
// decoder: each decoder's name without its Stream prefix, and List, Set
// and Vector.
var streamNames = sync.OnceValue(func() map[string]bool {
	names := map[string]bool{}
	for _, b := range erasedStreamBuiltins() {
		for _, n := range b.Names {
			names[n] = true
		}
	}
	return names
})

// field returns the builder of a streamed field of type typ with tag: a
// built-in its `stream=` tag names, then an option for its type, then the
// built-in default, or for a struct with neither a record of its fields. A
// type with a CQLCodec method needs a stream decoder: its codec decodes
// whole values, not streams. The field resets for a NULL its decoder
// rejects unless nullError is set (NullAsError), and fails for any NULL
// when its tag has notnull.
func (s *streamDeriver) field(typ reflect.Type, tag structmap.FieldTag, nullError bool) (func(string, uintptr) StreamColumnField[erasedBase], error) {
	stream, codec, err := s.streamTag(typ, tag)
	if err != nil {
		return nil, err
	}
	var column func(string, uintptr) StreamColumnField[erasedBase]
	if codec != "" {
		var dec StreamDecoder[erasedBase]
		if dec, err = s.buffered(typ, codec); err == nil {
			column = erasedStreamColumnAt(dec)
		} else {
			err = fmt.Errorf("%w; for StreamRowOf, or add a `stream=` tag naming the field's stream decoder, or pass cql.WithStreamDecoder for %s", err, typ)
		}
	} else {
		column, err = s.resolve(typ, stream)
	}
	if err != nil {
		return nil, err
	}
	if tag.NotNull {
		return func(name string, offset uintptr) StreamColumnField[erasedBase] {
			return notNullStream(column(name, offset))
		}, nil
	}
	if nullError {
		return column, nil
	}
	return func(name string, offset uintptr) StreamColumnField[erasedBase] {
		return nullZeroStream(column(name, offset))
	}, nil
}

// streamTag returns the `stream=` tag a field of type typ is resolved
// with. Without one, its `codec=` tag stands for one: ListCodec, SetCodec
// and VectorCodec for List, Set and Vector, and a leaf codec XCodec for the
// stream decoder StreamX. Any other `codec=` tag, unless an option
// (WithStreamDecoder) maps typ, is returned as codec: the field decodes
// with that buffered codec through StreamDecoderOf, which fails for a name
// that is neither a built-in codec nor given by WithNamedCodec.
func (s *streamDeriver) streamTag(typ reflect.Type, tag structmap.FieldTag) (stream, codec string, err error) {
	if err := checkStreamTag(tag); err != nil {
		return "", "", err
	}
	if tag.Codec == "" {
		return tag.Stream, "", nil
	}
	if token.IsIdentifier(tag.Codec) && !builtinTag(tag.Codec) && !s.named[tag.Codec] {
		return "", "", typeValidation("tag", "codec %q is not a built-in codec", tag.Codec)
	}
	if tag.Stream != "" {
		return tag.Stream, "", nil
	}
	if stream, ok := structmap.StreamTagOfCodec(tag.Codec, streamNames()); ok {
		return stream, "", nil
	}
	if _, ok := s.options[typ]; ok {
		return "", "", nil
	}
	return "", tag.Codec, nil
}

// checkStreamTag fails for a `stream=` tag that is a bare name but not a
// built-in stream decoder's, such as a misspelled one, in every struct
// mapping, so that RowOf and ParamsOf do not ignore it. Any other tag is a
// Go expression, which only cmd/cqlgen evaluates; StreamRowOf accepts it
// by reflection for a type WithStreamDecoder maps.
func checkStreamTag(tag structmap.FieldTag) error {
	if tag.Stream == "" || !token.IsIdentifier(tag.Stream) || streamNames()[tag.Stream] {
		return nil
	}
	return typeValidation("tag", "stream %q is not a built-in stream decoder; a `stream=` tag names one without its Stream prefix, as stream=TextBytes names cql.StreamTextBytes", tag.Stream)
}

func (s *streamDeriver) resolve(typ reflect.Type, stream string) (func(string, uintptr) StreamColumnField[erasedBase], error) {
	if _, ok := s.options[typ]; !ok && stream == "" {
		if hasCQLCodec(typ) || s.codecDerived(typ) {
			// A type with a CQLCodec method does not map as its layout:
			// derive it, which takes an option at any depth and otherwise
			// names the type with the method.
			dec, err := s.value(typ, typ, anySequence, &streamLeaf{})
			if err != nil {
				return nil, err
			}
			return erasedStreamColumnAt(dec), nil
		}
		if recordStruct(typ) && len(builtinsFor(s.builtins, typ)) == 0 {
			column, ok, err := s.record(typ)
			if ok || err != nil {
				return column, err
			}
		}
	}
	entry, err := resolveStreamField(s.builtins, s.options, typ, stream)
	if err == nil {
		return entry.column, nil
	}
	// No decoder for the type itself: derive one from its parts, as
	// CodecOf derives a codec. A `stream=` tag on a derived slice or array
	// names its sequence kind, and one naming a leaf decoder applies to
	// the leaves it decodes.
	kind := anySequence
	leaf := &streamLeaf{used: true}
	switch stream {
	case "":
	case "List", "Set", "Vector":
		if typ.Kind() != reflect.Slice && typ.Kind() != reflect.Array {
			return nil, err
		}
		kind = map[string]Kind{"List": KindList, "Set": KindSet, "Vector": KindVector}[stream]
	default:
		if !streamNames()[stream] {
			return nil, err
		}
		leaf = &streamLeaf{name: stream}
	}
	dec, derr := s.value(typ, typ, kind, leaf)
	if derr != nil {
		return nil, derr
	}
	if !leaf.used {
		return nil, err
	}
	return erasedStreamColumnAt(dec), nil
}

// record returns the builder of a struct field of type t that decodes a
// UDT or a tuple, whichever the column is, or false when t has no mapped
// field.
func (s *streamDeriver) record(t reflect.Type) (func(string, uintptr) StreamColumnField[erasedBase], bool, error) {
	dec, ok, err := s.recordValue(t)
	if !ok || err != nil {
		return nil, ok, err
	}
	return erasedStreamColumnAt(dec), true, nil
}

// recordValue returns the decoder of a struct of type t as a UDT or a
// tuple, whichever the column is, or false when t has no mapped field. A
// struct that contains itself, through a slice, map or pointer, derives
// the inner one when it is compiled, which follows the finite column type.
func (s *streamDeriver) recordValue(t reflect.Type) (StreamDecoder[erasedBase], bool, error) {
	if s.records[t] {
		return &streamLazyRecord{typ: t, options: s.options, named: s.named, codecs: s.codecs, namedCodecs: s.namedCodecs, ignoreUnknown: s.ignoreUnknown}, true, nil
	}
	s.records[t] = true
	defer delete(s.records, t)
	var dec streamRecordAuto
	dec.typ = t
	dec.options.allowExtra = s.ignoreUnknown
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
	if m, ok := marshalerOf(t); ok {
		if err != nil {
			// The fields map no UDT: the buffered codec maps any other
			// column through the methods and reports err for a UDT.
			dec, berr := s.buffered(t, "")
			return dec, berr == nil, berr
		}
		if len(dec.named.fields) != 0 {
			// Any column but a UDT or a tuple decodes through the
			// methods, as RowOf maps it.
			dec.marshal = streamBufferedOf(m, t)
		}
	}
	if err != nil || len(dec.named.fields) == 0 {
		return nil, false, err
	}
	return dec, true, nil
}

// streamLazyRecord is the decoder of a struct inside itself, derived on
// first use.
type streamLazyRecord struct {
	typ           reflect.Type
	dec           StreamDecoder[erasedBase]
	err           error
	options       map[reflect.Type]erasedStreamBuiltin
	named         map[string]bool
	codecs        map[reflect.Type]derived
	namedCodecs   namedCodecs
	ignoreUnknown bool
	once          sync.Once
}

func (c *streamLazyRecord) decoder() (StreamDecoder[erasedBase], error) {
	c.once.Do(func() {
		s := &streamDeriver{builtins: erasedStreamBuiltins(), options: c.options, records: map[reflect.Type]bool{}, named: c.named,
			codecs: c.codecs, namedCodecs: c.namedCodecs, ignoreUnknown: c.ignoreUnknown}
		var ok bool
		c.dec, ok, c.err = s.recordValue(c.typ)
		if c.err == nil && !ok {
			c.err = streamDecoderError(c.typ, c.typ, fmt.Errorf("struct %s has no mapped field", c.typ))
		}
	})
	return c.dec, c.err
}
func (c *streamLazyRecord) Compile(t DataType) (CompiledStreamValue[erasedBase], error) {
	dec, err := c.decoder()
	if err != nil {
		return nil, err
	}
	return dec.Compile(t)
}
func (c *streamLazyRecord) Reset(dst *erasedBase) {
	if dec, err := c.decoder(); err == nil {
		dec.Reset(dst)
	}
}

// streamRecordAuto decodes a struct as a UDT, by field name, or a tuple, by
// position, whichever the column is, as StreamUDT and StreamTuple do.
type streamRecordAuto struct {
	typ reflect.Type
	// marshal decodes any other column through the struct's marshaling
	// methods, or is nil for a struct without them.
	marshal           StreamDecoder[erasedBase]
	options           udtOptions // the UDT's: IgnoreUnknownFields
	named, positional streamRowsCodec[erasedBase]
}

func (c streamRecordAuto) Compile(t DataType) (CompiledStreamValue[erasedBase], error) {
	switch t.Kind() {
	case KindUDT:
		return streamRecordCodec[erasedBase]{kind: KindUDT, decoder: c.named, options: c.options}.Compile(t)
	case KindTuple:
		return streamRecordCodec[erasedBase]{kind: KindTuple, decoder: c.positional}.Compile(t)
	}
	if c.marshal != nil {
		return c.marshal.Compile(t)
	}
	return nil, typeValidation("type", "struct %s maps a UDT or a tuple, not %s; decode a struct's fields as separate columns with StreamRowOf", c.typ, t)
}

func (c streamRecordAuto) Reset(dst *erasedBase) { c.named.Reset(dst) }
