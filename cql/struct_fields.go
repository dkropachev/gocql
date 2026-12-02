// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"unsafe"

	"github.com/scylladb/gocql/v2/internal/structmap"
)

// Struct mappings build the same Param and Column fields an application writes
// by hand, from a struct's exported fields and `cql:"name,codec=X"` tags.
// Reflection runs once, when the mapping is built; the field accessors read at
// a fixed offset, so encoding and decoding stay reflection-free and keep the
// built-in direct ops. cmd/cqlgen generates the same fields from source, using
// the tag grammar and the derivation rules of derive.go, as a CQLFields method
// of the struct.

// builtinFieldTypes returns the built-in leaf types, which struct mappings
// derive every other field type from.
func builtinFieldTypes() []structmap.BuiltinFieldType {
	leaves := leafTypes()
	types := make([]structmap.BuiltinFieldType, len(leaves))
	for i, l := range leaves {
		types[i] = l.BuiltinFieldType
	}
	return types
}

// StructOption configures a struct mapping: ParamsOf, RowOf, StreamRowOf,
// CodecOf (with OneParamOf and OneColumnOf), or the UDT a UDTCodec,
// UDTEncoder, UDTDecoder or StreamUDT expects. Each option applies to some
// of them, and the others reject it with a ValidationError rather than
// ignore it:
//
//   - WithCodec and WithNamedCodec: ParamsOf, RowOf, StreamRowOf and
//     CodecOf.
//   - WithEncoder: ParamsOf and OneParamOf.
//   - NilAsUnset: ParamsOf.
//   - WithDecoder: RowOf, StreamRowOf and CodecOf.
//   - ReuseBuffers: RowOf.
//   - IgnoreColumns: RowOf and StreamRowOf.
//   - NullAsError: RowOf, StreamRowOf and CodecOf.
//   - IgnoreUnknownFields: RowOf, StreamRowOf, CodecOf and the UDT
//     constructors.
//   - AllowMissingFields: every mapping; ParamsOf, RowOf and StreamRowOf
//     imply it.
//   - UDTName: CodecOf and the UDT constructors.
//   - WithStreamDecoder: StreamRowOf.
//   - ByPosition: ParamsOf, RowOf and StreamRowOf.
//
// Types groups the type overrides and the null rules into one option that
// every mapping accepts, each applying the parts it uses, so one option list
// serves a struct's ParamsOf, RowOf and StreamRowOf mappings.
//
// Each call builds an independent mapping; options never change a generated
// mapping in place.
type StructOption interface {
	// option names the option and the mappings it applies to.
	option() (string, structTarget)
	apply(*structOptionSet)
}

// structTarget is a set of struct mapping constructors.
type structTarget uint8

const (
	targetParams structTarget = 1 << iota
	targetRows
	targetStream
	targetUDTValue // UDTCodec, UDTEncoder, UDTDecoder and StreamUDT
	targetCodecOf
	targetOneParam  // OneParamOf
	targetOneColumn // OneColumnOf

	// targetValue is CodecOf, OneParamOf and OneColumnOf.
	targetValue = targetCodecOf | targetOneParam | targetOneColumn
)

// String names the constructor a target is, for an option it rejects.
func (t structTarget) String() string {
	switch t {
	case targetParams:
		return "ParamsOf"
	case targetRows:
		return "RowOf"
	case targetStream:
		return "StreamRowOf"
	case targetUDTValue:
		return "UDTCodec, UDTEncoder, UDTDecoder or StreamUDT"
	case targetOneParam:
		return "OneParamOf"
	case targetOneColumn:
		return "OneColumnOf"
	default:
		return "CodecOf"
	}
}

// structOptionSet is the options of one mapping, before they are bound to
// its struct type.
type structOptionSet struct {
	codecs map[reflect.Type]derived
	named  namedCodecs
	// tagNames holds the `codec=` names WithNamedCodec gives, in a Types
	// group too, where a mapping that does not apply it accepts the name.
	tagNames map[string]bool
	// ignoreColumns holds the columns IgnoreColumns names.
	ignoreColumns map[string]bool
	invalid       error // an option that cannot apply, such as a bad codec name
	streams       map[reflect.Type]erasedStreamEntry
	udt           udtOptions
	// bare names the options passed alone, outside a Types group.
	bare         []string
	reuseBuffers bool
	nullError    bool
	nilUnset     bool
	byPosition   bool
}

type structConfig[P any] struct {
	codecs        map[reflect.Type]derived
	named         namedCodecs
	streams       map[reflect.Type]streamBuiltinField[P]
	erasedStreams map[reflect.Type]erasedStreamEntry // streams, for erasedBase
	tagNames      map[string]bool
	ignoreColumns map[string]bool // IgnoreColumns
	udt           udtOptions
	reuseBuffers  bool
	nullError     bool
	nilUnset      bool
	byPosition    bool
}

// Built-in field types and options name a field type V but not the struct,
// and building their accessors for each struct would instantiate every
// field type's code once per mapped struct. They build them for erasedBase
// instead, a stand-in whose pointer is the struct's address, and
// erasedParam, erasedColumn and erasedStreamColumn adapt them to the struct.
//
// unsafe: an erased accessor adds the field's reflect offset to the
// struct's address; the struct is P or R, whose field at that offset has
// type exactly V, or a type with V's layout that names a type where V has
// the type's underlying type (deriveField, sameLayout). eachStructField
// sums the offsets of flattened value embeds and rejects pointer embeds, so
// the offset stays inside the struct and the result is a typed pointer the
// GC sees.
type erasedBase struct{}

// erasedEntry builds the fields of one Go type for an option: param binds a
// parameter, and column, nil for an encoder-only option, decodes a column.
type erasedEntry struct {
	param  func(name string, offset uintptr) ParamField[*erasedBase]
	column func(name string, offset uintptr) ColumnField[erasedBase]
}

// erasedStreamEntry builds the streamed field of one Go type: column a
// struct field of it, and value a value of it inside a derived type, such
// as a slice's element or a map's value (streamDeriver.value).
type erasedStreamEntry struct {
	column func(name string, offset uintptr) StreamColumnField[erasedBase]
	value  StreamDecoder[erasedBase]
}

func erasedStreamEntryOf[V any](dec StreamDecoder[V]) erasedStreamEntry {
	return erasedStreamEntry{column: erasedStreamColumnOf(dec), value: erasedStreamValueOf(dec)}
}

func erasedParamOf[V any](enc Encoder[V]) func(string, uintptr) ParamField[*erasedBase] {
	return func(name string, offset uintptr) ParamField[*erasedBase] {
		return Param(name, enc, func(base *erasedBase) V { return *(*V)(unsafe.Add(unsafe.Pointer(base), offset)) })
	}
}

func erasedColumnOf[V any](dec Decoder[V]) func(string, uintptr) ColumnField[erasedBase] {
	return func(name string, offset uintptr) ColumnField[erasedBase] {
		return Column(name, dec, func(base *erasedBase) *V { return (*V)(unsafe.Add(unsafe.Pointer(base), offset)) })
	}
}

func erasedStreamColumnOf[V any](dec StreamDecoder[V]) func(string, uintptr) StreamColumnField[erasedBase] {
	return func(name string, offset uintptr) StreamColumnField[erasedBase] {
		return StreamColumn(name, dec, func(base *erasedBase) *V { return (*V)(unsafe.Add(unsafe.Pointer(base), offset)) })
	}
}

// erasedParam binds a parameter of P with a field built for erasedBase,
// passing the field the address of the parameter struct, which arrives by
// value, without moving it to the heap (structAddr), or, with deref, the
// pointer to the struct that P is (ParamsOf[*S]).
type erasedParam[P any] struct {
	inner ParamField[*erasedBase]
	deref bool
}

func (f erasedParam[P]) location() fieldLocation { return f.inner.location() }
func (f erasedParam[P]) compile(typ DataType) (ParamField[P], error) {
	inner, err := f.inner.compile(typ)
	if err != nil {
		return nil, err
	}
	f.inner = inner
	return f, nil
}
func (f erasedParam[P]) encode(w *ParamWriter, value P) error {
	base, err := paramBase(&value, f.deref)
	if err != nil {
		return err
	}
	return f.inner.encode(w, base)
}

// paramBase returns the address of the struct whose fields a struct mapping
// binds: that of *value, or with deref the pointer *value is, which must not
// be nil.
func paramBase[P any](value *P, deref bool) (*erasedBase, error) {
	if !deref {
		return structAddr(value), nil
	}
	// unsafe: deref is set only when P is a pointer to the struct
	// (structPointer), so *value is one pointer word.
	base := *(**erasedBase)(unsafe.Pointer(value))
	if base == nil {
		return nil, typeValidation("params", "nil %s; bind a pointer to a struct", reflect.TypeFor[P]())
	}
	return base, nil
}

// structPointer reports whether P is a pointer to a struct, which ParamsOf
// maps through the pointer.
func structPointer[P any]() bool {
	t := reflect.TypeFor[P]()
	return t.Kind() == reflect.Pointer && t.Elem().Kind() == reflect.Struct
}

// structType returns the struct a struct mapping of P maps: P, or the
// struct P points to.
func structType[P any]() reflect.Type {
	t := reflect.TypeFor[P]()
	if structPointer[P]() {
		return t.Elem()
	}
	return t
}

// directParamOp is the inner field's direct op, which calls its getter with
// the struct's address (paramOp.erased), with f as its fallback field.
func (f erasedParam[P]) directParamOp() (paramOp[P], bool) {
	if f.deref {
		// The direct path reads the struct at the parameter's address.
		return paramOp[P]{}, false
	}
	d, ok := f.inner.(directParamField[*erasedBase])
	if !ok {
		return paramOp[P]{}, false
	}
	op, ok := d.directParamOp()
	if !ok {
		return paramOp[P]{}, false
	}
	return paramOp[P]{field: f, get: op.get, width: op.width, colWidth: op.colWidth, columnKind: op.columnKind, alt: op.alt, kind: op.kind, erased: true}, true
}

// structAddr returns p as the erasedBase pointer of an erased field, hiding
// it from escape analysis: erasedParam and paramOp.encodeDirect take the
// address of a parameter struct that arrives by value, and passing it to an
// erased field, an interface or a func value, would otherwise move the
// struct to the heap on every bind.
//
// unsafe: an erased field only reads the field at its offset from the
// address, during the call, and never retains the address, so the struct
// outlives every use. The address is loaded back as a pointer, so the GC
// and stack copying see it; only escape analysis loses track of it through
// the uintptr.
func structAddr[P any](p *P) *erasedBase {
	x := uintptr(unsafe.Pointer(p))
	return *(**erasedBase)(unsafe.Pointer(&x))
}

// erasedColumn decodes a column of R with a field built for erasedBase.
type erasedColumn[R any] struct{ inner ColumnField[erasedBase] }

func erased[R any](row *R) *erasedBase { return (*erasedBase)(unsafe.Pointer(row)) }

func (f erasedColumn[R]) location() fieldLocation { return f.inner.location() }
func (f erasedColumn[R]) compile(typ DataType) (ColumnField[R], error) {
	inner, err := f.inner.compile(typ)
	if err != nil {
		return nil, err
	}
	f.inner = inner
	return f, nil
}
func (f erasedColumn[R]) decode(r *RowReader, row *R) error { return f.inner.decode(r, erased(row)) }
func (f erasedColumn[R]) clone(dst, source *R)              { f.inner.clone(erased(dst), erased(source)) }
func (f erasedColumn[R]) detachField(row *R)                { f.inner.detachField(erased(row)) }

// directRowOp is the inner field's direct op. Its accessor, a
// func(*erasedBase) *V, is called as a func(*R) unsafe.Pointer: both take
// and return one pointer, so they are called the same way (funcPointer),
// and the row's address is the erasedBase address the accessor expects.
func (f erasedColumn[R]) directRowOp() (rowOp[R], bool) {
	d, ok := f.inner.(directRowField[erasedBase])
	if !ok {
		return rowOp[R]{}, false
	}
	op, ok := d.directRowOp()
	if !ok {
		return rowOp[R]{}, false
	}
	out := rowOp[R]{access: op.access, width: op.width, colWidth: op.colWidth, columnKind: op.columnKind, alt: op.alt, kind: op.kind, compiled: op.compiled, rowError: op.rowError}
	if op.field != nil {
		out.field = erasedColumn[R]{inner: op.field}
	}
	return out, true
}

// erasedStreamColumn decodes a streamed column of R with a field built for
// erasedBase. Its funcs take a *erasedBase where R's take a *R, so they are
// called the same way (funcPointer) and are used as R's, with the row's
// address as the erasedBase address the field expects.
func erasedStreamColumn[R any](field StreamColumnField[erasedBase]) StreamColumnField[R] {
	inner := field.streamDeclaration()
	return &streamColumnField[R]{loc: inner.loc, decoder: inner.decoder,
		resetMissing: *(*func(*R))(unsafe.Pointer(&inner.resetMissing)),
		compile: func(typ DataType) (streamFieldPlan[R], error) {
			plan, err := inner.compile(typ)
			if err != nil {
				return streamFieldPlan[R]{}, err
			}
			return streamFieldPlan[R]{
				reset:  *(*func(*R))(unsafe.Pointer(&plan.reset)),
				decode: *(*func(*StreamRowReader, *R) error)(unsafe.Pointer(&plan.decode)),
			}, nil
		},
	}
}

// boundField is a field type's builders for struct P.
type boundField[P any] struct {
	param  func(name string, offset uintptr) ParamField[P]
	column func(name string, offset uintptr) ColumnField[P]
}

// bindEntry returns e's fields for struct P.
func bindEntry[P any](e erasedEntry) boundField[P] {
	var entry boundField[P]
	if e.param != nil {
		deref := structPointer[P]()
		entry.param = func(name string, offset uintptr) ParamField[P] {
			return erasedParam[P]{inner: e.param(name, offset), deref: deref}
		}
	}
	if e.column != nil {
		entry.column = func(name string, offset uintptr) ColumnField[P] {
			return erasedColumn[P]{inner: e.column(name, offset)}
		}
	}
	return entry
}

type codecOption[V any] struct {
	enc   Encoder[V] // nil for WithDecoder
	dec   Decoder[V] // nil for WithEncoder
	codec Codec[V]   // nil for WithEncoder and WithDecoder
	name  string
}

func (o codecOption[V]) option() (string, structTarget) {
	switch {
	case o.codec != nil:
		return o.name, targetParams | targetRows | targetStream | targetValue
	case o.dec != nil:
		return o.name, targetRows | targetStream | targetValue
	}
	return o.name, targetParams | targetOneParam
}

func (o codecOption[V]) apply(c *structOptionSet) {
	switch {
	case o.codec != nil:
		c.codecs[reflect.TypeFor[V]()] = deriveCodec(o.codec)
	case o.dec != nil:
		c.codecs[reflect.TypeFor[V]()] = deriveDecoder(o.dec)
	case o.enc != nil:
		c.codecs[reflect.TypeFor[V]()] = deriveEncoder(o.enc)
	default:
		c.invalid = typeValidation(o.name, "nil %s", strings.TrimPrefix(o.name, "With"))
	}
}

// WithCodec maps the struct's fields of type V with codec, and V wherever a
// field's type is derived from it: []V and [N]V (a list, set or vector), *V,
// Nullable[V], BindValue[V], Pair members, map keys and
// values, and nested forms such as [][]V or map[string][]V. Use it for a type
// with no built-in codec and no CQLCodec method, such as a UDT from another
// package, or to replace V's default. V is inferred from codec, as in
// WithCodec(statusCodec). A codec a tag names, built-in or given by
// WithNamedCodec, takes precedence. The option also applies to generated
// mappings, where it replaces a generated expression's codec of type V;
// other generated custom-expression codecs remain defaults. ParamsOf, RowOf
// and CodecOf apply it, and StreamRowOf decodes V with it through
// StreamDecoderOf, which allocates each value, unless WithStreamDecoder
// maps V too.
func WithCodec[V any](codec Codec[V]) StructOption {
	return codecOption[V]{enc: codec, codec: codec, name: "WithCodec"}
}

type namedCodecOption[V any] struct {
	codec Codec[V]
	name  string
}

func (o namedCodecOption[V]) option() (string, structTarget) {
	return "WithNamedCodec", targetParams | targetRows | targetStream | targetValue
}

func (o namedCodecOption[V]) tagName() string { return o.name }

func (o namedCodecOption[V]) apply(c *structOptionSet) {
	switch {
	case o.name == "":
		c.invalid = typeValidation("WithNamedCodec", "empty codec name")
	case builtinTag(o.name):
		c.invalid = typeValidation("WithNamedCodec", "%q names a built-in codec", o.name)
	case o.codec == nil:
		c.invalid = typeValidation("WithNamedCodec", "nil codec for %q", o.name)
	default:
		c.named[o.name] = namedCodec{typ: reflect.TypeFor[V](), d: deriveCodec(o.codec)}
	}
}

// WithNamedCodec maps the struct's fields tagged `codec=name` with codec,
// so that reflection resolves a tag that cmd/cqlgen reads as a Go
// expression, such as `cql:"location,codec=geo.PointCodec"`, by passing
// WithNamedCodec("geo.PointCodec", geo.PointCodec). As a built-in codec
// tag does, it maps the field's V, or the V its type is derived from, such
// as the elements of a []V field; a field whose type is not derived from V
// fails. Reflection rejects a `codec=` tag that is neither a built-in codec
// nor named by this option, rather than ignore it. name must not be a
// built-in codec's name. ParamsOf,
// RowOf and CodecOf apply it, to a generated mapping too, where it replaces
// the generated codec of the tagged fields, and StreamRowOf decodes the
// tagged fields with it through StreamDecoderOf unless they have a
// `stream=` tag.
func WithNamedCodec[V any](name string, codec Codec[V]) StructOption {
	return namedCodecOption[V]{name: name, codec: codec}
}

// WithEncoder maps the parameter fields whose type is V, or derived from V,
// with encoder, for a type that is only ever bound, as WithCodec does for
// both directions. ParamsOf and OneParamOf apply it.
func WithEncoder[V any](encoder Encoder[V]) StructOption {
	return codecOption[V]{enc: encoder, name: "WithEncoder"}
}

// WithDecoder maps the result fields whose type is V, or derived from V,
// with decoder, for a type that is only ever read, as WithCodec does for
// both directions: a decoder-only constructor such as NullableDecoder or
// SliceDecoder, or an application Decoder. RowOf, OneColumnOf and CodecOf
// apply it; CodecOf then fails for a type derived from V, which it could
// not encode, as OneParamOf and ParamsOf do. Pass it with WithEncoder in a
// Types group to map V with a separate encoder and decoder: ParamsOf
// applies the encoder and RowOf the decoder. StreamRowOf decodes V with it
// through StreamDecoderOf, unless WithStreamDecoder maps V too.
func WithDecoder[V any](decoder Decoder[V]) StructOption {
	return codecOption[V]{dec: decoder, name: "WithDecoder"}
}

// GeneratedParams binds parameters from the generated mapping fields, with
// opts applied to it, or reflects P when fields has no buffered mapping.
func generatedParams[P any](fields StructFields[P], target structTarget, opts ...StructOption) (ParamEncoder[P], error) {
	config, err := structOptions[P](target, opts)
	if err != nil {
		return nil, err
	}
	if fields.Params == nil {
		return reflectParams(config)
	}
	fields.Columns, fields.StreamColumns = nil, nil
	fields, goFields, err := generatedStructOptions(fields, config)
	if err != nil {
		return nil, err
	}
	return structParams(fields.Params, newStructInfo[P](goFields.params, config.byPosition)), nil
}

// GeneratedRow decodes rows with the generated mapping fields, with opts
// applied to it, or reflects R when fields has no buffered mapping.
func generatedRow[R any](fields StructFields[R], target structTarget, opts ...StructOption) (rowCodec[R], error) {
	config, err := structOptions[R](target, opts)
	if err != nil {
		return rowCodec[R]{}, err
	}
	if fields.Columns == nil {
		return reflectRow(config)
	}
	fields.Params, fields.StreamColumns = nil, nil
	fields, goFields, err := generatedStructOptions(fields, config)
	if err != nil {
		return rowCodec[R]{}, err
	}
	reset, err := bufferReset[R](config.reuseBuffers)
	if err != nil {
		return rowCodec[R]{}, err
	}
	return structRow(fields.Columns, reset, config, goFields.columns), nil
}

// generatedGoFields holds the Go field of each field of a generated
// mapping, in its order.
type generatedGoFields struct{ params, columns, streams []string }

// generatedStructOptions applies options and per-field tags to a generated
// mapping. It replaces only the fields whose type a type option derives:
// the generated defaults may contain Go codec expressions that reflection
// cannot evaluate, so rebuilding the entire mapping reflectively would lose
// them. Field discovery and option resolution happen here, never during
// execution. It fails when the mapping's names are not those of P's
// fields, as when a tag changed after cqlgen ran: the tags' rules, such as
// notnull, nilunset and the NULL default, could not be applied. With
// ByPosition it orders the mapping as P declares its fields. It returns the
// Go field of each mapping field.
func generatedStructOptions[P any](fields StructFields[P], config structConfig[P]) (StructFields[P], generatedGoFields, error) {
	var goFields generatedGoFields
	if err := checkGeneratedNames(fields); err != nil {
		return fields, goFields, err
	}
	fields.Params = append([]ParamField[P](nil), fields.Params...)
	fields.Columns = append([]ColumnField[P](nil), fields.Columns...)
	fields.StreamColumns = append([]StreamColumnField[P](nil), fields.StreamColumns...)
	params, columns, streams := map[string]int{}, map[string]int{}, map[string]int{}
	for i, field := range fields.Params {
		if field != nil && !field.location().positional {
			params[field.location().name] = i
		}
	}
	for i, field := range fields.Columns {
		if field != nil && !field.location().positional {
			columns[field.location().name] = i
		}
	}
	for i, field := range fields.StreamColumns {
		if field != nil && !field.streamDeclaration().loc.positional {
			streams[field.streamDeclaration().loc.name] = i
		}
	}
	var streamBuiltins []streamBuiltinField[P]
	if len(config.streams) != 0 {
		streamBuiltins = streamBuiltinFields[P]()
	}
	var order []string
	var deriver *streamDeriver
	goNames := map[string]string{}
	err := eachStructField(reflect.TypeFor[P](), func(sf reflect.StructField, tag structmap.FieldTag) error {
		// An option replaces the generated codec of a field whose type is
		// derived from the option's, unless a built-in tag selects the
		// codec; a custom expression is replaced by the derived codec.
		_, named := config.named[tag.Codec]
		if named || len(config.codecs) != 0 && derivesFrom(sf.Type, config.codecs) {
			// A tag holding a Go expression is the generated default, which
			// the option replaces.
			codecTag := tag.Codec
			if !named && !builtinTag(codecTag) {
				codecTag = ""
			}
			d, err := deriveField(sf.Type, codecTag, config.codecs, config.named, config.udt.allowExtra)
			if err != nil {
				return err
			}
			bound := bindEntry[P](d.fieldEntry())
			if i, ok := params[tag.Column]; ok && bound.param != nil {
				fields.Params[i] = bound.param(tag.Column, sf.Offset)
			}
			if i, ok := columns[tag.Column]; ok && bound.column != nil {
				fields.Columns[i] = bound.column(tag.Column, sf.Offset)
			}
		}
		if entry, ok := config.streams[sf.Type]; ok && !tagSelectsBuiltin(streamBuiltins, sf.Type, tag.Stream) {
			if i, ok := streams[tag.Column]; ok {
				fields.StreamColumns[i] = entry.column(tag.Column, sf.Offset)
			}
		} else if i, ok := streams[tag.Column]; ok && tag.Stream == "" && (named || len(config.codecs) != 0 && derivesFrom(sf.Type, config.codecs)) {
			// A codec option replaces the generated stream decoder of a
			// field derived from its type, as the stream deriver applies
			// it: through StreamDecoderOf. nullError is set, as the field
			// is made to reset for NULL below.
			if deriver == nil {
				deriver = newStreamDeriver(config)
			}
			// The notnull tag is applied below.
			untagged := tag
			untagged.NotNull = false
			column, err := deriver.field(sf.Type, untagged, true)
			if err != nil {
				return err
			}
			fields.StreamColumns[i] = erasedStreamColumn[P](column(tag.Column, sf.Offset))
		}
		if i, ok := params[tag.Column]; ok {
			field, err := nilUnsetParam(fields.Params[i], sf, tag, config.nilUnset)
			if err == nil {
				field, err = nullParam(field, sf, tag, !named && defaultCodec(sf.Type, tag, config.codecs))
			}
			if err != nil {
				return err
			}
			fields.Params[i] = field
		}
		if i, ok := columns[tag.Column]; ok {
			fields.Columns[i] = nullColumn(fields.Columns[i], tag, config.nullError)
		}
		if i, ok := streams[tag.Column]; ok {
			switch {
			case tag.NotNull:
				fields.StreamColumns[i] = notNullStream(fields.StreamColumns[i])
			case !config.nullError:
				fields.StreamColumns[i] = nullZeroStream(fields.StreamColumns[i])
			}
		}
		order = append(order, tag.Column)
		goNames[tag.Column] = sf.Name
		return nil
	})
	if err != nil {
		return fields, goFields, err
	}
	if config.byPosition {
		fields.Params = declarationOrder(fields.Params, params, order)
		fields.Columns = declarationOrder(fields.Columns, columns, order)
		fields.StreamColumns = declarationOrder(fields.StreamColumns, streams, order)
		params, columns, streams = orderIndex(order, params), orderIndex(order, columns), orderIndex(order, streams)
	}
	goFields.params = goFieldNames(len(fields.Params), params, goNames)
	goFields.columns = goFieldNames(len(fields.Columns), columns, goNames)
	goFields.streams = goFieldNames(len(fields.StreamColumns), streams, goNames)
	return fields, goFields, nil
}

// declarationOrder returns fields, indexed by column in index, ordered as
// order lists the columns: a ByPosition mapping binds field i to marker or
// column i in P's declaration order, whatever order the generated mapping
// lists them in.
func declarationOrder[F any](fields []F, index map[string]int, order []string) []F {
	if fields == nil {
		return nil
	}
	out := make([]F, 0, len(fields))
	for _, name := range order {
		if i, ok := index[name]; ok {
			out = append(out, fields[i])
		}
	}
	return out
}

// orderIndex returns the index of each column of order in fields ordered by
// declarationOrder.
func orderIndex(order []string, index map[string]int) map[string]int {
	out := map[string]int{}
	for _, name := range order {
		if _, ok := index[name]; ok {
			out[name] = len(out)
		}
	}
	return out
}

// goFieldNames returns the Go field of each of n mapping fields, indexed by
// column in index.
func goFieldNames(n int, index map[string]int, goNames map[string]string) []string {
	names := make([]string, n)
	for column, i := range index {
		names[i] = goNames[column]
	}
	return names
}

// checkGeneratedNames fails when a generated mapping's names differ from
// those reflection gives P's fields, by their tags or in snake_case: a name
// with no field, a field with no name, or a field given twice. Such a
// mapping is stale, generated before a tag or a field changed.
func checkGeneratedNames[P any](fields StructFields[P]) error {
	t := reflect.TypeFor[P]()
	reflected := map[string]bool{}
	if err := eachStructField(t, func(sf reflect.StructField, tag structmap.FieldTag) error {
		reflected[tag.Column] = true
		return nil
	}); err != nil {
		return err
	}
	stale := func(format string, args ...any) error {
		return typeValidation("CQLFields", "CQLFields of %s does not match its fields' tags: %s; rerun cqlgen", t, fmt.Sprintf(format, args...))
	}
	check := func(list string, n int, loc func(int) (fieldLocation, bool)) error {
		seen := map[string]bool{}
		for i := range n {
			l, ok := loc(i)
			if !ok || l.positional {
				continue
			}
			if !reflected[l.name] {
				return stale("%s names %q, which no field has", list, l.name)
			}
			if seen[l.name] {
				return stale("%s names %q twice", list, l.name)
			}
			seen[l.name] = true
		}
		for name := range reflected {
			if !seen[name] {
				return stale("%s has no %q", list, name)
			}
		}
		return nil
	}
	if fields.Params != nil {
		if err := check("Params", len(fields.Params), func(i int) (fieldLocation, bool) {
			if fields.Params[i] == nil {
				return fieldLocation{}, false
			}
			return fields.Params[i].location(), true
		}); err != nil {
			return err
		}
	}
	if fields.Columns != nil {
		if err := check("Columns", len(fields.Columns), func(i int) (fieldLocation, bool) {
			if fields.Columns[i] == nil {
				return fieldLocation{}, false
			}
			return fields.Columns[i].location(), true
		}); err != nil {
			return err
		}
	}
	if fields.StreamColumns != nil {
		if err := check("StreamColumns", len(fields.StreamColumns), func(i int) (fieldLocation, bool) {
			if fields.StreamColumns[i] == nil {
				return fieldLocation{}, false
			}
			return fields.StreamColumns[i].streamDeclaration().loc, true
		}); err != nil {
			return err
		}
	}
	return nil
}

// derivesFrom reports whether a field of type t is derived from a type that
// options map: t itself, an element, a pointer target, a map key or value,
// a member of a Nullable, MaybeEmpty, BindValue or Pair, or a field of a
// struct mapped as a UDT or a tuple.
func derivesFrom(t reflect.Type, options map[reflect.Type]derived) bool {
	return derivesFromSeen(t, options, map[reflect.Type]bool{})
}

func derivesFromSeen(t reflect.Type, options map[reflect.Type]derived, seen map[reflect.Type]bool) bool {
	if _, ok := options[t]; ok {
		return true
	}
	switch t.Kind() {
	case reflect.Slice, reflect.Array, reflect.Pointer:
		return derivesFromSeen(t.Elem(), options, seen)
	case reflect.Map:
		return derivesFromSeen(t.Key(), options, seen) || derivesFromSeen(t.Elem(), options, seen)
	case reflect.Struct:
		if seen[t] {
			return false
		}
		seen[t] = true
		if derivedForm(t) || recordStruct(t) {
			for i := range t.NumField() {
				if derivesFromSeen(t.Field(i).Type, options, seen) {
					return true
				}
			}
		}
	}
	return false
}

func tagSelectsBuiltin[E interface {
	meta() structmap.BuiltinFieldType
}](builtins []E, typ reflect.Type, name string) bool {
	if name == "" {
		return false
	}
	for _, entry := range builtinsFor(builtins, typ) {
		for _, candidate := range entry.meta().Names {
			if candidate == name {
				return true
			}
		}
	}
	return false
}

// builtinsFor returns the entries of builtins for field type typ: those of
// typ itself or, when it has none, those of the type it maps like because it
// has that type's layout (sameLayout).
func builtinsFor[E interface {
	meta() structmap.BuiltinFieldType
}](builtins []E, typ reflect.Type) []E {
	var entries []E
	for _, b := range builtins {
		if b.meta().Type == typ {
			entries = append(entries, b)
		}
	}
	if len(entries) != 0 {
		return entries
	}
	for _, b := range builtins {
		if sameLayout(typ, b.meta().Type) {
			entries = append(entries, b)
		}
	}
	return entries
}

// ReflectParams maps the fields of struct P by reflection, once, here.
func reflectParams[P any](config structConfig[P]) (ParamEncoder[P], error) {
	fields, err := reflectFields(config)
	if err != nil {
		return nil, err
	}
	params := make([]ParamField[P], len(fields))
	goFields := make([]string, len(fields))
	for i, f := range fields {
		param, err := nilUnsetParam(f.entry.param(f.tag.Column, f.sf.Offset), f.sf, f.tag, config.nilUnset)
		if err == nil {
			param, err = nullParam(param, f.sf, f.tag, defaultCodec(f.sf.Type, f.tag, config.codecs))
		}
		if err != nil {
			return nil, structFieldError(structType[P](), f.sf.Name, "tag", err)
		}
		params[i] = typedParam[P]{ParamField: param, goType: f.sf.Type}
		goFields[i] = f.sf.Name
	}
	return structParams(params, newStructInfo[P](goFields, config.byPosition)), nil
}

// ReflectRow maps the fields of struct R by reflection, once, here.
func reflectRow[R any](config structConfig[R]) (rowCodec[R], error) {
	fields, err := reflectFields(config)
	if err != nil {
		return rowCodec[R]{}, err
	}
	columns := make([]ColumnField[R], len(fields))
	goFields := make([]string, len(fields))
	for i, f := range fields {
		goFields[i] = f.sf.Name
		if f.entry.column == nil {
			return rowCodec[R]{}, structFieldError(reflect.TypeFor[R](), f.sf.Name, "type", fmt.Errorf("type %s only binds parameters", f.sf.Type))
		}
		columns[i] = nullColumn(f.entry.column(f.tag.Column, f.sf.Offset), f.tag, config.nullError)
	}
	reset, err := bufferReset[R](config.reuseBuffers)
	if err != nil {
		return rowCodec[R]{}, err
	}
	return structRow(columns, reset, config, goFields), nil
}

func structParams[P any](fields []ParamField[P], info structInfo) ParamEncoder[P] {
	return paramsCodec[P]{fields: append([]ParamField[P](nil), fields...), optional: true, info: info}
}

func structRow[R any](fields []ColumnField[R], reset func(*R), config structConfig[R], goFields []string) rowCodec[R] {
	return rowCodec[R]{fields: append([]ColumnField[R](nil), fields...), optional: true, extra: config.udt.allowExtra, reset: reset,
		ignore: config.ignoreColumns, info: newStructInfo[R](goFields, config.byPosition)}
}

// structInfo describes the struct of a struct mapping, for its errors and
// ByPosition. The zero structInfo is that of an explicit mapping, such as
// Params or Row.
type structInfo struct {
	name       string   // the struct's Go type, such as "main.User"
	goFields   []string // the Go field path of each mapping field
	byPosition bool     // field i maps marker or column i (ByPosition)
}

func newStructInfo[P any](goFields []string, byPosition bool) structInfo {
	return structInfo{name: structType[P]().String(), goFields: goFields, byPosition: byPosition}
}

// goField returns the type and Go field path of mapping field i, such as
// "main.User.Name", or "" when it is unknown.
func (s structInfo) goField(i int) string {
	if s.name == "" || i < 0 || i >= len(s.goFields) || s.goFields[i] == "" {
		return ""
	}
	return s.name + "." + s.goFields[i]
}

// checkArity fails when a ByPosition mapping's fields do not match the n
// markers or columns, what, one for one.
func (s structInfo) checkArity(n int, what string) error {
	if n != len(s.goFields) {
		return typeValidation("ByPosition", "%s has %d fields, the statement has %d %s", s.name, len(s.goFields), n, what)
	}
	return nil
}

// positionalLocations returns the locations of n fields mapped by
// position, field i to marker or column i.
func positionalLocations(n int) []fieldLocation {
	locations := make([]fieldLocation, n)
	for i := range locations {
		locations[i] = fieldLocation{index: i, positional: true}
	}
	return locations
}

type byPositionOption struct{}

func (byPositionOption) option() (string, structTarget) {
	return "ByPosition", targetParams | targetRows | targetStream
}
func (byPositionOption) apply(c *structOptionSet) { c.byPosition = true }

// ByPosition makes ParamsOf, RowOf and StreamRowOf map the struct's fields
// by position rather than by name: its exported fields that a `cql:"-"` tag
// does not skip, in declaration order, with a struct embedded by value
// flattened in place, as CodecOf maps a struct to a tuple, map bind marker
// or result column 0, 1 and so on. The tags still pick codecs and set
// notnull and nilunset; their names are ignored. The struct must have one
// field per marker or column, or Compile fails naming the struct, so
// IgnoreUnknownFields and AllowMissingFields do not apply: passing either
// with it fails with a ValidationError.
//
// It suits a statement whose markers the server names alike, such as
// WHERE pk = ? AND ck > ? AND ck < ?, and a result of expressions. A
// positional mapping has a fixed number of fields, so it can be either
// side of PairRows and PairParams, and a statement run without preparation
// or in a batch infers its markers' types from the fields' Go types without
// WithBindMarkers.
func ByPosition() StructOption { return byPositionOption{} }

// defaultCodec reports whether a field of type t with tag maps with its
// type's default codec: no `codec=` tag, or `stream=` tag standing for one,
// selects another, and no option maps the type.
func defaultCodec(t reflect.Type, tag structmap.FieldTag, options map[reflect.Type]derived) bool {
	if tag.Codec != "" || derivesFrom(t, options) {
		return false
	}
	_, ok := structmap.CodecTagOfStream(tag.Stream, leafNames())
	return !ok
}

// nilUnsetParam returns field, which binds struct field sf, binding UNSET
// for a nil value when its tag has nilunset or when all is set (NilAsUnset).
// A nilunset tag on a field that cannot be nil is an error; NilAsUnset skips
// such fields.
func nilUnsetParam[P any](field ParamField[P], sf reflect.StructField, tag structmap.FieldTag, all bool) (ParamField[P], error) {
	switch sf.Type.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Slice:
	default:
		if tag.NilUnset {
			return nil, typeValidation("tag", "nilunset on a field of type %s, which cannot be nil", sf.Type)
		}
		return field, nil
	}
	if !tag.NilUnset && !all {
		return field, nil
	}
	return nilUnsetField[P]{ParamField: field, offset: sf.Offset, slice: sf.Type.Kind() == reflect.Slice, deref: structPointer[P]()}, nil
}

// nilUnsetField binds UNSET for a nil pointer, map or slice field, and the
// field's value otherwise.
type nilUnsetField[P any] struct {
	ParamField[P]
	offset uintptr
	slice  bool
	deref  bool // P is a pointer to the struct (ParamsOf[*S])
}

func (f nilUnsetField[P]) compile(typ DataType) (ParamField[P], error) {
	inner, err := f.ParamField.compile(typ)
	if err != nil {
		return nil, err
	}
	f.ParamField = inner
	return f, nil
}

func (f nilUnsetField[P]) encode(w *ParamWriter, value P) error {
	// unsafe: offset is the reflect offset of a pointer, map or slice field
	// of P (eachStructField); a pointer and a map are one pointer word, and
	// every slice header has the same layout (see bufferReset).
	base, err := paramBase(&value, f.deref)
	if err != nil {
		return err
	}
	p := unsafe.Add(unsafe.Pointer(base), f.offset)
	if f.slice && *(*[]byte)(p) == nil || !f.slice && *(*unsafe.Pointer)(p) == nil {
		return w.WriteParam(Encoder[struct{}](unsetEncoder{}), struct{}{})
	}
	return f.ParamField.encode(w, value)
}

// unsetEncoder binds UNSET for any column type.
type unsetEncoder struct{}

func (unsetEncoder) CheckType(DataType) error                { return nil }
func (unsetEncoder) Encode(w *ValueWriter, _ struct{}) error { return w.Unset() }

// nullZeroField decodes its field, leaving it zero for a NULL or missing
// cell that its decoder rejects with ErrNull instead of failing: a struct
// mapping's default, unless NullAsError or the notnull tag (notNullField). A decoder that
// accepts NULL, such as a pointer's, a Nullable's or a Value's, still
// decodes it. The plans that run it check the cell themselves (rowOps).
type nullZeroField[R any] struct{ ColumnField[R] }

func (f nullZeroField[R]) compile(typ DataType) (ColumnField[R], error) {
	inner, err := f.ColumnField.compile(typ)
	if err != nil {
		return nil, err
	}
	return nullZeroField[R]{inner}, nil
}

func (f nullZeroField[R]) decode(r *RowReader, row *R) error {
	at, null := r.index, r.nullCellNext()
	err := f.ColumnField.decode(r, row)
	if err != nil && null && r.index == at+1 && errors.Is(err, ErrNull) {
		return nil
	}
	return err
}

type reuseBuffersOption struct{}

func (reuseBuffersOption) option() (string, structTarget) { return "ReuseBuffers", targetRows }
func (reuseBuffersOption) apply(c *structOptionSet)       { c.reuseBuffers = true }

// ReuseBuffers makes RowOf keep the storage of the struct's slice fields,
// such as []byte and lists, between rows decoded into the same destination,
// as RowWithReset does. The next row overwrites that storage, so copy a field that
// must outlive its row. Other fields, maps included, are zeroed as usual.
// It covers the struct's own slice fields, those of structs it embeds by
// value included, but not slices nested deeper, such as a slice inside a
// pointer, a map, a Nullable or a UDT struct field, which are allocated
// anew each row.
// Only RowOf applies it: ParamsOf has no destination, and StreamRowOf always
// reuses slice storage.
func ReuseBuffers() StructOption { return reuseBuffersOption{} }

type ignoreColumnsOption struct{ names []string }

func (ignoreColumnsOption) option() (string, structTarget) {
	return "IgnoreColumns", targetRows | targetStream
}
func (o ignoreColumnsOption) apply(c *structOptionSet) {
	if c.ignoreColumns == nil {
		c.ignoreColumns = map[string]bool{}
	}
	for _, name := range o.names {
		if name == "" {
			c.invalid = typeValidation("IgnoreColumns", "empty column name")
			return
		}
		c.ignoreColumns[name] = true
	}
}

// IgnoreColumns makes RowOf and StreamRowOf skip the named result columns
// when no struct field maps them, as SkipColumn does in Row, while every
// other column still needs a field: SELECT * can return a column the
// struct leaves out on purpose, such as a large blob, without
// IgnoreUnknownFields hiding a misspelled tag. Naming a column a struct
// field maps fails, as does an empty name; ByPosition rejects it.
func IgnoreColumns(names ...string) StructOption {
	return ignoreColumnsOption{names: append([]string(nil), names...)}
}

type ignoreUnknownFieldsOption struct{}

func (ignoreUnknownFieldsOption) option() (string, structTarget) {
	return "IgnoreUnknownFields", targetRows | targetStream | targetValue | targetUDTValue
}
func (ignoreUnknownFieldsOption) apply(c *structOptionSet) { c.udt.allowExtra = true }

// IgnoreUnknownFields skips database fields that no struct field maps: a
// result column in RowOf and StreamRowOf, so that SELECT * keeps working
// after ALTER TABLE ADD, and a UDT field in CodecOf, UDTCodec, UDTEncoder,
// UDTDecoder and StreamUDT, so that a UDT keeps decoding after ALTER TYPE
// ADD; such a UDT field is bound as NULL. RowOf, StreamRowOf and CodecOf
// also apply it to every struct they derive as a UDT, at any depth: a
// field of type Address, []Address or map[string]Address, and the UDTs
// inside Address. A struct mapped as a tuple still needs a field for every
// member, and a codec given by WithCodec, a CQLCodec method or a cmd/cqlgen
// mapping keeps its own options. Without it every database field needs a struct field, which
// catches a misspelled tag. ParamsOf rejects it: every bind marker needs a
// value.
func IgnoreUnknownFields() StructOption { return ignoreUnknownFieldsOption{} }

type allowMissingFieldsOption struct{}

func (allowMissingFieldsOption) option() (string, structTarget) {
	return "AllowMissingFields", targetParams | targetRows | targetStream | targetValue | targetUDTValue
}
func (allowMissingFieldsOption) apply(c *structOptionSet) { c.udt.allowMissing = true }

// AllowMissingFields accepts struct fields that the database does not
// have. Every struct mapping accepts it, under one rule (see the package
// documentation, Struct mapping strictness): a struct field with no
// database field is an error unless AllowMissingFields is given, and
// ParamsOf, RowOf and StreamRowOf imply it, since a statement binds or
// selects the columns it names, so for them it only states the default; a
// field whose column is not selected stays zero, or in StreamRowOf is reset
// with its storage kept. CodecOf, UDTCodec, UDTEncoder, UDTDecoder and StreamUDT
// apply it to a UDT, whose fields are its whole type, so that a struct may
// hold fields the UDT lacks; a struct mapped as a tuple still needs a
// member for every field. It concerns fields absent from the metadata, not
// NULL or absent serialized values, which decode as zero.
func AllowMissingFields() StructOption { return allowMissingFieldsOption{} }

type udtNameOption struct{ keyspace, name string }

func (udtNameOption) option() (string, structTarget) { return "UDTName", targetValue | targetUDTValue }
func (o udtNameOption) apply(c *structOptionSet) {
	c.udt.keyspace, c.udt.name, c.udt.named = o.keyspace, o.name, true
}

// UDTName names the UDT that CodecOf, UDTCodec, UDTEncoder, UDTDecoder or
// StreamUDT expects. An empty keyspace matches the UDT in any keyspace, and
// an empty name a UDT of any name; without the option the UDT matches by
// fields alone. CodecOf with UDTName maps a struct as a UDT only, and
// rejects a tuple column.
func UDTName(keyspace, name string) StructOption {
	return udtNameOption{keyspace: keyspace, name: name}
}

type nullAsErrorOption struct{}

func (nullAsErrorOption) option() (string, structTarget) {
	return "NullAsError", targetRows | targetStream | targetValue
}
func (nullAsErrorOption) apply(c *structOptionSet) { c.nullError = true }

// NullAsError makes RowOf and StreamRowOf fail with an error matching
// ErrNull for a NULL cell in a field that cannot hold NULL, instead of
// leaving the field at its zero value, and CodecOf do so for a NULL member
// of a struct it maps as a tuple. The `cql:"name,notnull"` tag does the
// same for one field, whatever the mapping's options, and for every field
// type: a Nullable, pointer, Value, slice or map field tagged notnull
// fails for NULL too.
//
// Without either, a struct mapping reads NULL into such a field as its zero
// value, as v1 and gocqlx do: a row written with some columns unset, or
// selected after ALTER TABLE ADD, reads back into the struct ParamsOf wrote
// it from. A Nullable, pointer or Value field holds NULL as invalid, nil or
// a NULL Value with or without the option, and a slice or map field as nil,
// unless tagged notnull.
// A UDT's fields always decode NULL as zero: the server sends NULL for
// every field added by ALTER TYPE ADD since the value was written, so the
// option changes nothing there: CodecOf applies it to a struct it maps as
// a tuple, and rejects it with UDTName, which maps the struct as a UDT
// only.
func NullAsError() StructOption { return nullAsErrorOption{} }

type nilAsUnsetOption struct{}

func (nilAsUnsetOption) option() (string, structTarget) { return "NilAsUnset", targetParams }
func (nilAsUnsetOption) apply(c *structOptionSet)       { c.nilUnset = true }

// NilAsUnset makes ParamsOf bind UNSET, which leaves the column unchanged,
// for every nil pointer, slice or map field, instead of NULL. The
// `cql:"name,nilunset"` tag does the same for one field. A
// BindValue field binds UNSET per value; see Bind, BindNull and BindUnset.
func NilAsUnset() StructOption { return nilAsUnsetOption{} }

// bufferReset returns the RowWithReset reset that keeps the storage of R's mapped
// slice fields, or nil, which zeroes the row, when reuse is off or R has none.
func bufferReset[R any](reuse bool) (func(*R), error) {
	if !reuse {
		return nil, nil
	}
	var offsets []uintptr
	err := eachStructField(reflect.TypeFor[R](), func(sf reflect.StructField, _ structmap.FieldTag) error {
		if sf.Type.Kind() == reflect.Slice {
			offsets = append(offsets, sf.Offset)
		}
		return nil
	})
	if err != nil || len(offsets) == 0 {
		return nil, err
	}
	return func(r *R) {
		old := *r
		var zero R
		*r = zero
		// unsafe: offsets are the reflect offsets of R's slice fields
		// (see erasedBase), and old keeps the previous backing arrays alive.
		base, prev := unsafe.Pointer(r), unsafe.Pointer(&old)
		for _, off := range offsets {
			// Every slice header has the same layout, so truncating it as a
			// []byte keeps any slice's pointer and capacity.
			*(*[]byte)(unsafe.Add(base, off)) = (*(*[]byte)(unsafe.Add(prev, off)))[:0]
		}
	}, nil
}

type reflectedField[P any] struct {
	entry boundField[P]
	tag   structmap.FieldTag
	sf    reflect.StructField
}

// reflectFields maps the fields of struct P, reporting every field it
// cannot map (see MappingError).
func reflectFields[P any](config structConfig[P]) ([]reflectedField[P], error) {
	var fields []reflectedField[P]
	var problems mappingProblems
	t := structType[P]()
	err := eachStructField(t, func(sf reflect.StructField, tag structmap.FieldTag) error {
		err := checkStreamTag(tag)
		var d derived
		if err == nil {
			d, err = deriveFieldTag(sf.Type, tag, config.codecs, config.named, config.udt.allowExtra)
		}
		if err != nil {
			return problems.add(structFieldError(t, sf.Name, "type", err))
		}
		fields = append(fields, reflectedField[P]{sf: sf, tag: tag, entry: bindEntry[P](d.fieldEntry())})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return fields, problems.err()
}

// deriveFieldTag derives the codec of a field of type t with tag, as
// deriveField does with its `codec=` tag. Without one, a `stream=` tag
// naming a leaf stream decoder X stands for the codec XCodec when that
// codec maps t (structmap.CodecTagOfStream), as stream=TextBytes does for
// TextBytesCodec, so that one row struct serves RowOf and StreamRowOf.
func deriveFieldTag(t reflect.Type, tag structmap.FieldTag, options map[reflect.Type]derived, named namedCodecs, ignoreUnknown bool) (derived, error) {
	if tag.Codec == "" {
		if codec, ok := structmap.CodecTagOfStream(tag.Stream, leafNames()); ok {
			if d, err := deriveField(t, codec, options, named, ignoreUnknown); err == nil {
				return d, nil
			}
		}
	}
	return deriveField(t, tag.Codec, options, named, ignoreUnknown)
}

// structOptions binds opts to struct P for the target constructor, which
// rejects an option it does not apply.
func structOptions[P any](target structTarget, opts []StructOption) (structConfig[P], error) {
	t := reflect.TypeFor[P]()
	config := structConfig[P]{codecs: map[reflect.Type]derived{}, streams: map[reflect.Type]streamBuiltinField[P]{}}
	if structPointer[P]() {
		if target != targetParams {
			return config, typeValidation("struct", "%s is a pointer; use %s[%s], which decodes into a *%s destination already", t, target, t.Elem(), t.Elem())
		}
		t = t.Elem()
	} else if t.Kind() != reflect.Struct {
		return config, typeValidation("struct", "%s is not a struct; map one value with OneParamOf, OneColumnOf or CodecOf", t)
	}
	set, err := applyOptions(target, t.String(), opts)
	if err != nil {
		return config, err
	}
	config.codecs, config.named, config.erasedStreams, config.tagNames = set.codecs, set.named, set.streams, set.tagNames
	for typ, e := range set.streams {
		column := e.column
		config.streams[typ] = streamBuiltinField[P]{column: func(name string, offset uintptr) StreamColumnField[P] {
			return erasedStreamColumn[P](column(name, offset))
		}}
	}
	config.udt, config.reuseBuffers, config.nullError, config.nilUnset = set.udt, set.reuseBuffers, set.nullError, set.nilUnset
	config.byPosition, config.ignoreColumns = set.byPosition, set.ignoreColumns
	if len(set.ignoreColumns) != 0 {
		if err := eachStructField(t, func(sf reflect.StructField, tag structmap.FieldTag) error {
			if set.ignoreColumns[tag.Column] {
				return typeValidation("IgnoreColumns", "column %q is mapped by field %s; drop it from IgnoreColumns or skip the field with `cql:\"-\"`", tag.Column, sf.Name)
			}
			return nil
		}); err != nil {
			return config, err
		}
	}
	if set.byPosition {
		for _, name := range set.bare {
			if name == "IgnoreUnknownFields" || name == "AllowMissingFields" || name == "IgnoreColumns" {
				return config, typeValidation(name, "%s does not apply it with ByPosition, which maps one field per marker or column", target)
			}
		}
	}
	return config, nil
}

// applyOptions applies opts for the target constructor of what, which
// rejects an option it does not apply.
func applyOptions(target structTarget, what string, opts []StructOption) (structOptionSet, error) {
	set := structOptionSet{codecs: map[reflect.Type]derived{}, named: namedCodecs{}, tagNames: map[string]bool{}, streams: map[reflect.Type]erasedStreamEntry{}}
	for _, opt := range opts {
		if opt == nil {
			return set, typeValidation("StructOption", "nil option for %s of %s", target, what)
		}
		if group, ok := opt.(typesOption); ok {
			if group.err != nil {
				return set, group.err
			}
			for _, o := range group.opts {
				if n, ok := o.(interface{ tagName() string }); ok {
					set.tagNames[n.tagName()] = true
				}
				if _, targets := o.option(); targets&target != 0 {
					o.apply(&set)
				}
			}
			continue
		}
		name, targets := opt.option()
		if targets&target == 0 {
			return set, typeValidation(name, "%s does not apply it", target)
		}
		set.bare = append(set.bare, name)
		opt.apply(&set)
	}
	return set, set.invalid
}

// typesOption is a Types group, which applyOptions applies part by part.
type typesOption struct {
	err  error // why the group is invalid
	opts []StructOption
}

func (typesOption) option() (string, structTarget) { return "Types", ^structTarget(0) }
func (typesOption) apply(*structOptionSet)         {}

// groupable reports whether opt may be part of a Types group: a type
// override or a null rule.
func groupable(opt StructOption) bool {
	switch opt.(type) {
	case nullAsErrorOption, nilAsUnsetOption:
		return true
	}
	_, ok := opt.(interface{ typeOverride() })
	return ok
}

func (codecOption[V]) typeOverride()       {}
func (namedCodecOption[V]) typeOverride()  {}
func (streamCodecOption[V]) typeOverride() {}

// Types groups type overrides, WithCodec, WithNamedCodec, WithEncoder,
// WithDecoder and WithStreamDecoder, and the null rules, NullAsError and NilAsUnset, into one option that every
// struct mapping and CodecOf accept. Each applies the parts it uses and
// ignores the others, so one list serves the ParamsOf, RowOf and StreamRowOf
// mappings of a struct, or of every struct of an application:
//
//	var appTypes = cql.Types(cql.WithCodec(decimalCodec), cql.WithStreamDecoder(decimalStream))
//
//	insert := cql.ParamsOf[Order](appTypes)
//	query := cql.RowOf[Order](appTypes)
//
// An option passed alone, outside a group, is still rejected by a mapping
// that does not apply it. A group holding a nil option, a nested group, or
// any other option, such as ReuseBuffers or UDTName, which concerns one
// mapping and is passed to it alone, fails every mapping it is passed to
// with a ValidationError.
func Types(opts ...StructOption) StructOption {
	group := typesOption{opts: append([]StructOption(nil), opts...)}
	for _, opt := range opts {
		if opt == nil {
			group.err = typeValidation("Types", "nil option")
			break
		}
		if !groupable(opt) {
			name, _ := opt.option()
			group.err = typeValidation("Types", "a group holds WithCodec, WithNamedCodec, WithEncoder, WithDecoder, WithStreamDecoder, NullAsError and NilAsUnset, not %s; pass it to the mapping alone", name)
			break
		}
	}
	return group
}

// embeddedOwnCodec reports whether struct type t has a codec of its own, so
// that embedded it maps one column named after it rather than being
// flattened: a derived form (Nullable, MaybeEmpty, BindValue, Pair), an
// Option, a struct leaf such as time.Time, Duration or Decimal, or a type
// that declares a CQLCodec, MarshalText or MarshalBinary method itself. A
// method promoted from a struct t embeds does not count, so a struct
// embedding time.Time is still flattened.
func embeddedOwnCodec(t reflect.Type) bool {
	if t.Kind() != reflect.Struct {
		return false
	}
	if derivedForm(t) || genericOf(t, optionName) {
		return true
	}
	for _, l := range leafTypes() {
		if l.Type.Kind() == reflect.Struct && t.ConvertibleTo(l.Type) {
			return true
		}
	}
	for _, name := range []string{"CQLCodec", "MarshalText", "MarshalBinary"} {
		if declaresMethod(t, name) {
			return true
		}
	}
	return false
}

// declaresMethod reports whether *t has the method name and does not get it
// from a field t embeds.
func declaresMethod(t reflect.Type, name string) bool {
	if _, ok := reflect.PointerTo(t).MethodByName(name); !ok {
		return false
	}
	for i := range t.NumField() {
		f := t.Field(i)
		if !f.Anonymous {
			continue
		}
		if _, ok := f.Type.MethodByName(name); ok {
			return false
		}
		if f.Type.Kind() != reflect.Pointer {
			if _, ok := reflect.PointerTo(f.Type).MethodByName(name); ok {
				return false
			}
		}
	}
	return true
}

// eachStructField calls fn for each mapped field of struct t, in order. The
// fields of a struct embedded by value are mapped as if declared in t, with
// their offset from t and a dotted Name; see ResolveFieldConflicts. A field
// it cannot map, or an error of fn, is a structFieldError.
func eachStructField(t reflect.Type, fn func(reflect.StructField, structmap.FieldTag) error) error {
	root := t
	var fields []reflect.StructField
	var candidates []structmap.FieldCandidate
	var tags []structmap.FieldTag
	var walk func(t reflect.Type, prefix string, offset uintptr, depth int) error
	walk = func(t reflect.Type, prefix string, offset uintptr, depth int) error {
		for i := range t.NumField() {
			sf := t.Field(i)
			path := prefix + sf.Name
			if sf.Anonymous {
				pointer := sf.Type.Kind() == reflect.Pointer
				embed, err := structmap.EmbeddedField(sf.Name, sf.Tag, pointer, sf.Type.Kind() == reflect.Struct, embeddedOwnCodec(sf.Type))
				if err != nil {
					problem := "tag"
					if pointer {
						problem = "type"
					}
					return structFieldError(root, path, problem, err)
				}
				if embed == structmap.EmbedSkip {
					continue
				}
				if embed == structmap.EmbedFlatten {
					if err := walk(sf.Type, path+".", offset+sf.Offset, depth+1); err != nil {
						return err
					}
					continue
				}
			}
			tag, ok, err := structmap.ParseFieldTag(sf.Name, sf.IsExported(), sf.Tag)
			if err != nil {
				return structFieldError(root, path, "tag", err)
			}
			if !ok {
				continue
			}
			sf.Name, sf.Offset = path, offset+sf.Offset
			fields = append(fields, sf)
			tags = append(tags, tag)
			candidates = append(candidates, structmap.FieldCandidate{Column: tag.Column, Path: path, Depth: depth})
		}
		return nil
	}
	if err := walk(t, "", 0, 0); err != nil {
		return err
	}
	keep, err := structmap.ResolveFieldConflicts(candidates)
	if err != nil {
		var conflict *structmap.ConflictError
		path := ""
		if errors.As(err, &conflict) {
			path = conflict.Second
		}
		return structFieldError(t, path, "tag", err)
	}
	for _, i := range keep {
		if err := fn(fields[i], tags[i]); err != nil {
			return structFieldError(t, fields[i].Name, "type", err)
		}
	}
	return nil
}

// structFieldError is the failure to map field path of struct t, such as a
// bad tag or a type without a codec: a CodecError of CodecStageCompile with
// Index -1 that names the field in GoField, whose Err is a ValidationError
// with Field problem, "tag" or "type", unless err holds one already. The
// CodecError of a nested struct's field, such as a UDT field's, is returned
// as it is: it names the innermost field that failed.
func structFieldError(t reflect.Type, path, problem string, err error) error {
	var nested *CodecError
	if errors.As(err, &nested) && nested.Index < 0 && nested.Column == "" && nested.Stage == CodecStageCompile && nested.GoField != "" {
		return nested
	}
	var invalid *ValidationError
	if !errors.As(err, &invalid) {
		err = &ValidationError{Field: problem, Err: err}
	}
	goField := t.String()
	if path != "" {
		goField += "." + path
	}
	return &CodecError{Stage: CodecStageCompile, Index: -1, GoField: goField, Err: err}
}

// resolveStreamField picks a streamed field's decoder: a built-in named by
// its tag, then an option for its type, then the built-in default.
func resolveStreamField[E interface {
	meta() structmap.BuiltinFieldType
}](builtins []E, options map[reflect.Type]E, typ reflect.Type, stream string) (E, error) {
	codec := stream
	var zero E
	// A named type maps like its underlying type when that has a built-in
	// decoder, and so do slices and Nullable wrappers of it. Their fields
	// read the field as the built-in type, whose memory layout is the same.
	entries := builtinsFor(builtins, typ)
	if codec == "Timestamp" {
		// An int64 field, or a slice or Nullable of one, takes
		// stream=Timestamp, as codec=TimestampCodec maps it.
		for _, b := range builtins {
			if m := b.meta(); m.Type != typ && !sameLayout(typ, m.Type) && timestampLayout(typ, m.Type) && slices.Contains(m.Names, codec) {
				entries = append(entries, b)
			}
		}
	}
	candidates := make([]structmap.BuiltinFieldType, len(entries))
	for i, e := range entries {
		candidates[i] = e.meta()
	}
	if codec != "" {
		if i, ok := structmap.SelectBuiltin(candidates, codec); ok {
			return entries[i], nil
		}
		if entry, ok := options[typ]; ok {
			return entry, nil
		}
		return zero, typeValidation("tag", "stream %q is not a built-in stream decoder for %s; a `stream=` tag names a decoder without its Stream prefix, as stream=TextBytes names cql.StreamTextBytes, or pass cql.WithStreamDecoder for %s", codec, typ, typ)
	}
	if entry, ok := options[typ]; ok {
		return entry, nil
	}
	if i, ok := structmap.SelectBuiltin(candidates, ""); ok {
		return entries[i], nil
	}
	return zero, fmt.Errorf("no stream decoder for type %s; pass cql.WithStreamDecoder or use a supported type", typ)
}

// sameLayout reports whether field type t maps like the built-in field type
// u: t is u with named types in place of the predeclared or unnamed types
// they are defined from, as a whole or as an element, a key, a value or the
// type argument of a cql.Nullable or cql.BindValue. Status, []Status,
// *Status, Nullable[Status] and map[Status]int64 map like string, []string,
// *string, Nullable[string] and map[string]int64 for type Status string. A
// type defined from another named type, such as cql.UUID, does not.
//
// Such a t has u's memory layout, so its field is read and written as u.
// For a map it has u's runtime representation too: a named key or value
// hashes, compares and is stored as the type it is defined from, so a map
// built as map[string]V is a valid map[Status]V.
func sameLayout(t, u reflect.Type) bool { return layoutMatch(t, u, false) }

// timestampLayout is sameLayout that also matches a type whose underlying
// type is int64 with Timestamp, at any depth, for a field tagged
// codec=TimestampCodec or stream=Timestamp.
func timestampLayout(t, u reflect.Type) bool { return layoutMatch(t, u, true) }

func layoutMatch(t, u reflect.Type, timestamp bool) bool {
	if t == u {
		return true
	}
	if timestamp && u == timestampType && timestampTagged(t) {
		return true
	}
	if t.Kind() != u.Kind() {
		return false
	}
	if u.Name() != "" {
		if u.PkgPath() == "" {
			// Predeclared, such as string: t, of its kind, is defined from it.
			return true
		}
		return sameInstance(t, u, timestamp)
	}
	switch u.Kind() {
	case reflect.Slice, reflect.Pointer:
		return layoutMatch(t.Elem(), u.Elem(), timestamp)
	case reflect.Array:
		return t.Len() == u.Len() && layoutMatch(t.Elem(), u.Elem(), timestamp)
	case reflect.Map:
		return layoutMatch(t.Key(), u.Key(), timestamp) && layoutMatch(t.Elem(), u.Elem(), timestamp)
	}
	return false
}

// sameInstance reports whether the struct types t and u instantiate one
// generic type, such as Nullable, with type arguments of the same layout:
// their fields match by name and offset and have the same layout.
func sameInstance(t, u reflect.Type, timestamp bool) bool {
	base := func(name string) (string, bool) {
		i := strings.IndexByte(name, '[')
		return name[:max(i, 0)], i > 0
	}
	tb, tok := base(t.Name())
	ub, uok := base(u.Name())
	if !tok || !uok || tb != ub || t.PkgPath() != u.PkgPath() || t.Kind() != reflect.Struct || t.NumField() != u.NumField() {
		return false
	}
	for i := range u.NumField() {
		tf, uf := t.Field(i), u.Field(i)
		if tf.Name != uf.Name || tf.Offset != uf.Offset || !layoutMatch(tf.Type, uf.Type, timestamp) {
			return false
		}
	}
	return true
}

// Streaming rows decode with StreamDecoders, which use their own Go types:
// blob columns decode into reusable []byte storage, and string, time.Time
// and Decimal fields with allocating decoders. The `stream=` tag key picks
// among them like `codec=` does for buffered rows; without one a field's
// `codec=` tag stands for the `stream=` tag of the same decoder, and any
// other `codec=` tag fails (streamDeriver.streamTag).

type streamBuiltinField[P any] struct {
	column func(name string, offset uintptr) StreamColumnField[P]
	structmap.BuiltinFieldType
}

func (f streamBuiltinField[P]) meta() structmap.BuiltinFieldType { return f.BuiltinFieldType }

// streamBuiltinFields returns the built-in streaming field types, each with
// its Nullable form and its list form, and for a type's default decoder its
// set and vector forms.
func streamBuiltinFields[P any]() []streamBuiltinField[P] {
	erased := erasedStreamBuiltins()
	fields := make([]streamBuiltinField[P], len(erased))
	for i, b := range erased {
		column := b.column
		fields[i] = streamBuiltinField[P]{BuiltinFieldType: b.BuiltinFieldType, column: func(name string, offset uintptr) StreamColumnField[P] {
			return erasedStreamColumn[P](column(name, offset))
		}}
	}
	return fields
}

// erasedStreamBuiltin is a built-in streaming field type with its field
// built for erasedBase, as erasedBuiltin is for buffered rows.
type erasedStreamBuiltin struct {
	erasedStreamEntry
	structmap.BuiltinFieldType
}

// erasedStreamBuiltins returns the built-in streaming field types with
// their fields built for erasedBase, once per field type rather than once per
// struct type, as erasedBuiltins does.
func erasedStreamBuiltins() []erasedStreamBuiltin {
	var fields []erasedStreamBuiltin
	add := func(entries ...erasedStreamBuiltin) { fields = append(fields, entries...) }
	add(streamBuiltin(streamBool, "bool", "Bool", true)...)
	add(streamBuiltin(streamInt8, "int8", "Int8", true)...)
	add(streamBuiltin(streamInt16, "int16", "Int16", true)...)
	add(streamBuiltin(streamInt32, "int32", "Int32", true)...)
	add(streamBuiltin(streamInt64, "int64", "Int64", true)...)
	add(streamBuiltin(streamInt, "int", "Int", true)...)
	add(streamBuiltin(streamFloat32, "float32", "Float32", true)...)
	add(streamBuiltin(streamFloat64, "float64", "Float64", true)...)
	add(streamBuiltin(streamByteSlice, "[]byte", "ByteSlice", true)...)
	add(streamBuiltin(streamTextBytes, "[]byte", "TextBytes", false)...)
	add(streamBuiltin(streamVarintBytes, "[]byte", "VarintBytes", false)...)
	add(streamBuiltin(streamUUID, "cql.UUID", "UUID", true)...)
	add(streamBuiltin(streamTimeUUID, "cql.TimeUUID", "TimeUUID", true)...)
	add(streamBuiltin(streamAddr, "netip.Addr", "Addr", true)...)
	add(streamBuiltin(streamIP, "net.IP", "IP", true)...)
	add(streamBuiltin(streamDecimalParts, "cql.DecimalParts", "DecimalParts", true)...)
	add(streamBuiltin(streamDate, "cql.Date", "Date", true)...)
	add(streamBuiltin(streamTimeOfDay, "cql.TimeOfDay", "TimeOfDay", true)...)
	add(streamBuiltin(streamTimestamp, "cql.Timestamp", "Timestamp", true)...)
	add(streamBuiltin(streamDuration, "cql.Duration", "Duration", true)...)
	// The allocating decoders, for the types the reusing ones do not cover.
	add(streamBuiltin(streamString, "string", "String", true)...)
	add(streamBuiltin(streamTimestampTime, "time.Time", "TimestampTime", true)...)
	add(streamBuiltin(streamTimeDuration, "time.Duration", "TimeDuration", true)...)
	add(streamBuiltin(streamDecimal, "cql.Decimal", "Decimal", true)...)
	return fields
}

// streamEmptyCapable names the built-in stream decoders of a column type
// that has an empty value (see MaybeEmptyCodec), which streamBuiltin gives a
// MaybeEmpty entry.
var streamEmptyCapable = map[string]bool{
	"Bool": true, "Int8": true, "Int16": true, "Int32": true, "Int64": true, "Int": true, "Float32": true, "Float64": true,
	"VarintBytes": true, "UUID": true, "TimeUUID": true, "Addr": true, "IP": true, "DecimalParts": true,
	"Date": true, "TimeOfDay": true, "Timestamp": true, "TimestampTime": true, "TimeDuration": true, "Decimal": true,
}

// streamBuiltin returns the entries for V, Nullable[V], MaybeEmpty[V] for a
// decoder streamEmptyCapable names, and []V as whichever of a list, a set or
// a vector the column is (the default), or as a list (`stream=List`), a set
// (`stream=Set`) or a vector (`stream=Vector`). A `stream=` tag names the
// decoder without its Stream prefix, goName: StreamTextBytes is
// `stream=TextBytes`. For a decoder that is not its type's default, as
// TextBytes is not for []byte, the tag that names it also selects the
// slice of it, and there is no list, set or vector entry: those tags
// already select the default decoder's.
func streamBuiltin[V any](dec StreamDecoder[V], typeSrc, goName string, def bool) []erasedStreamBuiltin {
	names := []string{goName}
	entry := func(typ reflect.Type, typeSrc, decSrc string, names []string, def bool, e erasedStreamEntry) erasedStreamBuiltin {
		return erasedStreamBuiltin{erasedStreamEntry: e, BuiltinFieldType: structmap.BuiltinFieldType{
			Type: typ, TypeSrc: typeSrc, DecoderSrc: decSrc, Names: names, Default: def,
		}}
	}
	src := "cql.Stream" + goName
	plain := []erasedStreamBuiltin{
		entry(reflect.TypeFor[V](), typeSrc, src, names, def, erasedStreamEntryOf(dec)),
		entry(reflect.TypeFor[Nullable[V]](), "cql.Nullable["+typeSrc+"]", "cql.StreamNullable("+src+")",
			names, def, erasedStreamEntryOf(StreamNullable(dec))),
	}
	if streamEmptyCapable[goName] {
		plain = append(plain, entry(reflect.TypeFor[MaybeEmpty[V]](), "cql.MaybeEmpty["+typeSrc+"]", "cql.StreamMaybeEmpty("+src+")",
			names, def, erasedStreamEntryOf(StreamMaybeEmpty(dec))))
	}
	if !def {
		return append(plain, entry(reflect.TypeFor[[]V](), "[]"+typeSrc, "cql.StreamSlice("+src+")",
			names, false, erasedStreamEntryOf(StreamSlice(dec))))
	}
	// A pointer allocates its value, so a decoder reusing the
	// destination's storage has none to reuse.
	if t := reflect.TypeFor[V](); t.Kind() != reflect.Slice && t != reflect.TypeFor[DecimalParts]() {
		plain = append(plain, entry(reflect.TypeFor[*V](), "*"+typeSrc, "cql.StreamPointer("+src+")",
			names, def, erasedStreamEntryOf(StreamPointer(dec))))
	}
	return append(plain, []erasedStreamBuiltin{
		// A slice takes its element's default decoder.
		entry(reflect.TypeFor[[]V](), "[]"+typeSrc, "cql.StreamSlice("+src+")",
			nil, def, erasedStreamEntryOf(StreamSlice(dec))),
		entry(reflect.TypeFor[[]V](), "[]"+typeSrc, "cql.StreamList("+src+")",
			[]string{"List"}, false, erasedStreamEntryOf(StreamList(dec))),
		entry(reflect.TypeFor[[]V](), "[]"+typeSrc, "cql.StreamSet("+src+")",
			[]string{"Set"}, false, erasedStreamEntryOf(StreamSet(dec))),
		entry(reflect.TypeFor[[]V](), "[]"+typeSrc, "cql.StreamVector("+src+")",
			[]string{"Vector"}, false, erasedStreamEntryOf(StreamVector(dec))),
	}...)
}

// StreamBuiltinFieldTypes returns the Go field types StreamRowOf maps without
// configuration. EncoderSrc is empty: streaming only decodes.
func streamBuiltinFieldTypes() []structmap.BuiltinFieldType {
	fields := streamBuiltinFields[struct{}]()
	types := make([]structmap.BuiltinFieldType, len(fields))
	for i, f := range fields {
		types[i] = f.BuiltinFieldType
	}
	return types
}

type streamCodecOption[V any] struct{ decoder StreamDecoder[V] }

func (streamCodecOption[V]) option() (string, structTarget) { return "WithStreamDecoder", targetStream }
func (o streamCodecOption[V]) apply(c *structOptionSet) {
	c.streams[reflect.TypeFor[V]()] = erasedStreamEntryOf(o.decoder)
	c.streams[reflect.TypeFor[Nullable[V]]()] = erasedStreamEntryOf(StreamNullable(o.decoder))
	c.streams[reflect.TypeFor[[]V]()] = erasedStreamEntryOf(StreamSlice(o.decoder))
}

// WithStreamDecoder maps V with decoder in StreamRowOf wherever V appears in
// a field's type, at any depth: a field of type V, Nullable[V] or []V (a
// list, set or vector, whichever the column is), and V inside the types
// StreamRowOf derives, such as map[string][]V, *V or a struct's field. V is
// inferred from decoder. A built-in decoder a field's `stream=` tag names
// takes precedence, including in generated mappings. Only StreamRowOf
// applies it.
func WithStreamDecoder[V any](decoder StreamDecoder[V]) StructOption {
	return streamCodecOption[V]{decoder: decoder}
}

// GeneratedStreamRow decodes streamed rows with the generated stream
// columns, with opts applied to them, or reflects R when
// fields.StreamColumns is nil.
func generatedStreamRow[R any](fields StructFields[R], opts ...StructOption) (StreamRowDecoder[R], error) {
	config, err := structOptions[R](targetStream, opts)
	if err != nil {
		return nil, err
	}
	fields.Params, fields.Columns = nil, nil
	if fields.StreamColumns == nil {
		return reflectStreamRow(config)
	}
	fields, goFields, err := generatedStructOptions(fields, config)
	if err != nil {
		return nil, err
	}
	return structStreamRow(fields.StreamColumns, config, goFields.streams), nil
}

// ReflectStreamRow maps the fields of struct R by reflection with the
// streaming decoders: every column needs a field, and a field whose column is
// not selected is reset by its decoder and otherwise left alone. Decoders
// reuse the storage of []byte and slice fields across rows.
func reflectStreamRow[R any](config structConfig[R]) (StreamRowDecoder[R], error) {
	s := newStreamDeriver(config)
	var columns []StreamColumnField[R]
	var goFields []string
	var problems mappingProblems
	t := reflect.TypeFor[R]()
	err := eachStructField(t, func(sf reflect.StructField, tag structmap.FieldTag) error {
		column, err := s.field(sf.Type, tag, config.nullError)
		if err != nil {
			return problems.add(structFieldError(t, sf.Name, "type", err))
		}
		columns = append(columns, erasedStreamColumn[R](column(tag.Column, sf.Offset)))
		goFields = append(goFields, sf.Name)
		return nil
	})
	if err == nil {
		err = problems.err()
	}
	if err != nil {
		return nil, err
	}
	return structStreamRow(columns, config, goFields), nil
}

func structStreamRow[R any](fields []StreamColumnField[R], config structConfig[R], goFields []string) StreamRowDecoder[R] {
	return streamRowsCodec[R]{fields: streamDeclarations(fields), structMapping: true, ignoreExtra: config.udt.allowExtra,
		ignore: config.ignoreColumns, info: newStructInfo[R](goFields, config.byPosition)}
}
