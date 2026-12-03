// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"errors"
	"reflect"
	"unsafe"

	"github.com/scylladb/gocql/v2/internal/structmap"
	"github.com/scylladb/gocql/v2/internal/wire"
)

// A struct type with no codec of its own maps a UDT or a tuple, whichever
// the column is when the plan compiles, as SliceCodec picks a list, a set or
// a vector: a UDT by field name and a tuple by position. Its fields are
// derived like a row's, with the same tags.

// cqlPkgPath is this package's import path. Its exported struct types, such as
// DecimalParts, are not mapped as records.
var cqlPkgPath = reflect.TypeFor[Value]().PkgPath()

// recordMember is one mapped field of a record struct.
type recordMember struct {
	codec rcodec
	// isNull reports whether the field's value stands for NULL (nullValue),
	// which nullWhat names; nil when no value of its type does.
	isNull   func(unsafe.Pointer) bool
	name     string // the field's column name, matched against a UDT field
	goField  string // the Go field, such as "main.Address.Zip", for errors
	nullWhat string
	offset   uintptr
	notNull  bool // the field's notnull tag
}

// recordOptions are the options CodecOf applies to the structs it maps by
// their fields: the UDT options, and NullAsError for a tuple's members.
type recordOptions struct {
	udt       udtOptions
	nullError bool
	used      bool // a struct took them
}

// recordShape is the uncompiled rcodec of a struct mapped as a UDT or a
// tuple. A recursive struct refers to its own shape, which compiling
// expands only as deep as the column type goes.
type recordShape struct {
	typ     reflect.Type
	members []recordMember
	opts    recordOptions
	own     bool // typ is the deriver's own type, mapped without its CQLCodec
}

// record derives the record codec of struct t, or false when t has no
// mapped field.
func (d *deriver) record(t reflect.Type) (derived, bool, error) {
	if s, ok := d.records[t]; ok {
		return derived{codec: s, decodes: true}, true, nil
	}
	s := &recordShape{typ: t, own: t == d.own}
	if d.recOpts != nil {
		d.recOpts.used = true
		s.opts = *d.recOpts
	}
	if d.ignoreUnknown {
		s.opts.udt.allowExtra = true
	}
	d.records[t] = s
	decodes, noEncode := true, false
	err := eachStructField(t, func(sf reflect.StructField, tag structmap.FieldTag) error {
		if err := checkStreamTag(tag); err != nil {
			return err
		}
		var m derived
		var err error
		if codec, ok := structmap.CodecTagOfStream(tag.Stream, leafNames()); ok && tag.Codec == "" {
			// As deriveFieldTag reads a field's `stream=` tag.
			m, err = deriveTagged(sf.Type, codec, d.options, d.named, d.records, d.depth, d.ignoreUnknown)
		}
		if m.codec == nil || err != nil {
			m, err = deriveTagged(sf.Type, tag.Codec, d.options, d.named, d.records, d.depth, d.ignoreUnknown)
		}
		if err != nil {
			return err
		}
		decodes = decodes && m.decodes
		noEncode = noEncode || m.noEncode
		isNull, what := nullValue(sf.Type, tag.NotNull, defaultCodec(sf.Type, tag, d.options))
		s.members = append(s.members, recordMember{codec: m.codec, name: tag.Column, offset: sf.Offset, notNull: tag.NotNull, goField: t.String() + "." + sf.Name,
			isNull: isNull, nullWhat: what})
		return nil
	})
	if err != nil || len(s.members) == 0 {
		delete(d.records, t)
		return derived{}, false, err
	}
	return derived{codec: s, decodes: decodes, noEncode: noEncode}, true, nil
}

func (s *recordShape) compile(t DataType, dir rdir) (rcodec, error) {
	kind := t.Kind()
	if kind != KindUDT && kind != KindTuple {
		return nil, typeValidation("type", "struct %s maps a UDT or a tuple, not %s; bind or decode a struct's fields as separate columns with ParamsOf or RowOf", s.typ, t)
	}
	columns, err := recordColumns(t, kind)
	if err != nil {
		return nil, err
	}
	var mapping []int
	if kind == KindUDT {
		if err := checkUDTIdentity(t, s.opts.udt); err != nil {
			return nil, err
		}
		locations := make([]fieldLocation, len(s.members))
		for i, m := range s.members {
			locations[i] = fieldLocation{name: m.name, index: i}
		}
		options := s.opts.udt
		options.label = udtLabel(t)
		if mapping, err = udtFieldMapping(columns, locations, options, func(i int) string { return s.members[i].goField }); err != nil {
			return nil, err
		}
	} else {
		if s.opts.udt.named {
			return nil, typeValidation("UDTName", "struct %s maps a UDT, not %s", s.typ, t)
		}
		// Every member needs a field and every field a member: the
		// UDT options do not relax a tuple.
		if columns.Len() != len(s.members) {
			return nil, typeValidation("type", "struct %s maps a tuple of %d members, got %s", s.typ, len(s.members), t)
		}
		mapping = make([]int, len(s.members))
		for i := range mapping {
			mapping[i] = i
		}
	}
	c := recordR{shape: s, kind: kind, ctyp: t, columns: columns, fields: mapping, codecs: make([]rcodec, len(mapping))}
	if dir&encDir != 0 {
		c.encs = make([]Encoder[unsafe.Pointer], len(mapping))
	}
	for index, field := range mapping {
		if field < 0 {
			continue
		}
		column := columnSlice(columns)[index]
		member, err := s.members[field].codec.compile(column.Type, dir)
		if err != nil {
			return nil, recordMemberError(kind, columnError(CodecStageCompile, index, column.Name, err))
		}
		c.codecs[index] = member
		if c.encs != nil {
			c.encs[index] = encoderOf(member)
		}
	}
	return c, nil
}

func (s *recordShape) encode(w *ValueWriter, p unsafe.Pointer) error {
	c, err := s.compile(w.Type(), encDir)
	if err != nil {
		return err
	}
	return c.encode(w, p)
}

func (s *recordShape) decode(r ValueReader, p unsafe.Pointer) error {
	c, err := s.compile(r.Type(), decDir)
	if err != nil {
		return err
	}
	return c.decode(r, p)
}

func (s *recordShape) clone(dst, src unsafe.Pointer) {
	if dst != src {
		reflect.NewAt(s.typ, dst).Elem().Set(reflect.NewAt(s.typ, src).Elem())
	}
	for _, m := range s.members {
		m.codec.clone(unsafe.Add(dst, m.offset), unsafe.Add(src, m.offset))
	}
}

func (s *recordShape) detach(p unsafe.Pointer) {
	for _, m := range s.members {
		m.codec.detach(unsafe.Add(p, m.offset))
	}
}

// recordR is a recordShape compiled for one UDT or tuple type.
type recordR struct {
	shape   *recordShape
	ctyp    DataType
	columns Columns
	// fields holds, for each UDT field or tuple member, the index of its
	// struct field in shape.members, or -1 for a UDT field no struct field
	// maps; codecs and encs hold the compiled codec of each.
	fields []int
	codecs []rcodec
	encs   []Encoder[unsafe.Pointer]
	kind   Kind
}

func (c recordR) compile(t DataType, dir rdir) (rcodec, error) { return c.shape.compile(t, dir) }

func (c recordR) encode(w *ValueWriter, p unsafe.Pointer) error {
	if !c.ctyp.Equal(w.Type()) {
		return typeValidation("type", "tuple/UDT identity or fields changed after compilation")
	}
	if c.encs == nil {
		return typeValidation("codec", "record codec compiled only to decode")
	}
	if err := w.payload(); err != nil {
		return err
	}
	params := newParamWriter(w.builder, c.columns, false)
	params.ownBorrowed = w.ownBorrowed
	for index, field := range c.fields {
		var err error
		if field < 0 {
			err = params.WriteParam(Encoder[struct{}](nullFieldEncoder{}), struct{}{})
		} else {
			member := &c.shape.members[field]
			value := unsafe.Add(p, member.offset)
			var null bool
			if null, err = member.checkNull(value); err == nil {
				if null {
					// The zero time.Time or TimeUUID.
					err = params.WriteParam(Encoder[struct{}](nullFieldEncoder{}), struct{}{})
				} else {
					err = params.WriteParam(c.encs[index], value)
				}
			}
		}
		if err != nil {
			return w.fail(recordMemberError(c.kind, err))
		}
	}
	return w.fail(finishParamWriter(params))
}

func (c recordR) decode(r ValueReader, p unsafe.Pointer) error {
	if !c.ctyp.Equal(r.Type()) {
		return typeValidation("type", "tuple/UDT identity or fields changed after compilation")
	}
	if err := requirePresent(r); err != nil {
		return err
	}
	if err := validateRecordBody(r, c.columns); err != nil {
		return recordMemberError(c.kind, err)
	}
	reflect.NewAt(c.shape.typ, p).Elem().SetZero()
	cursor := wire.NewCursor(r.body)
	reader := RowReader{columns: c.columns, cursor: cursor, lease: r.lease, allowMissing: true}
	for index, field := range c.fields {
		v, err := reader.nextValue()
		if err == nil && field >= 0 {
			m := c.shape.members[field]
			// A UDT field decodes NULL, and a trailing field the value
			// predates, as zero. A tuple member's decoder decodes NULL,
			// and the member stays zero when the decoder rejects it,
			// unless NullAsError. Under the notnull tag, either fails.
			null := v.err == nil && v.state == CellNull
			if null && m.notNull {
				err = notNullError{}
			} else if null && c.kind == KindUDT {
				err = checkBytesAlive(v.Bytes())
			} else {
				err = c.codecs[index].decode(v, unsafe.Add(p, m.offset))
				if err != nil && null && !m.notNull && !c.shape.opts.nullError && errors.Is(err, ErrNull) {
					err = nil
				}
			}
		}
		if err != nil {
			column, _ := c.columns.At(index)
			return recordMemberError(c.kind, columnError(CodecStageDecode, index, column.Name, err))
		}
	}
	if err := finishRowReader(&reader); err != nil {
		return err
	}
	return cursor.RequireEnd()
}

func (c recordR) clone(dst, src unsafe.Pointer) { c.shape.clone(dst, src) }
func (c recordR) detach(p unsafe.Pointer)       { c.shape.detach(p) }

// nullFieldEncoder binds NULL for a UDT field that no struct field maps.
type nullFieldEncoder struct{}

func (nullFieldEncoder) CheckType(DataType) error                { return nil }
func (nullFieldEncoder) Encode(w *ValueWriter, _ struct{}) error { return w.Null() }
