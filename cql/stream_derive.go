// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"fmt"
	"math"
	"math/big"
	"reflect"
	"slices"
	"strings"
	"unsafe"

	"github.com/scylladb/gocql/v2/internal/structmap"
)

// StreamRowOf derives a field's stream decoder from its Go type
// recursively, as CodecOf derives a codec: a type with a built-in or an
// option's decoder takes it, and a slice, a map, a pointer, a Nullable and
// a struct mapped as a UDT or a tuple are built from their parts' decoders.
// Their Go types are known only by reflection, so the decoders below work
// on erasedBase, the address of the value, with the reflect.Type of what
// is there, as streamRecordAuto does.

// erasedStreamValue adapts a typed stream decoder to the address of a V.
type erasedStreamValue[V any] struct{ dec StreamDecoder[V] }
type erasedStreamValuePlan[V any] struct{ plan CompiledStreamValue[V] }

func erasedStreamValueOf[V any](dec StreamDecoder[V]) StreamDecoder[erasedBase] {
	return erasedStreamValue[V]{dec: dec}
}

func (c erasedStreamValue[V]) Compile(t DataType) (CompiledStreamValue[erasedBase], error) {
	p, err := compileStreamValue(c.dec, t)
	if err != nil {
		return nil, err
	}
	return erasedStreamValuePlan[V]{plan: p}, nil
}
func (c erasedStreamValue[V]) Reset(dst *erasedBase) {
	if dst != nil {
		resetStream(c.dec, (*V)(unsafe.Pointer(dst)))
	}
}
func (p erasedStreamValuePlan[V]) Reset(dst *erasedBase) {
	if dst != nil {
		p.plan.Reset((*V)(unsafe.Pointer(dst)))
	}
}
func (p erasedStreamValuePlan[V]) DecodeInto(r *StreamValueReader, dst *erasedBase) error {
	if dst == nil {
		return r.fail(typeValidation("destination", "nil stream destination"))
	}
	return p.plan.DecodeInto(r, (*V)(unsafe.Pointer(dst)))
}

// erasedStreamColumnAt returns the builder of a struct field decoded with dec.
func erasedStreamColumnAt(dec StreamDecoder[erasedBase]) func(string, uintptr) StreamOutputField[erasedBase] {
	return func(name string, offset uintptr) StreamOutputField[erasedBase] {
		return StreamColumn(name, dec, func(base *erasedBase) *erasedBase {
			return (*erasedBase)(unsafe.Add(unsafe.Pointer(base), offset))
		})
	}
}

// sliceHeader is the layout of every Go slice.
type sliceHeader struct {
	data     unsafe.Pointer
	len, cap int
}

// streamDerivedSlice decodes a list, a set or a vector into a []E of any
// element type, as StreamSlice does for a known one: it reuses the slots
// within the slice's capacity, and their storage, and grows it within the
// row's budget (MaxGrowBytes). For an [N]E array it decodes exactly N
// elements in place, as RowOf does.
type streamDerivedSlice struct {
	typ    reflect.Type // the slice or array type
	elem   StreamDecoder[erasedBase]
	kind   Kind // anySequence, KindList, KindSet or KindVector
	length int  // an array's length, or -1 for a slice
}
type streamDerivedSlicePlan struct {
	typ          reflect.Type
	plan         CompiledStreamValue[erasedBase]
	validation   *streamValidationPlan
	ctyp, ctElem DataType
	size         uintptr
	width        int64
	length       int
}

func (c streamDerivedSlice) Compile(t DataType) (CompiledStreamValue[erasedBase], error) {
	e, width, err := sequenceElement(t, c.kind)
	if err != nil {
		return nil, err
	}
	plan, err := compileStreamValue(c.elem, e)
	if err != nil {
		return nil, err
	}
	validation, err := compileStreamValidation(e, 0)
	if err != nil {
		return nil, err
	}
	return streamDerivedSlicePlan{typ: c.typ, size: c.typ.Elem().Size(), ctyp: t, ctElem: e, plan: plan, validation: validation, width: width, length: c.length}, nil
}
func (c streamDerivedSlice) Reset(dst *erasedBase) {
	if dst == nil {
		return
	}
	size := c.typ.Elem().Size()
	if c.length >= 0 {
		for i := range c.length {
			c.elem.Reset((*erasedBase)(unsafe.Add(unsafe.Pointer(dst), uintptr(i)*size)))
		}
		return
	}
	h := (*sliceHeader)(unsafe.Pointer(dst))
	for i := range h.len {
		c.elem.Reset((*erasedBase)(unsafe.Add(h.data, uintptr(i)*size)))
	}
	h.len = 0
}
func (p streamDerivedSlicePlan) Reset(dst *erasedBase) {
	if dst == nil {
		return
	}
	if p.length >= 0 {
		for i := range p.length {
			p.plan.Reset((*erasedBase)(unsafe.Add(unsafe.Pointer(dst), uintptr(i)*p.size)))
		}
		return
	}
	(*sliceHeader)(unsafe.Pointer(dst)).len = 0
}
func (p streamDerivedSlicePlan) DecodeInto(r *StreamValueReader, dst *erasedBase) error {
	if dst == nil {
		return r.fail(typeValidation("destination", "nil sequence destination"))
	}
	if err := r.check(); err != nil {
		return err
	}
	if !r.matches(p.ctyp) {
		return r.fail(typeValidation("type", "compiled sequence metadata changed"))
	}
	if r.state == CellNull && p.ctyp.Kind() != KindVector && p.length < 0 {
		(*sliceHeader)(unsafe.Pointer(dst)).len = 0
		return r.RequireEnd()
	}
	if err := r.present(); err != nil {
		return err
	}
	vector := p.ctyp.Kind() == KindVector
	var count int
	if vector {
		count = int(descriptorOf(p.ctyp).Dimension)
		if p.width > 0 && r.remaining() != int64(count)*p.width {
			return r.fail(typeValidation("dimension", "incorrect fixed vector body width"))
		}
		if p.width == 0 && r.remaining() < int64(count) {
			return r.fail(typeValidation("dimension", "vector dimension exceeds available lengths"))
		}
	} else {
		var err error
		if count, err = r.count(4); err != nil {
			return err
		}
	}
	data := unsafe.Pointer(dst)
	if p.length >= 0 {
		if count != p.length {
			return r.fail(typeValidation("length", "%s has %d elements, %s needs %d", p.ctyp.Kind(), count, p.typ, p.length))
		}
	} else {
		if err := r.reserveErased(dst, p.typ, p.size, int64(count)); err != nil {
			return err
		}
		// Only a slice destination holds a slice header; an array's
		// alignment is its element's.
		h := (*sliceHeader)(unsafe.Pointer(dst))
		h.len = count
		data = h.data
	}
	for i := range count {
		slot := (*erasedBase)(unsafe.Add(data, uintptr(i)*p.size))
		p.plan.Reset(slot)
		decode := func(child *StreamValueReader) error { return p.plan.DecodeInto(child, slot) }
		var err error
		if vector {
			size := p.width
			if size == 0 {
				size, err = r.vectorLength()
			}
			if err == nil {
				err = r.childBody(p.ctElem, CellPresent, size, p.validation, decode)
			}
		} else {
			err = r.child(p.ctElem, p.validation, false, decode)
		}
		if err != nil {
			return nestedErr(err, "streaming element %d", i)
		}
	}
	return r.RequireEnd()
}

// reserveErased is Reserve for a slice of type typ, whose elements are
// size bytes, at dst.
func (r *StreamValueReader) reserveErased(dst *erasedBase, typ reflect.Type, size uintptr, n int64) error {
	h := (*sliceHeader)(unsafe.Pointer(dst))
	available := h.cap
	if n >= 0 && n <= int64(available) {
		return nil
	}
	if n < 0 || r.shared == nil || r.shared.growBytes == 0 || n > math.MaxInt32 {
		return r.capacity(n, available, int64(size))
	}
	extra := (n - int64(available)) * max(int64(size), 1)
	if extra > r.shared.growBytes-r.shared.grown {
		return r.capacity(n, available, int64(size))
	}
	r.shared.grown += extra
	v := reflect.NewAt(typ, unsafe.Pointer(dst)).Elem()
	grown := reflect.MakeSlice(typ, int(n), int(n))
	reflect.Copy(grown, v.Slice(0, available))
	v.Set(grown.Slice(0, h.len))
	return nil
}

// streamDerivedMap decodes a map into a map[K]V, or a set into a
// map[K]struct{}, of any key and value types, as StreamMap does: NULL as a
// nil map, and otherwise the destination's map, cleared, or a new one.
type streamDerivedMap struct {
	typ        reflect.Type // the map type
	key, value StreamDecoder[erasedBase]
	set        bool // map[K]struct{} as a set; value is nil
}
type streamDerivedMapPlan struct {
	typ                            reflect.Type
	ctyp, keyType, valueType       DataType
	key, value                     CompiledStreamValue[erasedBase]
	keyValidation, valueValidation *streamValidationPlan
	set                            bool
}

func (c streamDerivedMap) Compile(t DataType) (CompiledStreamValue[erasedBase], error) {
	p := streamDerivedMapPlan{typ: c.typ, ctyp: t, set: c.set}
	var err error
	if c.set {
		if t.Kind() != KindSet {
			return nil, typeValidation("type", "%s maps a set, not %s", c.typ, t)
		}
		p.keyType, _ = t.Element()
	} else {
		var ok bool
		if p.keyType, p.valueType, ok = t.KeyValue(); !ok {
			return nil, mapTypeError(t)
		}
		if p.value, err = compileStreamValue(c.value, p.valueType); err != nil {
			return nil, err
		}
		if p.valueValidation, err = compileStreamValidation(p.valueType, 0); err != nil {
			return nil, err
		}
	}
	if p.key, err = compileStreamValue(c.key, p.keyType); err != nil {
		return nil, err
	}
	if p.keyValidation, err = compileStreamValidation(p.keyType, 0); err != nil {
		return nil, err
	}
	return p, nil
}
func (c streamDerivedMap) Reset(dst *erasedBase) {
	if dst != nil {
		reflect.NewAt(c.typ, unsafe.Pointer(dst)).Elem().Clear()
	}
}
func (p streamDerivedMapPlan) decodesNull() {}
func (p streamDerivedMapPlan) Reset(dst *erasedBase) {
	if dst != nil {
		reflect.NewAt(p.typ, unsafe.Pointer(dst)).Elem().Clear()
	}
}
func (p streamDerivedMapPlan) DecodeInto(r *StreamValueReader, dst *erasedBase) error {
	if dst == nil {
		return r.fail(typeValidation("destination", "nil map destination"))
	}
	if err := r.check(); err != nil {
		return err
	}
	if !r.matches(p.ctyp) {
		return r.fail(typeValidation("type", "compiled map metadata changed"))
	}
	m := reflect.NewAt(p.typ, unsafe.Pointer(dst)).Elem()
	if r.state == CellNull {
		m.SetZero()
		return r.RequireEnd()
	}
	if err := r.present(); err != nil {
		return err
	}
	minimum := int64(8)
	if p.set {
		minimum = 4
	}
	count, err := r.count(minimum)
	if err != nil {
		return err
	}
	if m.IsNil() {
		m.Set(reflect.MakeMapWithSize(p.typ, count))
	} else {
		m.Clear()
	}
	// The key and value decode into zeroed slots, not reset ones, so that
	// no entry shares storage with another.
	k := reflect.New(p.typ.Key()).Elem()
	v := reflect.New(p.typ.Elem()).Elem()
	kp, vp := (*erasedBase)(k.Addr().UnsafePointer()), (*erasedBase)(v.Addr().UnsafePointer())
	for i := range count {
		k.SetZero()
		if err := r.child(p.keyType, p.keyValidation, false, func(child *StreamValueReader) error { return p.key.DecodeInto(child, kp) }); err != nil {
			return nestedErr(err, "streaming map key %d", i)
		}
		if !p.set {
			v.SetZero()
			if err := r.child(p.valueType, p.valueValidation, false, func(child *StreamValueReader) error { return p.value.DecodeInto(child, vp) }); err != nil {
				return nestedErr(err, "streaming map value %d", i)
			}
		}
		m.SetMapIndex(k, v)
		if m.Len() != i+1 {
			return r.fail(typeValidation("map", "key %d repeats an earlier key", i))
		}
	}
	return r.RequireEnd()
}

// streamDerivedPointer decodes a value into a newly allocated E, and NULL
// as nil, as StreamPointer does.
type streamDerivedPointer struct {
	typ  reflect.Type // the pointer type
	elem StreamDecoder[erasedBase]
}
type streamDerivedPointerPlan struct {
	elemType reflect.Type
	ctyp     DataType
	plan     CompiledStreamValue[erasedBase]
}

func (c streamDerivedPointer) Compile(t DataType) (CompiledStreamValue[erasedBase], error) {
	p, err := compileStreamValue(c.elem, t)
	if err != nil {
		return nil, err
	}
	return streamDerivedPointerPlan{elemType: c.typ.Elem(), ctyp: t, plan: p}, nil
}
func (c streamDerivedPointer) Reset(dst *erasedBase) {
	if dst != nil {
		*(*unsafe.Pointer)(unsafe.Pointer(dst)) = nil
	}
}
func (p streamDerivedPointerPlan) Reset(dst *erasedBase) {
	if dst != nil {
		*(*unsafe.Pointer)(unsafe.Pointer(dst)) = nil
	}
}
func (p streamDerivedPointerPlan) DecodeInto(r *StreamValueReader, dst *erasedBase) error {
	if dst == nil {
		return r.fail(typeValidation("destination", "nil pointer destination"))
	}
	if err := r.check(); err != nil {
		return err
	}
	if !r.matches(p.ctyp) {
		return r.fail(typeValidation("type", "compiled pointer metadata changed"))
	}
	slot := (*unsafe.Pointer)(unsafe.Pointer(dst))
	*slot = nil
	if r.state == CellNull {
		return r.RequireEnd()
	}
	v := reflect.New(p.elemType).UnsafePointer()
	p.plan.Reset((*erasedBase)(v))
	if err := p.plan.DecodeInto(r, (*erasedBase)(v)); err != nil {
		return err
	}
	*slot = v
	return nil
}

// streamDerivedNullable decodes a Nullable[E], NULL as invalid, as
// StreamNullable does, or a BindValue[E], NULL as BindNull. Both hold the
// value first and a one-byte state at valid: 0 when reset (invalid, or
// UNSET), 1 for a value (Valid, or bindPresent) and null for NULL.
type streamDerivedNullable struct {
	elem  StreamDecoder[erasedBase]
	valid uintptr // the offset of Valid, or of BindValue's state
	null  uint8   // the state of NULL: 0 for Nullable, bindNull for BindValue
}
type streamDerivedNullablePlan struct {
	plan  CompiledStreamValue[erasedBase]
	ctyp  DataType
	valid uintptr
	null  uint8
}

func (c streamDerivedNullable) Compile(t DataType) (CompiledStreamValue[erasedBase], error) {
	p, err := compileStreamValue(c.elem, t)
	if err != nil {
		return nil, err
	}
	plan := streamDerivedNullablePlan{valid: c.valid, null: c.null, ctyp: t, plan: p}
	if c.null != 0 {
		return streamDerivedBindPlan{plan}, nil
	}
	return plan, nil
}

// streamDerivedBindPlan is the plan of a BindValue, which decodes NULL as
// BindNull rather than reset, so a struct mapping passes NULL to it.
type streamDerivedBindPlan struct{ streamDerivedNullablePlan }

func (streamDerivedBindPlan) decodesNull() {}
func (c streamDerivedNullable) Reset(dst *erasedBase) {
	if dst != nil {
		// Value is Nullable's first field, at the value's address.
		c.elem.Reset(dst)
		*(*uint8)(unsafe.Add(unsafe.Pointer(dst), c.valid)) = 0
	}
}
func (p streamDerivedNullablePlan) Reset(dst *erasedBase) {
	if dst != nil {
		p.plan.Reset(dst)
		*(*uint8)(unsafe.Add(unsafe.Pointer(dst), p.valid)) = 0
	}
}
func (p streamDerivedNullablePlan) DecodeInto(r *StreamValueReader, dst *erasedBase) error {
	if dst == nil {
		return r.fail(typeValidation("destination", "nil nullable destination"))
	}
	if err := r.check(); err != nil {
		return err
	}
	if !r.matches(p.ctyp) {
		return r.fail(typeValidation("type", "compiled nullable metadata changed"))
	}
	p.Reset(dst)
	if r.state == CellNull {
		*(*uint8)(unsafe.Add(unsafe.Pointer(dst), p.valid)) = p.null
		return r.RequireEnd()
	}
	if err := p.plan.DecodeInto(r, dst); err != nil {
		return err
	}
	*(*uint8)(unsafe.Add(unsafe.Pointer(dst), p.valid)) = 1
	return nil
}

// streamDecoderError is the error of a field type no stream decoder is
// derived for: it names the type that needs one, inside the field's, and
// the field type that decodes its column instead where there is one.
func streamDecoderError(field, typ reflect.Type) error {
	in := ""
	if field != typ {
		in = ", in " + field.String()
	}
	if hint := streamTypeHint(typ); hint != "" {
		return fmt.Errorf("StreamRowOf has no stream decoder for type %s%s; %s", typ, in, hint)
	}
	if field == typ {
		return fmt.Errorf("StreamRowOf has no stream decoder for type %s; pass cql.WithStreamDecoder with a cql.StreamDecoder[%s]", typ, typ)
	}
	return fmt.Errorf("StreamRowOf has no stream decoder for type %s%s; pass cql.WithStreamDecoder with a cql.StreamDecoder[%s], or one of the whole field's type", typ, in, typ)
}

// streamTypeHint names the field type StreamRowOf decodes the column of a
// type RowOf maps, but StreamRowOf does not, into.
func streamTypeHint(typ reflect.Type) string {
	switch {
	case typ == reflect.TypeFor[Varint]() || typ == reflect.TypeFor[*big.Int]() || typ == reflect.TypeFor[big.Int]():
		return "decode varint into a []byte field tagged `stream=VarintBytes`, the big-endian two's-complement integer"
	case typ == reflect.TypeFor[Text]():
		return "decode text and ascii into a string field, or a []byte field tagged `stream=TextBytes`"
	case typ == reflect.TypeFor[Bytes]():
		return "decode blob into a []byte field, which reuses its storage across rows"
	case genericOf(typ, pairName):
		return "decode a two-member tuple into a struct of two fields, which StreamRowOf maps as a tuple"
	}
	return ""
}

// streamCQLCodecError is the error of a field type that has, or is
// derived from a type that has, a CQLCodec method: that codec decodes
// whole values, not streams. For a struct, the documented UDT idiom, it
// spells the stream decoder that decodes the UDT by the struct's fields.
func streamCQLCodecError(field reflect.Type) error {
	typ := cqlCodecHolder(field)
	if typ == nil {
		typ = field
	}
	name := typ.Name()
	if name == "" {
		name = typ.String()
	}
	if typ.Kind() == reflect.Struct {
		return fmt.Errorf("type %s has a CQLCodec method, whose codec decodes whole values, not streams; decode it as a UDT with cql.WithStreamDecoder(cql.StreamUDT(cql.StreamRowOf[%s](), cql.UDTName(\"\", %q))), or pass cql.WithStreamDecoder with another cql.StreamDecoder[%s]", typ, name, structmap.SnakeCase(name), name)
	}
	return fmt.Errorf("type %s has a CQLCodec method, whose codec decodes whole values, not streams; pass cql.WithStreamDecoder with a cql.StreamDecoder[%s]", typ, name)
}

// cqlCodecHolder returns t, or the type t is derived from, that has a
// CQLCodec method, as hasCQLCodec finds it, or nil.
func cqlCodecHolder(t reflect.Type) reflect.Type {
	if ownCQLCodec(t) {
		return t
	}
	switch t.Kind() {
	case reflect.Slice, reflect.Array, reflect.Pointer:
		return cqlCodecHolder(t.Elem())
	case reflect.Map:
		if h := cqlCodecHolder(t.Key()); h != nil {
			return h
		}
		return cqlCodecHolder(t.Elem())
	case reflect.Struct:
		if derivedForm(t) {
			for i := range t.NumField() {
				if h := cqlCodecHolder(t.Field(i).Type); h != nil {
					return h
				}
			}
		}
	}
	return nil
}

// ownCQLCodec reports whether t itself has a CQLCodec method.
func ownCQLCodec(t reflect.Type) bool {
	_, ok := reflect.PointerTo(t).MethodByName("CQLCodec")
	return ok
}

// streamLeaf is a field's `stream=` tag naming a leaf decoder, which
// applies to the leaves of the field's type it decodes, as a `codec=` tag
// naming a leaf codec does in RowOf; used records whether one did.
type streamLeaf struct {
	name string
	used bool
}

// value derives the decoder of a value of type typ, part of a field of
// type field, from its parts: the built-in decoder leaf names, an
// option's (WithStreamDecoder, at any depth) or the built-in default
// decoder of typ itself, else a slice, array, map, pointer, Nullable or
// struct of its parts. kind picks the sequence kind of an outermost slice
// or array: anySequence, or the kind a `stream=List`, `stream=Set` or
// `stream=Vector` tag names. A type with, or derived from one with, a
// CQLCodec method takes no built-in decoder by its layout.
func (s *streamDeriver) value(field, typ reflect.Type, kind Kind, leaf *streamLeaf) (StreamDecoder[erasedBase], error) {
	if kind == anySequence {
		entries := builtinsFor(s.builtins, typ)
		if hasCQLCodec(typ) {
			entries = nil
		}
		if leaf.name != "" {
			for _, e := range entries {
				if e.value != nil && slices.Contains(e.Names, leaf.name) {
					leaf.used = true
					return e.value, nil
				}
			}
		}
		if e, ok := s.options[typ]; ok && e.value != nil {
			return e.value, nil
		}
		for _, e := range entries {
			// With a leaf tag a composite built-in, such as []string's
			// StreamSlice(StreamString), gives way to the derivation, which
			// applies the tag to its leaves.
			if e.Default && e.value != nil && (leaf.name == "" || !strings.Contains(e.DecoderSrc, "(")) {
				return e.value, nil
			}
		}
	}
	if ownCQLCodec(typ) {
		return nil, streamCQLCodecError(typ)
	}
	switch {
	case recordStruct(typ):
		dec, ok, err := s.recordValue(typ)
		if err != nil || ok {
			return dec, err
		}
	case genericOf(typ, nullableName):
		valid, _ := typ.FieldByName("Valid")
		inner, _ := typ.FieldByName("Value")
		elem, err := s.value(field, inner.Type, anySequence, leaf)
		if err != nil {
			return nil, err
		}
		return streamDerivedNullable{valid: valid.Offset, elem: elem}, nil
	case genericOf(typ, bindName) && field == typ:
		// A BindValue reads back as RowOf reads it: a value as Bind(v),
		// NULL as BindNull, and a column not selected as UNSET.
		elem, err := s.value(field, typ.Field(0).Type, anySequence, leaf)
		if err != nil {
			return nil, err
		}
		return streamDerivedNullable{valid: typ.Field(1).Offset, null: uint8(bindNull), elem: elem}, nil
	}
	switch typ.Kind() {
	case reflect.Array:
		if kind == anySequence && byteArrayType(typ) {
			// An array of bytes decodes a blob of its length and, of 16
			// bytes, a uuid or a timeuuid as UUID does, as RowOf maps it;
			// UUID has its layout.
			dec := streamByteArray{typ: typ}
			if typ.Len() == 16 {
				uuid, err := s.value(field, reflect.TypeFor[UUID](), anySequence, leaf)
				if err != nil {
					return nil, err
				}
				dec.uuid = uuid
			}
			return dec, nil
		}
		fallthrough
	case reflect.Slice:
		elem, err := s.value(field, typ.Elem(), anySequence, leaf)
		if err != nil {
			return nil, err
		}
		length := -1
		if typ.Kind() == reflect.Array {
			length = typ.Len()
		}
		return streamDerivedSlice{typ: typ, elem: elem, kind: kind, length: length}, nil
	case reflect.Pointer:
		elem, err := s.value(field, typ.Elem(), anySequence, leaf)
		if err != nil {
			return nil, err
		}
		return streamDerivedPointer{typ: typ, elem: elem}, nil
	case reflect.Map:
		key, err := s.value(field, typ.Key(), anySequence, leaf)
		if err != nil {
			return nil, err
		}
		if typ.Elem() == emptyStruct {
			return streamDerivedMap{typ: typ, key: key, set: true}, nil
		}
		value, err := s.value(field, typ.Elem(), anySequence, leaf)
		if err != nil {
			return nil, err
		}
		return streamDerivedMap{typ: typ, key: key, value: value}, nil
	}
	return nil, streamDecoderError(field, typ)
}
