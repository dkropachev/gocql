// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"fmt"
	"math"
	"reflect"
	"unsafe"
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
// row's budget (MaxGrowBytes).
type streamDerivedSlice struct {
	typ  reflect.Type // the slice type
	elem StreamDecoder[erasedBase]
	kind Kind // anySequence, KindList, KindSet or KindVector
}
type streamDerivedSlicePlan struct {
	typ          reflect.Type
	plan         CompiledStreamValue[erasedBase]
	validation   *streamValidationPlan
	ctyp, ctElem DataType
	size         uintptr
	width        int64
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
	return streamDerivedSlicePlan{typ: c.typ, size: c.typ.Elem().Size(), ctyp: t, ctElem: e, plan: plan, validation: validation, width: width}, nil
}
func (c streamDerivedSlice) Reset(dst *erasedBase) {
	if dst == nil {
		return
	}
	h := (*sliceHeader)(unsafe.Pointer(dst))
	size := c.typ.Elem().Size()
	for i := range h.len {
		c.elem.Reset((*erasedBase)(unsafe.Add(h.data, uintptr(i)*size)))
	}
	h.len = 0
}
func (p streamDerivedSlicePlan) Reset(dst *erasedBase) {
	if dst != nil {
		(*sliceHeader)(unsafe.Pointer(dst)).len = 0
	}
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
	h := (*sliceHeader)(unsafe.Pointer(dst))
	if r.state == CellNull && p.ctyp.Kind() != KindVector {
		h.len = 0
		return r.RequireEnd()
	}
	if err := r.present(); err != nil {
		return err
	}
	vector := p.ctyp.Kind() == KindVector
	var count int
	if vector {
		count = int(descriptorOf(p.ctyp).Dimension)
		if p.width > 0 && r.Remaining() != int64(count)*p.width {
			return r.fail(typeValidation("dimension", "incorrect fixed vector body width"))
		}
		if p.width == 0 && r.Remaining() < int64(count) {
			return r.fail(typeValidation("dimension", "vector dimension exceeds available lengths"))
		}
	} else {
		var err error
		if count, err = r.count(4); err != nil {
			return err
		}
	}
	if err := r.reserveErased(dst, p.typ, p.size, int64(count)); err != nil {
		return err
	}
	h.len = count
	for i := range count {
		slot := (*erasedBase)(unsafe.Add(h.data, uintptr(i)*p.size))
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
			return fmt.Errorf("gocql: streaming element %d: %w", i, err)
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
		return r.capacity(n, available)
	}
	extra := (n - int64(available)) * max(int64(size), 1)
	if extra > r.shared.growBytes-r.shared.grown {
		return r.capacity(n, available)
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
			return nil, typeValidation("type", "expected map, got %s", t)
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
			return fmt.Errorf("gocql: streaming map key %d: %w", i, err)
		}
		if !p.set {
			v.SetZero()
			if err := r.child(p.valueType, p.valueValidation, false, func(child *StreamValueReader) error { return p.value.DecodeInto(child, vp) }); err != nil {
				return fmt.Errorf("gocql: streaming map value %d: %w", i, err)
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
// StreamNullable does.
type streamDerivedNullable struct {
	elem  StreamDecoder[erasedBase]
	valid uintptr // the offset of Valid
}
type streamDerivedNullablePlan struct {
	plan  CompiledStreamValue[erasedBase]
	ctyp  DataType
	valid uintptr
}

func (c streamDerivedNullable) Compile(t DataType) (CompiledStreamValue[erasedBase], error) {
	p, err := compileStreamValue(c.elem, t)
	if err != nil {
		return nil, err
	}
	return streamDerivedNullablePlan{valid: c.valid, ctyp: t, plan: p}, nil
}
func (c streamDerivedNullable) Reset(dst *erasedBase) {
	if dst != nil {
		// Value is Nullable's first field, at the value's address.
		c.elem.Reset(dst)
		*(*bool)(unsafe.Add(unsafe.Pointer(dst), c.valid)) = false
	}
}
func (p streamDerivedNullablePlan) Reset(dst *erasedBase) {
	if dst != nil {
		p.plan.Reset(dst)
		*(*bool)(unsafe.Add(unsafe.Pointer(dst), p.valid)) = false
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
		return r.RequireEnd()
	}
	if err := p.plan.DecodeInto(r, dst); err != nil {
		return err
	}
	*(*bool)(unsafe.Add(unsafe.Pointer(dst), p.valid)) = true
	return nil
}

// streamDecoderError is the error of a field type no stream decoder is
// derived for: it names the type that needs one, inside the field's.
func streamDecoderError(field, typ reflect.Type) error {
	if field == typ {
		return fmt.Errorf("StreamRowOf has no stream decoder for type %s; pass cql.WithStreamDecoder with a cql.StreamDecoder[%s]", typ, typ)
	}
	return fmt.Errorf("StreamRowOf has no stream decoder for type %s, in %s; pass cql.WithStreamDecoder with a cql.StreamDecoder[%s], or one of the whole field's type", typ, field, typ)
}

// value derives the decoder of a value of type typ, part of a field of
// type field, from its parts: an option's or the built-in default decoder
// of typ itself, else a slice, map, pointer, Nullable or struct of its
// parts. kind picks the sequence kind of an outermost slice: anySequence,
// or the kind a `stream=List`, `stream=Set` or `stream=Vector` tag names.
func (s *streamDeriver) value(field, typ reflect.Type, kind Kind) (StreamDecoder[erasedBase], error) {
	if kind == anySequence {
		if e, ok := s.options[typ]; ok && e.value != nil {
			return e.value, nil
		}
		if entries := builtinsFor(s.builtins, typ); len(entries) != 0 {
			for _, e := range entries {
				if e.Default && e.value != nil {
					return e.value, nil
				}
			}
		}
	}
	if hasCQLCodec(typ) {
		return nil, fmt.Errorf("type %s has a CQLCodec method, which StreamRowOf cannot use; pass cql.WithStreamDecoder with a cql.StreamDecoder[%s]", typ, typ)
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
		elem, err := s.value(field, inner.Type, anySequence)
		if err != nil {
			return nil, err
		}
		return streamDerivedNullable{valid: valid.Offset, elem: elem}, nil
	}
	switch typ.Kind() {
	case reflect.Slice:
		elem, err := s.value(field, typ.Elem(), anySequence)
		if err != nil {
			return nil, err
		}
		return streamDerivedSlice{typ: typ, elem: elem, kind: kind}, nil
	case reflect.Pointer:
		elem, err := s.value(field, typ.Elem(), anySequence)
		if err != nil {
			return nil, err
		}
		return streamDerivedPointer{typ: typ, elem: elem}, nil
	case reflect.Map:
		key, err := s.value(field, typ.Key(), anySequence)
		if err != nil {
			return nil, err
		}
		if typ.Elem() == emptyStruct {
			return streamDerivedMap{typ: typ, key: key, set: true}, nil
		}
		value, err := s.value(field, typ.Elem(), anySequence)
		if err != nil {
			return nil, err
		}
		return streamDerivedMap{typ: typ, key: key, value: value}, nil
	}
	return nil, streamDecoderError(field, typ)
}
