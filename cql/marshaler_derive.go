// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"encoding"
	"reflect"
	"strings"
	"unsafe"
)

// A field type with no other codec that implements encoding.TextMarshaler
// and encoding.TextUnmarshaler, or encoding.BinaryMarshaler and
// encoding.BinaryUnmarshaler, maps a text or ascii column through its
// text methods, as well as a decimal, varint, uuid, timeuuid, inet, date,
// time, timestamp or duration column through the value's canonical text
// (see textFormKinds), and a blob column through its binary ones,
// whichever the column is when the plan compiles, as TextMarshalerCodec
// and BinaryMarshalerCodec map it.
//
// A struct type with any of those methods, such as civil.Date, maps every
// column but a UDT or a tuple through them, and a UDT or a tuple by its
// fields, whichever the column is when the plan compiles (recordMarshalerR):
// so whether its fields are exported does not decide how it maps.

var (
	textMarshalerType     = reflect.TypeFor[encoding.TextMarshaler]()
	textUnmarshalerType   = reflect.TypeFor[encoding.TextUnmarshaler]()
	binaryMarshalerType   = reflect.TypeFor[encoding.BinaryMarshaler]()
	binaryUnmarshalerType = reflect.TypeFor[encoding.BinaryUnmarshaler]()
)

// marshalerR is the rcodec of a type known by reflection through its
// marshaling methods, which *typ has: the text ones for a text or ascii
// column, the binary ones for a blob.
type marshalerR struct {
	typ reflect.Type
	// The methods *typ has.
	textEnc, textDec, binEnc, binDec bool
	// text is set when compiled for a column the text methods map: text,
	// ascii or one of textFormKinds.
	text bool
}

// marshalerOf returns the rcodec of t through the marshaling methods *t
// has, and whether it has any.
func marshalerOf(t reflect.Type) (marshalerR, bool) {
	p := reflect.PointerTo(t)
	c := marshalerR{
		typ:     t,
		textEnc: p.Implements(textMarshalerType), textDec: p.Implements(textUnmarshalerType),
		binEnc: p.Implements(binaryMarshalerType), binDec: p.Implements(binaryUnmarshalerType),
	}
	return c, c.textEnc || c.textDec || c.binEnc || c.binDec
}

// decodes reports whether c decodes some column: it has an Unmarshal
// method and its Marshal counterpart.
func (c marshalerR) decodes() bool { return c.textEnc && c.textDec || c.binEnc && c.binDec }

// marshalerDerived returns the derived codec of t through its marshaling
// methods, or false when *t has neither MarshalText nor MarshalBinary.
func marshalerDerived(t reflect.Type) (derived, bool) {
	c, _ := marshalerOf(t)
	if !c.textEnc && !c.binEnc {
		return derived{}, false
	}
	return derived{codec: c, decodes: c.decodes()}, true
}

// methods names the marshaling methods *typ has, for error messages.
func (c marshalerR) methods() string {
	var names []string
	for _, m := range []struct {
		has  bool
		name string
	}{{c.textEnc, "MarshalText"}, {c.textDec, "UnmarshalText"}, {c.binEnc, "MarshalBinary"}, {c.binDec, "UnmarshalBinary"}} {
		if m.has {
			names = append(names, m.name)
		}
	}
	switch len(names) {
	case 0:
		return "no marshaling methods"
	case 1:
		return "method " + names[0]
	}
	return "methods " + strings.Join(names[:len(names)-1], ", ") + " and " + names[len(names)-1]
}

func (c marshalerR) compile(t DataType, dir rdir) (rcodec, error) {
	enc, dec := dir&encDir != 0, dir&decDir != 0
	switch k := t.Kind(); {
	case k == KindText || k == KindASCII || textFormKind(k):
		if (!enc || c.textEnc) && (!dec || c.textDec) && (c.textEnc || c.textDec) {
			c.text = true
			return c, nil
		}
	case k == KindBlob:
		if (!enc || c.binEnc) && (!dec || c.binDec) && (c.binEnc || c.binDec) {
			c.text = false
			return c, nil
		}
	}
	var kinds string
	switch {
	case c.textEnc && c.textDec && c.binEnc && c.binDec:
		kinds = textFormKindNames("blob")
	case c.textEnc && c.textDec:
		kinds = textFormKindNames()
	case c.binEnc && c.binDec:
		kinds = "blob"
	default:
		return nil, typeValidation("type", "%s has %s but not both of a MarshalText and UnmarshalText or a MarshalBinary and UnmarshalBinary pair, so it maps no %s column through them; give it both of a pair, a CQLCodec method, or pass cql.WithCodec", c.typ, c.methods(), t)
	}
	return nil, typeValidation("type", "%s maps a %s column through its %s, not %s", c.typ, kinds, c.methods(), t)
}

func (c marshalerR) encode(w *ValueWriter, p unsafe.Pointer) error {
	v := reflect.NewAt(c.typ, p).Interface()
	var b []byte
	var err error
	if c.text {
		if b, err = v.(encoding.TextMarshaler).MarshalText(); err == nil {
			if textFormKind(w.Type().Kind()) {
				if err = encodeTextForm(w, b); err != nil {
					return nestedErr(err, "%s", c.typ)
				}
				return nil
			}
			if err = validTextBytes(b, w.Type().Kind() == KindASCII); err != nil {
				return invalidText(err)
			}
		}
	} else {
		b, err = v.(encoding.BinaryMarshaler).MarshalBinary()
	}
	if err != nil {
		return nestedErr(err, "%s", c.typ)
	}
	_, err = w.Write(b)
	return err
}

func (c marshalerR) decode(r ValueReader, p unsafe.Pointer) error {
	if err := requirePresent(r); err != nil {
		return nullAs(err, c.typ)
	}
	// The methods borrow the response's bytes, as the encoding
	// interfaces' contracts allow; only a body in more than one piece is
	// copied.
	b, ok := r.body.Contiguous()
	if !ok {
		b = make([]byte, r.body.Len())
		if _, err := r.body.CopyTo(b); err != nil {
			return err
		}
	}
	v := reflect.NewAt(c.typ, p)
	v.Elem().SetZero()
	var err error
	switch {
	case c.text && textFormKind(r.typ.Kind()):
		if b, err = textFormOf(r.typ.Kind(), b); err != nil {
			return err
		}
		err = v.Interface().(encoding.TextUnmarshaler).UnmarshalText(b)
	case c.text:
		if err = validTextBytes(b, r.typ.Kind() == KindASCII); err != nil {
			return malformedText(err)
		}
		err = v.Interface().(encoding.TextUnmarshaler).UnmarshalText(b)
	default:
		err = v.Interface().(encoding.BinaryUnmarshaler).UnmarshalBinary(b)
	}
	if err != nil {
		return nestedErr(err, "%s", c.typ)
	}
	return nil
}

// clone copies the value as it is, as TextMarshalerCodec does: Unmarshal
// copies what it keeps of the response.
func (c marshalerR) clone(dst, src unsafe.Pointer) {
	if dst != src {
		reflect.NewAt(c.typ, dst).Elem().Set(reflect.NewAt(c.typ, src).Elem())
	}
}

func (c marshalerR) detach(unsafe.Pointer) {}

// recordMarshalerR is the rcodec of a struct type that has marshaling
// methods: a UDT or a tuple column maps by its fields, as a record, and any
// other column through its methods.
type recordMarshalerR struct {
	// record is the struct's record codec, or nil when deriving it failed
	// with recordErr.
	record    rcodec
	recordErr error
	marshal   marshalerR
}

// recordMarshalerDerived returns the derived codec of struct t, with
// marshaling methods m, given its record codec rec, or the error deriving
// it failed with, err.
func recordMarshalerDerived(m marshalerR, rec derived, err error) derived {
	c := recordMarshalerR{record: rec.codec, recordErr: err, marshal: m}
	out := derived{codec: c, decodes: m.decodes()}
	if err == nil {
		out.decodes = out.decodes || rec.decodes
		// The methods encode unless there is only an Unmarshal one.
		out.noEncode = rec.noEncode && !m.textEnc && !m.binEnc
	} else {
		out.noEncode = !m.textEnc && !m.binEnc
	}
	return out
}

func (c recordMarshalerR) compile(t DataType, dir rdir) (rcodec, error) {
	if k := t.Kind(); k == KindUDT || k == KindTuple {
		if c.record == nil {
			return nil, c.recordErr
		}
		return c.record.compile(t, dir)
	}
	return c.marshal.compile(t, dir)
}

// The uncompiled codec compiles for the value's column on each use, as
// recordShape does.

func (c recordMarshalerR) encode(w *ValueWriter, p unsafe.Pointer) error {
	compiled, err := c.compile(w.Type(), encDir)
	if err != nil {
		return err
	}
	return compiled.encode(w, p)
}

func (c recordMarshalerR) decode(r ValueReader, p unsafe.Pointer) error {
	compiled, err := c.compile(r.Type(), decDir)
	if err != nil {
		return err
	}
	return compiled.decode(r, p)
}

// clone and detach of the uncompiled codec copy the value as a record
// would, which keeps the fields' own storage apart.
func (c recordMarshalerR) clone(dst, src unsafe.Pointer) {
	if c.record != nil {
		c.record.clone(dst, src)
		return
	}
	c.marshal.clone(dst, src)
}

func (c recordMarshalerR) detach(p unsafe.Pointer) {
	if c.record != nil {
		c.record.detach(p)
	}
}
