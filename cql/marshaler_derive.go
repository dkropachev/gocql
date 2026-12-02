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
// text methods, as well as a decimal, varint, uuid, timeuuid or inet column
// through the value's canonical text (see textFormKinds), and a blob column
// through its binary ones, whichever the column is when the plan compiles,
// as TextMarshalerCodec and BinaryMarshalerCodec map it.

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

// marshalerDerived returns the derived codec of t through its marshaling
// methods, or false when *t has neither MarshalText nor MarshalBinary.
func marshalerDerived(t reflect.Type) (derived, bool) {
	p := reflect.PointerTo(t)
	c := marshalerR{
		typ:     t,
		textEnc: p.Implements(textMarshalerType), textDec: p.Implements(textUnmarshalerType),
		binEnc: p.Implements(binaryMarshalerType), binDec: p.Implements(binaryUnmarshalerType),
	}
	if !c.textEnc && !c.binEnc {
		return derived{}, false
	}
	return derived{codec: c, decodes: c.textEnc && c.textDec || c.binEnc && c.binDec}, true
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
		kinds = strings.TrimSuffix(textFormKindNames(), " or inet") + ", inet or blob"
	case c.textEnc && c.textDec:
		kinds = textFormKindNames()
	case c.binEnc && c.binDec:
		kinds = "blob"
	default:
		return nil, typeValidation("type", "%s has a MarshalText or MarshalBinary method but not its Unmarshal counterpart, so it maps no %s column; give it both, a CQLCodec method, or pass cql.WithCodec", c.typ, t)
	}
	return nil, typeValidation("type", "%s maps a %s column through its marshaling methods, not %s", c.typ, kinds, t)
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
