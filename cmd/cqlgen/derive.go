// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package main

import (
	"fmt"
	"go/ast"
	"go/types"
	"reflect"
	"strconv"

	"github.com/scylladb/gocql/v2/internal/structmap"
)

// sequenceTags are the `codec=` tags that choose the collection kind of the
// outermost slice or array, as package cql's derivation reads them.
var sequenceTags = map[string]string{"ListCodec": "ListCodec", "SetCodec": "SetCodec", "VectorCodec": "VectorCodec"}

// derivedSrc spells a field type's derived codec: codec is the Codec
// expression, empty for a type that only binds parameters, and enc and dec
// the Encoder and Decoder expressions a field uses, which for Nullable are
// NullableEncoder and NullableDecoder. canonical is the Go type the
// expressions code, with every leaf replaced by its table type.
type derivedSrc struct {
	canonical       types.Type
	codec, enc, dec string
}

// typeDeriver derives the codec source of one field's type, applying the
// rules of package cql's reflective derivation (cql/derive.go).
type typeDeriver struct {
	g *generator
	// records holds the structs being checked as records (record), shared
	// with the derivers of their fields.
	records *[]types.Type
	leafTag string // a leaf codec name from the field's `codec=` tag
	tagUsed bool
}

// derive returns the codec source of buffered field type typ with `codec=`
// tag tag, which names a built-in codec or is empty, or false when typ has
// no derived codec.
func (g *generator) derive(typ types.Type, tag string) (derivedSrc, bool, error) {
	d := &typeDeriver{g: g}
	forced := ""
	if name, ok := sequenceTags[tag]; ok {
		forced, d.tagUsed = name, true
	} else {
		d.leafTag = tag
	}
	out, err := d.derive(typ, forced, true)
	if err != nil {
		return derivedSrc{}, false, err
	}
	if out.enc == "" {
		return derivedSrc{}, false, nil
	}
	if tag != "" && !d.tagUsed {
		return derivedSrc{}, false, fmt.Errorf("codec %q is not a built-in for %s", tag, types.TypeString(typ, nil))
	}
	return out, true, nil
}

// leaf returns typ's built-in leaf: the one the tag names, or, unless tagged,
// the default.
func (d *typeDeriver) leaf(typ types.Type, tagged bool) (derivedSrc, bool) {
	var candidates []builtinType
	for _, b := range d.g.builtins {
		if types.Identical(typ, b.typ) {
			candidates = append(candidates, b)
		}
	}
	if len(candidates) == 0 {
		for _, b := range d.g.builtins {
			// A predeclared leaf, such as string, or an unnamed one, such
			// as []byte, as package cql matches them.
			if _, named := b.typ.(*types.Named); !named && sameLayout(typ, b.typ) {
				candidates = append(candidates, b)
			}
		}
	}
	if len(candidates) == 0 {
		if a, ok := typ.Underlying().(*types.Array); ok && a.Len() == 16 && types.Identical(a.Elem().Underlying(), types.Typ[types.Uint8]) {
			for _, b := range d.g.builtins {
				if b.TypeSrc == "cql.UUID" {
					candidates = append(candidates, b)
				}
			}
		}
	}
	if timestampTagged(typ) {
		// codec=TimestampCodec maps an int64 field as package cql does.
		for _, b := range d.g.builtins {
			if b.TypeSrc == "cql.Timestamp" {
				b.Default = false
				candidates = append(candidates, b)
			}
		}
	}
	if len(candidates) == 0 {
		return derivedSrc{}, false
	}
	table := make([]structmap.BuiltinFieldType, len(candidates))
	for i, c := range candidates {
		table[i] = c.BuiltinFieldType
	}
	pick := func(i int) derivedSrc {
		src := d.g.qualify(candidates[i].EncoderSrc)
		return derivedSrc{codec: src, enc: src, dec: src, canonical: candidates[i].typ}
	}
	if d.leafTag != "" {
		if i, ok := structmap.SelectBuiltin(table, d.leafTag); ok {
			d.tagUsed = true
			return pick(i), true
		}
	}
	if tagged {
		return derivedSrc{}, false
	}
	i, _ := structmap.SelectBuiltin(table, "")
	return pick(i), true
}

// cqlCodec reports whether typ has a CQLCodec method, or gets one from this
// run (-udt), and spells the call.
func (d *typeDeriver) cqlCodec(typ types.Type) (derivedSrc, bool) {
	named, ok := types.Unalias(typ).(*types.Named)
	if !ok {
		return derivedSrc{}, false
	}
	has := named.Obj().Pkg() == d.g.pkg && d.g.udts[named.Obj().Name()]
	if !has {
		obj, _, _ := types.LookupFieldOrMethod(types.NewPointer(named), true, named.Obj().Pkg(), "CQLCodec")
		fn, ok := obj.(*types.Func)
		if !ok {
			return derivedSrc{}, false
		}
		sig := fn.Signature()
		if sig.Params().Len() != 0 || sig.Results().Len() != 1 {
			return derivedSrc{}, false
		}
		res, ok := types.Unalias(sig.Results().At(0).Type()).(*types.Named)
		if !ok || res.Obj().Pkg() == nil || res.Obj().Pkg().Path() != cqlPath || res.Obj().Name() != "Codec" || res.TypeArgs().Len() != 1 || !types.Identical(res.TypeArgs().At(0), named) {
			return derivedSrc{}, false
		}
	}
	src := "new(" + types.TypeString(named, d.g.qualifier) + ").CQLCodec()"
	return derivedSrc{codec: src, enc: src, dec: src, canonical: named}, true
}

// cqlGeneric returns the type arguments of typ when it instantiates the cql
// generic type name, such as Nullable.
func cqlGeneric(typ types.Type, name string) (*types.TypeList, bool) {
	named, ok := types.Unalias(typ).(*types.Named)
	if !ok || named.TypeArgs().Len() == 0 {
		return nil, false
	}
	obj := named.Origin().Obj()
	if obj.Pkg() == nil || obj.Pkg().Path() != cqlPath || obj.Name() != name {
		return nil, false
	}
	return named.TypeArgs(), true
}

// instantiate returns the cql generic type name instantiated with args.
func (d *typeDeriver) instantiate(name string, args ...types.Type) (types.Type, error) {
	generic := d.g.cqlPkg.Scope().Lookup(name)
	if generic == nil {
		return nil, fmt.Errorf("cql.%s not found", name)
	}
	return types.Instantiate(nil, generic.Type(), args, false)
}

func (d *typeDeriver) derive(typ types.Type, forced string, top bool) (derivedSrc, error) {
	typ = types.Unalias(typ)
	if forced == "" {
		if out, ok := d.leaf(typ, true); ok {
			return out, nil
		}
		for _, b := range d.g.builtins {
			if types.Identical(typ, b.typ) {
				out, _ := d.leaf(typ, false)
				return out, nil
			}
		}
		if out, ok := d.cqlCodec(typ); ok {
			return out, nil
		}
		if a, ok := typ.Underlying().(*types.Array); ok && types.Identical(a.Elem().Underlying(), types.Typ[types.Uint8]) {
			// An array of bytes maps a blob of its length, and of 16 bytes
			// a uuid or a timeuuid too, as package cql maps it.
			src := fmt.Sprintf("%s.ByteArrayCodec[%s]()", d.g.cqlName, types.TypeString(typ, d.g.qualifier))
			return derivedSrc{codec: src, enc: src, dec: src, canonical: typ}, nil
		}
		if out, ok := d.leaf(typ, false); ok {
			return out, nil
		}
	}
	none := func() (derivedSrc, error) {
		return derivedSrc{}, fmt.Errorf("no codec for type %s; add a `codec=` tag or a CQLCodec method", types.TypeString(typ, nil))
	}
	elemCodec := func(e derivedSrc) (string, error) {
		if e.codec == "" {
			return "", fmt.Errorf("type %s: BindValue maps only a field's own type", types.TypeString(typ, nil))
		}
		return e.codec, nil
	}
	cql := d.g.cqlName
	switch u := typ.Underlying().(type) {
	case *types.Slice:
		elem, err := d.derive(u.Elem(), "", false)
		if err != nil {
			return derivedSrc{}, err
		}
		ec, err := elemCodec(elem)
		if err != nil {
			return derivedSrc{}, err
		}
		ctor := forced
		if ctor == "" {
			ctor = "SliceCodec"
		}
		src := cql + "." + ctor + "(" + ec + ")"
		return derivedSrc{codec: src, enc: src, dec: src, canonical: types.NewSlice(elem.canonical)}, nil
	case *types.Array:
		elem, err := d.derive(u.Elem(), "", false)
		if err != nil {
			return derivedSrc{}, err
		}
		ec, err := elemCodec(elem)
		if err != nil {
			return derivedSrc{}, err
		}
		ctor := forced
		if ctor == "" {
			ctor = "SliceCodec"
		}
		canonical := types.NewArray(elem.canonical, u.Len())
		arr := types.TypeString(canonical, d.g.qualifier)
		sl := types.TypeString(types.NewSlice(elem.canonical), d.g.qualifier)
		n := strconv.FormatInt(u.Len(), 10)
		d.g.imports["fmt"] = importRef{path: "fmt", pkgName: "fmt"}
		src := fmt.Sprintf("%s.ConvertCodec(%s.%s(%s), func(a %s) (%s, error) { return a[:], nil }, func(s %s) (a %s, err error) { if len(s) != %s { return a, fmt.Errorf(\"gocql: %%d elements, %s needs %s\", len(s)) }; return %s(s), nil })",
			cql, cql, ctor, ec, arr, sl, sl, arr, n, arr, n, conversionType(arr))
		return derivedSrc{codec: src, enc: src, dec: src, canonical: canonical}, nil
	}
	if forced != "" {
		return derivedSrc{}, fmt.Errorf("codec %s needs a slice or array, not %s", forced, types.TypeString(typ, nil))
	}
	switch u := typ.Underlying().(type) {
	case *types.Pointer:
		elem, err := d.derive(u.Elem(), "", false)
		if err != nil {
			return derivedSrc{}, err
		}
		ec, err := elemCodec(elem)
		if err != nil {
			return derivedSrc{}, err
		}
		src := cql + ".PointerCodec(" + ec + ")"
		return derivedSrc{codec: src, enc: src, dec: src, canonical: types.NewPointer(elem.canonical)}, nil
	case *types.Map:
		key, err := d.derive(u.Key(), "", false)
		if err != nil {
			return derivedSrc{}, fmt.Errorf("map key: %w", err)
		}
		value, err := d.derive(u.Elem(), "", false)
		if err != nil {
			return derivedSrc{}, fmt.Errorf("map value: %w", err)
		}
		kc, err := elemCodec(key)
		if err != nil {
			return derivedSrc{}, err
		}
		vc, err := elemCodec(value)
		if err != nil {
			return derivedSrc{}, err
		}
		src := cql + ".MapCodec(" + kc + ", " + vc + ")"
		return derivedSrc{codec: src, enc: src, dec: src, canonical: types.NewMap(key.canonical, value.canonical)}, nil
	}
	if args, ok := cqlGeneric(typ, "Nullable"); ok {
		elem, err := d.derive(args.At(0), "", false)
		if err != nil {
			return derivedSrc{}, err
		}
		ec, err := elemCodec(elem)
		if err != nil {
			return derivedSrc{}, err
		}
		canonical, err := d.instantiate("Nullable", elem.canonical)
		if err != nil {
			return derivedSrc{}, err
		}
		return derivedSrc{
			codec: cql + ".NullableCodec(" + ec + ")", enc: cql + ".NullableEncoder(" + elem.enc + ")",
			dec: cql + ".NullableDecoder(" + elem.dec + ")", canonical: canonical,
		}, nil
	}
	if inner, ok := sqlNullable(typ); ok {
		// A database/sql nullable type maps as Nullable of its value, as
		// package cql maps it; it has Nullable's layout, so the accessors
		// convert it through unsafe.Pointer.
		elem, err := d.derive(inner, "", false)
		if err != nil {
			return derivedSrc{}, err
		}
		ec, err := elemCodec(elem)
		if err != nil {
			return derivedSrc{}, err
		}
		canonical, err := d.instantiate("Nullable", elem.canonical)
		if err != nil {
			return derivedSrc{}, err
		}
		return derivedSrc{
			codec: cql + ".NullableCodec(" + ec + ")", enc: cql + ".NullableEncoder(" + elem.enc + ")",
			dec: cql + ".NullableDecoder(" + elem.dec + ")", canonical: canonical,
		}, nil
	}
	if args, ok := cqlGeneric(typ, "BindValue"); ok {
		if !top {
			return derivedSrc{}, fmt.Errorf("type %s: BindValue maps only a field's own type", types.TypeString(typ, nil))
		}
		elem, err := d.derive(args.At(0), "", false)
		if err != nil {
			return derivedSrc{}, err
		}
		canonical, err := d.instantiate("BindValue", elem.canonical)
		if err != nil {
			return derivedSrc{}, err
		}
		out := derivedSrc{enc: cql + ".BindEncoder(" + elem.enc + ")", canonical: canonical}
		if elem.dec != "" {
			out.dec = cql + ".BindDecoder(" + elem.dec + ")"
		}
		return out, nil
	}
	if args, ok := cqlGeneric(typ, "Pair"); ok {
		a, err := d.derive(args.At(0), "", false)
		if err != nil {
			return derivedSrc{}, err
		}
		b, err := d.derive(args.At(1), "", false)
		if err != nil {
			return derivedSrc{}, err
		}
		ac, err := elemCodec(a)
		if err != nil {
			return derivedSrc{}, err
		}
		bc, err := elemCodec(b)
		if err != nil {
			return derivedSrc{}, err
		}
		canonical, err := d.instantiate("Pair", a.canonical, b.canonical)
		if err != nil {
			return derivedSrc{}, err
		}
		src := cql + ".PairCodec(" + ac + ", " + bc + ")"
		return derivedSrc{codec: src, enc: src, dec: src, canonical: canonical}, nil
	}
	if d.marshaler(typ) || d.record(typ) {
		// Any other struct maps a UDT or a tuple of its fields, whichever the
		// column is, as package cql derives it by reflection; a type with
		// marshaling methods maps the other columns through them.
		src := cql + ".CodecOf[" + types.TypeString(typ, d.g.qualifier) + "]()"
		return derivedSrc{codec: src, enc: src, dec: src, canonical: typ}, nil
	}
	return none()
}

// sqlNullTypes are the database/sql nullable types package cql maps as
// Nullable besides the generic sql.Null.
var sqlNullTypes = map[string]bool{
	"NullString": true, "NullInt64": true, "NullInt32": true, "NullInt16": true,
	"NullByte": true, "NullFloat64": true, "NullBool": true, "NullTime": true,
}

// sqlNullable returns the value type of a database/sql nullable type, such
// as sql.Null[V] or sql.NullString, which package cql maps as Nullable of
// it.
func sqlNullable(typ types.Type) (types.Type, bool) {
	named, ok := types.Unalias(typ).(*types.Named)
	if !ok {
		return nil, false
	}
	obj := named.Origin().Obj()
	if obj.Pkg() == nil || obj.Pkg().Path() != "database/sql" || !sqlNullTypes[obj.Name()] && obj.Name() != "Null" {
		return nil, false
	}
	st, ok := named.Underlying().(*types.Struct)
	if !ok || st.NumFields() != 2 || st.Field(1).Name() != "Valid" || !types.Identical(st.Field(1).Type(), types.Typ[types.Bool]) {
		return nil, false
	}
	return st.Field(0).Type(), true
}

// marshaler reports whether package cql maps typ, which has no other codec,
// through its marshaling methods, choosing them by the column's kind when
// the plan compiles, as CodecOf does: a type, not one of package cql's
// own, whose pointer has MarshalText or MarshalBinary, or, for a struct,
// any of those and UnmarshalText and UnmarshalBinary, which maps a UDT or
// a tuple by its fields and any other column through its methods.
func (d *typeDeriver) marshaler(typ types.Type) bool {
	named, ok := typ.(*types.Named)
	if !ok {
		return false
	}
	if obj := named.Obj(); obj.Pkg() != nil && obj.Pkg().Path() == cqlPath && obj.Exported() {
		return false
	}
	names := []string{"MarshalText", "MarshalBinary"}
	if _, ok := named.Underlying().(*types.Struct); ok {
		names = append(names, "UnmarshalText", "UnmarshalBinary")
	}
	methods := types.NewMethodSet(types.NewPointer(named))
	for _, name := range names {
		if methods.Lookup(named.Obj().Pkg(), name) != nil {
			return true
		}
	}
	return false
}

// record reports whether typ is a struct that package cql maps as a UDT or
// a tuple: not one of its own exported types, with at least one mapped
// field, each of which has a derived codec.
func (d *typeDeriver) record(typ types.Type) bool {
	st, ok := typ.Underlying().(*types.Struct)
	if !ok {
		return false
	}
	if named, ok := typ.(*types.Named); ok {
		if obj := named.Obj(); obj.Pkg() != nil && obj.Pkg().Path() == cqlPath && obj.Exported() {
			return false
		}
		for _, b := range d.g.builtins {
			if _, ok := b.typ.Underlying().(*types.Struct); ok && types.ConvertibleTo(typ, b.typ) {
				return false
			}
		}
	}
	if d.records == nil {
		d.records = &[]types.Type{}
	}
	for _, s := range *d.records {
		if types.Identical(s, typ) {
			// A recursive struct, being checked further up.
			return true
		}
	}
	*d.records = append(*d.records, typ)
	defer func() { *d.records = (*d.records)[:len(*d.records)-1] }()
	mapped := 0
	var walk func(st *types.Struct) bool
	walk = func(st *types.Struct) bool {
		for i := range st.NumFields() {
			v, tag := st.Field(i), reflect.StructTag(st.Tag(i))
			if v.Embedded() {
				_, pointer := v.Type().Underlying().(*types.Pointer)
				inner, isStruct := v.Type().Underlying().(*types.Struct)
				embed, err := structmap.EmbeddedField(v.Name(), tag, pointer, isStruct, d.g.embeddedOwnCodec(v.Type()))
				if err != nil {
					return false
				}
				if embed == structmap.EmbedSkip {
					continue
				}
				if embed == structmap.EmbedFlatten {
					if !walk(inner) {
						return false
					}
					continue
				}
			}
			ft, ok, err := structmap.ParseFieldTag(v.Name(), v.Exported(), tag)
			if err != nil {
				return false
			}
			if !ok {
				continue
			}
			if ft.Codec != "" && !d.g.names[ft.Codec] {
				return false // a Go expression, which reflection does not evaluate
			}
			sub := &typeDeriver{g: d.g, records: d.records}
			forced, sequence := sequenceTags[ft.Codec]
			if sequence {
				sub.tagUsed = true
			} else {
				sub.leafTag = ft.Codec
			}
			out, err := sub.derive(v.Type(), forced, false)
			if err != nil || out.codec == "" || ft.Codec != "" && !sub.tagUsed {
				return false
			}
			mapped++
		}
		return true
	}
	return walk(st) && mapped > 0
}

// bufferedCodec picks a field's buffered codec source: a built-in named by
// the tag, else the tag's own Go expression, else the derived default.
// convert is how the accessors convert the field to the type the codec maps,
// when they differ.
func (g *generator) bufferedCodec(file *ast.File, typ types.Type, tag string) (enc, dec string, convert conversion, found bool, err error) {
	typ = types.Unalias(typ)
	if tag == "" || g.names[tag] {
		out, ok, err := g.derive(typ, tag)
		if err != nil {
			if tag != "" {
				return "", "", conversion{}, false, err
			}
			return "", "", conversion{}, false, nil
		}
		if !ok {
			return "", "", conversion{}, false, nil
		}
		if !types.Identical(typ, out.canonical) {
			convert = conversion{src: types.TypeString(out.canonical, g.qualifier), unsafe: !types.Identical(typ.Underlying(), out.canonical)}
		}
		return out.enc, out.dec, convert, true, nil
	}
	if file == nil {
		return "", "", conversion{}, false, fmt.Errorf("codec %q: a codec expression on a field of a struct from another package cannot be resolved here; use WithCodec or generate in that package", tag)
	}
	src, err := g.expression(file, tag, "codec")
	if err != nil {
		return "", "", conversion{}, false, err
	}
	return src, src, conversion{}, true, nil
}
