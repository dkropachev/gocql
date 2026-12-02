// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package structmap

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"unicode"
)

// FieldTag is a struct field's parsed `cql` tag.
type FieldTag struct {
	Column string // column name; the field name in snake_case when untagged
	Codec  string // codec override: a built-in codec name, or (cqlgen only) a Go expression
	Stream string // streaming decoder override, like Codec, for StreamRowOf
	// NotNull fails to decode a NULL cell into the field, with an error
	// matching cql.ErrNull, instead of leaving it zero (notnull).
	NotNull bool
	// NilUnset binds UNSET for a nil pointer, slice or map (nilunset).
	NilUnset bool
}

// ParseFieldTag returns the column mapping of a struct field. ok is false for
// a field that maps to no column: an unexported one, or one tagged "-". An
// unexported field with any other cql tag is an error: the mapping cannot
// reach it, and silently skipping it would hide the column. An error names
// neither the struct nor the field, which the caller names.
func ParseFieldTag(fieldName string, exported bool, tag reflect.StructTag) (FieldTag, bool, error) {
	value, tagged := tag.Lookup("cql")
	if value == "-" {
		return FieldTag{}, false, nil
	}
	if !exported {
		if tagged {
			return FieldTag{}, false, errors.New("tagged unexported field; export it or tag it `cql:\"-\"`")
		}
		return FieldTag{}, false, nil
	}
	parts := splitTag(value)
	result := FieldTag{Column: parts[0]}
	if !tagged || result.Column == "" {
		result.Column = SnakeCase(fieldName)
	}
	for _, option := range parts[1:] {
		key, val, _ := strings.Cut(option, "=")
		switch {
		case key == "codec" && val != "":
			result.Codec = val
		case key == "stream" && val != "":
			result.Stream = val
		case option == "notnull":
			result.NotNull = true
		case option == "nilunset":
			result.NilUnset = true
		default:
			return FieldTag{}, false, fmt.Errorf("unknown cql tag option %q", option)
		}
	}
	return result, true, nil
}

// SnakeCase returns a Go field name in snake_case, as gocqlx maps field
// names: "CreatedAt" is created_at, "UserID" user_id and "HTTPServer"
// http_server. An upper-case letter starts a new word after a lower-case
// letter, or before one when it ends an acronym, and is lowered. Unlike
// gocqlx, an acronym followed by a lone, word-final s, its plural, stays one
// word: "IDs" is ids, "UserIDs" user_ids and "URLs" urls, not i_ds,
// user_i_ds and ur_ls.
func SnakeCase(name string) string {
	runes := []rune(name)
	var b strings.Builder
	b.Grow(len(name) + 4)
	for i, r := range runes {
		if unicode.IsUpper(r) {
			if i > 0 && runes[i-1] != '_' && (unicode.IsLower(runes[i-1]) || i+1 < len(runes) && unicode.IsLower(runes[i+1]) && !pluralAcronym(runes, i)) {
				b.WriteByte('_')
			}
			r = unicode.ToLower(r)
		}
		b.WriteRune(r)
	}
	return b.String()
}

// pluralAcronym reports whether the upper-case letter at i, which a
// lower-case one follows, ends an acronym whose plural s ends the word, as
// the D of "IDs" does: the letter before it is upper case too, and the s is
// followed by no lower-case letter.
func pluralAcronym(runes []rune, i int) bool {
	return unicode.IsUpper(runes[i-1]) && runes[i+1] == 's' && (i+2 == len(runes) || !unicode.IsLower(runes[i+2]))
}

// splitTag splits a tag value at the commas outside brackets, so a codec
// expression such as MapEntriesCodec(StringCodec, Int64) stays one option.
func splitTag(value string) []string {
	var parts []string
	depth, start := 0, 0
	for i, r := range value {
		switch r {
		case '(', '[', '{':
			depth++
		case ')', ']', '}':
			depth--
		case ',':
			if depth == 0 {
				parts = append(parts, value[start:i])
				start = i + 1
			}
		}
	}
	return append(parts, value[start:])
}

// BuiltinFieldType is one Go field type mapped without configuration.
type BuiltinFieldType struct {
	Type reflect.Type
	// TypeSrc, EncoderSrc and DecoderSrc spell the type and codecs in Go
	// source, qualified with "cql." or "netip.".
	TypeSrc, EncoderSrc, DecoderSrc string
	// Names are the codec names a `codec=` tag selects this entry by.
	Names []string
	// Default marks the entry used for Type without a `codec=` tag.
	Default bool
}

// StreamTagOfCodec returns the `stream=` tag StreamRowOf reads a field's
// `codec=` tag as when the field has no `stream=` tag: ListCodec, SetCodec
// and VectorCodec stand for List, Set and Vector, and a leaf codec XCodec for
// the stream decoder StreamX, X, when streamNames has X. ok is false for any
// other codec.
func StreamTagOfCodec(codec string, streamNames map[string]bool) (stream string, ok bool) {
	switch codec {
	case "ListCodec":
		return "List", true
	case "SetCodec":
		return "Set", true
	case "VectorCodec":
		return "Vector", true
	}
	name, cut := strings.CutSuffix(codec, "Codec")
	if !cut || !streamNames[name] {
		return "", false
	}
	return name, true
}

// CodecTagOfStream returns the `codec=` tag ParamsOf and RowOf read a
// field's `stream=` tag as when the field has no `codec=` tag: a leaf stream
// decoder X stands for the codec XCodec, when codecNames has XCodec, as
// stream=TextBytes stands for codec=TextBytesCodec. ok is false for any
// other stream tag, List, Set and Vector included, which do not change a
// buffered mapping.
func CodecTagOfStream(stream string, codecNames map[string]bool) (codec string, ok bool) {
	switch stream {
	case "", "List", "Set", "Vector":
		return "", false
	}
	codec = stream + "Codec"
	if !codecNames[codec] {
		return "", false
	}
	return codec, true
}

// SelectBuiltin picks among the built-in entries for one Go type: the one
// named codec, or the default when codec is empty.
func SelectBuiltin(candidates []BuiltinFieldType, codec string) (int, bool) {
	for i, c := range candidates {
		if codec == "" && c.Default {
			return i, true
		}
		for _, name := range c.Names {
			if codec != "" && name == codec {
				return i, true
			}
		}
	}
	return -1, false
}

// Embedding says how a struct mapping treats an embedded field.
type Embedding int

const (
	EmbedField   Embedding = iota // an embedded non-struct, or a struct with a codec of its own: an ordinary field named after its type
	EmbedFlatten                  // a struct embedded by value: its fields are mapped as the outer struct's
	EmbedSkip                     // tagged `cql:"-"`
)

// EmbeddedField decides how to map an embedded field. Pointer embedding is
// rejected: its fields are not at a fixed offset, and decoding would have to
// allocate a nil one. A struct embedded by value is flattened, unless
// ownCodec reports that its type has a codec of its own (a built-in one,
// such as time.Time's or cql.Decimal's, a CQLCodec method, or marshaling
// methods): then it is one field named after its type, as an embedded
// non-struct is, so an embedded netip.Prefix maps the column prefix. A
// flattened struct's tag other than "-" is rejected, since there is no
// column prefix to give.
func EmbeddedField(name string, tag reflect.StructTag, pointer, isStruct, ownCodec bool) (Embedding, error) {
	value, tagged := tag.Lookup("cql")
	switch {
	case value == "-":
		return EmbedSkip, nil
	case pointer:
		return 0, fmt.Errorf("embedded pointer field %s is not supported; embed it by value or tag it `cql:\"-\"`", name)
	case !isStruct || ownCodec:
		return EmbedField, nil
	case tagged:
		return 0, fmt.Errorf("embedded struct %s is tagged `cql:%q`, but an embedded struct's fields map as the outer struct's, so the tag names no column; to map it as one UDT or tuple column, un-embed it as a named field (%s %s `cql:%q`), or tag it `cql:\"-\"` to skip it", name, value, name, name, value)
	}
	return EmbedFlatten, nil
}

// FieldCandidate is a mapped field found while walking a struct and the
// structs it embeds; Depth counts the embeddings above it.
type FieldCandidate struct {
	Column, Path string
	Depth        int
}

// ConflictError reports two fields at the same depth that map one column.
type ConflictError struct {
	First, Second string // the fields' paths, in declaration order
	Column        string
}

func (e *ConflictError) Error() string {
	return fmt.Sprintf("fields %s and %s both map column %q", e.First, e.Second, e.Column)
}

// ResolveFieldConflicts returns, in order, the candidates that map their
// column, like Go's field promotion: a shallower field hides deeper ones with
// the same column, whatever the order of the fields, and two at the
// shallowest depth of a column are a *ConflictError.
func ResolveFieldConflicts(candidates []FieldCandidate) ([]int, error) {
	best := map[string]int{}
	for i, c := range candidates {
		if j, ok := best[c.Column]; !ok || c.Depth < candidates[j].Depth {
			best[c.Column] = i
		}
	}
	for i, c := range candidates {
		if j := best[c.Column]; j != i && c.Depth == candidates[j].Depth {
			return nil, &ConflictError{First: candidates[min(i, j)].Path, Second: candidates[max(i, j)].Path, Column: c.Column}
		}
	}
	keep := make([]int, 0, len(best))
	for i, c := range candidates {
		if best[c.Column] == i {
			keep = append(keep, i)
		}
	}
	return keep, nil
}
