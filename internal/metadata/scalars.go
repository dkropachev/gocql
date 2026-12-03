// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package metadata

import (
	"maps"
	"strings"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/codec"
	"github.com/scylladb/gocql/v2/internal/cqltype"
	"github.com/scylladb/gocql/v2/metadata"
)

func (InternalV2MetadataText) CheckType(t cql.DataType) error {
	return codec.TextView.CheckType(t)
}
func (InternalV2MetadataText) Decode(r cql.ValueReader) (string, error) {
	text, err := codec.TextView.Decode(r)
	if err != nil {
		return "", err
	}
	return text.Copy()
}
func (InternalV2MetadataText) Clone(v string) string { return v }

func (InternalV2MetadataUUIDString) CheckType(t cql.DataType) error {
	return codec.UUID.CheckType(t)
}
func (InternalV2MetadataUUIDString) Decode(r cql.ValueReader) (string, error) {
	v, e := codec.UUID.Decode(r)
	if e != nil {
		return "", e
	}
	return v.String(), nil
}
func (InternalV2MetadataUUIDString) Clone(v string) string { return v }

func (InternalV2MetadataInt) CheckType(t cql.DataType) error { return codec.Int32.CheckType(t) }
func (InternalV2MetadataInt) Decode(r cql.ValueReader) (int, error) {
	v, e := codec.Int32.Decode(r)
	return int(v), e
}
func (InternalV2MetadataInt) Clone(v int) int { return v }

// v2MetadataDuration reads an int column that counts unit, such as
// gc_grace_seconds, as a time.Duration.
type v2MetadataDuration struct{ unit time.Duration }

func (v2MetadataDuration) CheckType(t cql.DataType) error { return codec.Int32.CheckType(t) }
func (d v2MetadataDuration) Decode(r cql.ValueReader) (time.Duration, error) {
	v, e := codec.Int32.Decode(r)
	return time.Duration(v) * d.unit, e
}
func (v2MetadataDuration) Clone(v time.Duration) time.Duration { return v }

func (v2MetadataKind) CheckType(t cql.DataType) error {
	return (InternalV2MetadataText{}).CheckType(t)
}
func (v2MetadataKind) Decode(r cql.ValueReader) (metadata.ColumnKind, error) {
	v, e := (InternalV2MetadataText{}).Decode(r)
	if e != nil {
		return 0, e
	}
	return columnKindFromSchema(v)
}
func (v2MetadataKind) Clone(v metadata.ColumnKind) metadata.ColumnKind { return v }

func (v2MetadataClusteringOrder) CheckType(t cql.DataType) error {
	return (InternalV2MetadataText{}).CheckType(t)
}

// Decode reads system_schema.columns.clustering_order: "asc" or "desc" for a
// clustering column and "none" for any other.
func (v2MetadataClusteringOrder) Decode(r cql.ValueReader) (metadata.ColumnOrder, error) {
	v, e := (InternalV2MetadataText{}).Decode(r)
	if e != nil {
		return metadata.ColumnOrderNone, e
	}
	return columnOrderFromSchema(v), nil
}
func (v2MetadataClusteringOrder) Clone(v metadata.ColumnOrder) metadata.ColumnOrder { return v }

func columnOrderFromSchema(order string) metadata.ColumnOrder {
	switch strings.ToLower(order) {
	case "asc":
		return metadata.ColumnOrderAsc
	case "desc":
		return metadata.ColumnOrderDesc
	default:
		return metadata.ColumnOrderNone
	}
}

func (v2MetadataStrings) CheckType(t cql.DataType) error {
	if t.Kind() == cql.KindSet {
		return cql.SetDecoder[cql.Text](codec.TextView).CheckType(t)
	}
	return cql.ListDecoder[cql.Text](codec.TextView).CheckType(t)
}
func (v2MetadataStrings) Decode(r cql.ValueReader) ([]string, error) {
	decoder := cql.ListDecoder[cql.Text](codec.TextView)
	if r.Type().Kind() == cql.KindSet {
		decoder = cql.SetDecoder[cql.Text](codec.TextView)
	}
	v, err := decoder.Decode(r)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(v))
	for _, value := range v {
		s, err := value.Copy()
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, nil
}
func (v2MetadataStrings) Clone(v []string) []string { return append([]string(nil), v...) }

// DecodeNull reads a NULL list or set as empty, as the list and set
// decoders it wraps do.
func (v2MetadataStrings) DecodeNull(cql.DataType) ([]string, error) { return []string{}, nil }

func (v2MetadataStringMap) CheckType(t cql.DataType) error {
	return cql.MapEntriesDecoder[cql.Text, cql.Text](codec.TextView, codec.TextView).CheckType(t)
}
func (v2MetadataStringMap) Decode(r cql.ValueReader) (map[string]string, error) {
	v, err := cql.MapEntriesDecoder[cql.Text, cql.Text](codec.TextView, codec.TextView).Decode(r)
	if err != nil {
		return nil, err
	}
	out := make(map[string]string, len(v))
	for _, entry := range v {
		key, err := entry.Key.Copy()
		if err != nil {
			return nil, err
		}
		if _, ok := out[key]; ok {
			return nil, cqltype.TypeValidation("schema map", "duplicate key %q", key)
		}
		if out[key], err = entry.Value.Copy(); err != nil {
			return nil, err
		}
	}
	return out, nil
}
func (v2MetadataStringMap) Clone(v map[string]string) map[string]string { return maps.Clone(v) }

// DecodeNull reads a NULL map as empty, as the map decoder it wraps does.
func (v2MetadataStringMap) DecodeNull(cql.DataType) (map[string]string, error) {
	return map[string]string{}, nil
}

func (v2MetadataExtensions) CheckType(t cql.DataType) error {
	return cql.MapEntriesDecoder[cql.Text, cql.Bytes](codec.TextView, codec.BytesView).CheckType(t)
}
func (v2MetadataExtensions) Decode(r cql.ValueReader) (map[string][]byte, error) {
	v, err := cql.MapEntriesDecoder[cql.Text, cql.Bytes](codec.TextView, codec.BytesView).Decode(r)
	if err != nil {
		return nil, err
	}
	out := make(map[string][]byte, len(v))
	for _, entry := range v {
		key, err := entry.Key.Copy()
		if err != nil {
			return nil, err
		}
		if _, ok := out[key]; ok {
			return nil, cqltype.TypeValidation("schema extensions", "duplicate key %q", key)
		}
		if out[key], err = entry.Value.Copy(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// DecodeNull reads a NULL map as empty, as the map decoder it wraps does.
func (v2MetadataExtensions) DecodeNull(cql.DataType) (map[string][]byte, error) {
	return map[string][]byte{}, nil
}
func (v2MetadataExtensions) Clone(v map[string][]byte) map[string][]byte {
	return cloneV2Extensions(v)
}

// v2MetadataTableFlags reads system_schema.tables.flags, a set of flag
// names, as metadata.TableFlags. A name it does not know is skipped.
type v2MetadataTableFlags struct{}

func (v2MetadataTableFlags) CheckType(t cql.DataType) error { return v2MetadataStrings{}.CheckType(t) }
func (v2MetadataTableFlags) Decode(r cql.ValueReader) (metadata.TableFlags, error) {
	names, err := v2MetadataStrings{}.Decode(r)
	if err != nil {
		return 0, err
	}
	return v2TableFlags(names), nil
}
func (v2MetadataTableFlags) Clone(v metadata.TableFlags) metadata.TableFlags { return v }

// v2TableFlags returns the flags the server spells names.
func v2TableFlags(names []string) metadata.TableFlags {
	var flags metadata.TableFlags
	for _, name := range names {
		switch name {
		case "compound":
			flags |= metadata.TableCompound
		case "dense":
			flags |= metadata.TableDense
		case "super":
			flags |= metadata.TableSuper
		case "counter":
			flags |= metadata.TableCounter
		}
	}
	return flags
}
