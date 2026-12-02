// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

// MapRows decodes each row into a map from column name to the column's
// value, as DynamicRow.Map returns it: the natural Go type of its kind,
// owning its storage, or nil for NULL. It suits a query whose columns are
// known only at run time and code ported from v1's MapScan; collect the
// rows with gocql.Collect(p.All(ctx, v, nil)) for a []map[string]any. A
// result that holds a column name more than once fails to compile: read it
// with DynamicRows, by position.
var MapRows RowDecoder[map[string]any] = mapRowsCodec{}

type mapRowsCodec struct{}
type mapRowsPlan struct{ dynamic dynamicRowsPlan }

func (mapRowsCodec) Compile(columns Columns) (CompiledRow[map[string]any], error) {
	plan, err := dynamicRowsCodec{}.Compile(columns)
	if err != nil {
		return nil, err
	}
	dynamic := plan.(dynamicRowsPlan)
	for i, col := range columnSlice(columns) {
		if dynamic.lookup[col.Name] < 0 {
			return nil, columnError(CodecStageCompile, i, col.Name, typeValidation("column", "duplicate result name %q: a map holds one value per name; alias the columns, or read them by position with DynamicRows", col.Name))
		}
	}
	return mapRowsPlan{dynamic: dynamic}, nil
}

// Clone returns m: its values own their storage.
func (mapRowsCodec) Clone(m map[string]any) map[string]any { return m }

func (p mapRowsPlan) DecodeInto(r *RowReader, dst *map[string]any) error {
	if dst == nil {
		return typeValidation("destination", "nil map destination")
	}
	*dst = nil
	var row DynamicRow
	if err := p.dynamic.DecodeInto(r, &row); err != nil {
		return err
	}
	m, err := row.Map()
	if err != nil {
		return err
	}
	*dst = m
	return nil
}
func (mapRowsPlan) managesRowDestination() {}
