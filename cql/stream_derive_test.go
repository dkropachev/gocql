// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/scylladb/gocql/v2/internal/wire"
)

type fourteenthStreamAddress struct {
	Street string
	Zip    int32
}

type fourteenthStreamed struct {
	ID     int64
	M      map[string]string
	L      [][]string
	Tags   map[string]struct{}
	A      []fourteenthStreamAddress
	ByName map[string]fourteenthStreamAddress
	Ptrs   []*int32
	NL     Nullable[[][]int32]
}

// streamGrowRow decodes the row of columns in data with plan into dst,
// with growth allowed as by the default MaxGrowBytes, or with none.
func streamGrowRow[R any](t testing.TB, columns Columns, plan CompiledStreamRow[R], data []byte, dst *R, grow int64) error {
	t.Helper()
	scope, err := wire.NewStream(context.Background(), &streamChunkSource{data: data, step: 3}, int64(len(data)), wire.StreamLimits{MaxDepth: 130, DiscardBytes: 127, GrowBytes: grow})
	if err != nil {
		t.Fatal(err)
	}
	r, err := newStreamRowReader(columns, scope)
	if err != nil {
		t.Fatal(err)
	}
	if err := plan.DecodeInto(r, dst); err != nil {
		return err
	}
	return scope.RequireEnd()
}

// TestStreamRowOfDerived checks that StreamRowOf derives the stream
// decoder of the field types RowOf maps from their parts: maps, sets as
// map[K]struct{}, nested slices, pointer and Nullable elements, and structs
// as UDTs or tuples inside slices and maps, reusing storage between rows.
func TestStreamRowOfDerived(t *testing.T) {
	address := CodecTestMust(UDTType("ks", "address", ColumnSpec{Name: "street", Type: TextType}, ColumnSpec{Name: "zip", Type: IntType}))
	columns := NewColumns(
		ColumnSpec{Name: "id", Type: BigIntType},
		ColumnSpec{Name: "m", Type: MapType(TextType, TextType)},
		ColumnSpec{Name: "l", Type: ListType(ListType(TextType))},
		ColumnSpec{Name: "tags", Type: SetType(TextType)},
		ColumnSpec{Name: "a", Type: ListType(address)},
		ColumnSpec{Name: "by_name", Type: MapType(TextType, address)},
		ColumnSpec{Name: "ptrs", Type: ListType(IntType)},
		ColumnSpec{Name: "nl", Type: ListType(VectorType(IntType, 2))},
	)
	one, two := int32(1), int32(2)
	full := fourteenthStreamed{
		ID:     7,
		M:      map[string]string{"a": "x", "b": "y"},
		L:      [][]string{{"p", "q"}, {}, {"r"}},
		Tags:   map[string]struct{}{"go": {}, "cql": {}},
		A:      []fourteenthStreamAddress{{"main", 1}, {"side", 2}},
		ByName: map[string]fourteenthStreamAddress{"home": {"main", 1}},
		Ptrs:   []*int32{&one, &two},
		NL:     Nullable[[][]int32]{Value: [][]int32{{1, 2}, {3, 4}}, Valid: true},
	}
	plan := CodecTestMust(StreamRowOf[fourteenthStreamed]().Compile(columns))
	var dst fourteenthStreamed
	data := chainBytes(t, encodeTestParams(t, columns, ParamsOf[fourteenthStreamed](), full))
	if err := streamGrowRow(t, columns, plan, data, &dst, 1<<20); err != nil {
		t.Fatal(err)
	}
	// An empty inner list decodes as its slot's storage, truncated: nil for
	// a new slot, where buffered decoding allocates an empty one.
	if len(dst.L) != 3 || len(dst.L[1]) != 0 {
		t.Fatalf("decoded L %#v", dst.L)
	}
	dst.L[1] = []string{}
	if dst.ID != 7 || !reflect.DeepEqual(dst.M, full.M) || !reflect.DeepEqual(dst.L, full.L) || !reflect.DeepEqual(dst.Tags, full.Tags) ||
		!reflect.DeepEqual(dst.A, full.A) || !reflect.DeepEqual(dst.ByName, full.ByName) || !reflect.DeepEqual(dst.NL, full.NL) ||
		len(dst.Ptrs) != 2 || *dst.Ptrs[0] != 1 || *dst.Ptrs[1] != 2 {
		t.Fatalf("decoded %+v, want %+v", dst, full)
	}
	// A smaller row reuses the storage, and NULL maps and sets read as nil.
	outer := &dst.L[:1][0]
	data = chainBytes(t, encodeTestParams(t, columns, ParamsOf[fourteenthStreamed](), fourteenthStreamed{ID: 8, L: [][]string{{"s"}}, A: []fourteenthStreamAddress{{"only", 3}}}))
	if err := streamGrowRow(t, columns, plan, data, &dst, 0); err != nil {
		t.Fatal(err)
	}
	if dst.ID != 8 || dst.M != nil || dst.Tags != nil || dst.ByName != nil || len(dst.Ptrs) != 0 || dst.NL.Valid ||
		len(dst.L) != 1 || len(dst.L[0]) != 1 || dst.L[0][0] != "s" || len(dst.A) != 1 || dst.A[0] != (fourteenthStreamAddress{"only", 3}) {
		t.Fatalf("second row = %+v", dst)
	}
	if &dst.L[0] != outer {
		t.Fatal("the second row did not reuse the slice's storage")
	}

	// A struct maps a tuple element by position.
	tuples := NewColumns(ColumnSpec{Name: "a", Type: ListType(TupleType(TextType, IntType))})
	type tupled struct{ A []fourteenthStreamAddress }
	tuplePlan := CodecTestMust(StreamRowOf[tupled]().Compile(tuples))
	data = chainBytes(t, encodeTestParams(t, tuples, ParamsOf[tupled](), tupled{A: []fourteenthStreamAddress{{"t", 9}}}))
	var tup tupled
	if err := streamGrowRow(t, tuples, tuplePlan, data, &tup, 1<<20); err != nil || len(tup.A) != 1 || tup.A[0] != (fourteenthStreamAddress{"t", 9}) {
		t.Fatalf("tuple elements: %+v, %v", tup, err)
	}

	// Map values share no storage.
	shared := NewColumns(ColumnSpec{Name: "m", Type: MapType(TextType, ListType(IntType))})
	type lists struct{ M map[string][]int32 }
	sharedPlan := CodecTestMust(StreamRowOf[lists]().Compile(shared))
	data = chainBytes(t, encodeTestParams(t, shared, ParamsOf[lists](), lists{M: map[string][]int32{"a": {1}, "b": {2}}}))
	var ls lists
	if err := streamGrowRow(t, shared, sharedPlan, data, &ls, 1<<20); err != nil || !reflect.DeepEqual(ls.M, map[string][]int32{"a": {1}, "b": {2}}) {
		t.Fatalf("map of lists: %+v, %v", ls, err)
	}

	// Without a growth budget, a derived slice fails as a built-in one does.
	nested := NewColumns(ColumnSpec{Name: "l", Type: ListType(ListType(IntType))})
	type nestedRow struct{ L [][]int32 }
	nestedPlan := CodecTestMust(StreamRowOf[nestedRow]().Compile(nested))
	data = chainBytes(t, encodeTestParams(t, nested, ParamsOf[nestedRow](), nestedRow{L: [][]int32{{1}}}))
	var exact nestedRow
	if err := streamGrowRow(t, nested, nestedPlan, data, &exact, 0); !hasErrorType[*StreamCapacityError](err) {
		t.Fatalf("growth without budget: %v", err)
	}

	// A `stream=` tag picks a derived slice's sequence kind.
	type listOnly struct {
		L [][]int32 `cql:"l,stream=List"`
	}
	if _, err := StreamRowOf[listOnly]().Compile(NewColumns(ColumnSpec{Name: "l", Type: SetType(ListType(IntType))})); err == nil {
		t.Fatal("stream=List accepted a set")
	}
	// A type with no decoder names the one to pass.
	type unsupported struct{ C []chan int }
	if err := mappingErr(StreamRowOf[unsupported]()); err == nil || !strings.Contains(err.Error(), "stream decoder for type chan int, in []chan int") || !strings.Contains(err.Error(), "cql.WithStreamDecoder with a cql.StreamDecoder[chan int]") {
		t.Fatalf("unsupported element: %v", err)
	}
	// An option for an element type applies inside the derived type.
	type optioned struct{ L [][]fourteenthWrapped }
	if err := mappingErr(StreamRowOf[optioned]()); err == nil {
		t.Fatal("a struct without mapped fields derived a decoder")
	}
	optionPlan := CodecTestMust(StreamRowOf[optioned](WithStreamDecoder[fourteenthWrapped](fourteenthWrappedDecoder{})).Compile(nested))
	var opt optioned
	if err := streamGrowRow(t, nested, optionPlan, data, &opt, 1<<20); err != nil || len(opt.L) != 1 || len(opt.L[0]) != 1 || opt.L[0][0].v != 101 {
		t.Fatalf("option inside a derived type: %+v, %v", opt, err)
	}
}

// fourteenthWrapped has no mapped field, so only an option decodes it.
type fourteenthWrapped struct{ v int32 }

// fourteenthWrappedDecoder decodes an int as a fourteenthWrapped, adding
// 100 so that a test sees it ran.
type fourteenthWrappedDecoder struct{}
type fourteenthWrappedPlan struct{ base CompiledStreamValue[int32] }

func (fourteenthWrappedDecoder) Compile(t DataType) (CompiledStreamValue[fourteenthWrapped], error) {
	p, err := StreamInt32.Compile(t)
	return fourteenthWrappedPlan{p}, err
}
func (fourteenthWrappedDecoder) Reset(dst *fourteenthWrapped) { *dst = fourteenthWrapped{} }
func (fourteenthWrappedPlan) Reset(dst *fourteenthWrapped)    { *dst = fourteenthWrapped{} }
func (p fourteenthWrappedPlan) DecodeInto(r *StreamValueReader, dst *fourteenthWrapped) error {
	if err := p.base.DecodeInto(r, &dst.v); err != nil {
		return err
	}
	dst.v += 100
	return nil
}

// TestStreamRowOfDerivedAllocs checks that a derived decoder reuses its
// destination: once grown, decoding a row of nested lists and sets
// allocates no more than skipping its columns does. (A UDT's own record
// decoding allocates, derived or not.)
func TestStreamRowOfDerivedAllocs(t *testing.T) {
	columns := NewColumns(ColumnSpec{Name: "l", Type: ListType(ListType(IntType))}, ColumnSpec{Name: "s", Type: ListType(SetType(BigIntType))})
	type row struct {
		L [][]int32
		S [][]int64
	}
	want := row{L: [][]int32{{1, 2}, {3}}, S: [][]int64{{4}}}
	data := chainBytes(t, encodeTestParams(t, columns, ParamsOf[row](), want))
	plan := CodecTestMust(StreamRowOf[row]().Compile(columns))
	var dst row
	if err := streamGrowRow(t, columns, plan, data, &dst, 1<<20); err != nil || !reflect.DeepEqual(dst, want) {
		t.Fatalf("decoded %+v, %v", dst, err)
	}
	derived := testing.AllocsPerRun(50, func() {
		if err := streamGrowRow(t, columns, plan, data, &dst, 0); err != nil {
			t.Fatal(err)
		}
	})
	skip := CodecTestMust(StreamRowOf[struct{}](IgnoreUnknownFields()).Compile(columns))
	var none struct{}
	skipped := testing.AllocsPerRun(50, func() {
		if err := streamGrowRow(t, columns, skip, data, &none, 0); err != nil {
			t.Fatal(err)
		}
	})
	if derived > skipped {
		t.Fatalf("a steady derived row allocates %.1f, skipping it %.1f", derived, skipped)
	}
}

// fourteenthResetRow holds every derived stream decoder form, and itself in
// Kids, whose decoder is derived on first use.
type fourteenthResetRow struct {
	ID   int64
	P    *fourteenthStreamAddress
	PL   *[]string
	M    map[string][]string
	L    [][]string
	N    Nullable[[]string]
	Kids []fourteenthResetRow
}

// TestStreamRowOfDerivedReset checks that the compiled plan and the decoder
// of a derived stream mapping reset every form of field: pointers, maps,
// slices, Nullable and a struct inside itself.
func TestStreamRowOfDerivedReset(t *testing.T) {
	address := CodecTestMust(UDTType("ks", "address", ColumnSpec{Name: "street", Type: TextType}, ColumnSpec{Name: "zip", Type: IntType}))
	columns := NewColumns(
		ColumnSpec{Name: "id", Type: BigIntType},
		ColumnSpec{Name: "p", Type: address},
		ColumnSpec{Name: "pl", Type: ListType(TextType)},
		ColumnSpec{Name: "m", Type: MapType(TextType, ListType(TextType))},
		ColumnSpec{Name: "l", Type: ListType(ListType(TextType))},
		ColumnSpec{Name: "n", Type: ListType(TextType)},
	)
	list := []string{"x", "y"}
	full := fourteenthResetRow{
		ID: 3,
		P:  &fourteenthStreamAddress{"main", 1},
		PL: &list,
		M:  map[string][]string{"k": {"v"}},
		L:  [][]string{{"a"}},
		N:  Nullable[[]string]{Value: []string{"n"}, Valid: true},
	}
	rows := StreamRowOf[fourteenthResetRow]()
	plan := CodecTestMust(rows.Compile(columns))
	data := chainBytes(t, encodeTestParams(t, columns, ParamsOf[fourteenthResetRow](), full))
	var dst fourteenthResetRow
	if err := streamGrowRow(t, columns, plan, data, &dst, 1<<20); err != nil {
		t.Fatal(err)
	}
	if dst.ID != 3 || dst.P == nil || *dst.P != *full.P || dst.PL == nil || !reflect.DeepEqual(*dst.PL, list) ||
		!reflect.DeepEqual(dst.M, full.M) || !reflect.DeepEqual(dst.L, full.L) || !reflect.DeepEqual(dst.N, full.N) {
		t.Fatalf("decoded %+v, want %+v", dst, full)
	}

	plan.Reset(&dst)
	if dst.ID != 0 || dst.P != nil || dst.PL != nil || len(dst.M) != 0 || dst.N.Valid {
		t.Fatalf("plan reset left %+v", dst)
	}

	kid := full
	kid.Kids = []fourteenthResetRow{{ID: 5, P: &fourteenthStreamAddress{"kid", 2}, N: Nullable[[]string]{Valid: true}}}
	dst = fourteenthResetRow{ID: 4, P: full.P, PL: &list, M: map[string][]string{"k": nil}, L: [][]string{{"a"}}, N: full.N, Kids: []fourteenthResetRow{kid}}
	reset, ok := rows.(interface{ Reset(*fourteenthResetRow) })
	if !ok {
		t.Fatalf("%T has no Reset", rows)
	}
	reset.Reset(&dst)
	if dst.ID != 0 || dst.P != nil || dst.PL != nil || len(dst.M) != 0 || dst.N.Valid {
		t.Fatalf("decoder reset left %+v", dst)
	}
}
