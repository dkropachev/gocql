// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"errors"
	"strings"
	"testing"
)

// fifteenthRange is bound by position: the server names both ck markers
// "ck".
type fifteenthRange struct {
	PK   int64
	From int32 `cql:"low"`
	Skip int32 `cql:"-"`
	To   int32
}

// fifteenthUser maps by name.
type fifteenthUser struct {
	ID   int64
	Name string
}

// fifteenthNotNull fails on a NULL name.
type fifteenthNotNull struct {
	ID   int64
	Name string `cql:"name,notnull"`
}

// fifteenthGenerated has a hand-written FieldMapper that lists its fields
// in another order than they are declared in.
type fifteenthGenerated struct {
	A int32
	B string
}

func (fifteenthGenerated) CQLFields() StructFields[fifteenthGenerated] {
	return StructFields[fifteenthGenerated]{
		Params: []InputField[fifteenthGenerated]{
			Param("b", StringCodec, func(v fifteenthGenerated) string { return v.B }),
			Param("a", Int32Codec, func(v fifteenthGenerated) int32 { return v.A }),
		},
		Columns: []OutputField[fifteenthGenerated]{
			Column("b", StringCodec, func(v *fifteenthGenerated) *string { return &v.B }),
			Column("a", Int32Codec, func(v *fifteenthGenerated) *int32 { return &v.A }),
		},
		StreamColumns: []StreamOutputField[fifteenthGenerated]{
			StreamColumn("b", StreamString, func(v *fifteenthGenerated) *string { return &v.B }),
			StreamColumn("a", StreamInt32, func(v *fifteenthGenerated) *int32 { return &v.A }),
		},
	}
}

// fifteenthStale has a FieldMapper generated before its tag changed.
type fifteenthStale struct {
	A int32 `cql:"renamed"`
}

func (fifteenthStale) CQLFields() StructFields[fifteenthStale] {
	return StructFields[fifteenthStale]{
		Params:        []InputField[fifteenthStale]{Param("a", Int32Codec, func(v fifteenthStale) int32 { return v.A })},
		Columns:       []OutputField[fifteenthStale]{Column("a", Int32Codec, func(v *fifteenthStale) *int32 { return &v.A })},
		StreamColumns: []StreamOutputField[fifteenthStale]{StreamColumn("a", StreamInt32, func(v *fifteenthStale) *int32 { return &v.A })},
	}
}

// fifteenthMissing has a FieldMapper that lacks a field.
type fifteenthMissing struct {
	A int32
	B int32
}

func (fifteenthMissing) CQLFields() StructFields[fifteenthMissing] {
	return StructFields[fifteenthMissing]{
		Columns: []OutputField[fifteenthMissing]{Column("a", Int32Codec, func(v *fifteenthMissing) *int32 { return &v.A })},
	}
}

// fifteenthBind has a BindValue field, which Columns decodes with BindDecoder.
type fifteenthBind struct {
	A int32
	B BindValue[int32]
}

func (fifteenthBind) CQLFields() StructFields[fifteenthBind] {
	return StructFields[fifteenthBind]{
		Params: []InputField[fifteenthBind]{
			Param("a", Int32Codec, func(v fifteenthBind) int32 { return v.A }),
			Param("b", BindEncoder(Int32Codec), func(v fifteenthBind) BindValue[int32] { return v.B }),
		},
		Columns: []OutputField[fifteenthBind]{
			Column("a", Int32Codec, func(v *fifteenthBind) *int32 { return &v.A }),
			Column("b", BindDecoder(Int32Codec), func(v *fifteenthBind) *BindValue[int32] { return &v.B }),
		},
	}
}

func fifteenthColumns(t *testing.T, specs ...any) Columns {
	t.Helper()
	columns := make([]ColumnSpec, 0, len(specs)/2)
	for i := 0; i < len(specs); i += 2 {
		columns = append(columns, ColumnSpec{Name: specs[i].(string), Type: specs[i+1].(DataType)})
	}
	return NewColumns(columns...)
}

// TestByPosition checks that ByPosition maps a struct's fields to markers
// and columns by declaration order, requires one field per marker or
// column, gives the mapping a fixed arity and infers unprepared markers.
func TestByPosition(t *testing.T) {
	markers := fifteenthColumns(t, "pk", BigIntType, "ck", IntType, "ck", IntType)
	params := ParamsOf[fifteenthRange](ByPosition())
	if err := CheckMapping(params); err != nil {
		t.Fatal(err)
	}
	body := encodeTestParams(t, markers, params, fifteenthRange{PK: 1, From: 2, Skip: 99, To: 3})
	got, err := decodeRow(CodecTestMust(RowOf[fifteenthRange](ByPosition()).Compile(markers)), newRowReader(markers, body, nil))
	if err != nil || got != (fifteenthRange{PK: 1, From: 2, To: 3}) {
		t.Fatalf("round trip = %+v, %v", got, err)
	}
	// By name, the two ck markers have one field.
	if _, err := ParamsOf[fifteenthRange]().Compile(markers); err == nil {
		t.Fatal("by name: no error")
	}

	short := fifteenthColumns(t, "pk", BigIntType, "ck", IntType)
	for name, compile := range map[string]func() error{
		"ParamsOf":    func() error { _, err := params.Compile(short); return err },
		"RowOf":       func() error { _, err := RowOf[fifteenthRange](ByPosition()).Compile(short); return err },
		"StreamRowOf": func() error { _, err := StreamRowOf[fifteenthRange](ByPosition()).Compile(short); return err },
	} {
		var verr *ValidationError
		if err := compile(); !errors.As(err, &verr) || !strings.Contains(err.Error(), "cql.fifteenthRange has 3 fields") {
			t.Errorf("%s with 2 columns: %v", name, err)
		}
	}
	if _, err := StreamRowOf[fifteenthRange](ByPosition()).Compile(fifteenthColumns(t, "x", BigIntType, "y", IntType, "z", IntType)); err != nil {
		t.Fatalf("StreamRowOf by position: %v", err)
	}

	// A positional struct has a fixed arity: either side of a pair.
	row := fifteenthColumns(t, "id", BigIntType, "name", TextType, "a", BigIntType, "b", IntType, "c", IntType)
	if _, err := PairRows(RowOf[fifteenthUser](), RowOf[fifteenthRange](ByPosition())).Compile(row); err != nil {
		t.Fatalf("positional right side: %v", err)
	}
	if _, err := PairRows(RowOf[fifteenthRange](ByPosition()), RowOf[fifteenthUser]()).Compile(fifteenthColumns(t, "a", BigIntType, "b", IntType, "c", IntType, "id", BigIntType, "name", TextType)); err != nil {
		t.Fatalf("positional left side: %v", err)
	}
	if n, ok := fixedArity(params); !ok || n != 3 {
		t.Fatalf("fixedArity = %d, %v", n, ok)
	}

	// An unprepared or batch statement infers its markers from the fields.
	for _, byName := range []bool{false, true} {
		inferred, ok, err := inferBindMarkers(params, byName)
		if err != nil || !ok || inferred.Len() != 3 {
			t.Fatalf("inferBindMarkers(%v) = %v, %v, %v", byName, inferred, ok, err)
		}
		if c, _ := inferred.At(0); c.Name != "" || !c.Type.Equal(BigIntType) {
			t.Fatalf("marker 0 = %+v", c)
		}
	}

	// A generated mapping binds in declaration order whatever its order.
	gen := fifteenthColumns(t, "x", IntType, "y", TextType)
	genBody := encodeTestParams(t, gen, ParamsOf[fifteenthGenerated](ByPosition()), fifteenthGenerated{A: 5, B: "b"})
	genRow, err := decodeRow(CodecTestMust(RowOf[fifteenthGenerated](ByPosition()).Compile(gen)), newRowReader(gen, genBody, nil))
	if err != nil || genRow != (fifteenthGenerated{A: 5, B: "b"}) {
		t.Fatalf("generated round trip = %+v, %v", genRow, err)
	}
	if _, err := StreamRowOf[fifteenthGenerated](ByPosition()).Compile(gen); err != nil {
		t.Fatalf("generated StreamRowOf: %v", err)
	}

	// ByPosition is one mapping's option.
	if err := CheckMapping(CodecOf[fifteenthRange](ByPosition())); err == nil {
		t.Fatal("CodecOf accepted ByPosition")
	}
	if err := CheckMapping(RowOf[fifteenthRange](Types(ByPosition()))); err == nil {
		t.Fatal("Types accepted ByPosition")
	}
}

// TestOneColumnOfNull checks that OneColumnOf reads NULL as zero unless
// NullAsError, while OneColumn stays strict.
func TestOneColumnOfNull(t *testing.T) {
	null := ValueField{Name: "n", Value: valueMust(ValueOf(BigIntType, CodecOf[*int64](), nil))}
	if v, err := DecodeRow(OneColumnOf[int64](), null); err != nil || v != 0 {
		t.Fatalf("OneColumnOf NULL = %d, %v", v, err)
	}
	if v, err := DecodeRow(OneColumnOf[int64](), ValueField{Name: "n", Value: BigIntValue(4)}); err != nil || v != 4 {
		t.Fatalf("OneColumnOf 4 = %d, %v", v, err)
	}
	if _, err := DecodeRow(OneColumnOf[int64](NullAsError()), null); !errors.Is(err, ErrNull) {
		t.Fatalf("OneColumnOf NullAsError NULL = %v", err)
	}
	if _, err := DecodeRow(OneColumnOf[int64](Types(NullAsError())), null); !errors.Is(err, ErrNull) {
		t.Fatalf("OneColumnOf Types(NullAsError) NULL = %v", err)
	}
	if _, err := DecodeRow(OneColumn(Int64Codec), null); !errors.Is(err, ErrNull) {
		t.Fatalf("OneColumn NULL = %v", err)
	}
	if v, err := DecodeRow(OneColumnOf[*int64](), null); err != nil || v != nil {
		t.Fatalf("OneColumnOf[*int64] NULL = %v, %v", v, err)
	}
	if err := CheckMapping(OneColumnOf[string](NullAsError())); err != nil {
		t.Fatalf("OneColumnOf[string](NullAsError()) = %v", err)
	}
	if err := CheckMapping(OneColumnOf[string](UDTName("ks", "t"))); err == nil {
		t.Fatal("OneColumnOf[string](UDTName) accepted")
	}
	if err := CheckMapping(OneColumnOf[BindValue[int32]]()); err != nil {
		t.Fatalf("OneColumnOf of a BindValue: %v", err)
	}
}

// TestGeneratedNamesChecked checks that a FieldMapper whose names differ
// from the struct's tags fails instead of losing the tags' rules.
func TestGeneratedNamesChecked(t *testing.T) {
	for name, m := range map[string]any{
		"ParamsOf":    ParamsOf[fifteenthStale](),
		"RowOf":       RowOf[fifteenthStale](),
		"StreamRowOf": StreamRowOf[fifteenthStale](),
		"missing":     RowOf[fifteenthMissing](),
	} {
		var verr *ValidationError
		if err := CheckMapping(m); !errors.As(err, &verr) || !strings.Contains(err.Error(), "rerun cqlgen") || !strings.Contains(err.Error(), "CQLFields of cql.fifteenth") {
			t.Errorf("%s: %v", name, err)
		}
	}
	for name, m := range map[string]any{
		"ParamsOf": ParamsOf[fifteenthBind](),
		"RowOf":    RowOf[fifteenthBind](),
		"ordered":  RowOf[fifteenthGenerated](),
	} {
		if err := CheckMapping(m); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// TestMappingErrorsNameGoField checks that struct mapping errors name the
// struct and its Go field.
func TestMappingErrorsNameGoField(t *testing.T) {
	_, err := RowOf[fifteenthUser]().Compile(fifteenthColumns(t, "id", BigIntType, "name", TextType, "extra", IntType))
	if err == nil || !strings.Contains(err.Error(), `result column "extra" has no field in cql.fifteenthUser; add one, or pass cql.IgnoreColumns("extra") or cql.IgnoreUnknownFields()`) {
		t.Fatalf("unmatched column: %v", err)
	}
	_, err = StreamRowOf[fifteenthUser]().Compile(fifteenthColumns(t, "id", BigIntType, "extra", IntType))
	if err == nil || !strings.Contains(err.Error(), `result column "extra" has no field in cql.fifteenthUser`) {
		t.Fatalf("unmatched stream column: %v", err)
	}
	_, err = ParamsOf[fifteenthUser]().Compile(fifteenthColumns(t, "id", BigIntType, "other", IntType))
	if err == nil || !strings.Contains(err.Error(), `bind marker "other" has no field in cql.fifteenthUser`) {
		t.Fatalf("unmatched marker: %v", err)
	}

	var cerr *CodecError
	_, err = RowOf[fifteenthUser]().Compile(fifteenthColumns(t, "id", BigIntType, "name", IntType))
	if !errors.As(err, &cerr) || cerr.GoField != "cql.fifteenthUser.Name" || !strings.Contains(err.Error(), "field cql.fifteenthUser.Name") {
		t.Fatalf("type mismatch: %v", err)
	}
	_, err = ParamsOf[fifteenthUser]().Compile(fifteenthColumns(t, "id", TextType))
	if !errors.As(err, &cerr) || cerr.GoField != "cql.fifteenthUser.ID" {
		t.Fatalf("parameter type mismatch: %v", err)
	}
	_, err = StreamRowOf[fifteenthUser]().Compile(fifteenthColumns(t, "id", TextType))
	if !errors.As(err, &cerr) || cerr.GoField != "cql.fifteenthUser.ID" {
		t.Fatalf("stream type mismatch: %v", err)
	}
	_, err = DecodeRow(RowOf[fifteenthNotNull](),
		ValueField{Name: "id", Value: BigIntValue(1)},
		ValueField{Name: "name", Value: valueMust(ValueOf(TextType, CodecOf[*string](), nil))})
	if !errors.As(err, &cerr) || cerr.GoField != "cql.fifteenthNotNull.Name" || !errors.Is(err, ErrNull) {
		t.Fatalf("decode: %v", err)
	}
	// An explicit mapping names no Go field.
	_, err = Row(Column("id", Int64Codec, func(v *int64) *int64 { return v })).Compile(fifteenthColumns(t, "id", TextType))
	if !errors.As(err, &cerr) || cerr.GoField != "" {
		t.Fatalf("explicit: %v", err)
	}
	if got := (&CodecError{Err: ErrNull, Column: "c", Index: 2, Stage: CodecStageDecode, GoField: "main.T.C"}).Error(); got != "gocql: decode column 2 (c), field main.T.C: value is null" {
		t.Fatalf("Error = %q", got)
	}
}

type fifteenthCustomRows struct{}

func (fifteenthCustomRows) Compile(Columns) (CompiledRow[int32], error) {
	return nil, errors.New("custom")
}
func (fifteenthCustomRows) Clone(v int32) int32 { return v }

// TestCheckMappingWrappers checks that CheckMapping looks through the
// package's wrappers and accepts an opaque custom decoder.
func TestCheckMappingWrappers(t *testing.T) {
	type bad struct{ C chan int }
	toInt := func(v bad) (int32, error) { return 0, nil }
	fromInt := func(v int32) (bad, error) { return bad{}, nil }
	for name, m := range map[string]any{
		"CASDecoder":     CASDecoder(RowOf[bad]()),
		"PairRows left":  PairRows(RowOf[bad](), OneColumn(Int32Codec)),
		"PairRows right": PairRows(OneColumn(Int32Codec), RowOf[bad]()),
		"PairParams":     PairParams(OneParam(Int32Codec), ParamsOf[bad]()),
		"ConvertRows":    ConvertRows(RowOf[bad](), toInt, nil),
		"ConvertParams":  ConvertParams(ParamsOf[bad](), fromInt),
		"OneColumnOf":    OneColumnOf[chan int](),
		"OneParamOf":     OneParamOf[chan int](),
	} {
		if err := CheckMapping(m); err == nil || !strings.Contains(err.Error(), "chan int") {
			t.Errorf("%s: %v", name, err)
		}
	}
	for name, m := range map[string]any{
		"custom":     fifteenthCustomRows{},
		"CASApplied": CASApplied,
		"pair":       PairRows(OneColumn(Int32Codec), fifteenthCustomRows{}),
		"OneParamOf": OneParamOf[int32](),
	} {
		if err := CheckMapping(m); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}
