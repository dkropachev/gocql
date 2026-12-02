// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"errors"
	"strings"
	"testing"
)

type ninBadTag struct {
	ID int64 `cql:"id,bogus"`
}

type ninBadType struct {
	ID    int64
	Extra chan int
}

type ninEmbedded struct{ X int64 }

type ninEmbeddedPointer struct {
	*ninEmbedded
	ID int64
}

type ninNilUnset struct {
	ID int64 `cql:"id,nilunset"`
}

type ninConflictA struct{ X int64 }
type ninConflictB struct{ X int64 }
type ninConflict struct {
	ninConflictA
	ninConflictB
}

type ninRemovedOption struct {
	Name string `cql:"name,nullzero"`
}

type ninAddress struct {
	Street string
	Bad    chan int
}

type ninWithAddress struct {
	ID      int64
	Address ninAddress
}

// TestStructFieldErrors checks that a struct field a mapping cannot map is a
// CodecError of the compile stage naming the field, whose Err is a
// ValidationError of the tag or the type, and whose message has one
// "gocql: " prefix.
func TestStructFieldErrors(t *testing.T) {
	for _, test := range []struct {
		name    string
		mapping any
		goField string
		field   string
		text    string
	}{
		{"bad tag", RowOf[ninBadTag](), "cql.ninBadTag.ID", "tag", `unknown cql tag option "bogus"`},
		{"bad tag params", ParamsOf[ninBadTag](), "cql.ninBadTag.ID", "tag", `unknown cql tag option "bogus"`},
		{"removed option", RowOf[ninRemovedOption](), "cql.ninRemovedOption.Name", "tag", `unknown cql tag option "nullzero"`},
		{"unsupported type", RowOf[ninBadType](), "cql.ninBadType.Extra", "type", "no codec for type chan int"},
		{"unsupported stream type", StreamRowOf[ninBadType](), "cql.ninBadType.Extra", "type", "no stream decoder for type chan int"},
		{"embedded pointer", RowOf[ninEmbeddedPointer](), "cql.ninEmbeddedPointer.ninEmbedded", "type", "embedded pointer field"},
		{"nilunset", ParamsOf[ninNilUnset](), "cql.ninNilUnset.ID", "tag", "nilunset on a field of type int64"},
		{"conflict", RowOf[ninConflict](), "cql.ninConflict.ninConflictB.X", "tag", `both map column "x"`},
		{"nested UDT field", RowOf[ninWithAddress](), "cql.ninAddress.Bad", "type", "no codec for type chan int"},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := CheckMapping(test.mapping)
			var codecErr *CodecError
			if !errors.As(err, &codecErr) {
				t.Fatalf("got %T %v, want a CodecError", err, err)
			}
			if codecErr.Stage != CodecStageCompile || codecErr.Index != -1 || codecErr.Column != "" || codecErr.GoField != test.goField {
				t.Fatalf("got %+v, want GoField %s", codecErr, test.goField)
			}
			var invalid *ValidationError
			if !errors.As(err, &invalid) || invalid.Field != test.field {
				t.Fatalf("got %v, want a ValidationError of %s", err, test.field)
			}
			msg := err.Error()
			if !strings.HasPrefix(msg, "gocql: compile field "+test.goField+": ") || strings.Count(msg, "gocql: ") != 1 || !strings.Contains(msg, test.text) {
				t.Fatalf("message %q", msg)
			}
		})
	}
}

// TestCodecErrorNestedPrefix checks that CodecError drops its cause's own
// "gocql: " prefix.
func TestCodecErrorNestedPrefix(t *testing.T) {
	err := &CodecError{Stage: CodecStageCompile, Index: 0, Column: "id", GoField: "main.R.ID", Err: typeValidation("type", "int64 does not decode text")}
	if got, want := err.Error(), "gocql: compile column 0 (id), field main.R.ID: invalid type: int64 does not decode text"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	if got := (&CodecError{Index: -1}).Error(); got != "gocql:  row: <nil>" {
		t.Fatalf("nil Err: %q", got)
	}
}

// TestCheckMappingNested checks that CheckMapping finds a deferred error
// inside explicit fields, record codecs and statements.
func TestCheckMappingNested(t *testing.T) {
	type row struct {
		C chan int
		A ninAddress
	}
	bad := CodecOf[chan int]()
	badUDT := UDTCodec(ParamsOf[ninAddress](), RowOf[ninAddress]())
	for name, m := range map[string]any{
		"Row":                Row(Column("c", bad, func(r *row) *chan int { return &r.C })),
		"RowWithReset":       RowWithReset(func(*row) {}, Column("c", bad, func(r *row) *chan int { return &r.C })),
		"Params":             Params(Param("c", Encoder[chan int](bad), func(r row) chan int { return r.C })),
		"UDTCodec":           badUDT,
		"TupleCodec":         TupleCodec(ParamsOf[ninAddress](), RowOf[ninAddress]()),
		"UDTEncoder":         UDTEncoder(ParamsOf[ninAddress]()),
		"UDTDecoder":         UDTDecoder(RowOf[ninAddress]()),
		"TupleEncoder":       TupleEncoder(ParamsOf[ninAddress]()),
		"TupleDecoder":       TupleDecoder(RowOf[ninAddress]()),
		"Column of a UDT":    Row(Column("a", Decoder[ninAddress](badUDT), func(r *row) *ninAddress { return &r.A })),
		"StreamUDT":          StreamUDT(StreamRowOf[ninAddress]()),
		"StreamTuple":        StreamTuple(StreamRowOf[ninAddress]()),
		"StreamRow":          StreamRow(StreamColumn("a", StreamUDT(StreamRowOf[ninAddress]()), func(r *row) *ninAddress { return &r.A })),
		"StreamRowWithReset": StreamRowWithReset(func(*row) {}, StreamColumn("a", StreamUDT(StreamRowOf[ninAddress]()), func(r *row) *ninAddress { return &r.A })),
		"Statement":          Select("SELECT a FROM t WHERE id = ?", OneParamOf[int64](), RowOf[ninAddress]()),
		"Statement params":   Write("INSERT INTO t (a) VALUES (?)", ParamsOf[ninAddress]()),
		"StreamStatement":    StreamSelect("SELECT a FROM t", ParamEncoder[EmptyParams](nil), StreamRowOf[ninAddress]()),
	} {
		if err := CheckMapping(m); err == nil || !strings.Contains(err.Error(), "chan int") {
			t.Errorf("%s: %v", name, err)
		}
	}
	good := Select("SELECT id FROM t WHERE id = ?", OneParamOf[int64](), OneColumnOf[int64]())
	if err := CheckMapping(good); err != nil {
		t.Fatalf("good statement: %v", err)
	}
	if err := CheckMapping(UDTCodec(ParamsOf[streamFixture](), RowOf[streamFixture](), UDTName("ks", "t"))); err != nil {
		t.Fatalf("good UDT codec: %v", err)
	}
	if err := CheckMapping(UDTCodec(ParamsOf[streamFixture](), RowOf[streamFixture](), ReuseBuffers())); err == nil {
		t.Fatal("UDTCodec option error not reported")
	}
	if err := CheckMapping(StreamUDT(StreamRowOf[streamFixture](), ReuseBuffers())); err == nil {
		t.Fatal("StreamUDT option error not reported")
	}
}

type ninBindRow struct {
	ID   int64
	Name BindValue[string]
	Note BindValue[string]
	Gone BindValue[int32]
}

// TestBindValueReadsBack checks that RowOf, StreamRowOf, OneColumnOf and
// BindDecoder read a BindValue back: a value as Bind(v), NULL as BindNull,
// and a column not selected as UNSET.
func TestBindValueReadsBack(t *testing.T) {
	want := ninBindRow{ID: 1, Name: Bind("ada"), Note: BindNull[string]()}
	got, err := DecodeRow(RowOf[ninBindRow](),
		ValueField{Name: "id", Value: BigIntValue(1)},
		ValueField{Name: "name", Value: TextValue("ada")},
		ValueField{Name: "note", Value: NullValueOf(TextType)})
	if err != nil || got != want {
		t.Fatalf("RowOf: %+v, %v", got, err)
	}
	columns := NewColumns(
		ColumnSpec{Name: "id", Type: BigIntType},
		ColumnSpec{Name: "name", Type: TextType},
		ColumnSpec{Name: "note", Type: TextType},
	)
	data := chainBytes(t, encodeTestParams(t, columns, ParamsOf[ninBindRow](), want))
	var streamed ninBindRow
	streamDecodeRow(t, columns, StreamRowOf[ninBindRow](), data, &streamed)
	if streamed != want {
		t.Fatalf("StreamRowOf: %+v", streamed)
	}
	if v, err := DecodeRow(OneColumnOf[BindValue[string]](), ValueField{Name: "x", Value: NullValueOf(TextType)}); err != nil || v != BindNull[string]() {
		t.Fatalf("OneColumnOf: %+v, %v", v, err)
	}
	dec := BindDecoder(StringCodec)
	if v, err := ValueAs(TextValue("x"), dec); err != nil || v != Bind("x") {
		t.Fatalf("BindDecoder: %+v, %v", v, err)
	}
	if v, err := ValueAs(NullValueOf(TextType), dec); err != nil || v != BindNull[string]() {
		t.Fatalf("BindDecoder NULL: %+v, %v", v, err)
	}
	if v, err := dec.(NullDecoder[BindValue[string]]).DecodeNull(TextType); err != nil || v != BindNull[string]() {
		t.Fatalf("DecodeNull: %+v, %v", v, err)
	}
	if v := dec.Clone(Bind("y")); v != Bind("y") {
		t.Fatalf("Clone: %+v", v)
	}
	if v := dec.Clone(BindUnset[string]()); v != BindUnset[string]() {
		t.Fatalf("Clone UNSET: %+v", v)
	}
	views := BindDecoder(BytesViewCodec)
	bound := Bind(BorrowBytes([]byte("view")))
	views.(interface{ detachValue(*BindValue[Bytes]) }).detachValue(&bound)
	if v, _ := bound.Get(); !must(v.Equal([]byte("view"))) {
		t.Fatalf("detach: %+v", bound)
	}
	if err := dec.CheckType(IntType); err == nil {
		t.Fatal("BindDecoder(StringCodec) accepted int")
	}
	type row struct{ B BindValue[string] }
	if got, err := DecodeRow(Row(Column("b", dec, func(r *row) *BindValue[string] { return &r.B })), ValueField{Name: "b", Value: TextValue("z")}); err != nil || got.B != Bind("z") {
		t.Fatalf("Column: %+v, %v", got, err)
	}
	if v := CodecOf[BindValue[string]]().Clone(BindNull[string]()); v != BindNull[string]() {
		t.Fatalf("CodecOf Clone: %+v", v)
	}
}

type ninMoney int64

type ninMoneyEncoder struct{}

func (ninMoneyEncoder) CheckType(t DataType) error { return Int64Codec.CheckType(t) }
func (ninMoneyEncoder) Encode(w *ValueWriter, v ninMoney) error {
	return Int64Codec.Encode(w, int64(v)*100)
}

// TestOneParamOfWithEncoder checks that OneParamOf applies WithEncoder, to
// the types derived from its type too, and that an option error names the
// constructor called.
func TestOneParamOfWithEncoder(t *testing.T) {
	markers := NewColumns(ColumnSpec{Name: "amounts", Type: ListType(BigIntType)})
	values, err := EncodeParams(OneParamOf[[]ninMoney](WithEncoder[ninMoney](ninMoneyEncoder{})), markers, []ninMoney{1, 2})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := ValueAs(values[0].Value, ListCodec(Int64Codec)); err != nil || len(got) != 2 || got[0] != 100 || got[1] != 200 {
		t.Fatalf("got %v, %v", got, err)
	}
	for name, test := range map[string]struct {
		mapping any
		want    string
	}{
		"OneParamOf":  {OneParamOf[int64](ReuseBuffers()), "invalid ReuseBuffers: OneParamOf does not apply it"},
		"OneColumnOf": {OneColumnOf[int64](WithEncoder(Int64Codec)), "invalid WithEncoder: OneColumnOf does not apply it"},
		"CodecOf":     {CodecOf[int64](WithEncoder(Int64Codec)), "invalid WithEncoder: CodecOf does not apply it"},
	} {
		if err := CheckMapping(test.mapping); err == nil || err.Error() != "gocql: "+test.want {
			t.Errorf("%s: %v", name, err)
		}
	}
}

type ninUser struct {
	ID    int64
	Name  string
	Email *string
	Seen  BindValue[int32]
}

// TestEncodeParams checks EncodeParams, DecodeRow's counterpart.
func TestEncodeParams(t *testing.T) {
	markers := NewColumns(
		ColumnSpec{Name: "id", Type: BigIntType},
		ColumnSpec{Name: "name", Type: TextType},
		ColumnSpec{Name: "email", Type: TextType},
		ColumnSpec{Name: "seen", Type: IntType},
	)
	values, err := EncodeParams(ParamsOf[ninUser](), markers, ninUser{ID: 7, Name: "ada"})
	if err != nil {
		t.Fatal(err)
	}
	if len(values) != 4 || values[0].Name != "id" || values[3].Name != "seen" {
		t.Fatalf("got %+v", values)
	}
	if v, err := ValueAs(values[0].Value, Int64Codec); err != nil || v != 7 {
		t.Fatalf("id: %v, %v", v, err)
	}
	if v, err := ValueAs(values[1].Value, StringCodec); err != nil || v != "ada" {
		t.Fatalf("name: %v, %v", v, err)
	}
	if !values[2].Value.IsNull() || !values[2].Value.Type().Equal(TextType) {
		t.Fatalf("email: %+v", values[2].Value)
	}
	if values[3].Value.State() != CellUnset {
		t.Fatalf("seen: %+v", values[3].Value)
	}
	// The Values decode back through DecodeRow.
	back, err := DecodeRow(RowOf[ninUser](), values[:3]...)
	if err != nil || back.ID != 7 || back.Name != "ada" || back.Email != nil {
		t.Fatalf("DecodeRow: %+v, %v", back, err)
	}
	if _, err := EncodeParams[ninUser](nil, markers, ninUser{}); err == nil {
		t.Fatal("nil encoder accepted")
	}
	if _, err := EncodeParams(ParamsOf[ninBadType](), markers, ninBadType{}); err == nil {
		t.Fatal("bad mapping accepted")
	}
	if _, err := EncodeParams(OneParamOf[string](), NewColumns(ColumnSpec{Name: "x", Type: IntType}), "x"); err == nil {
		t.Fatal("type mismatch accepted")
	}
}
