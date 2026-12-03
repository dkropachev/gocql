// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"errors"
	"net/netip"
	"strings"
	"testing"
	"time"
)

// TestServerMarkerHints checks that a bind marker the server names, rather
// than naming it after a column, fails with an error naming the fixes, and
// that a field of column x binds the marker in(x).
func TestServerMarkerHints(t *testing.T) {
	type user struct {
		ID   int64
		Name string
	}
	cases := []struct{ marker, want string }{
		{"[ttl]", "[ttl] is the server's name for the marker of USING TTL ?: tag a field `cql:\"[ttl]\"`, name the marker, as in USING TTL :ttl, or, when it is the last marker, bind the struct with cql.PairParams(cql.ParamsOf[cql.user](), cql.OneParamOf[int32]())"},
		{"[timestamp]", "USING TIMESTAMP :ts"},
		{"[limit]", "cql.OneParamOf[int32]()"},
		{"[per_partition_limit]", "PER PARTITION LIMIT ?"},
		{"[json]", "cql.OneParamOf[string]()"},
		{"in(tag)", "the server names the marker of tag IN ? in(tag), and a field of column tag binds it"},
	}
	for _, c := range cases {
		markers := NewColumns(ColumnSpec{Name: "id", Type: BigIntType}, ColumnSpec{Name: c.marker, Type: IntType})
		_, err := EncodeParams(ParamsOf[user](), markers, user{ID: 1})
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v", c.marker, err)
		}
	}
	// An explicit mapping names Param and ParamAt.
	markers := NewColumns(ColumnSpec{Name: "id", Type: BigIntType}, ColumnSpec{Name: "[ttl]", Type: IntType})
	_, err := EncodeParams(Params(Param("id", Int64Codec, func(u user) int64 { return u.ID })), markers, user{})
	if err == nil || !strings.Contains(err.Error(), `bind marker "[ttl]" has no field; map it with cql.Param("[ttl]", ...) or cql.ParamAt(1, ...)`) ||
		strings.Contains(err.Error(), "PairParams") {
		t.Errorf("explicit: %v", err)
	}
	// A tagged field binds the server's name.
	type withTTL struct {
		ID  int64
		TTL int32 `cql:"[ttl]"`
	}
	got, err := EncodeParams(ParamsOf[withTTL](), markers, withTTL{ID: 1, TTL: 60})
	if err != nil || got[1].Value.String() != "60" {
		t.Fatalf("tagged: %v, %v", got, err)
	}
}

// TestInMarkerBindsColumnField checks that a field of column x, by
// reflection or explicit, binds the server's marker in(x), and that a field
// named in(x) takes precedence.
func TestInMarkerBindsColumnField(t *testing.T) {
	markers := NewColumns(ColumnSpec{Name: "pk", Type: TextType}, ColumnSpec{Name: "in(id)", Type: ListType(BigIntType)})
	type byIDs struct {
		PK  string
		IDs []int64 `cql:"id"`
	}
	got, err := EncodeParams(ParamsOf[byIDs](), markers, byIDs{PK: "a", IDs: []int64{1, 2}})
	if err != nil || got[1].Name != "in(id)" || got[1].Value.String() != "[1, 2]" {
		t.Fatalf("ParamsOf: %v, %v", got, err)
	}
	explicit := Params(Param("pk", StringCodec, func(v byIDs) string { return v.PK }), Param("id", ListCodec(Int64Codec), func(v byIDs) []int64 { return v.IDs }))
	if got, err := EncodeParams(explicit, markers, byIDs{PK: "a", IDs: []int64{3}}); err != nil || got[1].Value.String() != "[3]" {
		t.Fatalf("Params: %v, %v", got, err)
	}
	type both struct {
		PK  string
		ID  int64   `cql:"id"`
		IDs []int64 `cql:"in(id)"`
	}
	if got, err := EncodeParams(ParamsOf[both](), markers, both{PK: "a", ID: 9, IDs: []int64{4}}); err != nil || got[1].Value.String() != "[4]" {
		t.Fatalf("tagged in(id): %v, %v", got, err)
	}
}

// TestZeroTimeBindsNull checks that a struct mapping binds the zero
// time.Time and TimeUUID as NULL, the mirror of reading NULL into them as
// zero, so a row read with NULLs writes back, while their codecs used
// directly stay strict.
func TestZeroTimeBindsNull(t *testing.T) {
	type row struct {
		ID        int64
		UpdatedAt time.Time
		Version   TimeUUID
	}
	cols := NewColumns(ColumnSpec{Name: "id", Type: BigIntType}, ColumnSpec{Name: "updated_at", Type: TimestampType}, ColumnSpec{Name: "version", Type: TimeUUIDType})
	r, err := DecodeRow(RowOf[row](), ValueField{Name: "id", Value: BigIntValue(1)},
		ValueField{Name: "updated_at", Value: NullValueOf(TimestampType)}, ValueField{Name: "version", Value: NullValueOf(TimeUUIDType)})
	if err != nil {
		t.Fatal(err)
	}
	got, err := EncodeParams(ParamsOf[row](), cols, r)
	if err != nil || !got[1].Value.IsNull() || !got[2].Value.IsNull() {
		t.Fatalf("zero values: %v, %v", got, err)
	}
	now := time.UnixMilli(1700000000000).UTC()
	v := NewTimeUUID()
	if got, err := EncodeParams(ParamsOf[row](), cols, row{ID: 1, UpdatedAt: now, Version: v}); err != nil || got[1].Value.IsNull() || got[2].Value.IsNull() {
		t.Fatalf("set values: %v, %v", got, err)
	}
	// The codecs used directly, and a field with a codec option, stay strict.
	if _, err := EncodeParams(OneParamOf[time.Time](), NewColumns(ColumnSpec{Name: "t", Type: TimestampType}), time.Time{}); err == nil {
		t.Fatal("OneParamOf bound the zero time")
	}
	if _, err := EncodeParams(ParamsOf[row](WithCodec(TimestampTimeCodec)), cols, r); err == nil {
		t.Fatal("WithCodec bound the zero time")
	}
	// A UDT field binds NULL too.
	type stamp struct{ At time.Time }
	udt := UDTType("ks", "stamp", ColumnSpec{Name: "at", Type: TimestampType})
	value := ValueOf(udt, CodecOf[stamp](), stamp{})
	if err := value.Err(); err != nil {
		t.Fatal(err)
	}
	back, err := ValueAs(value, CodecOf[stamp]())
	if err != nil || !back.At.IsZero() {
		t.Fatalf("UDT round trip: %v, %v", back, err)
	}
	// A pointer to the struct binds the same.
	if got, err := EncodeParams(ParamsOf[*row](), cols, &r); err != nil || !got[1].Value.IsNull() {
		t.Fatalf("ParamsOf[*row]: %v, %v", got, err)
	}
}

// TestNotNullBothWays checks that the notnull tag rejects NULL on decode
// whatever the field's type, and a value that stands for NULL on encode.
func TestNotNullBothWays(t *testing.T) {
	type row struct {
		Name *string           `cql:"name,notnull"`
		N    Nullable[int64]   `cql:"n,notnull"`
		At   time.Time         `cql:"at,notnull"`
		Tags []string          `cql:"tags,notnull"`
		M    map[string]string `cql:"m,notnull"`
	}
	name := "a"
	full := row{Name: &name, N: NonNull(int64(1)), At: time.UnixMilli(1).UTC(), Tags: []string{"x"}, M: map[string]string{"k": "v"}}
	cols := NewColumns(ColumnSpec{Name: "name", Type: TextType}, ColumnSpec{Name: "n", Type: BigIntType}, ColumnSpec{Name: "at", Type: TimestampType},
		ColumnSpec{Name: "tags", Type: ListType(TextType)}, ColumnSpec{Name: "m", Type: MapType(TextType, TextType)})
	values, err := EncodeParams(ParamsOf[row](), cols, full)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeRow(RowOf[row](), values...); err != nil {
		t.Fatalf("decode full: %v", err)
	}
	if err := DecodeStreamRow(StreamRowOf[row](), new(row), values...); err != nil {
		t.Fatalf("stream full: %v", err)
	}
	for i, col := range columnSlice(cols) {
		nulled := append([]ValueField(nil), values...)
		nulled[i] = ValueField{Name: col.Name, Value: NullValueOf(col.Type)}
		if _, err := DecodeRow(RowOf[row](), nulled...); !errors.Is(err, ErrNull) || !strings.Contains(err.Error(), "NULL for a field tagged notnull") {
			t.Errorf("decode NULL %s: %v", col.Name, err)
		}
		if err := DecodeStreamRow(StreamRowOf[row](), new(row), nulled...); !errors.Is(err, ErrNull) {
			t.Errorf("stream NULL %s: %v", col.Name, err)
		}
	}
	for name, v := range map[string]row{
		"name": {N: full.N, At: full.At, Tags: full.Tags, M: full.M},
		"n":    {Name: full.Name, At: full.At, Tags: full.Tags, M: full.M},
		"at":   {Name: full.Name, N: full.N, Tags: full.Tags, M: full.M},
		"tags": {Name: full.Name, N: full.N, At: full.At, M: full.M},
		"m":    {Name: full.Name, N: full.N, At: full.At, Tags: full.Tags},
	} {
		_, err := EncodeParams(ParamsOf[row](), cols, v)
		var verr *ValidationError
		if !errors.As(err, &verr) || !strings.Contains(err.Error(), "is tagged notnull") {
			t.Errorf("encode nil %s: %v", name, err)
		}
	}
	// An empty, non-nil collection is not NULL.
	empty := full
	empty.Tags, empty.M = []string{}, map[string]string{}
	if _, err := EncodeParams(ParamsOf[row](), cols, empty); err != nil {
		t.Fatalf("empty collections: %v", err)
	}
	type both struct {
		P *int64 `cql:"p,notnull,nilunset"`
	}
	if err := CheckMapping(ParamsOf[both]()); err == nil || !strings.Contains(err.Error(), "notnull rejects the nil value that nilunset binds as UNSET") {
		t.Fatalf("notnull and nilunset: %v", err)
	}
	// A UDT field tagged notnull rejects NULL both ways.
	type addr struct {
		Street *string `cql:"street,notnull"`
	}
	udt := UDTType("ks", "addr", ColumnSpec{Name: "street", Type: TextType})
	if err := ValueOf(udt, CodecOf[addr](), addr{}).Err(); err == nil || !strings.Contains(err.Error(), "is tagged notnull") {
		t.Fatalf("UDT encode: %v", err)
	}
	null := UDTValue(udt, ValueField{Name: "street", Value: NullValueOf(TextType)})
	if _, err := ValueAs(null, CodecOf[addr]()); !errors.Is(err, ErrNull) {
		t.Fatalf("UDT decode: %v", err)
	}
}

type twentyFirstMoney struct{ amount Decimal }

func (m twentyFirstMoney) MarshalText() ([]byte, error) { return []byte(m.amount.String()), nil }
func (m *twentyFirstMoney) UnmarshalText(b []byte) error {
	d, err := ParseDecimal(string(b))
	m.amount = d
	return err
}

// twentyFirstStamped gets MarshalText from the time.Time it embeds, which
// does not make it a type with a codec of its own.
type twentyFirstStamped struct {
	time.Time
	Note string
}

// TestEmbeddedOwnCodec checks that an embedded struct whose type has a
// codec of its own maps one column named after its type, and that one with
// promoted methods only is still flattened.
func TestEmbeddedOwnCodec(t *testing.T) {
	type pfx struct {
		netip.Prefix
		Name string
	}
	p := pfx{Prefix: netip.MustParsePrefix("10.0.0.0/8"), Name: "lan"}
	cols := NewColumns(ColumnSpec{Name: "prefix", Type: TextType}, ColumnSpec{Name: "name", Type: TextType})
	values, err := EncodeParams(ParamsOf[pfx](), cols, p)
	if err != nil || values[0].Value.String() != "'10.0.0.0/8'" {
		t.Fatalf("netip.Prefix: %v, %v", values, err)
	}
	back, err := DecodeRow(RowOf[pfx](), values...)
	if err != nil || back != p {
		t.Fatalf("netip.Prefix back: %v, %v", back, err)
	}
	type span struct {
		Duration
		Name string
	}
	if _, err := EncodeParams(ParamsOf[span](), NewColumns(ColumnSpec{Name: "duration", Type: DurationType}), span{Duration: Duration{Days: 1}}); err != nil {
		t.Fatalf("Duration: %v", err)
	}
	type rec struct {
		ID int64
		twentyFirstMoney
	}
	// An unexported embedded type is an unexported field, which is skipped.
	if _, err := EncodeParams(ParamsOf[rec](), NewColumns(ColumnSpec{Name: "id", Type: BigIntType}), rec{ID: 1}); err != nil {
		t.Fatalf("unexported embedded marshaler: %v", err)
	}
	type outer struct {
		twentyFirstStamped
		ID int64
	}
	cols = NewColumns(ColumnSpec{Name: "time", Type: TimestampType}, ColumnSpec{Name: "note", Type: TextType}, ColumnSpec{Name: "id", Type: BigIntType})
	if _, err := EncodeParams(ParamsOf[outer](), cols, outer{twentyFirstStamped: twentyFirstStamped{Time: time.UnixMilli(5), Note: "n"}, ID: 1}); err != nil {
		t.Fatalf("promoted methods: %v", err)
	}
}

// TestParamsOfPointer checks that ParamsOf[*S] binds S's fields through the
// pointer and rejects nil, and that RowOf[*S] names RowOf[S].
func TestParamsOfPointer(t *testing.T) {
	type user struct {
		ID    int64
		Name  string
		Email *string `cql:"email,nilunset"`
	}
	cols := NewColumns(ColumnSpec{Name: "id", Type: BigIntType}, ColumnSpec{Name: "name", Type: TextType}, ColumnSpec{Name: "email", Type: TextType})
	got, err := EncodeParams(ParamsOf[*user](), cols, &user{ID: 7, Name: "n"})
	if err != nil || got[0].Value.String() != "7" || got[1].Value.String() != "'n'" || got[2].Value.State() != CellUnset {
		t.Fatalf("got %v, %v", got, err)
	}
	if got, err := EncodeParams(ParamsOf[*user](ByPosition()), cols, &user{ID: 8, Name: "m"}); err != nil || got[0].Value.String() != "8" {
		t.Fatalf("ByPosition: %v, %v", got, err)
	}
	_, err = EncodeParams(ParamsOf[*user](), cols, nil)
	var verr *ValidationError
	if !errors.As(err, &verr) || !strings.Contains(err.Error(), "nil *cql.user") {
		t.Fatalf("nil: %v", err)
	}
	if err := CheckMapping(RowOf[*user]()); err == nil || !strings.Contains(err.Error(), "use RowOf[cql.user]") {
		t.Fatalf("RowOf[*user]: %v", err)
	}
	if err := CheckMapping(StreamRowOf[*user]()); err == nil || !strings.Contains(err.Error(), "use StreamRowOf[cql.user]") {
		t.Fatalf("StreamRowOf[*user]: %v", err)
	}
	if err := CheckMapping(ParamsOf[*int64]()); err == nil || !strings.Contains(err.Error(), "is not a struct") {
		t.Fatalf("ParamsOf[*int64]: %v", err)
	}
}

// TestPluralAcronymColumns checks that a field named with a plural acronym
// maps the column in one word.
func TestPluralAcronymColumns(t *testing.T) {
	type row struct {
		UserIDs []int64
		URLs    []string
	}
	r, err := DecodeRow(RowOf[row](), ValueField{Name: "user_ids", Value: ListValue(BigIntType, BigIntValue(1))},
		ValueField{Name: "urls", Value: ListValue(TextType, TextValue("u"))})
	if err != nil || len(r.UserIDs) != 1 || r.URLs[0] != "u" {
		t.Fatalf("got %v, %v", r, err)
	}
}
