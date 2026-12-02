// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"encoding/binary"
	"fmt"
	"iter"
	"math"
	"slices"
	"strings"
)

// DataType is an immutable, complete CQL type descriptor. Its zero value is
// invalid: functions that take a DataType reject it with a ValidationError.
//
// ScalarType, ListType, SetType, MapType, TupleType, UDTType and VectorType
// do not return an error: a type they cannot build, such as a list of the
// zero DataType or a UDT with a repeated field name, is an invalid DataType
// of KindInvalid that holds the reason, and every function that takes it, a
// Value constructor, a codec or a statement, fails with that reason. Err returns it, and String prints it as
// "<invalid: reason>".
type DataType struct{ descriptor *dataTypeDescriptor }
type dataTypeDescriptor struct {
	// err is why a constructor that does not return an error could not
	// build the type, or a Value whose type it is; Kind is KindInvalid.
	err            error
	Element, Key   DataType
	Keyspace, Name string
	Fields         Columns
	Kind           Kind
	Dimension      uint16
	frozen         bool
	frozenKnown    bool
}

// failedType is the invalid DataType of a type or Value a constructor could
// not build: every function that takes it fails with err.
func failedType(err error) DataType {
	return DataType{descriptor: &dataTypeDescriptor{Kind: KindInvalid, err: err}}
}

// checkedType returns t, or the error of an invalid t.
func checkedType(t DataType) (DataType, error) {
	if err := validateDataType(t); err != nil {
		return DataType{}, err
	}
	return t, nil
}

// ColumnSpec identifies one physical column and its complete type.
//
// The zero ColumnSpec names no column and has the invalid zero DataType.
type ColumnSpec struct {
	// Type is the column's complete type.
	Type DataType
	// Keyspace, Table and Name name the column. Each may be empty, as for a
	// tuple field or a bind marker without metadata.
	Keyspace, Table, Name string
}

// Columns is an immutable, ordered set of column specifications.
//
// The zero Columns is empty.
type Columns struct{ columns []ColumnSpec }

// wireText is the native protocol's legacy ID for text. The protocol
// decoder reads it as KindText, the ID of varchar, since the two are one
// CQL type; it is not a Kind of this package.
const wireText Kind = 0x000A

// scalarTypes holds one shared descriptor per scalar kind, indexed by Kind.
// The legacy text ID has none.
var scalarTypes = func() (t [KindDuration + 1]DataType) {
	for k := KindASCII; k <= KindDuration; k++ {
		if k != wireText {
			t[k] = DataType{descriptor: &dataTypeDescriptor{Kind: k}}
		}
	}
	return t
}()

// Predeclared scalar types. Each equals ScalarType of the matching Kind
// constant. Treat them as constants. The driver does not read these
// variables; it uses its own copies, so reassigning one changes only code
// that reads it, not ScalarType, decoded metadata or the driver.
var (
	ASCIIType     DataType = scalarTypes[KindASCII]
	BigIntType    DataType = scalarTypes[KindBigInt]
	BlobType      DataType = scalarTypes[KindBlob]
	BooleanType   DataType = scalarTypes[KindBoolean]
	CounterType   DataType = scalarTypes[KindCounter]
	DecimalType   DataType = scalarTypes[KindDecimal]
	DoubleType    DataType = scalarTypes[KindDouble]
	FloatType     DataType = scalarTypes[KindFloat]
	IntType       DataType = scalarTypes[KindInt]
	TextType      DataType = scalarTypes[KindText]
	TimestampType DataType = scalarTypes[KindTimestamp]
	UUIDType      DataType = scalarTypes[KindUUID]
	VarintType    DataType = scalarTypes[KindVarint]
	TimeUUIDType  DataType = scalarTypes[KindTimeUUID]
	InetType      DataType = scalarTypes[KindInet]
	DateType      DataType = scalarTypes[KindDate]
	TimeType      DataType = scalarTypes[KindTime]
	SmallIntType  DataType = scalarTypes[KindSmallInt]
	TinyIntType   DataType = scalarTypes[KindTinyInt]
	DurationType  DataType = scalarTypes[KindDuration]
)

// ScalarType returns the shared descriptor of a scalar kind, the value of
// the matching predeclared variable such as TextType. It does not fail: a
// kind that is not one of the scalar Kind constants, such as KindList,
// KindCustom or Kind(0x000A), which is no Kind constant, makes an invalid
// DataType that reports the reason (see DataType).
func ScalarType(kind Kind) DataType {
	if err := validateScalarKind(kind); err != nil {
		return failedType(err)
	}
	return scalarTypes[kind]
}

// ValidateScalarKind checks scalar support without constructing a descriptor.
func validateScalarKind(kind Kind) error {
	if kind < KindASCII || kind > KindDuration || kind == wireText {
		return typeValidation("kind", "unsupported scalar kind %v", kind)
	}
	return nil
}

// ListType constructs a CQL list type with the supplied element type. It,
// SetType, MapType, TupleType, UDTType, VectorType and ScalarType do not
// fail: an invalid element, a zero dimension or more than 65535 tuple fields
// make an invalid DataType that reports the reason (see DataType).
// MustParseDataType builds a type from its CQL text, such as "list<int>".
func ListType(element DataType) DataType { return collectionDataType(KindList, element) }

// SetType constructs a CQL set type with the supplied element type.
func SetType(element DataType) DataType { return collectionDataType(KindSet, element) }
func collectionDataType(kind Kind, element DataType) DataType {
	if err := validateDataType(element); err != nil {
		return failedType(err)
	}
	return DataType{descriptor: &dataTypeDescriptor{Kind: kind, Element: element}}
}

// MapType constructs a CQL Map type from its complete type description.
func MapType(key, value DataType) DataType {
	if err := validateDataType(key); err != nil {
		return failedType(err)
	}
	if err := validateDataType(value); err != nil {
		return failedType(err)
	}
	return DataType{descriptor: &dataTypeDescriptor{Kind: KindMap, Key: key, Element: value}}
}

// TupleType constructs a CQL Tuple type from its complete type description.
func TupleType(fields ...DataType) DataType {
	if len(fields) > math.MaxUint16 {
		return failedType(typeValidation("fields", "tuple requires 0..65535 fields"))
	}
	columns := make([]ColumnSpec, len(fields))
	for i, t := range fields {
		if err := validateDataType(t); err != nil {
			return failedType(fmt.Errorf("tuple field %d: %w", i, err))
		}
		columns[i].Type = t
	}
	return DataType{descriptor: &dataTypeDescriptor{Kind: KindTuple, Fields: Columns{columns: columns}}}
}

// UDTType constructs a CQL UDT type from its complete type description. An
// empty keyspace or name, more than 65535 fields, a field without a name, a
// repeated field name or an invalid field type make an invalid DataType that
// reports the reason (see DataType). A UDT field is named by its Name and
// Type alone: UDTType clears each field's Keyspace and Table, which a UDT
// the server describes does not have, so that Equal compares the two by
// field name and type.
func UDTType(keyspace, name string, fields ...ColumnSpec) DataType {
	if keyspace == "" || name == "" {
		return failedType(typeValidation("identity", "UDT keyspace and name must not be empty"))
	}
	if len(fields) > math.MaxUint16 {
		return failedType(typeValidation("fields", "UDT has too many fields"))
	}
	seen := make(map[string]struct{}, len(fields))
	specs := make([]ColumnSpec, len(fields))
	for i, c := range fields {
		specs[i] = ColumnSpec{Name: c.Name, Type: c.Type}
		if c.Name == "" {
			return failedType(typeValidation("fields", "UDT field %d has no name", i))
		}
		if _, ok := seen[c.Name]; ok {
			return failedType(typeValidation("fields", "duplicate UDT field %q", c.Name))
		}
		seen[c.Name] = struct{}{}
		if err := validateDataType(c.Type); err != nil {
			return failedType(fmt.Errorf("UDT field %q: %w", c.Name, err))
		}
	}
	return DataType{descriptor: &dataTypeDescriptor{Kind: KindUDT, Keyspace: keyspace, Name: name, Fields: Columns{columns: specs}}}
}

// VectorType constructs a vector type with an element type and fixed nonzero dimension.
func VectorType(element DataType, dimension uint16) DataType {
	if err := validateDataType(element); err != nil {
		return failedType(err)
	}
	if dimension == 0 {
		return failedType(typeValidation("dimension", "vector dimension must be positive"))
	}
	return DataType{descriptor: &dataTypeDescriptor{Kind: KindVector, Element: element, Dimension: dimension}}
}

// NewColumns snapshots column specifications into immutable metadata.
func NewColumns(columns ...ColumnSpec) Columns {
	return Columns{columns: append([]ColumnSpec(nil), columns...)}
}

// Kind returns the type's kind. A vector is KindVector; the invalid zero
// DataType is KindInvalid.
func (t DataType) Kind() Kind {
	if t.descriptor == nil {
		return KindInvalid
	}
	return t.descriptor.Kind
}

// CustomType returns the custom type of a server-side class, such as
// "com.example.MyType", which the server sends as opaque bytes:
// ByteSliceCodec, BytesViewCodec and ValueCodec read and write it. It does
// not map the classes of native types, as result metadata does for
// "org.apache.cassandra.db.marshal.DurationType" and vectors; an empty class
// returns the invalid zero DataType.
func CustomType(class string) DataType {
	if class == "" {
		return DataType{}
	}
	return DataType{descriptor: &dataTypeDescriptor{Kind: KindCustom, Name: class}}
}

// CustomClass returns the class name of a custom type, and false for any
// other type.
func (t DataType) CustomClass() (string, bool) {
	if t.descriptor == nil || t.descriptor.Kind != KindCustom {
		return "", false
	}
	return t.descriptor.Name, true
}

// Frozen reports whether the type is annotated frozen, and known whether a
// schema or caller supplied that annotation. Native protocol result metadata
// does not carry it, so a type from a result has known false: frozen false
// then means unknown, not "not frozen".
func (t DataType) Frozen() (frozen, known bool) {
	if t.descriptor == nil {
		return false, false
	}
	return t.descriptor.frozen, t.descriptor.frozenKnown
}

// WithFrozen returns a copy of the type with the frozen annotation set to
// frozen, which Frozen then reports as known. The zero DataType is returned
// unchanged.
func (t DataType) WithFrozen(frozen bool) DataType {
	if t.descriptor == nil {
		return t
	}
	d := *t.descriptor
	d.frozen = frozen
	d.frozenKnown = true
	return DataType{descriptor: &d}
}

// Element returns the element type of a list, set or vector, and false for
// any other type.
func (t DataType) Element() (DataType, bool) {
	if t.descriptor == nil {
		return DataType{}, false
	}
	if t.Kind() == KindList || t.Kind() == KindSet || t.descriptor.Dimension != 0 {
		return t.descriptor.Element, true
	}
	return DataType{}, false
}

// KeyValue returns the key and value types of a map, and false for any other
// type.
func (t DataType) KeyValue() (DataType, DataType, bool) {
	if t.descriptor == nil || t.Kind() != KindMap {
		return DataType{}, DataType{}, false
	}
	return t.descriptor.Key, t.descriptor.Element, true
}

// Fields returns the fields of a tuple or UDT. A tuple's fields have only
// types: their names are empty, so a tuple member is found by its position,
// as CodecOf and ParamAt find it, never by name. A UDT's fields also
// have names. It is empty for any other type.
func (t DataType) Fields() Columns {
	if t.descriptor == nil {
		return Columns{}
	}
	return NewColumns(t.descriptor.Fields.columns...)
}

// UDTName returns the keyspace and name of a UDT, and false for any other
// type.
func (t DataType) UDTName() (keyspace, name string, ok bool) {
	if t.descriptor == nil || t.Kind() != KindUDT {
		return "", "", false
	}
	return t.descriptor.Keyspace, t.descriptor.Name, true
}

// Dimension returns the dimension of a vector, and false for any other type.
func (t DataType) Dimension() (uint16, bool) {
	if t.descriptor == nil || t.descriptor.Dimension == 0 {
		return 0, false
	}
	return t.descriptor.Dimension, true
}

// Len returns the number of columns.
func (c Columns) Len() int { return len(c.columns) }

// At returns the column at index, and false when index is out of range.
func (c Columns) At(index int) (ColumnSpec, bool) {
	if index < 0 || index >= len(c.columns) {
		return ColumnSpec{}, false
	}
	return c.columns[index], true
}

// Specs returns a copy of the columns, in order, which the caller may
// change: NewColumns(c.Specs()...) equals c. It passes a prepared
// statement's markers to another statement:
//
//	cql.NewStatement(text, params, rows).WithBindMarkers(prepared.BindMarkers().Specs()...)
func (c Columns) Specs() []ColumnSpec { return slices.Clone(c.columns) }

// All yields each column with its index, in order.
func (c Columns) All() iter.Seq2[int, ColumnSpec] {
	return func(yield func(int, ColumnSpec) bool) {
		for i, column := range c.columns {
			if !yield(i, column) {
				return
			}
		}
	}
}

// Index returns the index of the column named name, compared exactly. Names
// the server reports are lower case unless the schema quoted them. It returns
// -1 and a ValidationError for an unknown name, or for a name more than one
// column has, as DynamicRow.Get does; reach such a column by its index with
// At or All.
func (c Columns) Index(name string) (int, error) {
	index := -1
	for i := range c.columns {
		if c.columns[i].Name != name {
			continue
		}
		if index >= 0 {
			return -1, typeValidation("column", "duplicate name %q requires access by index", name)
		}
		index = i
	}
	if index < 0 {
		return -1, typeValidation("column", "unknown name %q", name)
	}
	return index, nil
}

// same reports whether c and other are the same specifications, not only
// equal ones: the same backing, which Columns never modifies. The engine
// compares the same way in internal/protocol.sameColumns.
func (c Columns) same(other Columns) bool {
	return len(c.columns) == len(other.columns) && (len(c.columns) == 0 || &c.columns[0] == &other.columns[0])
}

// Equal reports whether c and other hold the same columns, in order, with the
// same keyspace, table, name and equal type.
func (c Columns) Equal(other Columns) bool {
	if c.same(other) {
		return true
	}
	if len(c.columns) != len(other.columns) {
		return false
	}
	for i, a := range c.columns {
		b := other.columns[i]
		if a.Keyspace != b.Keyspace || a.Table != b.Table || a.Name != b.Name || !a.Type.Equal(b.Type) {
			return false
		}
	}
	return true
}

// Equal reports whether t and other describe the same type, comparing kind,
// UDT identity, dimension and every nested type and field. The frozen
// annotation is not compared.
func (t DataType) Equal(other DataType) bool {
	if t.descriptor == other.descriptor {
		return t.descriptor == nil || t.descriptor.err == nil
	}
	if t.descriptor == nil || other.descriptor == nil {
		return false
	}
	return equalDataTypes(t, other, make(map[typeDescriptorPair]bool))
}

type typeDescriptorPair struct{ a, b *dataTypeDescriptor }

func equalDataTypes(t, other DataType, seen map[typeDescriptorPair]bool) bool {
	if t.descriptor == other.descriptor {
		return true
	}
	if t.descriptor == nil || other.descriptor == nil {
		return false
	}
	key := typeDescriptorPair{t.descriptor, other.descriptor}
	if seen[key] {
		return true
	}
	a, b := t.descriptor, other.descriptor
	if a.err != nil || b.err != nil {
		return false
	}
	if a.Kind != b.Kind || a.Dimension != b.Dimension || a.Keyspace != b.Keyspace || a.Name != b.Name || a.Fields.Len() != b.Fields.Len() {
		return false
	}
	seen[key] = true
	if !equalDataTypes(a.Element, b.Element, seen) || !equalDataTypes(a.Key, b.Key, seen) {
		return false
	}
	for i, x := range a.Fields.columns {
		y := b.Fields.columns[i]
		if x.Name != y.Name || x.Table != y.Table || x.Keyspace != y.Keyspace || !equalDataTypes(x.Type, y.Type, seen) {
			return false
		}
	}
	return true
}

// fingerprint is an unambiguous structural encoding, not a hash. Equality still
// compares descriptors directly and does not depend on this representation.
func (t DataType) fingerprint() string {
	var b strings.Builder
	var number [8]byte
	putNumber := func(n uint64) { binary.BigEndian.PutUint64(number[:], n); b.Write(number[:]) }
	putString := func(s string) { putNumber(uint64(len(s))); b.WriteString(s) }
	var appendType func(DataType)
	appendType = func(t DataType) {
		if t.descriptor == nil {
			b.WriteByte(0)
			return
		}
		b.WriteByte(1)
		d := t.descriptor
		putNumber(uint64(d.Kind))
		putNumber(uint64(d.Dimension))
		putString(d.Keyspace)
		putString(d.Name)
		appendType(d.Key)
		appendType(d.Element)
		putNumber(uint64(d.Fields.Len()))
		for _, c := range d.Fields.columns {
			putString(c.Keyspace)
			putString(c.Table)
			putString(c.Name)
			appendType(c.Type)
		}
	}
	appendType(t)
	return b.String()
}

// String returns the type in CQL syntax, such as "map<text,int>",
// "frozen<ks.address>" or, for a custom type, its quoted class, or
// "<invalid>" for the zero DataType.
func (t DataType) String() string {
	if t.descriptor == nil {
		return "<invalid>"
	}
	if t.descriptor.err != nil {
		return "<invalid: " + t.descriptor.err.Error() + ">"
	}
	d := t.descriptor
	var s string
	switch d.Kind {
	case KindList, KindSet:
		s = fmt.Sprintf("%s<%s>", d.Kind, d.Element)
	case KindMap:
		s = fmt.Sprintf("map<%s,%s>", d.Key, d.Element)
	case KindTuple:
		fields := make([]string, d.Fields.Len())
		for i, c := range d.Fields.columns {
			fields[i] = c.Type.String()
		}
		s = "tuple<" + strings.Join(fields, ",") + ">"
	case KindUDT:
		s = d.Keyspace + "." + d.Name
	case KindVector:
		s = fmt.Sprintf("vector<%s,%d>", d.Element, d.Dimension)
	case KindCustom:
		s = "'" + strings.ReplaceAll(d.Name, "'", "''") + "'"
	default:
		s = d.Kind.String()
	}
	if d.frozen {
		return "frozen<" + s + ">"
	}
	return s
}

// Err returns the reason t is invalid: the error a ScalarType, ListType,
// SetType, MapType, TupleType, UDTType or VectorType call could not build it
// with, which
// every function that takes t also returns, or the "invalid zero DataType"
// error for the zero DataType. It is nil for a valid type.
func (t DataType) Err() error { return validateDataType(t) }

func validateDataType(t DataType) error {
	if t.descriptor == nil {
		return typeValidation("type", "invalid zero DataType")
	}
	return t.descriptor.err
}
func typeValidation(field, format string, args ...any) error {
	return &ValidationError{Field: field, Err: fmt.Errorf(format, args...)}
}

// CellState is the state of a cell: present, NULL, UNSET or empty. The zero
// CellState is CellPresent. Later releases may add values, so a switch over them
// needs a default case.
type CellState uint8

// Cell states.
const (
	// CellPresent is a cell holding a value.
	CellPresent CellState = iota

	// CellNull is a CQL NULL.
	CellNull

	// CellUnset is a bound parameter left unset: the server leaves its column
	// unchanged.
	CellUnset

	// CellEmpty is an empty value: present, with a zero-length body. Only some
	// types support it; see MaybeEmptyCodec.
	CellEmpty
)

// String returns the cell state name, or CellState(n) for a value it does
// not define.
func (s CellState) String() string {
	switch s {
	case CellPresent:
		return "present"
	case CellNull:
		return "null"
	case CellUnset:
		return "unset"
	case CellEmpty:
		return "empty"
	default:
		return fmt.Sprintf("CellState(%d)", uint8(s))
	}
}

// Nullable represents a value or CQL NULL; its zero value is NULL.
// It supports result decoding and binding nullable application fields.
// Use BindValue for parameters that also need UNSET.
type Nullable[T any] struct {
	// Value is the value when Valid is true.
	Value T
	// Valid reports that the value is not NULL.
	Valid bool
}

// Get returns Value and Valid, for an if statement:
//
//	if name, ok := row.Name.Get(); ok { ... }
func (n Nullable[T]) Get() (T, bool) { return n.Value, n.Valid }

// Or returns Value when Valid, and def for NULL.
func (n Nullable[T]) Or(def T) T {
	if n.Valid {
		return n.Value
	}
	return def
}

// NonNull returns a Nullable holding v.
func NonNull[T any](v T) Nullable[T] { return Nullable[T]{Value: v, Valid: true} }

// BindValue binds a parameter as a value, NULL or UNSET. Bind, BindNull and
// BindUnset build one, and Get reads it. Its zero value binds UNSET, which
// leaves the column unchanged, so a struct of BindValue fields writes only
// the fields the application set. To bind an empty value, wrap the base
// codec with MaybeEmptyCodec and bind a MaybeEmpty.
type BindValue[T any] struct {
	value T
	state bindState
}

// bindState is a BindValue's state, laid out so that the zero value is
// UNSET.
type bindState uint8

const (
	bindUnset bindState = iota
	bindPresent
	bindNull
)

// Get returns the bound value and its state: CellPresent with the value,
// CellNull or CellUnset with the zero value of T.
func (b BindValue[T]) Get() (T, CellState) {
	switch b.state {
	case bindPresent:
		return b.value, CellPresent
	case bindNull:
		return b.value, CellNull
	default:
		return b.value, CellUnset
	}
}

// Bind returns a BindValue that binds v.
func Bind[T any](v T) BindValue[T] { return BindValue[T]{value: v, state: bindPresent} }

// BindNull returns a BindValue that binds NULL.
func BindNull[T any]() BindValue[T] { return BindValue[T]{state: bindNull} }

// BindUnset returns a BindValue that binds UNSET, which leaves the column
// unchanged; UNSET needs protocol v4 or later and is a parameter only.
func BindUnset[T any]() BindValue[T] { return BindValue[T]{} }

// MaybeEmpty distinguishes an empty CQL value from an ordinary value. Its zero
// value encodes the ordinary zero value of T; Empty=true selects empty.
type MaybeEmpty[T any] struct {
	// Value is the value encoded when Empty is false.
	Value T
	// Empty selects the empty value instead of Value.
	Empty bool
}
