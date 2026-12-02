// Copyright (C) 2017 ScyllaDB

package metadata

import (
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"text/template"
	"time"
	"unicode"

	"github.com/scylladb/gocql/v2/cql"
)

// sortedByName returns a metadata map's values ordered by key. ToCQL walks
// five such maps, and Go randomises map iteration, so without this a
// regenerated dump reorders its own sections between runs -- three tables alone
// produce three different outputs. Types are ordered separately, by dependency
// rather than by name.
func sortedByName[T any](m map[string]T) []T {
	out := make([]T, 0, len(m))
	for _, k := range slices.Sorted(maps.Keys(m)) {
		out = append(out, m[k])
	}
	return out
}

// ServerCQL returns the server's DESCRIBE KEYSPACE ... WITH INTERNALS output
// for the keyspace, as the session loaded it with the schema, and empty when
// it did not: on Cassandra, and on a ScyllaDB version without the statement.
// It is the server's own account of the schema, which can hold what the
// metadata does not, such as options the driver does not model; ToCQL builds
// the statements from the metadata instead.
func (ks *Keyspace) ServerCQL() string {
	if ks == nil {
		return ""
	}
	return ks.state.ServerCQL
}

// ToCQL returns a CQL query that can be used to recreate keyspace with all
// user defined types, tables, indexes, functions, aggregates and views associated
// with this keyspace, built from the metadata: a Keyspace changed or built by
// the caller gets statements for what it holds. The statement states a
// ScyllaDB keyspace's tablets option rather than leave it to the server's
// default. ServerCQL returns the server's own DESCRIBE output.
func (ks *Keyspace) ToCQL() (string, error) {
	var sb strings.Builder

	if err := keyspaceMetadataKeyspaceToCQL(ks, &sb); err != nil {
		return "", err
	}

	sortedTypes := keyspaceMetadataTypesSortedTopologically(ks)
	for _, tm := range sortedTypes {
		if err := ks.userTypeToCQL(&sb, tm); err != nil {
			return "", err
		}
	}

	for _, tm := range sortedByName(ks.Tables) {
		if err := ks.tableToCQL(&sb, ks.Name, tm); err != nil {
			return "", err
		}
	}

	for _, im := range sortedByName(ks.Indexes) {
		if err := keyspaceMetadataIndexToCQL(ks, &sb, im); err != nil {
			return "", err
		}
	}

	for _, fm := range sortedByName(ks.Functions) {
		if err := keyspaceMetadataFunctionToCQL(ks, &sb, ks.Name, fm); err != nil {
			return "", err
		}
	}

	for _, am := range sortedByName(ks.Aggregates) {
		if err := keyspaceMetadataAggregateToCQL(ks, &sb, am); err != nil {
			return "", err
		}
	}

	for _, vm := range sortedByName(ks.Views) {
		if err := keyspaceMetadataViewToCQL(ks, &sb, vm); err != nil {
			return "", err
		}
	}

	return sb.String(), nil
}

// objectCQL renders one object's CREATE statement with render, without the
// blank line Keyspace.ToCQL puts between statements.
func objectCQL(kind string, nilObject bool, render func(io.Writer) error) (string, error) {
	if nilObject {
		return "", fmt.Errorf("metadata: ToCQL of a nil %s", kind)
	}
	var sb strings.Builder
	if err := render(&sb); err != nil {
		return "", err
	}
	return strings.TrimPrefix(sb.String(), "\n"), nil
}

// ToCQL returns the CREATE TABLE statement that recreates the table, built
// from the metadata as Keyspace.ToCQL builds it, without the table's
// indexes and views, which have statements of their own.
func (t *Table) ToCQL() (string, error) {
	return objectCQL("table", t == nil, func(w io.Writer) error { return (*Keyspace)(nil).tableToCQL(w, t.Keyspace, t) })
}

// ToCQL returns the CREATE MATERIALIZED VIEW statement that recreates the
// view, built from the metadata as Keyspace.ToCQL builds it.
func (v *View) ToCQL() (string, error) {
	return objectCQL("view", v == nil, func(w io.Writer) error { return keyspaceMetadataViewToCQL(nil, w, v) })
}

// ToCQL returns the CREATE INDEX statement that recreates the index, built
// from the metadata as Keyspace.ToCQL builds it. A custom index
// (IndexKindCustom) is an error: Keyspace.ToCQL leaves it out.
func (i *Index) ToCQL() (string, error) {
	if i != nil && i.Kind == IndexKindCustom {
		return "", fmt.Errorf("metadata: ToCQL of the custom index %s.%s is not supported", i.Keyspace, i.Name)
	}
	return objectCQL("index", i == nil, func(w io.Writer) error { return keyspaceMetadataIndexToCQL(nil, w, i) })
}

// ToCQL returns the CREATE TYPE statement that recreates the user-defined
// type, built from the metadata as Keyspace.ToCQL builds it. A type its
// fields use must exist first: Keyspace.ToCQL orders them.
func (t *Type) ToCQL() (string, error) {
	return objectCQL("type", t == nil, func(w io.Writer) error { return (*Keyspace)(nil).userTypeToCQL(w, t) })
}

// ToCQL returns the CREATE FUNCTION statement that recreates the
// user-defined function, built from the metadata as Keyspace.ToCQL builds
// it.
func (f *Function) ToCQL() (string, error) {
	return objectCQL("function", f == nil, func(w io.Writer) error { return keyspaceMetadataFunctionToCQL(nil, w, f.Keyspace, f) })
}

// ToCQL returns the CREATE AGGREGATE statement that recreates the
// user-defined aggregate, built from the metadata as Keyspace.ToCQL builds
// it. Its state and final functions must exist first. An aggregate without
// a StateFunc, which only a value built by hand lacks, is a
// cql.ValidationError, as is Keyspace.ToCQL of a keyspace that holds one.
func (a *Aggregate) ToCQL() (string, error) {
	return objectCQL("aggregate", a == nil, func(w io.Writer) error { return keyspaceMetadataAggregateToCQL(nil, w, a) })
}

// cqlTypeRef is one type name appearing in a rendered CQL type, with the three
// facts needed to tell a user type from a built-in.
type cqlTypeRef struct {
	name string
	// quoted: the name was written in double quotes, so it is a user type --
	// built-ins are never quoted in what the server stores.
	quoted bool
	// parameterised: the name is immediately followed by '<', so it is being
	// applied to type arguments. That is what separates the collection in
	// frozen<map<text,int>> from a reference to a user type named map, which
	// the server stores unquoted as frozen<map>.
	parameterised bool
	// frozenOperand: the name is the direct operand of frozen<...>. frozen
	// applies to collections, tuples and user types, never to a scalar
	// built-in, and a user type used as a field of another must be frozen. So
	// this is what separates the built-in text in a field declared "text" from
	// the user type text in one declared frozen<text> -- which is exactly how
	// system_schema.types stores the two.
	frozenOperand bool
}

// cqlTypeIdentifiers splits a rendered CQL type into the names it mentions:
// frozen<addr> yields frozen and addr, varchar yields varchar rather than
// appearing to contain a type named "var".
//
// Quoted identifiers are taken atomically, because system_schema.types stores
// the reference with its quotes while keying the type by the unquoted name: a
// UDT "z-type" is keyed z-type and referenced as frozen<"z-type">. Splitting on
// punctuation would yield "z" and "type" and lose the dependency entirely.
// A doubled quote inside the quotes is one literal quote, as in CQL.
func cqlTypeIdentifiers(cqlType string) []cqlTypeRef {
	var out []cqlTypeRef
	rs := []rune(cqlType)
	pendingFrozen := false

	// parameterisedAt reports whether the next non-space rune from i is '<'.
	parameterisedAt := func(i int) bool {
		for i < len(rs) && unicode.IsSpace(rs[i]) {
			i++
		}
		return i < len(rs) && rs[i] == '<'
	}

	emit := func(name string, quoted bool, parameterised bool) {
		// The operand slot opened by a preceding frozen< is consumed by
		// whatever comes next, including a token that is dropped below.
		// Clearing it here stops the token after a dropped one inheriting a
		// frozen< that has already been used up.
		frozenOperand := pendingFrozen
		pendingFrozen = false

		// An unquoted run starting with a digit is a literal, not an
		// identifier: the N in vector<float, 3> is a dimension, not a type.
		if name == "" || (!quoted && !isCQLIdentifierStart([]rune(name)[0])) {
			return
		}
		out = append(out, cqlTypeRef{
			name: name, quoted: quoted,
			parameterised: parameterised, frozenOperand: frozenOperand,
		})
		// Only an applied frozen opens an operand slot. A bare frozen is not
		// valid CQL, but arming on it would hand the slot to whatever token
		// came next -- the same leak the dropped-token path above avoids.
		pendingFrozen = !quoted && parameterised && name == "frozen"
	}

	for i := 0; i < len(rs); {
		switch {
		case rs[i] == '"':
			var sb strings.Builder
			i++
			for i < len(rs) {
				if rs[i] == '"' {
					if i+1 < len(rs) && rs[i+1] == '"' {
						sb.WriteRune('"')
						i += 2
						continue
					}
					i++
					break
				}
				sb.WriteRune(rs[i])
				i++
			}
			emit(sb.String(), true, parameterisedAt(i))

		case rs[i] == '\'':
			// A single-quoted run is a custom marshal type such as
			// 'org.apache.cassandra.db.marshal.UTF8Type', which CQL allows
			// wherever a field type is written. Its contents are a Java class
			// name, never a user type, so the whole literal is consumed rather
			// than tokenised -- otherwise org, apache and so on are offered as
			// dependencies. emit with an empty name discards it while still
			// consuming the operand slot a preceding frozen< opened. A doubled
			// quote inside is one literal quote, as in CQL.
			i++
			for i < len(rs) {
				if rs[i] == '\'' {
					if i+1 < len(rs) && rs[i+1] == '\'' {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			emit("", false, false)

		case isCQLIdentifierRune(rs[i]):
			j := i
			for j < len(rs) && isCQLIdentifierRune(rs[j]) {
				j++
			}
			emit(string(rs[i:j]), false, parameterisedAt(j))
			i = j

		default:
			i++
		}
	}

	return out
}

func isCQLIdentifierRune(r rune) bool {
	return r == '_' || unicode.IsLetter(r) || unicode.IsDigit(r)
}

// isCQLIdentifierStart reports whether r may begin an unquoted identifier. A
// digit may appear inside one but never at the front.
func isCQLIdentifierStart(r rune) bool {
	return r == '_' || unicode.IsLetter(r)
}

// cqlTypeConstructors are the parameterised type spellings. Applied to type
// arguments they are never a user type, not even as the operand of frozen:
// frozen<list<text>> is a frozen collection, not a reference to a type named
// list. Written without arguments the name is available to a user type, which
// is why this is only decisive together with parameterised.
var cqlTypeConstructors = map[string]struct{}{
	"frozen": {}, "list": {}, "map": {}, "set": {}, "tuple": {}, "vector": {},
}

// cqlNativeTypes are the scalar built-ins. A keyspace may still define a user
// type with one of these names -- it has to be quoted at creation -- which is
// why a bare occurrence is only assumed to be the built-in when it is not the
// operand of frozen.
var cqlNativeTypes = map[string]struct{}{
	"ascii": {}, "bigint": {}, "blob": {}, "boolean": {}, "counter": {},
	"date": {}, "decimal": {}, "double": {}, "duration": {}, "float": {},
	"inet": {}, "int": {}, "smallint": {}, "text": {}, "time": {},
	"timestamp": {}, "timeuuid": {}, "tinyint": {}, "uuid": {}, "varchar": {},
	"varint": {},
}

// namesUserType reports whether ref can denote a user-defined type, as opposed
// to a built-in that happens to share its name.
func (ref cqlTypeRef) namesUserType() bool {
	// A quoted name is always a user type; the server only keeps quotes where
	// the name needs them, and never quotes a built-in.
	if ref.quoted {
		return true
	}
	// Checked before frozenOperand: the operand of frozen is a user type
	// unless it is itself a constructor being applied to arguments.
	if _, ctor := cqlTypeConstructors[ref.name]; ctor && ref.parameterised {
		return false
	}
	if ref.frozenOperand {
		return true
	}
	_, native := cqlNativeTypes[ref.name]
	return !native
}

// typesSortedTopologically orders the keyspace's user-defined types so that
// every type appears after the types it embeds, which is the order a server
// needs to replay the CREATE TYPE statements.
//
// This has to be a graph traversal rather than a comparison sort. "j embeds i"
// is not a transitive relation, so for a chain a <- b <- c a comparison sort may
// compare only (b,a) and (c,b), never (c,a), and leave a type ahead of one it
// embeds depending on the order it happened to start from.
//
// Dependencies are matched on whole CQL identifiers. A field type is rendered
// CQL such as frozen<addr> or map<text, frozen<addr>>, so the names it depends
// on are its identifiers minus the built-ins. Matching substrings instead is
// not merely over-constraining: a type "a" with a varchar field yields a false
// a -> var edge, which closes a cycle with the real var -> a edge if a type
// "var" embeds "a", and the cycle guard then resolves it the wrong way round --
// emitting var before the a it embeds.
func keyspaceMetadataTypesSortedTopologically(ks *Keyspace) []*Type {
	sorted := make([]*Type, 0, len(ks.Types))
	visited := make(map[string]bool, len(ks.Types))

	var visit func(name string)
	visit = func(name string) {
		tm, ok := ks.Types[name]
		if !ok || visited[name] {
			return
		}
		// Marked before recursing, so a cycle terminates instead of recursing
		// forever. CQL rejects cyclic user types, so this is a guard rather
		// than a case with a defined ordering.
		visited[name] = true

		for _, ft := range tm.FieldTypes {
			for _, ref := range cqlTypeIdentifiers(ft) {
				// A bare built-in is skipped rather than followed. Following it
				// would be harmless were there no user type of that name, but a
				// keyspace may define one: the false edge then closes a cycle
				// with the real one and the walk emits the dependent first.
				if ref.name != name && ref.namesUserType() {
					visit(ref.name)
				}
			}
		}
		sorted = append(sorted, tm)
	}

	// Visit in name order so the output does not depend on map iteration order.
	for _, name := range slices.Sorted(maps.Keys(ks.Types)) {
		visit(name)
	}
	return sorted
}

var tableCQLTemplate = template.Must(template.New("table").
	Funcs(map[string]any{
		"ident":                cqlHelpers.ident,
		"tableColumnToCQL":     cqlHelpers.tableColumnToCQL,
		"tablePropertiesToCQL": cqlHelpers.tablePropertiesToCQL,
	}).
	Parse(`
CREATE TABLE {{ ident .KeyspaceName }}.{{ ident .Tm.Name }} (
    {{ tableColumnToCQL .Tm }}
) WITH {{ if .Compact }}COMPACT STORAGE
    AND {{ end }}{{ tablePropertiesToCQL .Tm.ClusteringColumns .Tm.Options }};
`))

func (ks *Keyspace) tableToCQL(w io.Writer, kn string, tm *Table) error {
	// A super column family and a static compact table (compact storage
	// without clustering columns) keep columns of their own layout in the
	// schema, which no CREATE TABLE statement recreates.
	if tm.Flags.Has(TableSuper) {
		return fmt.Errorf("metadata: ToCQL of the super column family %s.%s is not supported", kn, tm.Name)
	}
	if tm.Flags.compact() && !tm.Flags.Has(TableDense) {
		return fmt.Errorf("metadata: ToCQL of the static compact storage table %s.%s is not supported", kn, tm.Name)
	}
	if err := tableCQLTemplate.Execute(w, map[string]any{
		"Tm":           tm,
		"KeyspaceName": kn,
		"Compact":      tm.Flags.compact(),
	}); err != nil {
		return err
	}
	return nil
}

var functionTemplate = template.Must(template.New("functions").
	Funcs(map[string]any{
		"ident":       cqlHelpers.ident,
		"zip":         cqlHelpers.zip,
		"stripFrozen": cqlHelpers.stripFrozen,
		"bodyLiteral": cqlHelpers.bodyLiteral,
	}).
	Parse(`
CREATE FUNCTION {{ ident .keyspaceName }}.{{ ident .fm.Name }} ( 
    {{- range $i, $args := zip .fm.ArgumentNames .fm.ArgumentTypes }}
    {{- if ne $i 0 }}, {{ end }}
    {{- ident (index $args 0) }}
    {{ stripFrozen (index $args 1) }}
    {{- end -}})
    {{ if .fm.CalledOnNullInput }}CALLED{{ else }}RETURNS NULL{{ end }} ON NULL INPUT
    RETURNS {{ .fm.ReturnType }}
    LANGUAGE {{ .fm.Language }}
    AS {{ bodyLiteral .fm.Body }};
`))

func keyspaceMetadataFunctionToCQL(ks *Keyspace, w io.Writer, keyspaceName string, fm *Function) error {
	if err := functionTemplate.Execute(w, map[string]any{
		"fm":           fm,
		"keyspaceName": keyspaceName,
	}); err != nil {
		return err
	}
	return nil
}

var viewTemplate = template.Must(template.New("views").
	Funcs(map[string]any{
		"ident":               cqlHelpers.ident,
		"zip":                 cqlHelpers.zip,
		"partitionKeyString":  cqlHelpers.partitionKeyString,
		"viewPropertiesToCQL": cqlHelpers.viewPropertiesToCQL,
	}).
	Parse(`
CREATE MATERIALIZED VIEW {{ ident .vm.Keyspace }}.{{ ident .vm.Name }} AS
    SELECT {{ if .vm.IncludeAllColumns }}*{{ else }}
    {{- range $i, $col := .vm.OrderedColumns }}
    {{- if ne $i 0 }}, {{ end }}
    {{ ident $col.Name }}
    {{- end }}
    {{- end }}
    FROM {{ ident .vm.Keyspace }}.{{ ident .vm.BaseTable }}
    WHERE {{ .vm.WhereClause }}
    PRIMARY KEY ({{ partitionKeyString .vm.PartitionKey .vm.ClusteringColumns }})
    WITH {{ viewPropertiesToCQL .vm }};
`))

func keyspaceMetadataViewToCQL(ks *Keyspace, w io.Writer, vm *View) error {
	if err := viewTemplate.Execute(w, map[string]any{
		"vm": vm,
	}); err != nil {
		return err
	}
	return nil
}

var aggregatesTemplate = template.Must(template.New("aggregate").
	Funcs(map[string]any{
		"ident":       cqlHelpers.ident,
		"stripFrozen": cqlHelpers.stripFrozen,
	}).
	Parse(`
CREATE AGGREGATE {{ ident .Keyspace }}.{{ ident .Name }}( 
    {{- range $i, $arg := .ArgumentTypes }}
    {{- if ne $i 0 }}, {{ end }}
    {{ stripFrozen $arg }}
    {{- end -}})
    SFUNC {{ ident .StateFunc.Value.Name }}
    STYPE {{ stripFrozen .StateType }}
    {{- if .FinalFunc.Set }}
    FINALFUNC {{ ident .FinalFunc.Value.Name }}
    {{- end -}}
    {{- if ne .InitCond "" }}
    INITCOND {{ .InitCond }}
    {{- end -}}
;
`))

func keyspaceMetadataAggregateToCQL(ks *Keyspace, w io.Writer, am *Aggregate) error {
	if !am.StateFunc.Set || am.StateFunc.Value.Name == "" {
		return &cql.ValidationError{Field: "Aggregate.StateFunc", Err: fmt.Errorf("aggregate %s.%s has no state function", am.Keyspace, am.Name)}
	}
	if err := aggregatesTemplate.Execute(w, am); err != nil {
		return err
	}
	return nil
}

var typeCQLTemplate = template.Must(template.New("types").
	Funcs(map[string]any{
		"ident": cqlHelpers.ident,
		"zip":   cqlHelpers.zip,
	}).
	Parse(`
CREATE TYPE {{ ident .Keyspace }}.{{ ident .Name }} ( 
  {{- range $i, $fields := zip .FieldNames .FieldTypes }} {{- if ne $i 0 }},{{ end }}
    {{ ident (index $fields 0) }} {{ index $fields 1 }}
  {{- end }}
);
`))

func (ks *Keyspace) userTypeToCQL(w io.Writer, tm *Type) error {
	if err := typeCQLTemplate.Execute(w, tm); err != nil {
		return err
	}
	return nil
}

func keyspaceMetadataIndexToCQL(ks *Keyspace, w io.Writer, im *Index) error {
	// Scylla doesn't support any custom indexes
	if im.Kind == IndexKindCustom {
		return nil
	}

	options := im.Options
	indexTarget := options["target"]

	// secondary index
	si := struct {
		ClusteringKeys []string `json:"ck"`
		PartitionKeys  []string `json:"pk"`
	}{}

	if err := json.Unmarshal([]byte(indexTarget), &si); err == nil {
		// The JSON form names columns, so each one is quoted on its own;
		// the plain form is a target the server already rendered.
		indexTarget = fmt.Sprintf("(%s), %s",
			strings.Join(cqlHelpers.identAll(si.PartitionKeys), ","),
			strings.Join(cqlHelpers.identAll(si.ClusteringKeys), ","),
		)
	}

	// An index name is optional in CQL, but ident would render an empty one
	// as "", which is a syntax error.
	indexName := ""
	if im.Name != "" {
		indexName = cqlHelpers.ident(im.Name)
	}

	_, err := fmt.Fprintf(w, "\nCREATE INDEX %s ON %s.%s (%s);\n",
		indexName,
		cqlHelpers.ident(im.Keyspace),
		cqlHelpers.ident(im.Table),
		indexTarget,
	)
	if err != nil {
		return err
	}

	return nil
}

var keyspaceCQLTemplate = template.Must(template.New("keyspace").
	Funcs(map[string]any{
		"escape":      cqlHelpers.escape,
		"fixStrategy": cqlHelpers.fixStrategy,
		"tablets":     cqlHelpers.tablets,
		"ident":       cqlHelpers.ident,
	}).
	// Single-line, always-explicit durable_writes to match what DESCRIBE KEYSPACE
	// returns from Cassandra/Scylla, so this fallback stays consistent with the
	// server-echoed DESCRIBE output in ToCQL.
	Parse(`CREATE KEYSPACE {{ ident .Name }} WITH replication = {'class': {{ escape ( fixStrategy .Replication.Class) }}{{ range $key, $value := .Replication.Options }}, {{ escape $key }}: {{ escape $value }}{{ end }}} AND durable_writes = {{ .DurableWrites }}{{ tablets . }};
`))

func keyspaceMetadataKeyspaceToCQL(ks *Keyspace, w io.Writer) error {
	if err := keyspaceCQLTemplate.Execute(w, ks); err != nil {
		return err
	}
	return nil
}

type toCQLHelpers struct{}

var cqlHelpers = toCQLHelpers{}

func (h toCQLHelpers) zip(a []string, b []string) [][]string {
	m := make([][]string, len(a))
	for i := range a {
		m[i] = []string{a[i], b[i]}
	}
	return m
}

// escapeString renders a CQL string literal, doubling the quotes inside it so
// the value cannot close its own string.
func (h toCQLHelpers) escapeString(v string) string {
	return "'" + strings.ReplaceAll(v, "'", "''") + "'"
}

// bodyLiteral renders a function body. $$...$$ is the usual spelling, but a
// body is server data and the literal has no escape: one containing $$ ends it
// early and the rest is parsed as CQL, and one ending in $ lets the terminator
// start a character early. Quote those instead.
func (h toCQLHelpers) bodyLiteral(body string) string {
	if strings.Contains(body+"$", "$$") {
		return h.escapeString(body)
	}
	return "$$" + body + "$$"
}

// escape renders a CQL literal for a value whose type is not known until it
// arrives -- a keyspace strategy option, which the metadata carries as any.
//
// An unhandled type is an error rather than the empty string it used to
// render as: the caller writes "key = " and then nothing, which is a syntax
// error at the far end of a dump and gives no clue where it came from.
//
// []byte is one of those unhandled types. It used to be returned verbatim,
// because the table options were rendered by marshalling maps to JSON and
// needed the result inserted as-is; those render as CQL directly now, and the
// only caller left is the replication map, where inserting bytes unquoted
// lets a value close the map and add options of its own.
func (h toCQLHelpers) escape(e any) (string, error) {
	switch v := e.(type) {
	case string:
		return h.escapeString(v), nil
	case bool:
		return strconv.FormatBool(v), nil
	case float32:
		if inf, ok := cqlInfinity(float64(v)); ok {
			return inf, nil
		}
		// Formatted as float32, not widened: fmt.Sprint(float64(float32(0.1)))
		// is 0.10000000149011612.
		return fmt.Sprint(v), nil
	case float64:
		if inf, ok := cqlInfinity(v); ok {
			return inf, nil
		}
		return fmt.Sprint(v), nil
	case int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64:
		return fmt.Sprint(v), nil
	}
	return "", fmt.Errorf("gocql: cannot render %T as a CQL literal", e)
}

// cqlInfinity gives the CQL spelling of an infinity, if f is one. Go prints
// them as +Inf and -Inf, and CQL has neither: the grammar reads a non-finite
// constant as ('-')? (K_NAN | K_INFINITY), so there is no Inf token and no
// leading + either, and both Go spellings are syntax errors.
//
// NaN needs no translation. Go prints NaN, and K_NAN matches case
// insensitively like every other CQL keyword.
func cqlInfinity(f float64) (string, bool) {
	switch {
	case math.IsInf(f, 1):
		return "Infinity", true
	case math.IsInf(f, -1):
		return "-Infinity", true
	}
	return "", false
}

// stripFrozen unwraps frozen<...> and leaves anything else alone. The two
// trims used to be independent, so the suffix came off even when the prefix
// had not matched: map<text, int> was returned as map<text, int.
func (h toCQLHelpers) stripFrozen(v string) string {
	if inner, ok := strings.CutPrefix(v, "frozen<"); ok {
		if inner, ok := strings.CutSuffix(inner, ">"); ok {
			return inner
		}
	}
	return v
}

// tablets renders the tablets option of a keyspace. A server's default for a
// keyspace that does not state it may be either, so a tablet keyspace states
// it always, and a vnode keyspace whenever the server takes the option.
func (h toCQLHelpers) tablets(ks *Keyspace) string {
	switch {
	case ks.Replication.TabletBased && ks.Replication.InitialTablets > 0:
		return " AND tablets = {'initial': " + strconv.Itoa(ks.Replication.InitialTablets) + "}"
	case ks.Replication.TabletBased:
		return " AND tablets = {'enabled': true}"
	case ks.state.TabletsOption:
		return " AND tablets = {'enabled': false}"
	}
	return ""
}

func (h toCQLHelpers) fixStrategy(v string) string {
	return strings.TrimPrefix(v, "org.apache.cassandra.locator.")
}

// cqlReservedWords cannot be used as a bare identifier: the parser takes them
// as syntax wherever they appear, so a keyspace, table, column or type named
// after one has to be quoted to be named at all.
//
// Derived from ScyllaDB's cql3/Cql.g -- every keyword token the lexer defines,
// less the ones its unreserved_keyword rules admit as identifiers -- and
// unioned with Cassandra's reserved set, which differs: desc, describe and
// execute are unreserved in Scylla but reserved in Cassandra, and mbean and
// mbeans are Cassandra-only. true and false are not keywords at all; they are
// lexed as BOOLEAN, a rule the grammar places ahead of IDENT precisely so it
// wins, so they can never arrive as an identifier either.
//
// Err long when adding to this. Quoting a name that did not need it is a
// cosmetic change to the dump, while missing one emits DDL the server rejects.
var cqlReservedWords = map[string]struct{}{
	"add": {}, "allow": {}, "alter": {}, "and": {}, "ann": {}, "apply": {},
	"asc": {}, "authorize": {}, "batch": {}, "begin": {}, "by": {},
	"cast": {}, "columnfamily": {}, "concurrency": {}, "create": {},
	"default": {}, "delete": {}, "desc": {}, "describe": {}, "drop": {},
	"entries": {}, "execute": {}, "false": {}, "from": {}, "full": {},
	"grant": {}, "if": {}, "in": {}, "index": {}, "infinity": {},
	"insert": {}, "into": {}, "is": {}, "keyspace": {}, "limit": {},
	"materialized": {}, "mbean": {}, "mbeans": {}, "modify": {}, "nan": {},
	"norecursive": {}, "not": {}, "null": {}, "of": {}, "on": {}, "or": {},
	"order": {}, "primary": {}, "rename": {}, "replace": {}, "revoke": {},
	"schema": {}, "scylla_clustering_bound": {}, "scylla_counter_shard_list": {},
	"scylla_timeuuid_list_index": {}, "select": {}, "set": {}, "table": {},
	"text_search_indexing": {}, "to": {}, "token": {}, "true": {},
	"truncate": {}, "unlogged": {}, "unset": {}, "update": {}, "use": {},
	"using": {}, "vector_search_indexing": {}, "view": {}, "where": {},
	"with": {},
}

// cqlIdentifierNeedsQuotes reports whether name can be written bare. The
// grammar is IDENT: LETTER (LETTER | DIGIT | '_')*, so a bare identifier has
// to start with a letter -- neither a digit nor an underscore may lead -- and
// the server folds it to lower case. Anything carrying other characters, any
// upper case, or a reserved word has to be quoted to name the same thing back.
func cqlIdentifierNeedsQuotes(name string) bool {
	if name == "" {
		return true
	}
	for i, r := range name {
		switch {
		case r >= 'a' && r <= 'z':
		case i > 0 && (r == '_' || (r >= '0' && r <= '9')):
		default:
			return true
		}
	}
	_, reserved := cqlReservedWords[name]
	return reserved
}

// identAll is ident over a list of names.
func (h toCQLHelpers) identAll(names []string) []string {
	out := make([]string, len(names))
	for i, n := range names {
		out[i] = h.ident(n)
	}
	return out
}

// ident renders name as a CQL identifier, as Ident does.
func (h toCQLHelpers) ident(name string) string { return Ident(name) }

// cqlMapLiteral renders a CQL map literal: {'k': 'v'}. Both sides go through
// escapeString, so a quote in the data doubles rather than closing the
// literal, and keys are sorted so the output does not depend on map iteration
// order.
func (h toCQLHelpers) cqlMapLiteral(m map[string]string) string {
	pairs := make([]string, 0, len(m))
	for _, k := range slices.Sorted(maps.Keys(m)) {
		pairs = append(pairs, h.escapeString(k)+": "+h.escapeString(m[k]))
	}
	return "{" + strings.Join(pairs, ", ") + "}"
}

// tableOptionsToCQL renders each option as a finished CQL value. Nothing may
// be applied to the result afterwards: escapeString quotes a string and
// doubles the quotes inside it, and any later pass over that output reopens
// it. Rewriting every double quote to a single one, which is what this used to
// do to re-quote JSON, let a comment of `x" AND gc_grace_seconds = 0 AND
// comment = "y` leave here as three properties instead of one.
//
// An option whose zero value is not the server default is written only when
// it is set, and empty strings and maps are left out, so that a hand-built
// table leaves what it does not state to the server instead of setting
// gc_grace_seconds = 0 or an empty compaction.
func (h toCQLHelpers) tableOptionsToCQL(ops TableOptions) []string {
	opts := map[string]string{
		"comment":                     h.escapeString(ops.Comment),
		"default_time_to_live":        strconv.FormatInt(int64(ops.DefaultTTL/time.Second), 10),
		"memtable_flush_period_in_ms": strconv.FormatInt(ops.MemtableFlushPeriod.Milliseconds(), 10),
	}
	if v, ok := ops.BloomFilterFPChance.Get(); ok {
		opts["bloom_filter_fp_chance"] = fmt.Sprint(v)
	}
	if v, ok := ops.CRCCheckChance.Get(); ok {
		opts["crc_check_chance"] = fmt.Sprint(v)
	}
	if v, ok := ops.GCGrace.Get(); ok {
		opts["gc_grace_seconds"] = strconv.FormatInt(int64(v/time.Second), 10)
	}
	if v, ok := ops.MaxIndexInterval.Get(); ok {
		opts["max_index_interval"] = strconv.Itoa(v)
	}
	if v, ok := ops.MinIndexInterval.Get(); ok {
		opts["min_index_interval"] = strconv.Itoa(v)
	}
	if ops.SpeculativeRetry != "" {
		opts["speculative_retry"] = h.escapeString(ops.SpeculativeRetry)
	}
	if len(ops.Caching) > 0 {
		opts["caching"] = h.cqlMapLiteral(ops.Caching)
	}
	if len(ops.Compaction) > 0 {
		opts["compaction"] = h.cqlMapLiteral(ops.Compaction)
	}
	// An empty Compression map is ScyllaDB's spelling of no compression.
	if ops.Compression != nil {
		opts["compression"] = h.cqlMapLiteral(ops.Compression)
	}

	// An unset CDC map means the table has no CDC options, not an empty set.
	if ops.CDC != nil {
		opts["cdc"] = h.cqlMapLiteral(ops.CDC)
	}

	if ops.InMemory {
		opts["in_memory"] = strconv.FormatBool(ops.InMemory)
	}

	// ScyllaDB's extension options are written when the schema states them.
	if ops.TombstoneGC != nil {
		opts["tombstone_gc"] = h.cqlMapLiteral(ops.TombstoneGC)
	}
	if ops.PerPartitionRateLimit != nil {
		opts["per_partition_rate_limit"] = h.cqlMapLiteral(ops.PerPartitionRateLimit)
	}
	if ops.PaxosGrace.Set {
		opts["paxos_grace_seconds"] = strconv.FormatInt(int64(ops.PaxosGrace.Value/time.Second), 10)
	}
	// Other holds finished CQL literals; a named option wins over an entry
	// of the same name.
	for key, literal := range ops.Other {
		if _, ok := opts[key]; !ok {
			opts[key] = literal
		}
	}

	out := make([]string, 0, len(opts))
	for key, opt := range opts {
		out = append(out, fmt.Sprintf("%s = %s", key, opt))
	}

	sort.Strings(out)
	return out
}

// tablePropertiesToCQL renders the WITH clause of a table: the clustering
// order, then the options. Table.Extensions is not read: the options the
// driver reads from extensions are in opts.
func (h toCQLHelpers) tablePropertiesToCQL(cks []*Column, opts TableOptions) string {
	return h.properties(cks, h.tableOptionsToCQL(opts))
}

// viewPropertiesToCQL renders the WITH clause of a materialized view: as
// tablePropertiesToCQL, with ScyllaDB's synchronous_updates when set.
func (h toCQLHelpers) viewPropertiesToCQL(vm *View) string {
	opts := h.tableOptionsToCQL(vm.Options)
	if vm.SynchronousUpdates.Set {
		opts = append(opts, "synchronous_updates = "+strconv.FormatBool(vm.SynchronousUpdates.Value))
		sort.Strings(opts)
	}
	return h.properties(vm.ClusteringColumns, opts)
}

func (h toCQLHelpers) properties(cks []*Column, opts []string) string {
	var properties []string
	if len(cks) > 0 {
		var inner []string
		for _, col := range cks {
			order := "ASC"
			if col.ClusteringOrder == ColumnOrderDesc {
				order = "DESC"
			}
			inner = append(inner, fmt.Sprintf("%s %s", h.ident(col.Name), order))
		}
		properties = append(properties, fmt.Sprintf("CLUSTERING ORDER BY (%s)", strings.Join(inner, ", ")))
	}
	properties = append(properties, opts...)
	return strings.Join(properties, "\n    AND ")
}

func (h toCQLHelpers) tableColumnToCQL(tm *Table) string {
	var sb strings.Builder

	var columns []string
	for _, cm := range tm.OrderedColumns {
		// A dense table without a value column of its own keeps a hidden
		// one of the empty type, which COMPACT STORAGE adds back.
		if tm.Flags.compact() && cm.Type == "empty" {
			continue
		}
		column := fmt.Sprintf("%s %s", h.ident(cm.Name), cm.Type)
		if cm.Kind == ColumnKindStatic {
			column += " static"
		}
		columns = append(columns, column)
	}
	if len(tm.PartitionKey) == 1 && len(tm.ClusteringColumns) == 0 && len(columns) > 0 {
		columns[0] += " PRIMARY KEY"
	}

	sb.WriteString(strings.Join(columns, ",\n    "))

	if len(tm.PartitionKey) > 1 || len(tm.ClusteringColumns) > 0 {
		sb.WriteString(",\n    PRIMARY KEY (")
		sb.WriteString(h.partitionKeyString(tm.PartitionKey, tm.ClusteringColumns))
		sb.WriteRune(')')
	}

	return sb.String()
}

func (h toCQLHelpers) partitionKeyString(pks, cks []*Column) string {
	var sb strings.Builder

	if len(pks) > 1 {
		sb.WriteRune('(')
		for i, pk := range pks {
			if i != 0 {
				sb.WriteString(", ")
			}
			sb.WriteString(h.ident(pk.Name))
		}
		sb.WriteRune(')')
	} else {
		sb.WriteString(h.ident(pks[0].Name))
	}

	if len(cks) > 0 {
		sb.WriteString(", ")
		for i, ck := range cks {
			if i != 0 {
				sb.WriteString(", ")
			}
			sb.WriteString(h.ident(ck.Name))
		}
	}

	return sb.String()
}
