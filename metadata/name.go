// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package metadata

import "strings"

// Name returns the internal name of the CQL identifier cqlIdent, the name
// system_schema stores and Snapshot lookups take: a quoted identifier
// without its quotes, with each doubled quote inside it made single, and an
// unquoted identifier folded to lower case, as the server folds it. So
// Name(`"MyTable"`) is "MyTable" and Name("MyTable") is "mytable". It does
// not check that cqlIdent is a valid identifier.
func Name(cqlIdent string) string {
	if len(cqlIdent) >= 2 && cqlIdent[0] == '"' && cqlIdent[len(cqlIdent)-1] == '"' {
		return strings.ReplaceAll(cqlIdent[1:len(cqlIdent)-1], `""`, `"`)
	}
	return strings.ToLower(cqlIdent)
}

// Ident returns the CQL identifier of the internal name name, the inverse of
// Name: name itself when it can be written bare, else name in double quotes
// with each quote inside it doubled. A name can be written bare when it is a
// lower-case letter followed by lower-case letters, digits and underscores,
// and is not a reserved word, so Ident("users") is "users", Ident("UserEvents")
// is `"UserEvents"` and Ident("table") is `"table"`. Name(Ident(name)) is
// name for every name, so Ident quotes a name to use in a statement built
// from a Snapshot lookup's names.
func Ident(name string) string {
	if !cqlIdentifierNeedsQuotes(name) {
		return name
	}
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}
