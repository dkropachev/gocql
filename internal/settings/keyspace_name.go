// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package settings

// IsKeyspaceName reports whether name can be a keyspace's internal name, as
// system_schema holds it: ASCII letters, digits and underscores, in the case
// the server stores it in. A quoted CQL identifier, with its quotes, is not.
// event.Filter.Keyspace and config.Metadata.Keyspaces take such names.
func IsKeyspaceName(name string) bool {
	if name == "" {
		return false
	}
	for _, c := range name {
		if !('a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || '0' <= c && c <= '9' || c == '_') {
			return false
		}
	}
	return true
}
