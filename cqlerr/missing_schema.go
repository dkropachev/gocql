// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cqlerr

import "strings"

// missingSchema reads a server error's message and returns ErrNoTable when it
// reports a table that does not exist, ErrNoKeyspace when it reports a
// keyspace that does not exist, and nil otherwise. It knows the messages of
// ScyllaDB and of Cassandra 2.1 to 5.0:
//
//   - "unconfigured table t" (both, for a query), and Cassandra 2's
//     "unconfigured columnfamily t";
//   - "Keyspace ks does not exist" (ScyllaDB) and "Keyspace 'ks' does not
//     exist" (Cassandra), for a query;
//   - "Can't find a column family t in keyspace ks" and "Can't find a
//     keyspace ks" (ScyllaDB's schema lookups);
//   - "Cannot drop non existing table 't' in keyspace 'ks'." and "Cannot
//     drop non existing keyspace 'ks'." (ScyllaDB, Cassandra 3);
//   - "Table 'ks.t' doesn't exist" and "Keyspace 'ks' doesn't exist"
//     (Cassandra 4 and later, for ALTER and DROP).
//
// A server may word the message otherwise, so it is a best effort.
func missingSchema(message string) error {
	m := strings.ToLower(message)
	gone := strings.Contains(m, "does not exist") || strings.Contains(m, "doesn't exist")
	switch {
	case strings.Contains(m, "unconfigured table"), strings.Contains(m, "unconfigured columnfamily"),
		strings.Contains(m, "can't find a column family"), strings.Contains(m, "can't find a table"),
		strings.Contains(m, "non existing table"), gone && strings.HasPrefix(m, "table "):
		return ErrNoTable
	case strings.Contains(m, "can't find a keyspace"), strings.Contains(m, "non existing keyspace"),
		gone && strings.HasPrefix(m, "keyspace "):
		return ErrNoKeyspace
	}
	return nil
}
