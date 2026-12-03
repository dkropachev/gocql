// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

// Package metadata describes what a session knows about the cluster. A
// Snapshot holds the topology (hosts, token ring and tablets) and the schema:
// keyspaces, tables, columns, indexes, views, user types, functions and
// aggregates. Mode controls how much schema a session loads; topology always
// loads.
//
// A Snapshot is immutable: gocql.Session.Metadata returns the latest one,
// and the session publishes a new one, of a greater Generation, for every
// change. Lookups such as Table and Function copy what they return, so a
// caller may modify the result; listings such as TableNames and
// FunctionSignatures return names without copying the objects. Lookups take
// the server's internal names, which Name converts a CQL identifier to.
// Coverage tells how much of a keyspace the session loads, so that a
// lookup that reports false tells an object that does not exist from one
// the snapshot does not load. Diff lists what differs between two
// keyspaces.
//
// Placement: Snapshot.Replicas returns the replicas of a token, and
// Snapshot.TokenRanges the token ranges of a keyspace's token ring or a
// tablet table, each a TokenRange (Start, End] with its replicas. The ranges
// never wrap around the ring: each has Start < End, and the vnode range from
// the ring's last token to its first comes as two ranges,
// (math.MinInt64, first] and (last, math.MaxInt64]. A complete list covers
// the ring in order, so a full table scan reads each range with
// "token(pk) > Start AND token(pk) <= End", and TokenRange.Contains tells
// whether a range holds a token. A tablet table's list is complete only once
// the session knows every tablet; gocql.Session.RefreshPlacement loads them.
//
// Function and aggregate overloads are keyed by their signature, as
// Signature builds it from a name and argument types; FunctionBySignature
// and AggregateBySignature look one up by it.
package metadata
