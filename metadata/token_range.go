// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package metadata

// TokenRange is a range of the token ring, (Start, End], with its replicas
// in placement order.
//
// Snapshot.TokenRanges returns ranges that never wrap around the ring:
// Start < End, and the range of a token ring that would wrap from its last
// token to its first comes as two, (math.MinInt64, first] first and
// (last, math.MaxInt64] last, with the same replicas. A range's Start and
// End therefore bound a "token(pk) > Start AND token(pk) <= End" query as
// they are.
//
// The driver fills it; its zero value is empty.
type TokenRange struct {
	// Replicas lists the range's replicas, in placement order.
	Replicas []Replica
	// Start and End bound the range: it holds the tokens greater than Start
	// and at most End.
	Start, End int64
}

// Contains reports whether the range holds token: whether token is greater
// than Start and at most End. A range whose Start is not below its End holds
// no token.
func (r TokenRange) Contains(token int64) bool {
	return token > r.Start && token <= r.End
}
