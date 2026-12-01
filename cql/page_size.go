// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import "math"

// Unpaged is the page size that requests a result without paging, as in
// execopt.Options{PageSize: cql.Unpaged}, per call or as a session default. The request
// carries no page size, so the server returns the whole result in one
// response, within its own result size limits. Use it for results known to be
// small; a large unpaged result costs server and client memory at once. It is
// the largest int32, the largest page size the protocol carries, and the
// largest that execopt.Options.PageSize accepts.
const Unpaged = math.MaxInt32
