// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cqlerr

import "fmt"

// StreamCapabilityError reports that a streaming query cannot run on its
// connection: a mode or mapping without an incremental path, such as
// incremental receive over protocol 4 frame compression, or a result that
// is neither ROWS nor VOID. Nothing was streamed into caller storage.
//
// The driver returns it filled in; its zero value is an error without detail.
type StreamCapabilityError struct {
	// Reason says what cannot be streamed.
	Reason string
	// Compression is the connection's compression, as config.Compression
	// names it: "none", "lz4" or "snappy".
	Compression string
	// Protocol is the connection's protocol version.
	Protocol int
}

// Error names the protocol version, the compression and the reason.
func (e *StreamCapabilityError) Error() string {
	return fmt.Sprintf("gocql: streaming protocol %d/compression %s: %s", e.Protocol, e.Compression, e.Reason)
}

// Kind returns KindInvalid: the query asks for a streaming mode the
// connection's settings do not support, which trying again does not change.
func (e *StreamCapabilityError) Kind() Kind { return KindInvalid }
