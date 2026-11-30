// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cqlerr

import "strings"

// errorPrefix starts the message of every error the driver defines.
const errorPrefix = "gocql: "

// nestedText returns err's message without the "gocql: " prefix, for an
// error whose message is part of an enclosing error's that already starts
// with it.
func nestedText(err error) string {
	return strings.TrimPrefix(err.Error(), errorPrefix)
}

// writeNested writes nestedText(err) to b.
func writeNested(b *strings.Builder, err error) {
	b.WriteString(nestedText(err))
}
