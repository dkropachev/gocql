// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package connectivity

import (
	"fmt"

	"github.com/scylladb/gocql/v2/cqlerr"
)

// SupersededError reports that a connection being opened lost a race with
// the topology: its pool generation, sharder or client route changed while
// it opened, so the driver closed it. It is not the caller's mistake, so it
// is no cql.ValidationError: it matches cqlerr.ErrConnectionClosed, which
// KindOf reports as KindConnection, transient, so a connect or a pool fill
// tries again with the current generation.
type SupersededError struct {
	// What names the generation that changed, such as "pool generation".
	What string
	// Reason says how the opening was superseded.
	Reason string
}

// Superseded returns a *SupersededError for what, with the reason format
// and args give.
func Superseded(what, format string, args ...any) error {
	return &SupersededError{What: what, Reason: fmt.Sprintf(format, args...)}
}

// Error names the generation and the reason.
func (e *SupersededError) Error() string {
	return "gocql: " + e.What + ": " + e.Reason
}

// Unwrap returns cqlerr.ErrConnectionClosed: the opened connection was
// closed, and opening another can succeed.
func (e *SupersededError) Unwrap() error { return cqlerr.ErrConnectionClosed }
