// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package metrics

import "github.com/scylladb/gocql/v2/cqlerr"

// SetSnapshotErrors sets s's count of errors of kind, as the session does.
func SetSnapshotErrors(s *Snapshot, kind cqlerr.Kind, n uint64) { s.errorsByKind[kind] = n }

// SetHostErrors sets h's count of errors of kind, as the session does.
func SetHostErrors(h *Host, kind cqlerr.Kind, n uint64) { h.errorsByKind[kind] = n }
