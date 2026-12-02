// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"fmt"
	"strings"
)

// BatchKind selects native protocol batch semantics. Its values are the
// protocol's, so the zero BatchKind is LoggedBatch. Later releases may add
// values, so a switch over them needs a default case.
type BatchKind uint8

// Batch kinds, with their native protocol values.
const (
	// LoggedBatch is applied atomically through the batch log.
	LoggedBatch BatchKind = 0

	// UnloggedBatch skips the batch log, so it is not atomic across partitions.
	UnloggedBatch BatchKind = 1

	// CounterBatch holds only counter updates.
	CounterBatch BatchKind = 2
)

// String returns the batch kind name, or BatchKind(n) for a value it does
// not define.
func (k BatchKind) String() string {
	switch k {
	case LoggedBatch:
		return "logged"
	case UnloggedBatch:
		return "unlogged"
	case CounterBatch:
		return "counter"
	default:
		return fmt.Sprintf("BatchKind(%d)", uint8(k))
	}
}

// MarshalText implements encoding.TextMarshaler with the kind's String
// form, and returns a ValidationError whose Field is "batch kind" for a value
// String does not name.
func (k BatchKind) MarshalText() (text []byte, err error) {
	if k > CounterBatch {
		return nil, typeValidation("batch kind", "undefined kind %d", uint8(k))
	}
	return []byte(k.String()), nil
}

// UnmarshalText implements encoding.TextUnmarshaler. It accepts the names
// String returns for the defined kinds, "logged", "unlogged" and "counter",
// in any case, and returns a ValidationError whose Field is "batch kind" for
// any other text.
func (k *BatchKind) UnmarshalText(text []byte) error {
	switch strings.ToLower(string(text)) {
	case "logged":
		*k = LoggedBatch
	case "unlogged":
		*k = UnloggedBatch
	case "counter":
		*k = CounterBatch
	default:
		return typeValidation("batch kind", "unknown kind %q", string(text))
	}
	return nil
}

// ParseBatchKind parses a batch kind name, such as "unlogged", ignoring
// case. It is BatchKind.UnmarshalText for a string, so it rejects an unknown
// name with a ValidationError.
func ParseBatchKind(s string) (BatchKind, error) {
	var kind BatchKind
	err := kind.UnmarshalText([]byte(s))
	return kind, err
}

// MustParseBatchKind is ParseBatchKind that panics on error, as
// MustParseConsistency is for ParseConsistency.
func MustParseBatchKind(s string) BatchKind {
	kind, err := ParseBatchKind(s)
	if err != nil {
		panic(err)
	}
	return kind
}
