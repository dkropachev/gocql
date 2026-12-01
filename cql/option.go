// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"fmt"
	"io"
)

// Option is a value that may be absent: Set reports whether Value holds one.
// In a setting, such as an execopt.Options field, it tells an explicit zero
// apart from the inherited default: the zero Option inherits, Some(v)
// applies v. In a result, such as cqlerr.AttemptFailure.ShardID, an unset Option means
// the value is not known.
//
// Option is a settings and result type, not a column type: a struct
// mapping does not map an Option field, and CodecOf has no codec for one.
// For a nullable column use a *T, which is nil for NULL, or Nullable[T];
// for a parameter that may be left unset use BindValue[T].
type Option[T any] struct {
	// Value is the value when Set is true.
	Value T
	// Set reports that Value holds a value.
	Set bool
}

// Some returns an Option set to v, for a setting or a result; a nullable
// column value is a *T or a Nullable[T] (see Option).
func Some[T any](v T) Option[T] { return Option[T]{Value: v, Set: true} }

// Get returns Value and Set, for an if statement:
//
//	if prev, ok := result.Previous.Get(); ok { ... }
func (o Option[T]) Get() (T, bool) { return o.Value, o.Set }

// Or returns Value when Set, and def otherwise.
func (o Option[T]) Or(def T) T {
	if o.Set {
		return o.Value
	}
	return def
}

// Format implements fmt.Formatter: an unset Option prints "unset", quoted
// under %q, and a set one prints its Value with the same verb and flags, so
// that a struct of settings, such as execopt.Options, prints PageSize:100
// or PageSize:unset rather than {Value:0 Set:false}. Under %#v it prints
// cql.Some(<value>) or the type's zero literal, such as cql.Option[int]{}.
func (o Option[T]) Format(f fmt.State, verb rune) {
	switch {
	case verb == 'v' && f.Flag('#') && o.Set:
		_, _ = fmt.Fprintf(f, "cql.Some(%#v)", o.Value)
	case verb == 'v' && f.Flag('#'):
		_, _ = fmt.Fprintf(f, "%T{}", o)
	case o.Set:
		_, _ = fmt.Fprintf(f, fmt.FormatString(f, verb), o.Value)
	case verb == 'q':
		_, _ = io.WriteString(f, `"unset"`)
	default:
		_, _ = io.WriteString(f, "unset")
	}
}
