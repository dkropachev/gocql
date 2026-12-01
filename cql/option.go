// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"fmt"
	"io"
	"reflect"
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
	default:
		formatWord(f, verb, "unset")
	}
}

// formatWord prints word for a value that has none, quoted under %q.
func formatWord(f fmt.State, verb rune, word string) {
	if verb == 'q' {
		_, _ = fmt.Fprintf(f, "%q", word)
		return
	}
	_, _ = io.WriteString(f, word)
}

// Format implements fmt.Formatter as Option.Format does: NULL prints
// "null", quoted under %q, and a valid Nullable prints its Value with the
// same verb and flags, so that a struct with a Nullable field prints
// Name:alice or Name:null rather than {Value:alice Valid:true}. Under %#v
// it prints cql.NonNull(<value>) or the type's zero literal, such as
// cql.Nullable[string]{}.
func (n Nullable[T]) Format(f fmt.State, verb rune) {
	switch {
	case verb == 'v' && f.Flag('#') && n.Valid:
		_, _ = fmt.Fprintf(f, "cql.NonNull(%#v)", n.Value)
	case verb == 'v' && f.Flag('#'):
		_, _ = fmt.Fprintf(f, "%T{}", n)
	case n.Valid:
		_, _ = fmt.Fprintf(f, fmt.FormatString(f, verb), n.Value)
	default:
		formatWord(f, verb, "null")
	}
}

// Format implements fmt.Formatter as Option.Format does: a BindValue that
// binds a value prints it with the same verb and flags, and one that binds
// NULL or UNSET prints "null" or "unset", quoted under %q. Under %#v it
// prints the call that builds it: cql.Bind(<value>), cql.BindNull[T]() or
// cql.BindUnset[T]().
func (b BindValue[T]) Format(f fmt.State, verb rune) {
	if verb == 'v' && f.Flag('#') {
		switch b.state {
		case bindPresent:
			_, _ = fmt.Fprintf(f, "cql.Bind(%#v)", b.value)
		case bindNull:
			_, _ = fmt.Fprintf(f, "cql.BindNull[%s]()", typeArg[T]())
		default:
			_, _ = fmt.Fprintf(f, "cql.BindUnset[%s]()", typeArg[T]())
		}
		return
	}
	switch b.state {
	case bindPresent:
		_, _ = fmt.Fprintf(f, fmt.FormatString(f, verb), b.value)
	case bindNull:
		formatWord(f, verb, "null")
	default:
		formatWord(f, verb, "unset")
	}
}

// Format implements fmt.Formatter as Option.Format does: an empty value
// prints "empty", quoted under %q, and any other prints its Value with the
// same verb and flags. Under %#v it prints the composite literal, such as
// cql.MaybeEmpty[int32]{Empty:true} or cql.MaybeEmpty[int32]{Value:5}.
func (m MaybeEmpty[T]) Format(f fmt.State, verb rune) {
	switch {
	case verb == 'v' && f.Flag('#') && m.Empty:
		_, _ = fmt.Fprintf(f, "%T{Empty:true}", m)
	case verb == 'v' && f.Flag('#'):
		_, _ = fmt.Fprintf(f, "%T{Value:%#v}", m, m.Value)
	case m.Empty:
		formatWord(f, verb, "empty")
	default:
		_, _ = fmt.Fprintf(f, fmt.FormatString(f, verb), m.Value)
	}
}

// typeArg returns T as it is spelled in a type argument.
func typeArg[T any]() string { return reflect.TypeFor[T]().String() }
