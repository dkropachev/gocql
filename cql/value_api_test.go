// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"errors"
)

type foundationCustomBlob struct {
	checks, encodes, decodes *int
	reject, errorAfterWrite  bool
}

func (c foundationCustomBlob) CheckType(t DataType) error {
	if c.checks != nil {
		*c.checks++
	}
	if c.reject || t.Kind() != KindBlob {
		return errors.New("unexpected type")
	}
	return nil
}
func (c foundationCustomBlob) Encode(w *ValueWriter, v []byte) error {
	if c.encodes != nil {
		*c.encodes++
	}
	if err := w.BorrowBytes(v); err != nil {
		return err
	}
	if c.errorAfterWrite {
		return errors.New("custom encoder failure")
	}
	return nil
}
func (c foundationCustomBlob) Decode(r ValueReader) ([]byte, error) {
	if c.decodes != nil {
		*c.decodes++
	}
	return r.Bytes().ownedBytes(), nil
}
func (c foundationCustomBlob) Clone(v []byte) []byte { return append([]byte(nil), v...) }

// codecTestMust unwraps checked constructors for known-valid fixture values.
func CodecTestMust[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

// buildErr returns the deferred error of a Value or DataType a constructor
// could not build, or nil.
func buildErr[T interface{ Value | DataType }](v T) error {
	switch v := any(v).(type) {
	case Value:
		return validateDataType(v.typ)
	case DataType:
		return validateDataType(v)
	}
	return nil
}

// valueMust returns v, panicking with its deferred error, for known-valid
// fixture values.
func valueMust(v Value) Value {
	if err := v.Err(); err != nil {
		panic(err)
	}
	return v
}
