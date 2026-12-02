// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"bytes"
	"encoding/base64"
	"errors"
	"testing"
)

// TestSealedCursor checks that a sealed cursor opens only with the key and
// bind values it was sealed with, that a changed cursor is rejected, and
// that the start state seals to the empty cursor.
func TestSealedCursor(t *testing.T) {
	key := bytes.Repeat([]byte{7}, 32)
	other := bytes.Repeat([]byte{8}, 32)
	bind := [][]byte{[]byte("SELECT v FROM t WHERE k = ?"), []byte("user-1")}
	for _, state := range []PageState{pageStateFromToken([]byte("token")), pageStateFromToken(nil), completePageState()} {
		cursor := state.SealedCursor(key, bind...)
		got, err := OpenPageState(key, cursor, bind...)
		if err != nil {
			t.Fatalf("%v: %v", state, err)
		}
		if got.kind != state.kind || !bytes.Equal(got.token, state.token) {
			t.Fatalf("opened %v, want %v", got, state)
		}
		rejected := func(name, cursor string, key []byte, bind ...[]byte) {
			t.Helper()
			_, err := OpenPageState(key, cursor, bind...)
			validation, ok := errors.AsType[*ValidationError](err)
			if !ok || validation.Field != "page state" {
				t.Fatalf("%v %s: err = %v, want a page state ValidationError", state, name, err)
			}
		}
		rejected("other key", cursor, other, bind...)
		rejected("other bind", cursor, key, []byte("SELECT v FROM t WHERE k = ?"), []byte("user-2"))
		rejected("bind split differently", cursor, key, []byte("SELECT v FROM t WHERE k = ?user-1"))
		rejected("no bind", cursor, key)
		rejected("unsealed", state.Cursor(), key, bind...)
		rejected("not base64", "!"+cursor, key, bind...)
		raw, _ := base64.RawURLEncoding.DecodeString(cursor)
		for i := range raw {
			changed := bytes.Clone(raw)
			changed[i] ^= 1
			rejected("changed", base64.RawURLEncoding.EncodeToString(changed), key, bind...)
		}
		rejected("short key", cursor, key[:15], bind...)
	}
	if cursor := (PageState{}).SealedCursor(key); cursor != "" {
		t.Fatalf("start state sealed to %q", cursor)
	}
	if got, err := OpenPageState(key, ""); err != nil || !got.IsZero() {
		t.Fatalf("empty cursor = %v, %v; want the start state", got, err)
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("SealedCursor accepted a short key")
			}
		}()
		pageStateFromToken([]byte("t")).SealedCursor(key[:8])
	}()
}
