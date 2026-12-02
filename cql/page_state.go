// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"hash"
)

// ParsePageState decodes a cursor PageState.Cursor or MarshalText encoded,
// start and completion included. Empty text is the start state, so a request without a
// cursor starts paging. Any other input it cannot decode is rejected with a
// ValidationError. The cursor carries the server's paging state: verify it
// before parsing one an untrusted client sent (see PageState), or use
// SealedCursor and OpenPageState, which do.
func ParsePageState(text string) (PageState, error) {
	var p PageState
	err := p.UnmarshalText([]byte(text))
	return p, err
}

// sealedCursorDomain separates the MAC of a sealed cursor from any other
// HMAC an application computes with the same key.
const sealedCursorDomain = "gocql sealed page state v1"

// SealedCursor returns the state as a cursor that an untrusted client can
// hold and send back, which OpenPageState verifies: the MarshalBinary
// encoding followed by its HMAC-SHA256 under key, as unpadded URL-safe
// base64. The MAC also covers each of bind, such as the statement's CQL,
// its parameters or the user the cursor was issued to, so that a cursor
// opens only with the same key and bind values: a client cannot forge a
// cursor, or replay one issued for another query or user. The start state
// seals to the empty string, as Cursor encodes it, so a request without a
// cursor starts paging. SealedCursor authenticates the cursor but does not
// encrypt it: the server's paging state in it can still reveal key values
// of the rows around the page boundary. key is a secret of at least 16
// bytes, such as 32 random bytes; SealedCursor panics on a shorter one, as
// OpenPageState rejects it.
func (p PageState) SealedCursor(key []byte, bind ...[]byte) string {
	if len(key) < minSealKey {
		panic("cql: PageState.SealedCursor: key shorter than 16 bytes")
	}
	if p.kind == 0 {
		return ""
	}
	state, _ := p.MarshalBinary()
	sealed := sealMAC(key, state, bind).Sum(state)
	return base64.RawURLEncoding.EncodeToString(sealed)
}

// minSealKey is the shortest key SealedCursor and OpenPageState accept.
const minSealKey = 16

// OpenPageState verifies a cursor SealedCursor returned under key and the
// same bind values, and decodes its state. The empty cursor is the start
// state, so a request without a cursor starts paging. A cursor that is
// malformed, was sealed under another key or other bind values, or was
// changed is rejected with a ValidationError whose Field is "page state",
// without telling which; the MAC is compared in constant time. A key
// shorter than 16 bytes is rejected the same way.
func OpenPageState(key []byte, cursor string, bind ...[]byte) (PageState, error) {
	if len(key) < minSealKey {
		return PageState{}, typeValidation("page state", "sealing key shorter than %d bytes", minSealKey)
	}
	if cursor == "" {
		return PageState{}, nil
	}
	sealed, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil || len(sealed) <= sha256.Size {
		return PageState{}, sealedCursorError()
	}
	state, mac := sealed[:len(sealed)-sha256.Size], sealed[len(sealed)-sha256.Size:]
	if !hmac.Equal(mac, sealMAC(key, state, bind).Sum(nil)) {
		return PageState{}, sealedCursorError()
	}
	var p PageState
	if err := p.UnmarshalBinary(state); err != nil {
		return PageState{}, err
	}
	return p, nil
}

// sealedCursorError rejects a sealed cursor that does not verify.
func sealedCursorError() error {
	return &ValidationError{Field: "page state", Err: errors.New("sealed cursor does not verify")}
}

// sealMAC returns the HMAC-SHA256 under key of the domain, each bind value
// length-prefixed so that no two lists of values encode alike, and state.
func sealMAC(key, state []byte, bind [][]byte) hash.Hash {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(sealedCursorDomain))
	var n [binary.MaxVarintLen64]byte
	mac.Write(n[:binary.PutUvarint(n[:], uint64(len(bind)))])
	for _, b := range bind {
		mac.Write(n[:binary.PutUvarint(n[:], uint64(len(b)))])
		mac.Write(b)
	}
	mac.Write(state)
	return mac
}
