// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/scylladb/gocql/v2/internal/wire"
)

// Bytes is an immutable view of response bytes. Cursor views expire on advancement or Close
// unless a PageLease pins the page; One detaches them. Clone creates an owned copy.
//
// Clone panics with ErrReleased on an expired view; Copy is
// the checked form and returns that error instead. Expiry detection is
// best-effort: a release that races the check is not caught, so a view must
// never be used after its page may have been released.
//
// The zero Bytes is empty.
type Bytes struct {
	lease wire.Ref
	chain wire.Chain
}

// Text is a validated text view with the same lifetime as Bytes. Copy
// materializes an owned string; cursor callers must do so before the view
// expires.
//
// On an expired view Clone panics with ErrReleased, Copy returns that error,
// and Format prints "<released>", so printing or logging one never fails.
// Detection is best-effort, as for Bytes.
//
// The zero Text is empty.
type Text struct{ bytes Bytes }

// BorrowBytes borrows b without copying. The caller must keep it immutable until
// all operations using the resulting view have completed.
func BorrowBytes(b []byte) Bytes {
	c, _ := wire.NewChain(wire.Borrow(b))
	return Bytes{chain: c}
}

// BorrowText borrows s without copying, as BorrowBytes does. It does not
// check s: encoding the Text into a text column fails for invalid UTF-8,
// and into an ascii column for a non-ASCII byte, as encoding a string does.
func BorrowText(s string) Text {
	c, _ := wire.NewChain(wire.BorrowString(s))
	return Text{bytes: Bytes{chain: c}}
}

// Len returns the number of bytes in the view.
func (b Bytes) Len() int { return int(b.chain.Len()) }

// Format writes the bytes for fmt verbs: %v as lowercase hex, as %x does,
// and any other verb as a []byte would print, or "<released>" once the view
// has expired, so that formatting and logging an expired view never panics.
func (b Bytes) Format(f fmt.State, verb rune) {
	owned, err := b.Copy()
	if err != nil {
		fmt.Fprint(f, "<released>")
		return
	}
	if verb == 'v' {
		verb = 'x'
	}
	fmt.Fprintf(f, fmt.FormatString(f, verb), owned)
}
func (b Bytes) checkAlive() error {
	if !b.lease.IsZero() && !b.lease.Alive() {
		return ErrReleased
	}
	return nil
}
func (b Bytes) each(fn func(wire.Span) error) error {
	if err := b.checkAlive(); err != nil {
		return err
	}
	return b.chain.Each(fn)
}

// At returns the byte at offset. It returns ErrReleased once the view has
// expired, and an error for an offset out of range.
func (b Bytes) At(offset int) (byte, error) {
	if err := b.checkAlive(); err != nil {
		return 0, err
	}
	if offset < 0 || offset >= b.Len() {
		return 0, wire.ErrBounds
	}
	c, err := b.chain.Slice(int64(offset), 1)
	if err != nil {
		return 0, err
	}
	return wire.NewCursor(c).Uint8()
}

// Slice returns the view of length bytes starting at offset, with the same
// lifetime as b. It returns ErrReleased once the view has expired, and an
// error for a range outside the view.
func (b Bytes) Slice(offset, length int) (Bytes, error) {
	if err := b.checkAlive(); err != nil {
		return Bytes{}, err
	}
	c, err := b.chain.Slice(int64(offset), int64(length))
	if err != nil {
		return Bytes{}, err
	}
	return Bytes{chain: c, lease: b.lease}, nil
}

// WriteTo writes the bytes to w, implementing io.WriterTo. It returns
// ErrReleased once the view has expired.
func (b Bytes) WriteTo(w io.Writer) (int64, error) {
	var total int64
	err := b.each(func(s wire.Span) error {
		n, err := w.Write(s.Bytes())
		if n < 0 || n > s.Len() {
			return io.ErrShortWrite
		}
		total += int64(n)
		if err != nil {
			return err
		}
		if n != s.Len() {
			return io.ErrShortWrite
		}
		return nil
	})
	return total, err
}

// CopyTo copies the bytes into dst and returns how many it copied. When dst
// is too short it copies the prefix that fits and returns io.ErrShortBuffer.
// It returns ErrReleased once the view has expired.
func (b Bytes) CopyTo(dst []byte) (int, error) {
	if err := b.checkAlive(); err != nil {
		return 0, err
	}
	return b.chain.CopyTo(dst)
}

// Equal reports whether the view holds exactly p, without allocating. It
// returns ErrReleased once the view has expired.
func (b Bytes) Equal(p []byte) (bool, error) {
	if err := b.checkAlive(); err != nil {
		return false, err
	}
	if b.Len() != len(p) {
		return false, nil
	}
	if data, ok := b.chain.Contiguous(); ok {
		return string(data) == string(p), nil
	}
	equal := true
	err := b.chain.Each(func(s wire.Span) error {
		n := s.Len()
		if string(s.Bytes()) != string(p[:n]) {
			equal = false
			return errStopEach
		}
		p = p[n:]
		return nil
	})
	if err != nil && err != errStopEach { //nolint:errorlint // sentinel of this function
		return false, err
	}
	return equal, nil
}

// errStopEach ends a chain walk early.
var errStopEach = errors.New("stop")

// AppendTo appends the bytes to dst and returns the extended slice, as
// append does, allocating only when dst lacks the room. It returns dst
// unchanged and ErrReleased once the view has expired.
func (b Bytes) AppendTo(dst []byte) ([]byte, error) {
	if err := b.checkAlive(); err != nil {
		return dst, err
	}
	n := b.Len()
	dst = slices.Grow(dst, n)
	start := len(dst)
	if _, err := b.chain.CopyTo(dst[start : start+n]); err != nil {
		return dst[:start], err
	}
	return dst[:start+n], nil
}

// Clone returns an owned copy that never expires. It panics with ErrReleased
// once the view has expired; Copy is the checked form.
func (b Bytes) Clone() Bytes { return BorrowBytes(b.ownedBytes()) }

// ownedBytes is Copy, panicking with Copy's error.
func (b Bytes) ownedBytes() []byte {
	dst, err := b.Copy()
	if err != nil {
		panic(err)
	}
	return dst
}

// Copy returns an owned copy of the bytes, or ErrReleased once the view has
// expired.
func (b Bytes) Copy() ([]byte, error) {
	if err := b.checkAlive(); err != nil {
		return nil, err
	}
	dst := make([]byte, b.Len())
	if _, err := b.chain.CopyTo(dst); err != nil {
		return nil, err
	}
	return dst, nil
}

// Bytes returns the text's UTF-8 bytes, with the same lifetime.
func (t Text) Bytes() Bytes { return t.bytes }

// Len returns the length of the text in bytes, as len does for a string.
func (t Text) Len() int { return t.bytes.Len() }

// Equal reports whether the text is exactly s, without allocating. It
// returns ErrReleased once the view has expired.
func (t Text) Equal(s string) (bool, error) {
	if err := t.bytes.checkAlive(); err != nil {
		return false, err
	}
	if t.bytes.Len() != len(s) {
		return false, nil
	}
	if data, ok := t.bytes.chain.Contiguous(); ok {
		return string(data) == s, nil
	}
	equal := true
	err := t.bytes.chain.Each(func(sp wire.Span) error {
		n := sp.Len()
		if string(sp.Bytes()) != s[:n] {
			equal = false
			return errStopEach
		}
		s = s[n:]
		return nil
	})
	if err != nil && err != errStopEach { //nolint:errorlint // sentinel of this function
		return false, err
	}
	return equal, nil
}

// Clone returns an owned copy that never expires. It panics with ErrReleased
// once the view has expired.
func (t Text) Clone() Text { return Text{bytes: t.bytes.Clone()} }

// Format writes the text for fmt verbs, as a string would print, or
// "<released>" once the view has expired, so that formatting and logging an
// expired view never panics. Text has no String method: Copy is the one way
// to extract the text, and it reports an expired view.
func (t Text) Format(f fmt.State, verb rune) {
	fmt.Fprintf(f, fmt.FormatString(f, verb), t.string())
}

// string is Copy for diagnostics: "<released>" once the view has expired.
func (t Text) string() string {
	s, err := t.Copy()
	if err != nil {
		return "<released>"
	}
	return s
}

// Copy returns an owned string, or ErrReleased once the view has expired.
func (t Text) Copy() (string, error) {
	if err := t.bytes.checkAlive(); err != nil {
		return "", err
	}
	var b strings.Builder
	b.Grow(t.bytes.Len())
	if err := t.bytes.each(func(s wire.Span) error { _, err := b.Write(s.Bytes()); return err }); err != nil {
		return "", err
	}
	return b.String(), nil
}
