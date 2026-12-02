// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"bytes"
	"encoding"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"testing"
)

// TestPageStateFormat checks that every verb prints a state's kind and its
// token's length, never the token: Cursor is the only encoded form.
func TestPageStateFormat(t *testing.T) {
	secret := pageStateFromToken([]byte("partition-key"))
	for _, tc := range []struct {
		state PageState
		want  string
	}{
		{startPage(), "start"},
		{completePageState(), "complete"},
		{pageStateFromToken(nil), "more(0 bytes)"},
		{secret, "more(13 bytes)"},
	} {
		for _, verb := range []string{"%v", "%+v", "%s", "%#v", "%d", "%x"} {
			if got := fmt.Sprintf(verb, tc.state); got != tc.want {
				t.Errorf("Sprintf(%q, %s) = %q, want %q", verb, tc.want, got, tc.want)
			}
		}
		if got := fmt.Sprintf("%q", tc.state); got != strconv.Quote(tc.want) {
			t.Errorf("Sprintf(%%q, %s) = %q", tc.want, got)
		}
	}
	// A value holding a state prints it the same way.
	holder := struct{ State PageState }{secret}
	for _, verb := range []string{"%v", "%+v", "%#v"} {
		if got := fmt.Sprintf(verb, holder); !strings.Contains(got, "more(13 bytes)") || strings.Contains(got, "partition") || strings.Contains(got, "112") {
			t.Errorf("Sprintf(%q, holder) = %q", verb, got)
		}
	}
}

// TestPageStateLogValue checks that log/slog's text and JSON handlers log a
// state's hidden form, not the Cursor that carries its token.
func TestPageStateLogValue(t *testing.T) {
	secret := pageStateFromToken([]byte("partition-key"))
	cursor := secret.Cursor()
	for _, tc := range []struct {
		state PageState
		want  string
	}{
		{startPage(), "start"},
		{completePageState(), "complete"},
		{secret, "more(13 bytes)"},
	} {
		if got := tc.state.LogValue(); got.Kind() != slog.KindString || got.String() != tc.want {
			t.Errorf("LogValue() = %v, want %q", got, tc.want)
		}
		var out bytes.Buffer
		for _, h := range []slog.Handler{slog.NewTextHandler(&out, nil), slog.NewJSONHandler(&out, nil)} {
			slog.New(h).Info("page", "state", tc.state)
		}
		if got := out.String(); strings.Count(got, tc.want) != 2 || strings.Contains(got, cursor) {
			t.Errorf("slog output for %s = %q", tc.want, got)
		}
	}
}

// stateToken returns a copy of p's continuation token, nil for the start and
// complete states.
func stateToken(p PageState) []byte {
	if p.kind != 1 {
		return nil
	}
	return append([]byte{}, p.token...)
}

func TestPageState(t *testing.T) {
	t.Run("FromToken", func(t *testing.T) {
		start := startPage()
		empty := pageStateFromToken(nil)
		complete := completePageState()
		if start.More() || start.Complete() || !empty.More() || empty.Complete() || !complete.Complete() {
			t.Fatal("page state distinctions lost")
		}
		if stateToken(start) != nil || stateToken(complete) != nil {
			t.Fatal("initial or complete state exported a continuation token")
		}
		if stateToken(empty) == nil {
			t.Fatal("empty continuation became absent")
		}
		token := []byte{1}
		state := pageStateFromToken(token)
		token[0] = 2
		copy := stateToken(state)
		copy[0] = 3
		if stateToken(state)[0] != 1 {
			t.Fatal("state token aliased")
		}
		for _, state := range []PageState{empty, state} {
			restored := pageStateFromToken(stateToken(state))
			if !restored.More() || restored.Complete() || string(stateToken(restored)) != string(stateToken(state)) {
				t.Fatal("continuation token did not round-trip")
			}
		}
	})

	// TestPageState/Cursor checks that ParsePageState reads back every
	// state's Cursor, completion included, and that the start state's cursor
	// is empty.
	t.Run("Cursor", func(t *testing.T) {
		if c := startPage().Cursor(); c != "" {
			t.Fatalf("start cursor = %q, want empty", c)
		}
		for name, state := range map[string]PageState{
			"start":    startPage(),
			"empty":    pageStateFromToken(nil),
			"token":    pageStateFromToken([]byte{0, 1, 2, 0xff}),
			"complete": completePageState(),
		} {
			got, err := ParsePageState(state.Cursor())
			if err != nil || got.kind != state.kind || string(stateToken(got)) != string(stateToken(state)) {
				t.Fatalf("%s: ParsePageState(%q) = %+v, %v", name, state.Cursor(), got, err)
			}
		}
	})

	// TestPageState/Binary checks that the binary form under Cursor and
	// SealedCursor round trips every state, the empty continuation
	// included, copying the token, and rejects other input.
	t.Run("Binary", func(t *testing.T) {
		states := map[string]PageState{
			"start":    startPage(),
			"empty":    pageStateFromToken(nil),
			"token":    pageStateFromToken([]byte{0, 1, 2, 0xff}),
			"complete": completePageState(),
		}
		for name, state := range states {
			b := state.appendBinary(nil)
			got, err := parseBinary(b)
			if err != nil {
				t.Fatal(name, err)
			}
			if !got.Equal(state) || (stateToken(got) == nil) != (stateToken(state) == nil) {
				t.Errorf("%s: binary round trip gave %+v", name, got)
			}
			if len(b) > 1 {
				b[1] = 7 // the decoded token is a copy
				if stateToken(got)[0] == 7 {
					t.Errorf("%s: decoded token aliases its input", name)
				}
			}
		}
		for name, b := range map[string][]byte{"start kind": {0}, "kind": {3}, "start token": {0, 1}, "complete token": {2, 1}} {
			if _, err := parseBinary(b); !errors.As(err, new(*ValidationError)) {
				t.Errorf("%s: parseBinary(%v) = %v, want a ValidationError", name, b, err)
			}
		}
		for _, bad := range []string{"not base64!", "AA"} {
			if _, err := ParsePageState(bad); !errors.As(err, new(*ValidationError)) {
				t.Errorf("ParsePageState(%q) = %v, want a ValidationError", bad, err)
			}
		}
		if got, err := ParsePageState(""); err != nil || !got.IsZero() {
			t.Errorf(`ParsePageState("") = %+v, %v; want the start state`, got, err)
		}
	})
}

// TestPageStateNotTextMarshaler checks that a PageState is neither a text
// nor a binary marshaler, so encoding/json, and any other encoder that
// prefers those interfaces, cannot write its token by itself: a PageState
// field marshals as an empty object.
func TestPageStateNotTextMarshaler(t *testing.T) {
	var state any = pageStateFromToken([]byte("partition-key"))
	if _, ok := state.(encoding.TextMarshaler); ok {
		t.Error("PageState is a TextMarshaler")
	}
	if _, ok := state.(encoding.BinaryMarshaler); ok {
		t.Error("PageState is a BinaryMarshaler")
	}
	if _, ok := any(new(PageState)).(encoding.TextUnmarshaler); ok {
		t.Error("*PageState is a TextUnmarshaler")
	}
	b, err := json.Marshal(struct{ Next PageState }{pageStateFromToken([]byte("partition-key"))})
	if err != nil || bytes.Contains(b, []byte(base64.RawURLEncoding.EncodeToString([]byte("partition-key")))) || string(b) != `{"Next":{}}` {
		t.Errorf("json.Marshal = %s, %v; want no token", b, err)
	}
}

// TestPageStateEqual checks that Equal compares the kind and the token.
func TestPageStateEqual(t *testing.T) {
	states := []PageState{startPage(), pageStateFromToken(nil), pageStateFromToken([]byte{1}), pageStateFromToken([]byte{2}), completePageState()}
	for i, p := range states {
		for j, q := range states {
			if got := p.Equal(q); got != (i == j) {
				t.Errorf("%v.Equal(%v) = %v", p, q, got)
			}
		}
	}
	if !pageStateFromToken([]byte{1, 2}).Equal(pageStateFromToken([]byte{1, 2})) {
		t.Error("equal tokens in distinct slices compare unequal")
	}
}

// TestPageStateNextCursor checks that NextCursor and NextSealedCursor are
// the cursors of a state with more pages and empty for the start and
// complete states, and that NextSealedCursor checks the key first.
func TestPageStateNextCursor(t *testing.T) {
	key := bytes.Repeat([]byte{7}, 16)
	more := pageStateFromToken([]byte{1, 2})
	if more.NextCursor() != more.Cursor() || more.NextCursor() == "" {
		t.Errorf("NextCursor = %q, want %q", more.NextCursor(), more.Cursor())
	}
	if got := more.NextSealedCursor(key, []byte("u")); got != more.SealedCursor(key, []byte("u")) {
		t.Errorf("NextSealedCursor = %q", got)
	}
	opened, err := OpenPageState(key, more.NextSealedCursor(key, []byte("u")), []byte("u"))
	if err != nil || !opened.Equal(more) {
		t.Errorf("OpenPageState(NextSealedCursor) = %v, %v", opened, err)
	}
	for _, done := range []PageState{startPage(), completePageState()} {
		if done.NextCursor() != "" || done.NextSealedCursor(key) != "" {
			t.Errorf("%v: NextCursor %q, NextSealedCursor %q; want empty", done, done.NextCursor(), done.NextSealedCursor(key))
		}
	}
	defer func() {
		if recover() == nil {
			t.Error("NextSealedCursor accepted a short key")
		}
	}()
	completePageState().NextSealedCursor([]byte("short"))
}
