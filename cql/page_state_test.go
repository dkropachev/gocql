// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"bytes"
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
// state's hidden form, not the MarshalText cursor that carries its token.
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
			text, _ := state.MarshalText()
			if string(text) != state.Cursor() {
				t.Fatalf("%s: Cursor %q differs from MarshalText %q", name, state.Cursor(), text)
			}
		}
	})

	// TestPageState/Marshal checks that the binary and text encodings round
	// trip every state, the empty continuation included, and reject other
	// input.
	t.Run("Marshal", func(t *testing.T) {
		states := map[string]PageState{
			"start":    startPage(),
			"empty":    pageStateFromToken(nil),
			"token":    pageStateFromToken([]byte{0, 1, 2, 0xff}),
			"complete": completePageState(),
		}
		for name, state := range states {
			b, err := state.MarshalBinary()
			if err != nil {
				t.Fatal(name, err)
			}
			var got PageState
			if err := got.UnmarshalBinary(b); err != nil {
				t.Fatal(name, err)
			}
			if got.More() != state.More() || got.Complete() != state.Complete() || string(stateToken(got)) != string(stateToken(state)) || (stateToken(got) == nil) != (stateToken(state) == nil) {
				t.Errorf("%s: binary round trip gave %+v", name, got)
			}
			if len(b) > 1 {
				b[1] = 7 // the decoded token is a copy
				if stateToken(got)[0] == 7 {
					t.Errorf("%s: decoded token aliases its input", name)
				}
			}
			text, err := json.Marshal(state)
			if err != nil {
				t.Fatal(name, err)
			}
			got = PageState{}
			if err := json.Unmarshal(text, &got); err != nil {
				t.Fatal(name, err)
			}
			if got.More() != state.More() || got.Complete() != state.Complete() || string(stateToken(got)) != string(stateToken(state)) {
				t.Errorf("%s: text round trip through %s gave %+v", name, text, got)
			}
		}
		for name, b := range map[string][]byte{"kind": {3}, "start token": {0, 1}, "complete token": {2, 1}} {
			var got PageState
			if err := got.UnmarshalBinary(b); !errors.As(err, new(*ValidationError)) {
				t.Errorf("%s: UnmarshalBinary(%v) = %v, want a ValidationError", name, b, err)
			}
		}
		var got PageState
		if err := got.UnmarshalText([]byte("not base64!")); !errors.As(err, new(*ValidationError)) {
			t.Errorf("UnmarshalText of bad base64 = %v, want a ValidationError", err)
		}
	})

	// TestPageState/Parse checks that ParsePageState reads back every state
	// MarshalText writes, empty text being the start, and rejects bad input.
	t.Run("Parse", func(t *testing.T) {
		for name, state := range map[string]PageState{
			"start":    startPage(),
			"empty":    pageStateFromToken(nil),
			"token":    pageStateFromToken([]byte{0, 1, 2, 0xff}),
			"complete": completePageState(),
		} {
			text, _ := state.MarshalText()
			got, err := ParsePageState(string(text))
			if err != nil {
				t.Fatal(name, err)
			}
			if got.More() != state.More() || got.Complete() != state.Complete() || string(stateToken(got)) != string(stateToken(state)) {
				t.Errorf("%s: ParsePageState(%q) = %+v", name, text, got)
			}
		}
		if _, err := ParsePageState("not base64!"); !errors.As(err, new(*ValidationError)) {
			t.Errorf("ParsePageState of bad base64 = %v, want a ValidationError", err)
		}
	})

	// TestPageState/EmptyStart checks that the start state encodes as empty
	// binary and text, that empty input decodes to it, whatever state the
	// receiver held, and that the start state's pre-release encodings, a
	// single zero byte and its text "AA", are rejected.
	t.Run("EmptyStart", func(t *testing.T) {
		if b, err := (PageState{}).MarshalBinary(); err != nil || b == nil || len(b) != 0 {
			t.Fatalf("start MarshalBinary = %v, %v; want empty", b, err)
		}
		if text, err := (PageState{}).MarshalText(); err != nil || len(text) != 0 {
			t.Fatalf("start MarshalText = %q, %v; want empty", text, err)
		}
		inputs := map[string]func(*PageState) error{
			"binary nil":   func(p *PageState) error { return p.UnmarshalBinary(nil) },
			"binary empty": func(p *PageState) error { return p.UnmarshalBinary([]byte{}) },
			"text empty":   func(p *PageState) error { return p.UnmarshalText(nil) },
		}
		for name, decode := range inputs {
			got := pageStateFromToken([]byte{1})
			if err := decode(&got); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			if got.More() || got.Complete() || stateToken(got) != nil {
				t.Errorf("%s: decoded %+v, want the start state", name, got)
			}
		}
		for name, err := range map[string]error{
			"binary zero": new(PageState).UnmarshalBinary([]byte{0}),
			"text AA":     new(PageState).UnmarshalText([]byte("AA")),
		} {
			if !errors.As(err, new(*ValidationError)) {
				t.Errorf("%s: %v, want a ValidationError", name, err)
			}
		}
		var got PageState
		if err := json.Unmarshal([]byte(`""`), &got); err != nil || got.More() || got.Complete() {
			t.Errorf(`json "" = %+v, %v; want the start state`, got, err)
		}
	})
}
