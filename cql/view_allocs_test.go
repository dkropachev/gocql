//go:build !race

// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import "testing"

// TestViewHelpersAllocs checks that Text.Len and Equal, and Bytes.Equal and
// AppendTo into a slice with room, do not allocate, over one span and many.
func TestViewHelpersAllocs(t *testing.T) {
	data := []byte("héllo, world")
	other := []byte("héllo, worle")
	for name, b := range map[string]Bytes{"contiguous": BorrowBytes(data), "split": fourteenthSplitBytes(t, data)} {
		text := Text{bytes: b}
		dst := make([]byte, 0, 64)
		var sink bool
		allocs := testing.AllocsPerRun(100, func() {
			eq, _ := text.Equal("héllo, world")
			ne, _ := text.Equal("héllo, worle")
			beq, _ := b.Equal(data)
			bne, _ := b.Equal(other)
			out, _ := b.AppendTo(dst[:0])
			sink = eq && !ne && beq && !bne && text.Len() == len(out)
		})
		if allocs != 0 {
			t.Fatalf("%s: %v allocations", name, allocs)
		}
		if !sink {
			t.Fatalf("%s: wrong results", name)
		}
	}
}
