// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cql

import (
	"net/netip"
	"testing"
)

func TestResultDiagnostics(t *testing.T) {
	t.Run("ZeroValue", func(t *testing.T) {
		var empty Result
		if empty.Warnings() != nil || empty.CQLTraces() != nil || empty.CustomPayload() != nil {
			t.Fatal("empty result reports diagnostics")
		}
	})

	t.Run("AddWarnings", func(t *testing.T) {
		a := Result{}
		a.addWarnings("w1")
		b := a // copies share nothing that a later append can change
		a.addWarnings("w2")
		b.addWarnings("other")
		if got := a.Warnings(); len(got) != 2 || got[1] != "w2" {
			t.Fatal(got)
		}
		if got := b.Warnings(); len(got) != 2 || got[1] != "other" {
			t.Fatal(got)
		}
	})

	t.Run("MergeResult", func(t *testing.T) {
		var a, b, merged Result
		a.addWarnings("w1", "w2")
		b.addWarnings("w1", "other")
		a.Address, a.AddrPort = "10.0.0.1:9042", netip.MustParseAddrPort("10.0.0.1:9042")
		a.Datacenter, a.Rack = "dc1", "r1"
		b.Node = Node{HostID: UUID{2}, Address: "/run/scylla/cql.sock", Datacenter: "dc2"}
		mergeResult(&merged, a)
		if merged.AddrPort != a.AddrPort {
			t.Fatal(merged.AddrPort)
		}
		mergeResult(&merged, b)
		if len(merged.Warnings()) != 4 || len(a.Warnings()) != 2 {
			t.Fatal(merged.Warnings(), a.Warnings())
		}
		// The last page's coordinator wins, as one Node: a Unix socket's
		// zero AddrPort and an unreported rack included.
		if merged.Node != b.Node {
			t.Fatal(merged.Node)
		}
		// Retries and speculations add up over the pages, as attempts do.
		mergeResult(&merged, Result{Attempts: 2, Retries: 1})
		mergeResult(&merged, Result{Attempts: 3, Retries: 1, Speculations: 1})
		if merged.Attempts != 5 || merged.Retries != 2 || merged.Speculations != 1 {
			t.Fatalf("merged %d attempts, %d retries, %d speculations", merged.Attempts, merged.Retries, merged.Speculations)
		}
	})

	// A page with no completed attempt keeps the consistency an earlier
	// page achieved.
	t.Run("MergeAchievedConsistency", func(t *testing.T) {
		var merged Result
		mergeResult(&merged, Result{AchievedConsistency: Some(ConsistencyQuorum)})
		mergeResult(&merged, Result{})
		if merged.AchievedConsistency != Some(ConsistencyQuorum) {
			t.Fatal(merged.AchievedConsistency)
		}
	})

	// CustomPayloadValue returns a copy of the latest entry of a key, a null
	// value included, and reports a key no response carried.
	t.Run("CustomPayloadValue", func(t *testing.T) {
		var r Result
		if v, ok := r.CustomPayloadValue("k"); ok || v != nil {
			t.Fatal(v, ok)
		}
		r.addCustomPayload(PayloadEntry{Key: "k", Value: []byte("first")}, PayloadEntry{Key: "null"})
		r.addCustomPayload(PayloadEntry{Key: "k", Value: []byte("last")})
		v, ok := r.CustomPayloadValue("k")
		if !ok || string(v) != "last" {
			t.Fatalf("CustomPayloadValue(k) = %q, %v", v, ok)
		}
		v[0] = 'X'
		if v, _ := r.CustomPayloadValue("k"); string(v) != "last" {
			t.Fatal("CustomPayloadValue shares storage")
		}
		if v, ok := r.CustomPayloadValue("null"); !ok || v != nil {
			t.Fatalf("CustomPayloadValue(null) = %v, %v", v, ok)
		}
		if _, ok := r.CustomPayloadValue("missing"); ok {
			t.Fatal("missing key found")
		}
	})

	t.Run("CloneResult", func(t *testing.T) {
		var r Result
		r.addWarnings("w1", "w2")
		clone := cloneResult(r)
		clone.Warnings()[0] = "changed"
		if r.Warnings()[0] != "w1" {
			t.Fatal("clone shares storage")
		}
	})

	t.Run("SetDiagnostics", func(t *testing.T) {
		var r Result
		r.addWarnings("w1")
		r.setDiagnostics(nil, nil, nil)
		if r.Warnings() != nil {
			t.Fatal("SetDiagnostics did not clear")
		}
	})
}
