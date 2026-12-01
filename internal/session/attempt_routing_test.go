// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/settings"
)

// TestAttemptEventRouting checks that the routing.Info a policy routes with
// carries the request's serial consistency, and that the attempt events its
// Learn receives carry that Info, on the direct path and on the general one
// (a speculation policy that never fires).
func TestAttemptEventRouting(t *testing.T) {
	for _, speculate := range []bool{false, true} {
		for _, serial := range []cql.Option[cql.Consistency]{{}, cql.Some(cql.ConsistencySerial)} {
			_, routes, run, _, peers := hostsSession(t, 1)
			go func() {
				stream, ok := serverRead(peers[0])
				if !ok {
					return
				}
				_, _ = peers[0].Write(typedTestResponse(t, 4, stream, runtimeRowsBody(nil, "row")))
			}()
			profile := settings.InternalDefaultProfile()
			profile.Routing = routes
			if speculate {
				profile.Speculation = runtimeSpeculation{}
			}
			if err := run(new(withProfile(Options{Consistency: cql.Some(cql.ConsistencyQuorum), SerialConsistency: serial}, new(profile)))); err != nil {
				t.Fatal(err)
			}
			want := cql.ConsistencyLocalSerial
			if serial.Set {
				want = serial.Value
			}
			infos, events := routes.routed(), routes.observed()
			if len(infos) != 1 || len(events) != 1 {
				t.Fatalf("speculate %v, serial %v: %d plans, %d events", speculate, serial, len(infos), len(events))
			}
			if infos[0].Consistency != cql.ConsistencyQuorum || infos[0].SerialConsistency != want {
				t.Errorf("speculate %v: routing.Info = %+v, want QUORUM and serial %v", speculate, infos[0], want)
			}
			if events[0].Routing != infos[0] {
				t.Errorf("speculate %v: AttemptEvent.Routing = %+v, want %+v", speculate, events[0].Routing, infos[0])
			}
		}
	}
}
