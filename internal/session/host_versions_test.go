// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/logging"
	"github.com/scylladb/gocql/v2/internal/protocol"
	"github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/metadata"
)

// TestHostSnapshotVersions checks that the metadata carries the server
// version, schema version and cluster name the hosts report.
func TestHostSnapshotVersions(t *testing.T) {
	schema := cql.NewRandomUUID()
	columns := append(append([]rowsCol(nil), systemLocalCols...), rowsCol{"schema_version", optNative(cql.KindUUID)}, rowsCol{"cluster_name", optNative(cql.KindText)})
	srv := newControlTestServer(t, func(s *controlTestServer) {
		s.localRows = func(stream int, response *protocol.Framer) {
			row := append(systemLocalRow(net.IPv4(127, 0, 0, 1)), schema[:], []byte("Test Cluster"))
			writeRows(response, stream, columns, [][][]byte{row})
		}
	})
	config := settings.DefaultConfig(srv.Address)
	config.Protocol = 4
	config.Metadata.Mode = metadata.ModeNone
	config.Metadata.InitialDiscovery = false
	config.Metadata.AutomaticAgreement = false
	config.Pool.AdvancedShardAwareness.Enabled = false
	config.Pool.ConnectionsPerHost = 1
	config.Logger = logging.Nop()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s, err := Connect(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	snapshot := s.Metadata().Public()
	hosts := snapshot.Hosts()
	if len(hosts) != 1 {
		t.Fatalf("hosts = %+v", hosts)
	}
	if hosts[0].ReleaseVersion != "3.0.8" || hosts[0].SchemaVersion != schema {
		t.Fatalf("ReleaseVersion, SchemaVersion = %q, %v; want 3.0.8, %v", hosts[0].ReleaseVersion, hosts[0].SchemaVersion, schema)
	}
	if name := snapshot.ClusterName(); name != "Test Cluster" {
		t.Fatalf("ClusterName = %q", name)
	}
	var empty *metadata.Snapshot
	if empty.ClusterName() != "" {
		t.Fatal("a nil snapshot names a cluster")
	}
}
