// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cluster

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/internal/binding"
	"github.com/scylladb/gocql/v2/internal/cqltype"
	implMetadata "github.com/scylladb/gocql/v2/internal/metadata"
	routing "github.com/scylladb/gocql/v2/internal/routing"
	"github.com/scylladb/gocql/v2/internal/tablets"
	"github.com/scylladb/gocql/v2/internal/transport"
	routing2 "github.com/scylladb/gocql/v2/routing"
)

// tabletRow is one row of system.tablets: a tablet ending at lastToken, or,
// for a table whose tablets are its base table's, only the static
// base_table.
type tabletRow struct {
	replicas  []tabletReplica
	lastToken cql.Nullable[int64]
	baseTable cql.UUID
}

// tabletReplica is one element of the replicas column: a host and shard.
type tabletReplica struct {
	host  cql.UUID
	shard int32
}

// tabletsQuery reads the tablets of one table. It selects every column, so
// that a column older ScyllaDB versions lack, such as base_table, is skipped
// instead of failing the query.
const tabletsQuery = "SELECT * FROM system.tablets WHERE table_id = ?"

func tabletsStatement() binding.Statement[cql.UUID, tabletRow] {
	replica := cql.TupleDecoder(cql.Row(
		cql.ColumnAt(0, cql.UUIDCodec, func(r *tabletReplica) *cql.UUID { return &r.host }),
		cql.ColumnAt(1, cql.Int32Codec, func(r *tabletReplica) *int32 { return &r.shard }),
	))
	return binding.Statement[cql.UUID, tabletRow]{
		CQL:    tabletsQuery,
		Params: cql.OneParam(cql.Encoder[cql.UUID](cql.UUIDCodec)),
		Rows: implMetadata.InternalV2SchemaRows[tabletRow]{InternalFields: []implMetadata.InternalV2SchemaField[tabletRow]{
			implMetadata.InternalV2RequiredSchemaColumn("last_token", cql.NullableDecoder[int64](cql.Int64Codec), func(r *tabletRow) *cql.Nullable[int64] { return &r.lastToken }),
			implMetadata.InternalV2RequiredSchemaColumn("replicas", cql.Decoder[[]tabletReplica](cql.ListDecoder(replica)), func(r *tabletRow) *[]tabletReplica { return &r.replicas }),
			implMetadata.InternalV2SchemaColumn("base_table", cql.Decoder[cql.UUID](cql.UUIDCodec), func(r *tabletRow) *cql.UUID { return &r.baseTable }),
		}},
	}
}

// LoadPlacement reads the tablets of keyspace.table from system.tablets over
// the control connection and publishes them as the table's whole placement,
// replacing what the session learned of it from responses. It returns the
// snapshot after the publication. A keyspace that does not use tablets is
// placed by the snapshot's token ring already: LoadPlacement returns the
// current snapshot without a query. A keyspace the snapshot does not hold
// wraps cqlerr.ErrNoKeyspace, and a table or view of a tablet keyspace it
// does not hold, cqlerr.ErrNoTable, since the session keys tablets by the
// table's schema.
func (s *Core) LoadPlacement(ctx context.Context, keyspace, table string) (*routing.MetadataSnapshot, error) {
	if ctx == nil {
		return nil, cqltype.TypeValidation("context", "nil context")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s == nil || s.Closed() {
		return nil, cqlerr.ErrClosed
	}
	p := s.Peripheral()
	if !p.admitMetadataWork() {
		return nil, cqlerr.ErrClosed
	}
	defer p.workers.Done()
	k := routing.InternalMetadataTable{InternalKeyspace: keyspace, InternalTable: table}
	// A placement the session invalidated, or a schema change, between the
	// read and the publication drops the read; it is read again.
	for attempt := 0; ; attempt++ {
		m := s.Metadata()
		ks := routing.SnapshotData(m).InternalKeyspaces[keyspace]
		if ks == nil {
			_, _, err := routing.InternalMetadataSnapshotLookupRanges(m, keyspace, table)
			return m, err
		}
		if !ks.Replication.TabletBased {
			return m, nil
		}
		if _, _, err := routing.InternalMetadataSnapshotLookupRanges(m, keyspace, table); err != nil {
			return m, err
		}
		stamp := s.CaptureTabletFeedback(routing2.Info{Keyspace: keyspace, Table: table}, m)
		identity := sessionResolveTabletFeedback(&stamp, k)
		id, err := cql.ParseUUID(identity)
		if err != nil || !stamp.InternalValid {
			if attempt < 3 {
				continue
			}
			return m, cqltype.TypeValidation("tablet placement", "the schema of %s.%s changed while its tablets were read", keyspace, table)
		}
		hints, err := s.readTablets(ctx, keyspace, table, id)
		if err != nil {
			return s.Metadata(), err
		}
		if s.publishLoadedPlacement(p, k, identity, stamp, hints) {
			return s.Metadata(), nil
		}
		if attempt >= 3 {
			return s.Metadata(), cqltype.TypeValidation("tablet placement", "the schema or placement of %s.%s kept changing while its tablets were read", keyspace, table)
		}
	}
}

// readTablets reads the tablets of the table with id, following base_table
// to the table whose tablets it shares.
func (s *Core) readTablets(ctx context.Context, keyspace, table string, id cql.UUID) ([]tablets.TabletInfo, error) {
	control := s.privateStorage.InternalControl
	if control == nil {
		return nil, implMetadata.InternalErrNoControl
	}
	h := control.InternalGetConn()
	if h == nil || h.InternalConn == nil {
		return nil, cqlerr.ErrNoConnections
	}
	conn, ok := h.InternalConn.(*transport.Conn)
	if !ok {
		return nil, cqltype.TypeValidation("tablet placement", "connection does not support typed requests")
	}
	timeout := s.privateStorage.InternalCfg.MetadataSchemaRequestTimeout
	if timeout <= 0 {
		timeout = time.Minute
	}
	uuidType, _ := cql.ScalarType(cql.KindUUID)
	columns := cql.NewColumns(cql.ColumnSpec{Name: "table_id", Type: uuidType})
	for range 2 {
		rows, err := readV2SystemRowsVia(ctx, conn.InternalVersion, timeout, conn.InternalExecuteV2System, tabletsStatement(), columns, id)
		if err != nil {
			return nil, fmt.Errorf("gocql: reading the tablets of %s.%s: %w", keyspace, table, err)
		}
		var base cql.UUID
		out := make([]tablets.TabletInfo, 0, len(rows))
		first := int64(math.MinInt64)
		for _, r := range rows {
			if !r.baseTable.IsZero() && r.baseTable != id {
				base = r.baseTable
			}
			if !r.lastToken.Valid {
				continue
			}
			replicas := make([]tablets.ReplicaInfo, len(r.replicas))
			for i, rep := range r.replicas {
				replicas[i] = tablets.NewReplicaInfo(tablets.HostUUID(rep.host), int(rep.shard))
			}
			t, err := tablets.NewTabletInfo(keyspace, table, first, r.lastToken.Value, replicas)
			if err != nil {
				return nil, cqltype.TypeValidation("tablet placement", "%s.%s: %v", keyspace, table, err)
			}
			out = append(out, t)
			first = r.lastToken.Value
		}
		if len(out) == 0 && !base.IsZero() {
			id = base
			continue
		}
		if len(out) == 0 {
			return nil, cqltype.TypeValidation("tablet placement", "system.tablets holds no tablets of %s.%s", keyspace, table)
		}
		return out, nil
	}
	return nil, cqltype.TypeValidation("tablet placement", "system.tablets holds no tablets of %s.%s", keyspace, table)
}

// publishLoadedPlacement publishes hints as the whole placement of table k,
// whose identity and stamp were captured before they were read. It reports
// false when the table's schema or the session's placement changed since
// the capture, so the hints may be stale.
func (s *Core) publishLoadedPlacement(p *InternalV2PeripheralState, k routing.InternalMetadataTable, identity string, stamp routing.InternalTabletFeedbackStamp, hints []tablets.TabletInfo) bool {
	if !s.storeLoadedPlacement(p, k, identity, stamp, hints) {
		return false
	}
	// A feedback resync keeps the table tracked as a tablet table.
	p.InternalFeedbackMu.Lock()
	p.knownTabletTables[k] = true
	p.InternalFeedbackMu.Unlock()
	return true
}

// storeLoadedPlacement is publishLoadedPlacement under the publication locks.
func (s *Core) storeLoadedPlacement(p *InternalV2PeripheralState, k routing.InternalMetadataTable, identity string, stamp routing.InternalTabletFeedbackStamp, hints []tablets.TabletInfo) bool {
	p.publishMu.Lock()
	defer p.publishMu.Unlock()
	p.InternalMu.Lock()
	defer p.InternalMu.Unlock()
	old := p.InternalSnapshot.Load()
	if old == nil || p.closed {
		return false
	}
	epoch := p.InternalPlacementEpoch.Load()
	if !s.tabletSchemaCurrent(k, identity) || stamp.InternalEpoch != epoch || routing.SnapshotData(old).InternalPlacementEpoch != epoch || stamp.InternalSchema != p.schemaEpoch[k.InternalKeyspace] || stamp.InternalTable != p.tableRevision[k] || p.schemaDropped[k.InternalKeyspace] || identity != routing.InternalMetadataSnapshotTableIdentity(old, k) {
		return false
	}
	t := routing.InternalTabletPlacement{InternalIdentity: identity}
	for _, h := range hints {
		t, _ = routing.InternalUpdateTabletPlacement(t, h)
	}
	next := routing.InternalClonePlacementSnapshot(old)
	routing.SnapshotData(next).InternalPlacementSignal = &p.InternalPlacementEpoch
	routing.SnapshotData(next).InternalPlacements = routing.SnapshotData(next).InternalPlacements.Put(k, t)
	p.InternalSnapshot.Store(next)
	return true
}
