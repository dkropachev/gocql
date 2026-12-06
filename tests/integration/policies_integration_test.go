//go:build integration

package integration

import (
	"context"
	"errors"
	"fmt"
	"math"
	"testing"

	gocql "github.com/scylladb/gocql/v2"
	"github.com/scylladb/gocql/v2/config"
	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/execopt"
	implRouting "github.com/scylladb/gocql/v2/internal/routing"
	"github.com/scylladb/gocql/v2/metadata"
	routing "github.com/scylladb/gocql/v2/routing"
)

func testV2InvalidDatacenter(t *testing.T, options routing.Options) {
	t.Helper()
	cluster := createV2Cluster()
	v2ConfigureRouting(t, cluster, options)
	session, err := gocql.Connect(context.Background(), mustBuild(t, cluster))
	if session != nil {
		session.Close()
	}
	if err == nil {
		t.Fatal("Connect was expected to fail with an unknown datacenter")
	}
	if _, ok := errors.AsType[*cql.ValidationError](err); !ok {
		t.Fatalf("expected datacenter validation error, got %T: %v", err, err)
	}
}

func testIfPolicyInitializedProperly(t *testing.T, cluster config.Config, keyspace string) {
	t.Helper()
	ctx := context.Background()
	session, err := gocql.Connect(ctx, cluster)
	if err != nil {
		t.Fatalf("failed to connect: %v", err)
	}
	defer session.Close()
	metadata := session.Metadata()
	hosts := metadata.Hosts()
	if len(hosts) == 0 {
		t.Fatal("token-aware metadata has no hosts")
	}
	tokens := 0
	for _, host := range hosts {
		hostTokens, _ := metadata.HostTokens(host.HostID)
		tokens += len(hostTokens)
	}
	if tokens == 0 {
		t.Fatal("token-aware metadata has no tokens")
	}
	local, err := v2ReadOne(ctx, session, "SELECT partitioner FROM system.local")
	if err != nil {
		t.Fatal(err)
	}
	partitionerValue, err := local.Get("partitioner")
	if err != nil {
		t.Fatal(err)
	}
	partitioner, err := partitionerValue.TextView()
	if err != nil || fmt.Sprint(partitioner) == "" {
		t.Fatalf("missing partitioner: %v", err)
	}
	// The no-keyspace bootstrap validates its original ring assertions above.
	// Explicit refresh loads schema for the additional qualified-query checks.
	if _, err := session.RefreshMetadata(ctx); err != nil {
		t.Fatal(err)
	}
	metadata = session.Metadata()
	// An empty table names a vnode keyspace's token ring; a tablet keyspace
	// has none, its tables each having their own placement.
	replication, _ := metadata.Replication(keyspace)
	ranges, complete, err := metadata.TokenRanges(keyspace, "")
	if replication.TabletBased {
		if !errors.Is(err, cqlerr.ErrNoTable) {
			t.Fatalf("TokenRanges of tablet keyspace %s without a table: %v, want ErrNoTable", keyspace, err)
		}
	} else if err != nil || len(ranges) == 0 || !complete {
		t.Fatalf("token-aware metadata has no keyspace ranges: %v", err)
	}
	// The ranges never wrap: they cover the ring in order, from
	// math.MinInt64 to math.MaxInt64, each with Start < End.
	next := int64(math.MinInt64)
	for _, tokenRange := range ranges {
		if len(tokenRange.Replicas) == 0 {
			t.Fatal("token-aware metadata has a range without replicas")
		}
		if tokenRange.Start != next || tokenRange.Start >= tokenRange.End {
			t.Fatalf("token range (%d, %d] does not follow %d without wrapping", tokenRange.Start, tokenRange.End, next)
		}
		next = tokenRange.End
	}
	if len(ranges) > 0 && next != math.MaxInt64 {
		t.Fatalf("token ranges end at %d, want math.MaxInt64", next)
	}
	table := v2SchemaRoutingName(t)
	if err := v2CreateTable(ctx, session, fmt.Sprintf("CREATE TABLE %s.%s (pk int PRIMARY KEY, v int)", keyspace, table)); err != nil {
		t.Fatal(err)
	}
	if _, err := v2Exec(ctx, session, fmt.Sprintf("INSERT INTO %s.%s (pk, v) VALUES (?, ?)", keyspace, table), cql.IntValue(7), cql.IntValue(9)); err != nil {
		t.Fatal(err)
	}
	prepared, err := session.Prepare(ctx, cql.Statement[[]cql.Value, cql.DynamicRow]{CQL: fmt.Sprintf("SELECT pk, v FROM %s.%s WHERE pk = ?", keyspace, table), Params: cql.DynamicParams, Rows: cql.DynamicRows})
	if err != nil {
		t.Fatal(err)
	}
	key := []cql.Value{cql.IntValue(7)}
	ri, err := prepared.Routing(key, execopt.CompiledOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !ri.Token.Set {
		t.Fatal("prepared partition key has no routing token")
	}
	replicas, err := session.Metadata().Replicas(keyspace, table, ri.Token.Value)
	if err != nil || len(replicas) == 0 {
		t.Fatalf("missing routing token replicas: %v", err)
	}
	for _, options := range []routing.Options{
		{FixedReplicaOrder: true, NoLeaderAware: true},
		{Datacenter: hosts[0].Datacenter, FixedReplicaOrder: true, NoLeaderAware: true},
		{Datacenter: hosts[0].Datacenter, Rack: hosts[0].Rack, FixedReplicaOrder: true, NoLeaderAware: true},
	} {
		policy := routing.NewPolicy(options)
		rows, err := prepared.Run(ctx, key, bindOptions(session, execopt.Options{RoutingPolicy: policy, Consistency: cql.Option[cql.Consistency]{Value: cql.ConsistencyOne, Set: true}}))
		if err != nil {
			t.Fatal(err)
		}
		var row cql.DynamicRow
		if !rows.NextInto(&row) {
			rows.Close()
			t.Fatalf("missing routed row: %v", rows.Err())
		}
		if v2SchemaRoutingInt(t, row, "pk") != 7 || v2SchemaRoutingInt(t, row, "v") != 9 {
			rows.Close()
			t.Fatal("unexpected routed row")
		}
		coordinator := rows.Result().HostID
		if rows.NextInto(&row) {
			rows.Close()
			t.Fatal("unexpected additional routed row")
		}
		if err := rows.Close(); err != nil {
			t.Fatal(err)
		}
		found := false
		for _, replica := range replicas {
			found = found || replica.Host.HostID == coordinator
		}
		if !found {
			t.Fatalf("coordinator %s is not a token replica: %v", coordinator, replicas)
		}
		for _, host := range session.Metadata().Hosts() {
			if host.HostID == coordinator && options.Datacenter != "" && host.Datacenter != options.Datacenter {
				t.Fatalf("coordinator is outside configured datacenter: %+v", host)
			}
		}
	}
}

// A test-only metadata input models down/removal events while retaining actual
// query admission and routing. Session metadata snapshots are immutable, so this
// fault injection cannot change shared HostInfo objects used by other sessions.
type v2UnavailableHostsRouting struct {
	routing.Policy
	oneHost bool
}

func (p v2UnavailableHostsRouting) Pick(info routing.Info, metadata *metadata.Snapshot) (metadata.Route, bool) {
	return p.Policy.Pick(info, p.unavailable(metadata))
}

func (p v2UnavailableHostsRouting) Fallback(info routing.Info, metadata *metadata.Snapshot) routing.Plan {
	return p.Policy.Fallback(info, p.unavailable(metadata))
}

// unavailable returns metadata with every host down.
func (p v2UnavailableHostsRouting) unavailable(snapshot *metadata.Snapshot) *metadata.Snapshot {
	state := *implRouting.SnapshotData(implRouting.SnapshotOf(snapshot))
	// The routing host index is rebuilt for the changed membership.
	state.InternalHostIndex = nil
	state.InternalHosts = snapshot.Hosts()
	for i := range state.InternalHosts {
		state.InternalHosts[i].Up = false
	}
	if p.oneHost && len(state.InternalHosts) > 1 {
		state.InternalHosts = state.InternalHosts[:1]
	}
	return implRouting.NewMetadataSnapshot(state).Public()
}
