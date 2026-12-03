// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package routing

import (
	"cmp"
	"errors"
	"iter"
	"maps"
	"math/rand/v2"
	"strings"
	"sync/atomic"
	"unsafe"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/internal/tablets"
	"github.com/scylladb/gocql/v2/metadata"
	"github.com/scylladb/gocql/v2/routing"
	// Immutable AVL indices share every unaffected subtree. Neither an observation
	// nor a routing plan may mutate a published node or replica slice.
)

// placementOrder orders the keys of a placement tree. Implementations are
// empty structs, so a tree carries its order in its type, not in each call.
type placementOrder[K any] interface {
	compare(a, b K) int
}

// tokenOrder orders tablet ranges by their last token.
type tokenOrder struct{}

func (tokenOrder) compare(a, b int64) int { return cmp.Compare(a, b) }

// tableOrder orders placements by keyspace, then table.
type tableOrder struct{}

func (tableOrder) compare(a, b InternalMetadataTable) int {
	// Names are ordered by length first: a lookup mostly meets names of
	// other lengths, or its own keyspace, and decides those without
	// comparing bytes in order.
	if c := comparePlacementName(a.InternalKeyspace, b.InternalKeyspace); c != 0 {
		return c
	}
	return comparePlacementName(a.InternalTable, b.InternalTable)
}

// InternalPlacementTree is an immutable AVL tree ordered by O. A nil tree is
// empty; Put and Delete return a new root sharing unchanged subtrees.
type InternalPlacementTree[K, V any, O placementOrder[K]] struct {
	key           K
	InternalValue V
	left, right   *InternalPlacementTree[K, V, O]
	height        int
}

func (n *InternalPlacementTree[K, V, O]) treeHeight() int {
	if n == nil {
		return 0
	}
	return n.height
}

func placementNode[K, V any, O placementOrder[K]](key K, value V, l, r *InternalPlacementTree[K, V, O]) *InternalPlacementTree[K, V, O] {
	return &InternalPlacementTree[K, V, O]{key: key, InternalValue: value, left: l, right: r, height: 1 + max(l.treeHeight(), r.treeHeight())}
}

func (n *InternalPlacementTree[K, V, O]) balance() *InternalPlacementTree[K, V, O] {
	if n.left.treeHeight() > n.right.treeHeight()+1 {
		l := n.left
		if l.right.treeHeight() > l.left.treeHeight() {
			r := l.right
			l = placementNode(r.key, r.InternalValue, placementNode(l.key, l.InternalValue, l.left, r.left), r.right)
		}
		return placementNode(l.key, l.InternalValue, l.left, placementNode(n.key, n.InternalValue, l.right, n.right))
	}
	if n.right.treeHeight() > n.left.treeHeight()+1 {
		r := n.right
		if r.left.treeHeight() > r.right.treeHeight() {
			l := r.left
			r = placementNode(l.key, l.InternalValue, l.left, placementNode(r.key, r.InternalValue, l.right, r.right))
		}
		return placementNode(r.key, r.InternalValue, placementNode(n.key, n.InternalValue, n.left, r.left), r.right)
	}
	return n
}

// Get returns the node holding key, or nil.
func (n *InternalPlacementTree[K, V, O]) Get(key K) *InternalPlacementTree[K, V, O] {
	var order O
	for n != nil {
		c := order.compare(key, n.key)
		if c == 0 {
			return n
		}
		if c < 0 {
			n = n.left
		} else {
			n = n.right
		}
	}
	return nil
}

// Put returns a tree that maps key to value.
func (n *InternalPlacementTree[K, V, O]) Put(key K, value V) *InternalPlacementTree[K, V, O] {
	if n == nil {
		return placementNode[K, V, O](key, value, nil, nil)
	}
	var order O
	c := order.compare(key, n.key)
	if c == 0 {
		return placementNode(key, value, n.left, n.right)
	}
	if c < 0 {
		return placementNode(n.key, n.InternalValue, n.left.Put(key, value), n.right).balance()
	}
	return placementNode(n.key, n.InternalValue, n.left, n.right.Put(key, value)).balance()
}

// Delete returns a tree without key.
func (n *InternalPlacementTree[K, V, O]) Delete(key K) *InternalPlacementTree[K, V, O] {
	if n == nil {
		return nil
	}
	var order O
	c := order.compare(key, n.key)
	if c < 0 {
		return placementNode(n.key, n.InternalValue, n.left.Delete(key), n.right).balance()
	}
	if c > 0 {
		return placementNode(n.key, n.InternalValue, n.left, n.right.Delete(key)).balance()
	}
	if n.left == nil {
		return n.right
	}
	if n.right == nil {
		return n.left
	}
	next := n.right
	for next.left != nil {
		next = next.left
	}
	return placementNode(next.key, next.InternalValue, n.left, n.right.Delete(next.key)).balance()
}

// All yields the tree's entries in key order.
func (n *InternalPlacementTree[K, V, O]) All() iter.Seq2[K, V] {
	return func(yield func(K, V) bool) { n.walk(yield) }
}

func (n *InternalPlacementTree[K, V, O]) walk(yield func(K, V) bool) bool {
	return n == nil || n.left.walk(yield) && yield(n.key, n.InternalValue) && n.right.walk(yield)
}

func comparePlacementName(a, b string) int {
	if len(a) != len(b) {
		if len(a) < len(b) {
			return -1
		}
		return 1
	}
	if a == b {
		return 0
	}
	return strings.Compare(a, b)
}

var tabletObservationID atomic.Uint64

type InternalTabletRange struct {
	InternalSpan    Span
	InternalVersion cql.Option[uint64]
	observation     uint64
}
type InternalTabletRangeTree = InternalPlacementTree[int64, *InternalTabletRange, tokenOrder]
type InternalTabletPlacement struct {
	InternalRanges *InternalTabletRangeTree
	// index lists InternalRanges in chunks for lookups; it is used only
	// while its root is still InternalRanges.
	index            *tabletRangeIndex
	InternalIdentity string
}
type tabletPlacementTree = InternalPlacementTree[InternalMetadataTable, InternalTabletPlacement, tableOrder]

func InternalTabletRangeAfter(n *InternalTabletRangeTree, token int64) *InternalTabletRangeTree {
	var result *InternalTabletRangeTree
	for n != nil {
		if n.key > token {
			result = n
			n = n.left
		} else {
			n = n.right
		}
	}
	return result
}
func InternalTabletRangeFor(n *InternalTabletRangeTree, token int64) *InternalTabletRangeTree {
	var result *InternalTabletRangeTree
	for n != nil {
		if n.key >= token {
			result = n
			n = n.left
		} else {
			n = n.right
		}
	}
	if result != nil && token > result.InternalValue.InternalSpan.Start {
		return result
	}
	return nil
}
func (a *InternalTabletRange) SameTabletObservation(h tablets.TabletInfo) bool {
	v, ok := h.Version()
	if a.InternalVersion.Set != ok || ok && a.InternalVersion.Value != v || a.InternalSpan.Start != h.FirstToken() || a.InternalSpan.End != h.LastToken() {
		return false
	}
	r := h.ReplicasUnsafe()
	if len(r) != len(a.InternalSpan.Replicas) {
		return false
	}
	for i, t := range a.InternalSpan.Replicas {
		if t.HostID != cql.UUID(r[i].HostUUIDValue()) || !t.ShardID.Set || t.ShardID.Value != uint32(r[i].ShardID()) {
			return false
		}
	}
	return true
}
func InternalUpdateTabletRange(root *InternalTabletRangeTree, h tablets.TabletInfo) (*InternalTabletRangeTree, bool) {
	first, last := h.FirstToken(), h.LastToken()
	n := InternalTabletRangeAfter(root, first)
	if n != nil && n.InternalValue.SameTabletObservation(h) {
		return root, false
	}
	for n != nil && n.InternalValue.InternalSpan.Start < last {
		root = root.Delete(n.key)
		n = InternalTabletRangeAfter(root, first)
	}
	r := &InternalTabletRange{observation: tabletObservationID.Add(1), InternalSpan: Span{Start: first, End: last, Replicas: make([]Target, len(h.ReplicasUnsafe()))}}
	for i, replica := range h.ReplicasUnsafe() {
		r.InternalSpan.Replicas[i] = Target{HostID: cql.UUID(replica.HostUUIDValue()), ShardID: cql.Option[uint32]{Value: uint32(replica.ShardID()), Set: true}}
	}
	r.InternalVersion.Value, r.InternalVersion.Set = h.Version()
	return root.Put(last, r), true
}

func InternalMetadataSnapshotTableIdentity(m *MetadataSnapshot, k InternalMetadataTable) string {
	if m == nil {
		return ""
	}
	ks := SnapshotData(m).InternalKeyspaces[k.InternalKeyspace]
	if ks == nil {
		return ""
	}
	if t := ks.Tables[k.InternalTable]; t != nil {
		return t.ID.String()
	}
	if v := ks.Views[k.InternalTable]; v != nil {
		return v.ID.String()
	}
	return ""
}

// InternalMetadataSnapshotTabletRoot returns the tablets m tracks for table
// k, and whether it tracks them; a stale snapshot (see placementStale) tracks
// none. Tablet feedback compares against it; public lookups use
// snapshotTabletRoot, which answers from the snapshot's own tablets.
func InternalMetadataSnapshotTabletRoot(m *MetadataSnapshot, k InternalMetadataTable) (*InternalTabletRangeTree, bool) {
	root, ok := snapshotTabletRoot(m, k)
	if ok && placementStale(m) {
		return nil, true
	}
	return root, ok
}

// snapshotTabletRoot returns the tablets m holds for table k, and whether it
// tracks k's tablets, stale or not.
func snapshotTabletRoot(m *MetadataSnapshot, k InternalMetadataTable) (*InternalTabletRangeTree, bool) {
	if m == nil {
		return nil, false
	}
	if n := SnapshotData(m).InternalPlacements.Get(k); n != nil {
		return n.InternalValue.InternalRanges, true
	}
	return nil, false
}

// placementStale reports that the session forgot every tablet it knew
// after m was published, because more tablet hints arrived than it could
// queue (internal/cluster's QueueTabletFeedback). The built-in plan then
// routes m's requests to no replicas, since the tablets it holds may have
// moved; a public lookup on m still answers from m's own tablets.
func placementStale(m *MetadataSnapshot) bool {
	d := SnapshotData(m)
	return d.InternalPlacementSignal != nil && d.InternalPlacementEpoch != d.InternalPlacementSignal.Load()
}

// InternalTabletLookup is the tablet holding a request's token in a
// snapshot, found once for an execution and shared by its tablet version
// block and its routing plan.
type InternalTabletLookup struct {
	// ref is, when tracked, the tablet holding the token
	// (*InternalTabletRange) or nil; otherwise it is nil or the
	// *placementCacheEntry holding the table's token ranges in the snapshot
	// the lookup ran in. One field for both keeps the lookup at 16 bytes,
	// which execution and planning copy on every request.
	//
	// unsafe: an unsafe.Pointer keeps either target visible to the GC, and
	// tracked says which type it is.
	ref unsafe.Pointer
	// tracked reports that the snapshot tracks the table's tablets, so
	// a missing node means no replicas rather than vnode placement.
	tracked bool
	// done reports that the lookup ran; the zero lookup did not.
	done bool
}

// node is the tablet holding the token, or nil.
func (l *InternalTabletLookup) node() *InternalTabletRange {
	if l.tracked {
		return (*InternalTabletRange)(l.ref)
	}
	return nil
}

// cached is the placement cache entry the lookup found the table's token
// ranges in, or nil.
func (l *InternalTabletLookup) cached() *placementCacheEntry {
	if l.tracked {
		return nil
	}
	return (*placementCacheEntry)(l.ref)
}

// InternalLookupTablet finds the tablet holding info's token in m for the
// built-in plan: a stale snapshot (see placementStale) routes to no replicas.
func InternalLookupTablet(m *MetadataSnapshot, info routing.Info) InternalTabletLookup {
	return lookupTablet(m, info, true)
}

// lookupTablet finds the tablet holding info's token in m. With plan set a
// stale snapshot holds no tablet; without it, as for the public lookups, the
// snapshot answers from its own tablets.
func lookupTablet(m *MetadataSnapshot, info routing.Info, plan bool) InternalTabletLookup {
	l := InternalTabletLookup{done: true}
	if m == nil || info.Table == "" || info.Keyspace == "" || !info.Token.Set {
		return l
	}
	if plan && placementStale(m) {
		l.tracked = true
		return l
	}
	if n := SnapshotData(m).InternalPlacements.Get(InternalMetadataTable{InternalKeyspace: info.Keyspace, InternalTable: info.Table}); n != nil {
		l.tracked = true
		l.ref = unsafe.Pointer(n.InternalValue.tabletRangeFor(info.Token.Value))
	}
	return l
}

// InternalPlacementCache remembers where one statement's table is placed
// in the snapshot it was last routed by: its tablet placement, or else its
// token ranges. Requests of the statement skip those lookups until a new
// snapshot is published. Snapshots are never changed once published, so the
// snapshot's id identifies what was found in it; keying by id rather than by
// address leaves an idle statement's old snapshot free to be collected.
type InternalPlacementCache struct {
	entry atomic.Pointer[placementCacheEntry]
}

type placementCacheEntry struct {
	// placement is the table's placement in snapshot, or nil without one.
	placement *InternalTabletPlacement
	// ranges are the table's token ranges in snapshot when it has no
	// placement, as InternalMetadataSnapshotLookupRanges finds them, or nil
	// when the snapshot has no ranges for it; tablet reports that they are
	// the table's tablets.
	ranges []Span
	// snapshot is the id of the snapshot the entry was found in.
	snapshot uint64
	tablet   bool
}

// InternalLookupTabletCached is InternalLookupTablet for a statement whose
// keyspace and table are fixed, finding their placement through c.
func InternalLookupTabletCached(m *MetadataSnapshot, info routing.Info, c *InternalPlacementCache) InternalTabletLookup {
	l := InternalTabletLookup{done: true}
	if m == nil || info.Table == "" || info.Keyspace == "" || !info.Token.Set {
		return l
	}
	if placementStale(m) {
		l.tracked = true
		return l
	}
	e := c.entry.Load()
	if e == nil || e.snapshot != m.id {
		e = newPlacementCacheEntry(m, info.Keyspace, info.Table)
		c.entry.Store(e)
	}
	if e.placement != nil {
		l.tracked = true
		l.ref = unsafe.Pointer(e.placement.tabletRangeFor(info.Token.Value))
	} else {
		l.ref = unsafe.Pointer(e)
	}
	return l
}

// newPlacementCacheEntry looks keyspace.table up in m for a placement cache.
func newPlacementCacheEntry(m *MetadataSnapshot, keyspace, table string) *placementCacheEntry {
	e := &placementCacheEntry{snapshot: m.id}
	if n := SnapshotData(m).InternalPlacements.Get(InternalMetadataTable{InternalKeyspace: keyspace, InternalTable: table}); n != nil {
		e.placement = &n.InternalValue
		return e
	}
	if ranges, tablet, err := routingRanges(m, keyspace, table); err == nil {
		e.ranges, e.tablet = ranges, tablet
	}
	return e
}

// routingRanges is InternalMetadataSnapshotLookupRanges for routing. A vnode
// keyspace's token ring places every table of it, so a table whose schema the
// snapshot does not hold, under metadata.ModeReplication or before a schema
// refresh, still routes by the keyspace's ring. A tablet keyspace's tables
// need their own placement.
func routingRanges(m *MetadataSnapshot, keyspace, table string) ([]Span, bool, error) {
	ranges, tablet, err := InternalMetadataSnapshotLookupRanges(m, keyspace, table)
	if err == nil || !errors.Is(err, cqlerr.ErrNoTable) {
		return ranges, tablet, err
	}
	if ks := SnapshotData(m).InternalKeyspaces[keyspace]; ks == nil || ks.Replication.TabletBased {
		return nil, false, err
	}
	return SnapshotData(m).InternalRanges[keyspace], false, nil
}

// VersionBlock returns the tablet version block a request with lookup l
// sends: a random nibble of the tablet's version and its index, or a random
// byte when the tablet or its version is unknown.
func (l *InternalTabletLookup) VersionBlock(info routing.Info) byte {
	if info.Table == "" || info.Keyspace == "" || !info.Token.Set {
		return 0
	}
	if n := l.node(); n != nil && n.InternalVersion.Set {
		index := rand.Uint32N(16)
		return byte(index<<4) | byte(n.InternalVersion.Value>>(index*4)&15)
	}
	return byte(rand.Uint32())
}

func InternalMetadataSnapshotTabletVersionBlock(m *MetadataSnapshot, info routing.Info) byte {
	l := InternalLookupTablet(m, info)
	return l.VersionBlock(info)
}

// placementReplicas is a private borrowed view of the replicas of token in
// keyspace.table, from the snapshot's own placement, stale or not; public
// accessors detach it. It reports whether the table is placed by tablets.
func (m *MetadataSnapshot) placementReplicas(keyspace, table string, token int64) ([]Target, bool) {
	l := lookupTablet(m, routing.Info{Keyspace: keyspace, Table: table, Token: cql.Option[int64]{Value: token, Set: true}}, false)
	if l.tracked {
		if n := l.node(); n != nil {
			return n.InternalSpan.Replicas, true
		}
		return nil, true
	}
	ranges, tablet, err := routingRanges(m, keyspace, table)
	if err != nil || len(ranges) == 0 {
		return nil, tablet
	}
	return m.legacyPlacementReplicas(ranges, tablet, token), tablet
}

// IsReplica reports whether host is a replica of the token of the request
// info describes in m, its tablet's, which l is the lookup of, or its token
// range's, as routing.AttemptStart.Replica reports it; false for a request
// without a keyspace, table or token, or whose placement m does not know.
func (m *MetadataSnapshot) IsReplica(l *InternalTabletLookup, info routing.Info, host cql.UUID) bool {
	if m == nil || !info.Token.Set || info.Keyspace == "" || info.Table == "" {
		return false
	}
	replicas, _ := m.lookupReplicas(l, info.Keyspace, info.Table, info.Token.Value)
	for _, r := range replicas {
		if r.HostID == host {
			return true
		}
	}
	return false
}

// lookupReplicas is placementReplicas for a request whose tablet l was
// looked up in m.
func (m *MetadataSnapshot) lookupReplicas(l *InternalTabletLookup, keyspace, table string, token int64) ([]Target, *InternalTabletRange) {
	if m == nil {
		return nil, nil
	}
	if l.tracked {
		if n := l.node(); n != nil {
			return n.InternalSpan.Replicas, n
		}
		return nil, nil
	}
	if e := l.cached(); e != nil && e.snapshot == m.id {
		if len(e.ranges) == 0 {
			return nil, nil
		}
		return m.legacyPlacementReplicas(e.ranges, e.tablet, token), nil
	}
	ranges, tablet, err := routingRanges(m, keyspace, table)
	if err != nil || len(ranges) == 0 {
		return nil, nil
	}
	return m.legacyPlacementReplicas(ranges, tablet, token), nil
}
func (m *MetadataSnapshot) legacyPlacementReplicas(ranges []Span, tablet bool, token int64) []Target {
	lo, hi := 0, len(ranges)
	for lo < hi {
		mid := (lo + hi) / 2
		if ranges[mid].End < token {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if tablet {
		if lo == len(ranges) || token <= ranges[lo].Start {
			return nil
		}
	} else if lo == len(ranges) {
		lo = 0
	}
	return ranges[lo].Replicas
}

// InternalTabletFeedbackStamp is what a request captured before sending to
// check a tablet hint in its response against. A capture takes only
// published copies; the schema values it would read from them are read on
// receipt of a hint, which most responses do not carry, when
// InternalSchemaEpochs is set.
type InternalTabletFeedbackStamp struct {
	InternalSnapshot *MetadataSnapshot
	// InternalSchemaEpochs and InternalTableRevisions are the published
	// copies InternalSchema and InternalTable are read from on receipt.
	InternalSchemaEpochs   *map[string]uint64
	InternalTableRevisions *map[InternalMetadataTable]uint64
	// InternalSchemaSource is the schema source as it was at capture, which
	// the table's source identity is read from on receipt; nil once read.
	InternalSchemaSource                         *map[string]*metadata.Keyspace
	InternalEpoch, InternalSchema, InternalTable uint64
	InternalValid                                bool
	// _ keeps the stamp at its former size: shrinking it moves the fields
	// of the query state after it and slows admission by about 2%.
	_ [8]byte
}

func InternalClonePlacementSnapshot(m *MetadataSnapshot) *MetadataSnapshot {
	return NewMetadataSnapshot(SnapshotState{InternalGeneration: SnapshotData(m).InternalGeneration + 1, InternalHosts: SnapshotData(m).InternalHosts, InternalHostTokens: SnapshotData(m).InternalHostTokens, InternalHostIndex: SnapshotData(m).InternalHostIndex, InternalKeyspaces: SnapshotData(m).InternalKeyspaces, InternalSchemaSources: SnapshotData(m).InternalSchemaSources, InternalRanges: SnapshotData(m).InternalRanges, InternalTablets: SnapshotData(m).InternalTablets, InternalPartitioner: SnapshotData(m).InternalPartitioner, InternalClusterName: SnapshotData(m).InternalClusterName, InternalPartitioners: SnapshotData(m).InternalPartitioners, InternalDiagnostics: SnapshotData(m).InternalDiagnostics, InternalPlacements: SnapshotData(m).InternalPlacements, InternalPlacementEpoch: SnapshotData(m).InternalPlacementEpoch, InternalPlacementSignal: SnapshotData(m).InternalPlacementSignal, InternalMode: SnapshotData(m).InternalMode, InternalKeyspaceFilter: SnapshotData(m).InternalKeyspaceFilter})
}

// Schema/topology refresh is a cold path. It reconciles object identities and
// removed replicas without constructing a new schema graph for tablet feedback.
func InternalReconcileTabletPlacement(old, current *MetadataSnapshot) *tabletPlacementTree {
	var root *tabletPlacementTree
	if old != nil {
		root = SnapshotData(old).InternalPlacements
	}
	known := make(map[cql.UUID]bool, len(SnapshotData(current).InternalHosts))
	for _, h := range SnapshotData(current).InternalHosts {
		known[h.HostID] = true
	}
	for k, t := range root.All() {
		if _, _, err := InternalMetadataSnapshotLookupRanges(current, k.InternalKeyspace, k.InternalTable); err != nil || InternalMetadataSnapshotTableIdentity(current, k) != t.InternalIdentity {
			root = root.Delete(k)
			continue
		}
		ranges := t.InternalRanges
		previousKS := SnapshotData(old).InternalKeyspaces[k.InternalKeyspace]
		currentKS := SnapshotData(current).InternalKeyspaces[k.InternalKeyspace]
		if previousKS != nil && currentKS != nil {
			if previousKS.Replication.Class != currentKS.Replication.Class || !maps.Equal(previousKS.Replication.Options, currentKS.Replication.Options) || previousKS.Replication.Consistency != currentKS.Replication.Consistency {
				ranges = nil
			}
			if a, b := previousKS.Tables[k.InternalTable], currentKS.Tables[k.InternalTable]; a != nil && b != nil && !a.Equal(b) {
				ranges = nil
			}
		}
		if SnapshotData(old).InternalPlacementEpoch != SnapshotData(current).InternalPlacementEpoch {
			ranges = nil
		} else {
			for end, r := range ranges.All() {
				for _, target := range r.InternalSpan.Replicas {
					if !known[target.HostID] {
						ranges = ranges.Delete(end)
						break
					}
				}
			}
		}
		if ranges != t.InternalRanges {
			t.InternalRanges = ranges
			root = root.Put(k, InternalIndexTabletPlacement(t))
		}
	}
	for k, ranges := range SnapshotData(current).InternalTablets {
		if root.Get(k) != nil {
			continue
		}
		if _, _, err := InternalMetadataSnapshotLookupRanges(current, k.InternalKeyspace, k.InternalTable); err != nil {
			continue
		}
		t := InternalTabletPlacement{InternalIdentity: InternalMetadataSnapshotTableIdentity(current, k)}
		for _, r := range ranges {
			if r.Start < r.End {
				v := &InternalTabletRange{observation: tabletObservationID.Add(1), InternalSpan: r}
				t.InternalRanges = t.InternalRanges.Put(r.End, v)
			}
		}
		root = root.Put(k, t)
	}
	for name, ks := range SnapshotData(current).InternalKeyspaces {
		if ks.Replication.TabletBased {
			for table := range ks.Tables {
				k := InternalMetadataTable{InternalKeyspace: name, InternalTable: table}
				if root.Get(k) == nil {
					root = root.Put(k, InternalTabletPlacement{InternalIdentity: InternalMetadataSnapshotTableIdentity(current, k)})
				}
			}
			for table := range ks.Views {
				k := InternalMetadataTable{InternalKeyspace: name, InternalTable: table}
				if root.Get(k) == nil {
					root = root.Put(k, InternalTabletPlacement{InternalIdentity: InternalMetadataSnapshotTableIdentity(current, k)})
				}
			}
		}
	}
	return root
}

// Monotonically unique observation IDs provide a bounded exact interval fence:
// every inserted overlapping record raises maxID; removals without an insertion
// reduce count. Published records never change IDs. Unchanged AVL ancestors can
// be rebuilt without changing a range's identity.
type InternalTabletRangeObservation struct {
	maxID uint64
	count uint64
}

func InternalObserveTabletRanges(root *InternalTabletRangeTree, first, last int64) InternalTabletRangeObservation {
	var result InternalTabletRangeObservation
	var visit func(*InternalTabletRangeTree)
	visit = func(n *InternalTabletRangeTree) {
		if n == nil {
			return
		}
		if n.key <= first {
			visit(n.right)
			return
		}
		if n.InternalValue.InternalSpan.Start >= last {
			visit(n.left)
			return
		}
		visit(n.left)
		result.maxID = max(result.maxID, n.InternalValue.observation)
		result.count++
		visit(n.right)
	}
	visit(root)
	return result
}
