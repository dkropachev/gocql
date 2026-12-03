// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cluster

import (
	"maps"
	"net"
	"net/netip"
	"slices"
	"sync"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/event"
	"github.com/scylladb/gocql/v2/internal/cqltype"
	oldevents "github.com/scylladb/gocql/v2/internal/events"
	"github.com/scylladb/gocql/v2/internal/link"
	implMetadata "github.com/scylladb/gocql/v2/internal/metadata"
	routing "github.com/scylladb/gocql/v2/internal/routing"
	"github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/metadata"
)

// Kind classifies an Event.

// Event is one cluster change delivered to a Subscription.
// Filter selects the kinds of events a Subscription receives and its queue
// capacity.

// Subscription owns a bounded queue. An event that finds the queue full
// discards the queued events and queues one KindOverflow event in their
// place; the subscription stays open.
type Subscription struct {
	// public is the handle package event exposes.
	public         *event.Subscription
	privateStorage SubscriptionStorage
}

var newPublicSubscription = link.Get[func(<-chan event.Event, func(), func() error) *event.Subscription](link.NewSubscription)

// Public returns the event.Subscription handle of s.
func (s *Subscription) Public() *event.Subscription {
	if s == nil {
		return nil
	}
	return s.public
}

func (s *Subscription) Events() <-chan event.Event {
	if s == nil {
		return nil
	}
	return s.privateStorage.events
}
func (s *Subscription) Close() { s.closeWith(nil) }

// closeWith closes s, recording err as the reason when s is still open:
// cqlerr.ErrClosed when the session shuts down, nil for the subscription's
// own Close.
func (s *Subscription) closeWith(err error) {
	if s == nil {
		return
	}
	s.privateStorage.mu.Lock()
	if !s.privateStorage.closed {
		s.privateStorage.closed = true
		s.privateStorage.err = err
		close(s.privateStorage.events)
	}
	s.privateStorage.mu.Unlock()
	if s.privateStorage.parent != nil {
		s.privateStorage.parent.InternalMu.Lock()
		delete(s.privateStorage.parent.InternalSubscribers, s)
		s.privateStorage.parent.InternalMu.Unlock()
	}
}

// Err returns why s closed: cqlerr.ErrClosed when the session shut down, and
// nil while it is open or after its own Close.
func (s *Subscription) Err() error {
	if s == nil {
		return nil
	}
	s.privateStorage.mu.Lock()
	defer s.privateStorage.mu.Unlock()
	return s.privateStorage.err
}

func (s *Subscription) accepts(e event.Event) bool {
	if e.Kind == event.KindOverflow {
		return true
	}
	// Keyspace narrows Schema events only: other kinds have no keyspace.
	if e.Kind == event.KindSchema && s.privateStorage.filter.Keyspace != "" && e.Keyspace != s.privateStorage.filter.Keyspace {
		return false
	}
	return s.acceptsKind(e.Kind)
}

// acceptsKind reports whether the filter's Kinds take kind.
func (s *Subscription) acceptsKind(kind event.Kind) bool {
	return len(s.privateStorage.filter.Kinds) == 0 || slices.Contains(s.privateStorage.filter.Kinds, kind)
}
func InternalSubscriptionPublish(s *Subscription, e event.Event) {
	s.privateStorage.mu.Lock()
	defer s.privateStorage.mu.Unlock()
	if s.privateStorage.closed || !s.accepts(e) {
		return
	}
	e.ArgumentTypes = append([]string(nil), e.ArgumentTypes...)
	e.RouteConnectionIDs = append([]string(nil), e.RouteConnectionIDs...)
	e.RouteHostIDs = append([]cql.UUID(nil), e.RouteHostIDs...)
	// An Overflow event the session raises, such as a resync, queues as any
	// other event does while there is room; only a full queue discards.
	select {
	case s.privateStorage.events <- e:
		return
	default:
	}
	highest := e.Generation
	for {
		select {
		case discarded := <-s.privateStorage.events:
			if discarded.Generation > highest {
				highest = discarded.Generation
			}
		default:
			change := event.ChangeResync
			if e.Kind == event.KindOverflow && e.Change != "" {
				change = e.Change
			}
			// The queue is empty, so the marker fits; the subscription
			// stays open and delivers the events that follow it.
			s.privateStorage.events <- event.Event{Kind: event.KindOverflow, Generation: highest, Change: change}
			return
		}
	}
}

// maxSubscriptionCapacity bounds event.Filter.Capacity.
const maxSubscriptionCapacity = 1 << 16

func (s *Core) Subscribe(filter event.Filter) (*Subscription, error) {
	if s == nil || s.Closed() {
		return nil, cqlerr.ErrClosed
	}
	if filter.Capacity < 0 {
		return nil, cqltype.TypeValidation("subscription capacity", "must not be negative")
	}
	if filter.Capacity > maxSubscriptionCapacity {
		// The queue is allocated up front; a mistyped capacity would
		// allocate it whole.
		return nil, cqltype.TypeValidation("subscription capacity", "%d exceeds the maximum of %d", filter.Capacity, maxSubscriptionCapacity)
	}
	if filter.Capacity == 0 {
		filter.Capacity = 64
	}
	if filter.Keyspace != "" && !settings.IsKeyspaceName(filter.Keyspace) {
		return nil, cqltype.TypeValidation("event filter", "Keyspace %q is not a keyspace name: it takes the internal name, as metadata.Name returns it", filter.Keyspace)
	}
	for _, kind := range filter.Kinds {
		if kind == event.KindOverflow {
			return nil, cqltype.TypeValidation("event filter", "Kinds holds KindOverflow, which every subscription receives; leave it out")
		}
		if kind == event.KindUnknown || kind > event.KindOverflow {
			return nil, cqltype.TypeValidation("event filter", "unknown event kind")
		}
		if s.receivesNoEvents(kind) {
			return nil, cqltype.TypeValidation("event filter", "Kinds holds %v, which config.Metadata.IgnoreEvents turned off, so the session receives no such event", kind)
		}
	}
	if filter.Keyspace != "" && len(filter.Kinds) > 0 && !slices.Contains(filter.Kinds, event.KindSchema) {
		// Keyspace narrows Schema events alone, so without them it would
		// narrow nothing: the caller most likely left KindSchema out.
		return nil, cqltype.TypeValidation("event filter", "Keyspace %q narrows Schema events, but Kinds does not hold KindSchema", filter.Keyspace)
	}
	filter.Kinds = append([]event.Kind(nil), filter.Kinds...)
	p := s.Peripheral()
	p.InternalMu.Lock()
	defer p.InternalMu.Unlock()
	if p.closed {
		return nil, cqlerr.ErrClosed
	}
	sub := func() *Subscription {
		opaqueStorageValue := new(Subscription)
		opaqueStorageValue.privateStorage.events = make(chan event.Event, filter.Capacity)
		opaqueStorageValue.privateStorage.filter = filter
		opaqueStorageValue.privateStorage.parent = p
		opaqueStorageValue.public = newPublicSubscription(opaqueStorageValue.privateStorage.events, opaqueStorageValue.Close, opaqueStorageValue.Err)
		return opaqueStorageValue
	}()
	p.InternalSubscribers[sub] = struct{}{}
	return sub, nil
}

// receivesNoEvents reports whether the session delivers no event of kind:
// config.Metadata.IgnoreEvents turned off its server events, and the driver
// raises none of its own. The driver raises Topology events from ring
// refreshes, Schema events from schema refreshes and ClientRoute events from
// client route reloads, so only Status events depend on the server alone.
func (s *Core) receivesNoEvents(kind event.Kind) bool {
	return kind == event.KindStatus && s.privateStorage.InternalCfg.Events.DisableNodeStatusEvents
}

func (s *Core) CloseV2Peripheral() {
	p := s.Peripheral()
	if p == nil {
		return
	}
	p.InternalMu.Lock()
	if p.closed {
		p.InternalMu.Unlock()
		return
	}
	p.closed = true
	close(p.InternalDone)
	subs := make([]*Subscription, 0, len(p.InternalSubscribers))
	for sub := range p.InternalSubscribers {
		subs = append(subs, sub)
	}
	p.InternalMu.Unlock()
	for _, sub := range subs {
		sub.closeWith(cqlerr.ErrClosed)
	}
}
func eventV2Address(host net.IP, port int) netip.AddrPort {
	ip, ok := netip.AddrFromSlice(host)
	if !ok || port < 0 || port > 65535 {
		return netip.AddrPort{}
	}
	return netip.AddrPortFrom(ip.Unmap(), uint16(port))
}
func (s *Core) PublishV2Event(source oldevents.Event) {
	s.publishV2EventMode(source, true, true, nil, false)
}
func (s *Core) recordV2Event(source oldevents.Event) {
	s.publishV2EventMode(source, true, false, nil, false)
}
func (s *Core) emitV2Event(source oldevents.Event) {
	s.publishV2EventMode(source, false, true, nil, false)
}

// emitV2EventAfter delivers an event, consulting prev, the snapshot before
// the event's changes, for what the current snapshot no longer holds. An
// incomplete event is one whose metadata refresh failed: it is marked
// Incomplete.
func (s *Core) emitV2EventAfter(source oldevents.Event, prev *routing.MetadataSnapshot, incomplete bool) {
	s.publishV2EventMode(source, false, true, prev, incomplete)
}

// emitV2NodeEvent delivers a topology or status event, taking a host ID the
// current snapshot no longer has, such as a removed node's, from prev. An
// incomplete event is a topology event whose ring refresh failed: it is
// marked Incomplete. A NEW_NODE or REMOVED_NODE event whose change a ring
// refresh after since, a topologySequence, already delivered is dropped.
func (s *Core) emitV2NodeEvent(source oldevents.Event, prev *routing.MetadataSnapshot, incomplete bool, since uint64) {
	if v, ok := source.(*oldevents.TopologyChangeEvent); ok && !s.noteServerTopology(v, prev, since) {
		return
	}
	s.publishV2EventMode(source, false, true, prev, incomplete)
}

// topologyReport holds the hosts the session reported to subscribers: those
// of the snapshot of the last ring refresh, and of the server's topology
// events since.
type topologyReport struct {
	// hosts holds each host reported by its ID; nil until the first ring
	// refresh, which takes the snapshot before it as what subscribers know.
	hosts map[cql.UUID]reportedHost
	// seq numbers the ring refreshes that compared hosts.
	seq uint64
	// mu guards hosts and seq, and orders the events of the refreshes.
	mu sync.Mutex
}

// reportedHost is a host as subscribers last heard of it.
type reportedHost struct {
	host metadata.HostSnapshot
	// seq is the topologyReport.seq of the report.
	seq uint64
	// removed reports a host reported removed.
	removed bool
}

// keepRemovedHosts is how many ring refreshes a removed host is kept for,
// so that the server's REMOVED_NODE event of it, which follows the refresh,
// is not delivered again.
const keepRemovedHosts = 16

// topologySequence returns the number of the latest ring refresh that
// compared hosts.
func (s *Core) topologySequence() uint64 {
	p := s.Peripheral()
	if p == nil {
		return 0
	}
	p.topology.mu.Lock()
	defer p.topology.mu.Unlock()
	return p.topology.seq
}

// publishV2TopologyEvents delivers a Topology event of each host the current
// snapshot holds and subscribers have not heard of (ChangeNewNode), and of
// each they heard of that it no longer holds (ChangeRemovedNode). A ring
// refresh calls it, prev being the snapshot before the refresh, so that a
// change no server event reported, or whose event was lost or turned off,
// reaches subscribers. The first call takes prev as what they know.
func (s *Core) publishV2TopologyEvents(prev *routing.MetadataSnapshot) {
	p := s.Peripheral()
	next := s.Metadata()
	if p == nil || next == nil {
		return
	}
	r := &p.topology
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.hosts == nil {
		r.hosts = make(map[cql.UUID]reportedHost)
		if prev != nil {
			for _, h := range routing.SnapshotData(prev).InternalHosts {
				if h.HostID != (cql.UUID{}) {
					r.hosts[h.HostID] = reportedHost{host: h}
				}
			}
		}
	}
	r.seq++
	current := make(map[cql.UUID]bool, len(routing.SnapshotData(next).InternalHosts))
	generation := next.Generation()
	var out []event.Event
	for _, h := range routing.SnapshotData(next).InternalHosts {
		if h.HostID == (cql.UUID{}) {
			continue
		}
		current[h.HostID] = true
		known, ok := r.hosts[h.HostID]
		if ok && !known.removed {
			r.hosts[h.HostID] = reportedHost{host: h, seq: known.seq}
			continue
		}
		r.hosts[h.HostID] = reportedHost{host: h, seq: r.seq}
		out = append(out, topologyEvent(event.ChangeNewNode, h, generation))
	}
	for _, id := range slices.SortedFunc(maps.Keys(r.hosts), func(a, b cql.UUID) int { return slices.Compare(a[:], b[:]) }) {
		known := r.hosts[id]
		switch {
		case current[id]:
		case known.removed:
			if r.seq-known.seq > keepRemovedHosts {
				delete(r.hosts, id)
			}
		default:
			r.hosts[id] = reportedHost{host: known.host, seq: r.seq, removed: true}
			out = append(out, topologyEvent(event.ChangeRemovedNode, known.host, generation))
		}
	}
	for _, e := range out {
		s.PublishV2LocalEvent(e)
	}
}

// topologyEvent is the Topology event of change of host.
func topologyEvent(change event.Change, host metadata.HostSnapshot, generation uint64) event.Event {
	return event.Event{Kind: event.KindTopology, Change: change, Node: host.Node, ServerAddress: host.RPCAddress, Generation: generation}
}

// noteServerTopology records the host of a server NEW_NODE or REMOVED_NODE
// event as reported, and reports false, so that the event is dropped, when a
// ring refresh after since, a topologySequence, already delivered the same
// change of the host.
func (s *Core) noteServerTopology(v *oldevents.TopologyChangeEvent, prev *routing.MetadataSnapshot, since uint64) bool {
	change := event.Change(v.Change)
	if change != event.ChangeNewNode && change != event.ChangeRemovedNode {
		return true
	}
	snapshots := []*routing.MetadataSnapshot{s.Metadata(), prev}
	if change == event.ChangeRemovedNode {
		snapshots[0], snapshots[1] = prev, snapshots[0]
	}
	host, ok := eventHost(eventV2Address(v.Host, v.Port), snapshots...)
	p := s.Peripheral()
	if !ok || host.HostID == (cql.UUID{}) || p == nil {
		return true
	}
	r := &p.topology
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.hosts == nil {
		return true
	}
	removed := change == event.ChangeRemovedNode
	if known, ok := r.hosts[host.HostID]; ok && known.seq > since && known.removed == removed {
		return false
	}
	r.hosts[host.HostID] = reportedHost{host: host, seq: r.seq, removed: removed}
	return true
}

func (s *Core) publishV2EventMode(source oldevents.Event, invalidate, deliver bool, prev *routing.MetadataSnapshot, incomplete bool) {
	p := s.Peripheral()
	if p == nil {
		return
	}
	e := event.Event{Generation: s.Metadata().Generation(), Incomplete: incomplete}
	switch v := source.(type) {
	case *oldevents.TopologyChangeEvent:
		e.Kind = event.KindTopology
		e.Change = event.Change(v.Change)
		e.ServerAddress = eventV2Address(v.Host, v.Port)
	case *oldevents.StatusChangeEvent:
		e.Kind = event.KindStatus
		e.Change = event.Change(v.Change)
		e.ServerAddress = eventV2Address(v.Host, v.Port)
	case *oldevents.SchemaChangeKeyspaceEvent:
		e.Kind = event.KindSchema
		e.ObjectKind = metadata.ObjectKeyspace
		e.Change = event.Change(v.Change)
		e.Keyspace = v.Keyspace
	case *oldevents.SchemaChangeTableEvent:
		e.Kind = event.KindSchema
		e.ObjectKind = metadata.ObjectTable
		e.Change = event.Change(v.Change)
		e.Keyspace = v.Keyspace
		e.Object = v.Table
	case *oldevents.SchemaChangeTypeEvent:
		e.Kind = event.KindSchema
		e.ObjectKind = metadata.ObjectType
		e.Change = event.Change(v.Change)
		e.Keyspace = v.Keyspace
		e.Object = v.TypeName
	case *oldevents.SchemaChangeFunctionEvent:
		e.Kind = event.KindSchema
		e.ObjectKind = metadata.ObjectFunction
		e.Change = event.Change(v.Change)
		e.Keyspace = v.Keyspace
		e.Object = v.Function
		e.ArgumentTypes = v.Arguments
	case *oldevents.SchemaChangeAggregateEvent:
		e.Kind = event.KindSchema
		e.ObjectKind = metadata.ObjectAggregate
		e.Change = event.Change(v.Change)
		e.Keyspace = v.Keyspace
		e.Object = v.Aggregate
		e.ArgumentTypes = v.Arguments
	case *oldevents.ClientRoutesChangedEvent:
		e.Kind = event.KindClientRoute
		e.Change = event.Change(v.ChangeType)
		if e.Change == "UPDATED" {
			e.Change = event.ChangeRoutesUpdated
		}
		e.RouteConnectionIDs = append([]string(nil), v.ConnectionIDs...)
		e.RouteHostIDs = s.clientRouteHostIDs(v.HostIDs)
	case *oldevents.ControlConnectionRecreatedEvent:
		e.Kind = event.KindControl
		e.Change = event.ChangeReconnected
		e.AddrPort = eventV2Address(v.NewHost.Host, v.NewHost.Port)
		if e.AddrPort.IsValid() {
			e.Address = e.AddrPort.String()
		}
		e.HostID, _ = cql.ParseUUID(v.NewHost.HostID)
	default:
		return
	}
	if e.Kind == event.KindSchema && invalidate {
		s.InvalidatePreparedSchema(e)
		p.InternalMu.Lock()
		p.InternalPublicationRevision++
		p.bumpSchemaEpochLocked(e.Keyspace)
		p.schemaGeneration.Add(1)
		if e.ObjectKind == metadata.ObjectKeyspace {
			if e.Change == "DROPPED" {
				p.schemaDropped[e.Keyspace] = true
			}
			if e.Change == "CREATED" {
				delete(p.schemaDropped, e.Keyspace)
			}
		}
		if e.Change == "DROPPED" && s.privateStorage.InternalMetadataDescriber != nil {
			md := s.privateStorage.InternalMetadataDescriber.InternalMetadata
			if e.ObjectKind == metadata.ObjectKeyspace {
				md.privateStorage.InternalKeyspaceMetadata.InternalRemoveKeyspace(e.Keyspace)
			} else {
				md.privateStorage.InternalKeyspaceMetadata.InternalUpdateKeyspace(e.Keyspace, func(ks *metadata.Keyspace) {
					switch e.ObjectKind {
					case "TABLE":
						implMetadata.InternalKeyspaceMetadataRemoveTable(ks, e.Object)
					case "TYPE":
						delete(ks.Types, e.Object)
					case "FUNCTION":
						// The maps are keyed by the canonical signature, so
						// the event's argument types, spaced as the server
						// spells them, find the function whatever their
						// spacing.
						delete(ks.Functions, implMetadata.InternalFunctionKey(e.Object, e.ArgumentTypes))
					case "AGGREGATE":
						delete(ks.Aggregates, implMetadata.InternalFunctionKey(e.Object, e.ArgumentTypes))
					}
				})
			}
		}
		p.InternalMu.Unlock()
		if deliver || e.Change == "DROPPED" {
			if !s.PublishV2Metadata() {
				s.PublishV2LocalEvent(event.Event{Kind: event.KindOverflow, Generation: s.Metadata().Generation(), Change: event.ChangePublicationResync})
				return
			}
			e.Generation = s.Metadata().Generation()
		}
	}
	if !deliver {
		return
	}
	if e.ObjectKind == metadata.ObjectTable && isV2View(e.Keyspace, e.Object, s.Metadata(), prev) {
		e.ObjectKind = metadata.ObjectView
	}
	if e.HostID == (cql.UUID{}) && e.ServerAddress.IsValid() {
		snapshots := []*routing.MetadataSnapshot{s.Metadata(), prev}
		if e.Change == event.ChangeRemovedNode {
			// The ring update has already dropped a removed node.
			snapshots[0], snapshots[1] = prev, snapshots[0]
		}
		if host, ok := eventHost(e.ServerAddress, snapshots...); ok {
			e.Node = host.Node
		}
	}
	if e.Kind == event.KindControl && e.HostID != (cql.UUID{}) {
		if host, ok := s.Metadata().Host(e.HostID); ok {
			e.Node = host.Node
		}
	}
	p.InternalMu.Lock()
	subs := make([]*Subscription, 0, len(p.InternalSubscribers))
	for sub := range p.InternalSubscribers {
		subs = append(subs, sub)
	}
	p.InternalMu.Unlock()
	for _, sub := range subs {
		InternalSubscriptionPublish(sub, e)
		sub.privateStorage.mu.Lock()
		closed := sub.privateStorage.closed
		sub.privateStorage.mu.Unlock()
		if closed {
			p.InternalMu.Lock()
			delete(p.InternalSubscribers, sub)
			p.InternalMu.Unlock()
		}
	}
}

// eventHost returns the host at addr in the first snapshot that has one, and
// false when none has. addr is the address the server reports in a topology
// or status event: the host's untranslated RPC address, which a host's
// connect address differs from behind an address translator, client routes
// or a Unix socket. A host matches by its RPC address and port, else by the
// IP of its RPC or broadcast address.
func eventHost(addr netip.AddrPort, snapshots ...*routing.MetadataSnapshot) (metadata.HostSnapshot, bool) {
	for _, m := range snapshots {
		if m == nil {
			continue
		}
		hosts := routing.SnapshotData(m).InternalHosts
		for _, host := range hosts {
			if host.RPCAddress == addr {
				return host, true
			}
		}
		ip := addr.Addr().Unmap()
		for _, host := range hosts {
			if host.RPCAddress.Addr() == ip || host.BroadcastAddress == ip {
				return host, true
			}
		}
	}
	return metadata.HostSnapshot{}, false
}

// publishV2SchemaComplete delivers the ChangeSchemaComplete that follows
// the Incomplete Schema events of each of keyspaces, once the schema they
// lacked is published: a Schema event of the keyspace, so that it reaches
// the subscriptions that received them.
func (s *Core) publishV2SchemaComplete(keyspaces []string) {
	for _, ks := range keyspaces {
		s.PublishV2LocalEvent(event.Event{Kind: event.KindSchema, Change: event.ChangeSchemaComplete, Keyspace: ks, Generation: s.Metadata().Generation()})
	}
}

// publishV2RefreshEvents delivers a Schema event of each keyspace, of
// keyspace alone when it is not empty, that the snapshot published after
// prev holds differently: ChangeDropped of ObjectKeyspace for one it no
// longer holds, ChangeCreated for one it newly holds, and
// ChangeSchemaRefreshed for one whose schema changed. A refresh calls it,
// so that subscribers see what it found, which no server event may report.
func (s *Core) publishV2RefreshEvents(prev *routing.MetadataSnapshot, keyspace string) {
	next := s.Metadata()
	if prev == nil || next == nil || prev == next {
		return
	}
	before, after := routing.SnapshotData(prev).InternalKeyspaces, routing.SnapshotData(next).InternalKeyspaces
	names := make(map[string]bool, len(after))
	for name := range before {
		names[name] = true
	}
	for name := range after {
		names[name] = true
	}
	generation := next.Generation()
	for _, name := range slices.Sorted(maps.Keys(names)) {
		if keyspace != "" && name != keyspace {
			continue
		}
		e := event.Event{Kind: event.KindSchema, Keyspace: name, Generation: generation}
		was, is := before[name], after[name]
		switch {
		case was == is:
			continue
		case is == nil:
			e.Change, e.ObjectKind = event.ChangeDropped, metadata.ObjectKeyspace
		case was == nil:
			e.Change, e.ObjectKind = event.ChangeCreated, metadata.ObjectKeyspace
		case was.Equal(is):
			continue
		default:
			e.Change = event.ChangeSchemaRefreshed
		}
		s.PublishV2LocalEvent(e)
	}
}

// afterRingRefresh delivers the ChangeTopologyComplete that follows
// Incomplete Topology events once a ring refresh succeeds, and retries a
// failed refresh while such events wait for it.
func (s *Core) afterRingRefresh(err error) {
	p := s.Peripheral()
	if p == nil || !p.incompleteTopology.Load() || s.Closed() {
		return
	}
	if err != nil {
		s.debounceRingRefresh()
		return
	}
	if p.incompleteTopology.CompareAndSwap(true, false) {
		s.PublishV2LocalEvent(event.Event{Kind: event.KindTopology, Change: event.ChangeTopologyComplete, Generation: s.Metadata().Generation()})
	}
}

func (s *Core) PublishV2LocalEvent(e event.Event) {
	p := s.Peripheral()
	if p == nil {
		return
	}
	p.InternalMu.Lock()
	subs := make([]*Subscription, 0, len(p.InternalSubscribers))
	for sub := range p.InternalSubscribers {
		subs = append(subs, sub)
	}
	p.InternalMu.Unlock()
	for _, sub := range subs {
		InternalSubscriptionPublish(sub, e)
		sub.privateStorage.mu.Lock()
		closed := sub.privateStorage.closed
		sub.privateStorage.mu.Unlock()
		if closed {
			p.InternalMu.Lock()
			delete(p.InternalSubscribers, sub)
			p.InternalMu.Unlock()
		}
	}
}

// clientRouteHostIDs parses the host IDs of a CLIENT_ROUTES_CHANGE event. The
// server sends UUID text; an ID that does not parse is logged and dropped.
func (s *Core) clientRouteHostIDs(ids []string) []cql.UUID {
	if len(ids) == 0 {
		return nil
	}
	out := make([]cql.UUID, 0, len(ids))
	for _, id := range ids {
		u, err := cql.ParseUUID(id)
		if err != nil {
			s.logger().Debug("dropping invalid host ID of a client routes event", "host_id", id, "err", err)
			continue
		}
		out = append(out, u)
	}
	return out
}

// isV2View reports whether the first snapshot that holds keyspace.name, of
// snapshots, holds it as a view.
func isV2View(keyspace, name string, snapshots ...*routing.MetadataSnapshot) bool {
	for _, m := range snapshots {
		if m == nil {
			continue
		}
		ks := routing.SnapshotData(m).InternalKeyspaces[keyspace]
		if ks == nil {
			continue
		}
		if ks.Views[name] != nil {
			return true
		}
		if ks.Tables[name] != nil {
			return false
		}
	}
	return false
}
