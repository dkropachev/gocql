// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package event

import (
	"fmt"
	"net/netip"
	"strconv"
	"strings"

	"github.com/scylladb/gocql/v2/cql"
)

// Kind classifies an Event. The zero Kind is KindUnknown. Later releases may
// add values, so a switch over them needs a default case.
type Kind uint8

const (
	// KindUnknown is the zero Kind. No delivered event has it, and a
	// subscription filter or config.Metadata.IgnoreEvents rejects it.
	KindUnknown Kind = iota
	// KindTopology reports a node joining or leaving the cluster, and, with
	// ChangeTopologyComplete, that the topology Incomplete Topology events
	// lacked is published. A ring refresh, periodic, after a control
	// reconnect or gocql.Session.RefreshMetadata's, that adds or removes a
	// host in the published snapshot delivers ChangeNewNode or
	// ChangeRemovedNode of it too, so a change whose server event was lost,
	// or that config.Metadata.IgnoreEvents turned off, still arrives; a
	// change both report is delivered once.
	KindTopology
	// KindStatus reports a node going up or down, as the server reports it.
	// The session acts on it, unless config.Metadata.IgnoreEvents takes status
	// events: on DOWN it marks the host down and drops its pool, which it
	// reports first, as a KindPool event with ChangePoolDown; on UP it
	// reconnects the pool, and reports ChangePoolUp once a connection opens.
	// The session also marks a host down, or up, on its own, from its
	// connections, with no Status event: KindPool is how to watch whether
	// the session can reach a host. The session debounces status events: of
	// several changes of one node that arrive together, it applies, and
	// delivers, only the latest.
	KindStatus
	// KindSchema reports a keyspace, table, view, type, function or aggregate
	// change, and, with ChangeSchemaComplete, that the schema Incomplete
	// Schema events of a keyspace lacked is published. A refresh,
	// gocql.Session.RefreshSchema or RefreshMetadata, that changes a
	// keyspace in the published snapshot delivers one too: ChangeDropped or
	// ChangeCreated of ObjectKeyspace for a keyspace it found dropped or
	// new, and ChangeSchemaRefreshed for one whose schema it found changed.
	KindSchema
	// KindControl reports that the control connection reconnected to
	// another host. Server events sent while it was down are lost: once the
	// session has reloaded the topology and the schema over the new
	// connection, and delivered the Topology and Schema events of what that
	// reload found, every subscription receives a KindOverflow event with
	// ChangeControlResync, after which reading Session.Metadata again
	// catches up.
	KindControl
	// KindClientRoute reports a change of the cluster's client routes.
	KindClientRoute
	// KindPool reports the session's connection pool to a host connecting
	// (ChangePoolUp) or the session marking the host down (ChangePoolDown),
	// whether a Status event or the host's own connections made it do so.
	// It is how to watch whether the session can reach a host. The driver
	// raises it, not the server, so config.Metadata.IgnoreEvents does not take
	// it.
	KindPool
	// KindOverflow reports that events were lost: the subscription's queue
	// overflowed (ChangeResync), the session dropped server events it could
	// not process in time or the control connection reconnected
	// (ChangeControlResync), or it failed to publish a
	// metadata change (ChangePublicationResync). The subscription stays
	// open; read Session.Metadata again to catch up. A Filter's Kinds do not
	// name it: every subscription receives Overflow events.
	KindOverflow
)

// String returns the event kind name, or Kind(n) for a value it does not
// define.
func (k Kind) String() string {
	switch k {
	case KindUnknown:
		return "unknown"
	case KindTopology:
		return "topology"
	case KindStatus:
		return "status"
	case KindSchema:
		return "schema"
	case KindControl:
		return "control"
	case KindClientRoute:
		return "client route"
	case KindPool:
		return "pool"
	case KindOverflow:
		return "overflow"
	default:
		return fmt.Sprintf("Kind(%d)", uint8(k))
	}
}

// Change is what an Event reports happened. The driver keeps the server's
// text, so a change it does not name below still arrives, unchanged. The
// zero Change is empty and names no change. Later releases may add values,
// so a switch over them needs a default case.
type Change string

const (
	// ChangeNewNode is a Topology event for a node that joined the cluster,
	// as the server reports it or a ring refresh finds it.
	ChangeNewNode Change = "NEW_NODE"
	// ChangeRemovedNode is a Topology event for a node that left the
	// cluster, as the server reports it or a ring refresh finds it.
	ChangeRemovedNode Change = "REMOVED_NODE"
	// ChangeMovedNode is a Topology event for a node that moved its tokens.
	ChangeMovedNode Change = "MOVED_NODE"
	// ChangeTopologyComplete is a Topology event the driver sends after
	// Topology events marked Incomplete, once a retried ring refresh
	// published the topology they lacked: a snapshot of its Generation or
	// later holds their changes. It names no node: its Address and HostID
	// are zero.
	ChangeTopologyComplete Change = "TOPOLOGY_COMPLETE"
	// ChangeUp is a Status event for a node that came up.
	ChangeUp Change = "UP"
	// ChangeDown is a Status event for a node the server reports down.
	ChangeDown Change = "DOWN"
	// ChangePoolUp is a Pool event for a host whose pool connected and that
	// the session marked up.
	ChangePoolUp Change = "POOL_UP"
	// ChangePoolDown is a Pool event for a host the session marked down and
	// dropped the pool of.
	ChangePoolDown Change = "POOL_DOWN"
	// ChangeCreated is a Schema event for a created object.
	ChangeCreated Change = "CREATED"
	// ChangeUpdated is a Schema event for an altered object.
	ChangeUpdated Change = "UPDATED"
	// ChangeDropped is a Schema event for a dropped object.
	ChangeDropped Change = "DROPPED"
	// ChangeSchemaComplete is a Schema event the driver sends after Schema
	// events of Keyspace marked Incomplete, once a retried schema refresh
	// published the schema they lacked: a snapshot of its Generation or
	// later holds their changes. It names no object: its ObjectKind and
	// Object are empty. A Filter.Keyspace selects it as it selects the
	// keyspace's other Schema events.
	ChangeSchemaComplete Change = "SCHEMA_COMPLETE"
	// ChangeSchemaRefreshed is a Schema event the driver sends when a
	// refresh, gocql.Session.RefreshSchema or RefreshMetadata, published a
	// changed schema of Keyspace: a snapshot of its Generation or later
	// holds it. It names no object, as ObjectKind and Object are empty:
	// metadata.Diff of the keyspace of an earlier snapshot and of a snapshot
	// of the event's Generation or later lists what changed.
	// The change may also have a server event of its own, delivered apart.
	// A Filter.Keyspace selects it as it selects the keyspace's other Schema
	// events.
	ChangeSchemaRefreshed Change = "SCHEMA_REFRESHED"
	// ChangeRoutesUpdated is a ClientRoute event: the server reported that
	// client routes changed.
	ChangeRoutesUpdated Change = "ROUTES_UPDATED"
	// ChangeRoutesRefreshed is a ClientRoute event sent after the driver
	// reloaded the client routes itself.
	ChangeRoutesRefreshed Change = "ROUTES_REFRESHED"
	// ChangeReconnected is a Control event: the control connection moved to
	// another host.
	ChangeReconnected Change = "RECONNECTED"
	// ChangeResync is an Overflow event sent when the subscription's queue
	// overflowed. Every subscription whose queue overflows receives it,
	// whatever its Filter.
	ChangeResync Change = "RESYNC"
	// ChangeControlResync is an Overflow event sent, to every subscription,
	// when the session dropped server events it could not process in time,
	// and after the control connection reconnected, since the server events
	// sent while it was down are lost. For dropped events, the session then
	// reloads the topology and the schema on its own, so a later snapshot
	// catches up; after a reconnect it has reloaded them already, and
	// retries a reload that failed.
	ChangeControlResync Change = "CONTROL_RESYNC"
	// ChangePublicationResync is an Overflow event sent, to every
	// subscription, when the session fails to publish a metadata change, in
	// place of the events of that change: no snapshot may hold it.
	ChangePublicationResync Change = "PUBLICATION_RESYNC"
)

// ObjectKind is the kind of object a Schema event changed. The zero
// ObjectKind is empty, as on every event that is not a Schema event. Later
// releases may add values, so a switch over them needs a default case.
type ObjectKind string

const (
	// ObjectKeyspace is a keyspace change.
	ObjectKeyspace ObjectKind = "KEYSPACE"
	// ObjectTable is a table change. It may also be a materialized view
	// change: the server reports a view as a table, and the driver names it
	// ObjectView only when a snapshot holds the view. A view change arrives
	// as ObjectTable under metadata.ModeReplication or metadata.ModeNone, for a
	// keyspace config.Metadata.Keyspaces leaves out, and in an Incomplete
	// event whose snapshot does not hold the view yet.
	ObjectTable ObjectKind = "TABLE"
	// ObjectView is a materialized view change. The server reports a view as
	// a table; the driver names it a view when the metadata snapshot of the
	// event, or the one before it for a drop, holds a view of that name.
	ObjectView ObjectKind = "VIEW"
	// ObjectType is a user-defined type change.
	ObjectType ObjectKind = "TYPE"
	// ObjectFunction is a user-defined function change.
	ObjectFunction ObjectKind = "FUNCTION"
	// ObjectAggregate is a user-defined aggregate change.
	ObjectAggregate ObjectKind = "AGGREGATE"
)

// Event is one cluster change delivered to a Subscription.
//
// The driver fills it; its zero value is empty, of KindUnknown.
type Event struct {
	// Address is the node's address as the server reports it for a
	// Topology or Status event, metadata.HostSnapshot.RPCAddress, before any
	// translation; the address the driver connected to for a Control event;
	// and the address the driver connects to, HostSnapshot.Address, for a
	// Pool event. Look the event's host up by HostID, with
	// metadata.Snapshot.Host; metadata.Snapshot.HostByAddr finds a host by
	// any of these addresses, for an event whose HostID is zero.
	Address netip.AddrPort
	// Change is what happened, as the server names it, or as the driver
	// does for a Control or Overflow event.
	Change Change
	// ObjectKind is what a Schema event changed, and empty otherwise and
	// for ChangeSchemaComplete and ChangeSchemaRefreshed.
	ObjectKind ObjectKind
	// Keyspace is the keyspace a Schema event concerns.
	Keyspace string
	// Object names the changed table, view, type, function or aggregate of
	// a Schema event, and is empty for a keyspace. It is the server's
	// internal name, as metadata.Snapshot lookups take it.
	Object string
	// Datacenter and Rack are the location of the node of a Topology,
	// Status or Pool event, as metadata.HostSnapshot reports it, taken from
	// the snapshot that knew the host: for a REMOVED_NODE event the one
	// before the removal, since no later snapshot holds the host. They are
	// empty for other kinds and when the driver does not know the node's
	// location, as for a Topology or Status event whose HostID is zero. A
	// subscriber reads them instead of looking the host up in a snapshot.
	Datacenter, Rack string
	// ArgumentTypes lists the argument types of a changed function or
	// aggregate, and is nil otherwise.
	ArgumentTypes []string
	// RouteConnectionIDs lists the connection IDs whose routes a
	// ClientRoute event changed, and is nil otherwise.
	RouteConnectionIDs []string
	// RouteHostIDs lists the hosts whose routes a ClientRoute event
	// changed, and is nil otherwise. A node event names its node with
	// HostID instead.
	RouteHostIDs []cql.UUID
	// Generation is the metadata generation when the event was published.
	// The session publishes the metadata that reflects a change before it
	// delivers the change's event, so a snapshot of this generation or later
	// already holds it, unless the event is Incomplete. A Schema event of a
	// keyspace the session does not load, under metadata.ModeNone or
	// outside config.Metadata.Keyspaces, is delivered too, but no snapshot
	// holds that keyspace. An Overflow event's is at least the highest
	// generation among the events it replaced.
	Generation uint64
	// HostID is the node of a Topology, Status or Pool event, or the new
	// control host of a Control event, and zero when the driver does not
	// know the node's ID. A REMOVED_NODE event takes it from the metadata
	// before the removal. The driver finds the node of a Topology or Status
	// event by the address the server reports, so it is set behind an
	// address translator, client routes or a Unix socket too. It is the key
	// that correlates an event with metadata.Snapshot.Host and with other
	// events of the node: a node's Address can change, and a Pool event's is
	// the address the driver connects to, which a translator can make differ
	// from the address the server reports.
	HostID cql.UUID
	// Kind classifies the event.
	Kind Kind
	// Incomplete reports a Schema or Topology event whose metadata refresh
	// failed: the snapshot of Generation does not hold the change yet. The
	// session retries the refresh in the background and, once it publishes
	// the change, delivers a Schema event of the keyspace with
	// ChangeSchemaComplete, or a Topology event with ChangeTopologyComplete.
	Incomplete bool
}

// String describes the event on one line: its kind and change, then what
// it concerns, its generation and whether it is Incomplete, such as
// "schema UPDATED TABLE app.events gen=42" or
// "pool POOL_DOWN 10.0.0.1:9042 host=7a1d... gen=7".
func (e Event) String() string {
	var b strings.Builder
	b.WriteString(e.Kind.String())
	add := func(s string) {
		b.WriteByte(' ')
		b.WriteString(s)
	}
	if e.Change != "" {
		add(string(e.Change))
	}
	if e.ObjectKind != "" {
		add(string(e.ObjectKind))
	}
	if e.Keyspace != "" {
		name := e.Keyspace
		if e.Object != "" {
			name += "." + e.Object
		}
		if e.ObjectKind == ObjectFunction || e.ObjectKind == ObjectAggregate || e.ArgumentTypes != nil {
			name += "(" + strings.Join(e.ArgumentTypes, ",") + ")"
		}
		add(name)
	}
	if e.Address.IsValid() {
		add(e.Address.String())
	}
	if e.HostID != (cql.UUID{}) {
		add("host=" + e.HostID.String())
	}
	if len(e.RouteHostIDs) > 0 {
		ids := make([]string, len(e.RouteHostIDs))
		for i, id := range e.RouteHostIDs {
			ids[i] = id.String()
		}
		add("hosts=" + strings.Join(ids, ","))
	}
	if len(e.RouteConnectionIDs) > 0 {
		add("connections=" + strings.Join(e.RouteConnectionIDs, ","))
	}
	add("gen=" + strconv.FormatUint(e.Generation, 10))
	if e.Incomplete {
		add("incomplete")
	}
	return b.String()
}

// Filter selects the kinds of events a Subscription receives and its queue
// capacity.
//
// The zero Filter receives every kind of event, of every keyspace, through a
// queue of 64 events.
type Filter struct {
	// Keyspace, when not empty, delivers only the Schema events of that
	// keyspace. It is the keyspace's internal name, as Event.Keyspace and
	// system_schema hold it, compared case-sensitively: an unquoted CQL
	// identifier folded to lower case, a quoted one without its quotes.
	// metadata.Name converts a CQL identifier, so "App" names no keyspace
	// an unquoted CREATE KEYSPACE App made, and metadata.Name("App") does.
	// gocql.Session.Subscribe rejects a name with a character no keyspace
	// name has, anything but ASCII letters, digits and underscores, such as
	// a quoted identifier, with a cql.ValidationError. It narrows Schema
	// events alone: the other kinds, which concern no keyspace, are
	// delivered as Kinds selects them, so
	// Filter{Keyspace: "app", Kinds: []Kind{KindSchema, KindPool}} receives
	// app's Schema events and every Pool event. Since it would narrow
	// nothing without them, Subscribe rejects a Keyspace whose non-empty
	// Kinds leave out KindSchema with a cql.ValidationError. Overflow events
	// are always delivered.
	Keyspace string
	// Kinds, when not empty, lists the kinds to deliver. Overflow events are
	// always delivered, so gocql.Session.Subscribe rejects KindOverflow in
	// Kinds, as it rejects KindUnknown and a kind it does not define, with a
	// cql.ValidationError.
	Kinds []Kind
	// Capacity is the queue length; zero means 64. The queue is allocated
	// up front, so gocql.Session.Subscribe rejects a negative value and one
	// above 65536 with a cql.ValidationError.
	Capacity int
}
