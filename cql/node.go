package cql

import "net/netip"

// Node names the node an attempt, a PREPARE, a result, a set of counters,
// a metadata host or an event belongs to. routing.AttemptStart,
// observe.PrepareStart, cqlerr.AttemptFailure, metrics.Host, Result,
// metadata.HostSnapshot and event.Event embed it, so that each names its
// node with the same fields, read through promotion, as attempt.Address or
// host.AddrPort.
//
// Node has no methods, so that embedding it adds none to the struct that
// does.
//
// The zero Node names no node: no host ID, address or location.
type Node struct { //nolint:govet // HostID first, as it identifies the node, not memory layout
	// HostID is the node's host ID.
	HostID UUID
	// Address is the host:port of the connection to the node, or the
	// socket path of a Unix socket connection, which is why it is text.
	Address string
	// AddrPort is Address as an IP address and port, as an OpenTelemetry
	// span's server.address and server.port or a metric attribute take it
	// without parsing, and the zero AddrPort when Address is not an IP, as
	// for a Unix socket connection.
	AddrPort netip.AddrPort
	// Datacenter and Rack are the node's location, as the node advertises
	// it and metadata.HostSnapshot holds it, and empty when the node has
	// not reported one yet, as a contact point before discovery has not.
	Datacenter, Rack string
}
