package cluster

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	endpoint2 "github.com/scylladb/gocql/v2/endpoint"
	"github.com/scylladb/gocql/v2/internal/endpoint"
	"github.com/scylladb/gocql/v2/internal/eventbus"
	"github.com/scylladb/gocql/v2/internal/events"
)

// dnsResolverFunc adapts a function to the Resolver interface.
type dnsResolverFunc func(host string) ([]net.IP, error)

func (f dnsResolverFunc) LookupNetIP(_ context.Context, _, host string) ([]netip.Addr, error) {
	ips, err := f(host)
	return netIPAddrs(ips), err
}

// netIPAddrs converts test fixtures written as net.IP to resolver results.
func netIPAddrs(ips []net.IP) []netip.Addr {
	var out []netip.Addr
	for _, ip := range ips {
		if a, ok := netip.AddrFromSlice(ip); ok {
			out = append(out, a.Unmap())
		}
	}
	return out
}

type fakeControlConn struct {
	statement string
	values    []any
	iter      *nativeResultFixture
}

func (f *fakeControlConn) InternalGetConn() *InternalConnHost  { return nil }
func (f *fakeControlConn) InternalAwaitSchemaAgreement() error { return nil }

func (f *fakeControlConn) InternalConnect(hosts []*endpoint.HostInfo) error { return nil }
func (f *fakeControlConn) InternalClose()                                   {}
func (f *fakeControlConn) InternalGetSession() *Core                        { return nil }
func (f *fakeControlConn) InternalReconnect() error                         { return nil }

func newClientRoutesEventHarness(t *testing.T, allowedConnectionIDs []string) (*ClientRoutesHandler, *eventbus.EventBus[events.Event]) {
	t.Helper()

	bus := eventbus.New[events.Event](eventbus.EventBusConfig{InputEventsQueueSize: 1}, nil)
	if err := bus.Start(); err != nil {
		t.Fatalf("starting event bus: %v", err)
	}

	h := func() *ClientRoutesHandler {
		opaqueStorageValue := new(ClientRoutesHandler)
		ClientRoutesHandlerData(opaqueStorageValue).sub = bus.Subscribe("port-mux", 1, nil)
		ClientRoutesHandlerData(opaqueStorageValue).InternalUpdateTasks = make(chan InternalUpdateTask, 1)
		ClientRoutesHandlerData(opaqueStorageValue).InternalCloseChan = make(chan struct{})
		return opaqueStorageValue
	}()

	clientRoutesHandlerStartReadingEvents(h, allowedConnectionIDs)

	t.Cleanup(func() {
		if err := bus.Stop(); err != nil {
			t.Fatalf("stopping event bus: %v", err)
		}
	})

	return h, bus
}

// Host IDs used by client route translation tests.
const (
	hostH1      = "a0000000-0000-0000-0000-000000000001"
	hostH2      = "a0000000-0000-0000-0000-000000000002"
	hostH3      = "a0000000-0000-0000-0000-000000000003"
	hostMissing = "a0000000-0000-0000-0000-0000000000ff"
)

// routePeer returns a peer with hostID, or with no host ID when it is empty.
func routePeer(hostID string) endpoint2.Peer {
	if hostID == "" {
		return endpoint2.Peer{}
	}
	return endpoint2.Peer{HostID: cql.MustParseUUID(hostID)}
}

// sameIP reports whether addr carries ip.
func sameIP(addr netip.AddrPort, ip net.IP) bool {
	return addr.Addr() == endpoint.InternalNetIPAddr(ip)
}

func newCacheEntry(routes ...InternalClientRoute) clientRouteCacheEntry {
	return clientRouteCacheEntry{allRoutes: routes}
}

func newCache(routes map[string]clientRouteCacheEntry) clientRouteCache {
	return clientRouteCache{routes: routes}
}

func newCacheEntryWithCurrent(current InternalClientRoute, routes ...InternalClientRoute) clientRouteCacheEntry {
	entry := clientRouteCacheEntry{allRoutes: routes}
	entry.BindCurrent(current.InternalConnectionID)
	return entry
}

// translateAddr returns a function that resolves a translated address the
// way a dial does, through h's resolver when the client route named a host.
func translateAddr(h *ClientRoutesHandler) func(endpoint2.Address, error) (netip.AddrPort, error) {
	return func(a endpoint2.Address, err error) (netip.AddrPort, error) {
		if err != nil {
			return netip.AddrPort{}, err
		}
		if ip, perr := netip.ParseAddr(a.Host); perr == nil {
			return netip.AddrPortFrom(ip, a.Port), nil
		}
		ips, err := ClientRoutesHandlerData(h).resolver.LookupNetIP(context.Background(), "ip", a.Host)
		if err != nil {
			return netip.AddrPort{}, err
		}
		if len(ips) == 0 {
			return netip.AddrPort{}, fmt.Errorf("%s resolved to nothing", a.Host)
		}
		return netip.AddrPortFrom(ips[0], a.Port), nil
	}
}

// TestClientRouteHostNameIsDialedEndpoint checks that a client route whose
// host is a DNS name translates to that name, so the dial resolves it once
// and TLS sends and verifies it, while an IP route stays an IP.
func TestClientRouteHostNameIsDialedEndpoint(t *testing.T) {
	var lookups atomic.Int32
	resolver := dnsResolverFunc(func(host string) ([]net.IP, error) {
		lookups.Add(1)
		if host == "b.proxy.example.com" {
			return []net.IP{net.ParseIP("10.0.0.7")}, nil
		}
		return nil, fmt.Errorf("unknown host %s", host)
	})
	h := new(ClientRoutesHandler)
	ClientRoutesHandlerData(h).resolver = resolver
	ClientRoutesHandlerData(h).addrOverrides = map[string]string{"c2": "b.proxy.example.com"}
	ClientRoutesHandlerData(h).InternalRouteCache = newCache(map[string]clientRouteCacheEntry{
		hostH1: newCacheEntry(InternalClientRoute{InternalConnectionID: "c1", InternalHostID: hostH1, InternalAddress: "b.proxy.example.com", InternalPort: 9142}),
		hostH2: newCacheEntry(InternalClientRoute{InternalConnectionID: "c2", InternalHostID: hostH2, InternalAddress: "10.9.9.9", InternalPort: 9142}),
		hostH3: newCacheEntry(InternalClientRoute{InternalConnectionID: "c3", InternalHostID: hostH3, InternalAddress: "10.0.0.8", InternalPort: 9142}),
	})
	addr := netip.MustParseAddrPort("1.1.1.1:9042")

	got, err := h.Translate(context.Background(), routePeer(hostH1), addr, endpoint2.PortCQL)
	if err != nil {
		t.Fatal(err)
	}
	if want := (endpoint2.Address{Host: "b.proxy.example.com", Port: 9142}); got != want {
		t.Fatalf("Translate = %v, want %v", got, want)
	}
	// A ConnectionAddr override names the host the same way.
	got, err = h.Translate(context.Background(), routePeer(hostH2), addr, endpoint2.PortCQL)
	if err != nil {
		t.Fatal(err)
	}
	if got.Host != "b.proxy.example.com" {
		t.Fatalf("Translate with override = %v, want the override's name", got)
	}
	// An IP route is not looked up.
	lookups.Store(0)
	got, err = h.Translate(context.Background(), routePeer(hostH3), addr, endpoint2.PortCQL)
	if err != nil {
		t.Fatal(err)
	}
	if want := (endpoint2.Address{Host: "10.0.0.8", Port: 9142}); got != want || lookups.Load() != 0 {
		t.Fatalf("Translate of IP route = %v after %d lookups, want %v and none", got, lookups.Load(), want)
	}

	// Within a dial, the route's lookup and the dial's resolution of the
	// returned name share one lookup, and the name is the TLS name.
	lookups.Store(0)
	dt := &endpoint.InternalDialTranslation{Translator: h, Resolver: resolver}
	ctx := endpoint.InternalWithDialTranslation(context.Background(), dt)
	resolved, name, err := endpoint.InternalTranslateAddressPort(ctx, h, dt, routePeer(hostH1), addr, netip.AddrPort{}, endpoint2.PortCQL, nil)
	if err != nil {
		t.Fatal(err)
	}
	if resolved != netip.MustParseAddrPort("10.0.0.7:9142") || name != "b.proxy.example.com" {
		t.Fatalf("dial translation = %v %q, want 10.0.0.7:9142 and the route's name", resolved, name)
	}
	if n := lookups.Load(); n != 1 {
		t.Fatalf("dial looked the route's name up %d times, want 1", n)
	}

	// The control connection path keeps the name for TLS too.
	eps, name, err := h.resolveRoute(context.Background(), InternalClientRoute{InternalConnectionID: "c1", InternalHostID: hostH1, InternalAddress: "b.proxy.example.com", InternalPort: 9142})
	if err != nil || len(eps) != 1 || name != "b.proxy.example.com" {
		t.Fatalf("resolveRoute = %v %q %v, want one address and the name", eps, name, err)
	}
}
