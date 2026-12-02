// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cluster

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"slices"
	"sync"

	"github.com/scylladb/gocql/v2/cqlerr"
	endpoint2 "github.com/scylladb/gocql/v2/endpoint"
	"github.com/scylladb/gocql/v2/internal/events"
	logging "github.com/scylladb/gocql/v2/internal/logging"
	"github.com/scylladb/gocql/v2/internal/metadata"
)

type ClientRoutesEndpoint struct {
	// Scylla Cloud ConnectionID to read from `system.client_routes`
	ConnectionID string

	// Ip Address or DNS name of the AWS endpoint
	// Could stay empty, in this case driver will pick it up from system.client_routes table
	ConnectionAddr string
}

func (e ClientRoutesEndpoint) Validate() error {
	if e.ConnectionID == "" {
		return errors.New("missing ConnectionID")
	}
	return nil
}

type ClientRoutesEndpointList []ClientRoutesEndpoint

func (l ClientRoutesEndpointList) GetAllConnectionIDs() []string {
	ids := make([]string, 0, len(l))
	for _, endpoint := range l {
		ids = append(ids, endpoint.ConnectionID)
	}
	return ids
}

func (l ClientRoutesEndpointList) Validate() error {
	for id, endpoint := range l {
		if err := endpoint.Validate(); err != nil {
			return fmt.Errorf("endpoint #%d is invalid: %w", id, err)
		}
	}
	return nil
}

// clientRoutesTable is the ScyllaDB table the driver reads client routes from.
const clientRoutesTable = "system.client_routes"

type ClientRoutesConfig struct {
	Endpoints ClientRoutesEndpointList
}

func (cfg *ClientRoutesConfig) Validate() error {
	if cfg == nil {
		return nil
	}
	if len(cfg.Endpoints) == 0 {
		return errors.New("no endpoints specified")
	}

	if err := cfg.Endpoints.Validate(); err != nil {
		return fmt.Errorf("failed to validate endpoints: %w", err)
	}
	return nil
}

type InternalClientRoute struct {
	InternalConnectionID string
	InternalHostID       string
	InternalAddress      string
	InternalPort         uint16
}

func (r InternalClientRoute) String() string {
	return fmt.Sprintf(
		"clientRoute{connectionID=%s, hostID=%s, address=%s, port=%d}",
		r.InternalConnectionID,
		r.InternalHostID,
		r.InternalAddress,
		r.InternalPort,
	)
}

type clientRouteCacheEntry struct {
	current   *InternalClientRoute
	allRoutes []InternalClientRoute
}

func (r *clientRouteCacheEntry) routeIndex(connectionID string) int {
	return slices.IndexFunc(r.allRoutes, func(route InternalClientRoute) bool {
		return route.InternalConnectionID == connectionID
	})
}

func (r *clientRouteCacheEntry) CurrentConnectionID() string {
	if r.current == nil {
		return ""
	}
	return r.current.InternalConnectionID
}

func (r *clientRouteCacheEntry) BindCurrent(connectionID string) {
	if idx := r.routeIndex(connectionID); idx >= 0 {
		r.current = &r.allRoutes[idx]
		return
	}
	r.current = nil
}

func (r *clientRouteCacheEntry) DeleteByConnectionID(connectionID string) {
	current := r.CurrentConnectionID()
	r.allRoutes = slices.DeleteFunc(r.allRoutes, func(route InternalClientRoute) bool {
		return route.InternalConnectionID == connectionID
	})
	r.BindCurrent(current)
}

func (r *clientRouteCacheEntry) Upsert(route InternalClientRoute) {
	current := r.CurrentConnectionID()
	defer func() { r.BindCurrent(current) }()
	if idx := r.routeIndex(route.InternalConnectionID); idx >= 0 {
		r.allRoutes[idx] = route
	} else {
		r.allRoutes = append(r.allRoutes, route)
	}
}

func (r *clientRouteCacheEntry) preferredRoute() (InternalClientRoute, bool) {
	if r.current != nil {
		return *r.current, true
	}

	if len(r.allRoutes) == 0 {
		return InternalClientRoute{}, false
	}

	r.current = &r.allRoutes[0]
	return *r.current, true
}

// clientRouteCache groups routes by hostID and owns synchronization for route selection and updates.
type clientRouteCache struct {
	routes map[string]clientRouteCacheEntry
	mu     sync.Mutex
}

func newClientRouteCache() clientRouteCache {
	return clientRouteCache{routes: make(map[string]clientRouteCacheEntry)}
}

// deleteByPairs removes entries identified by (connectionID, hostID) pairs.
func (c *clientRouteCache) deleteByPairsLocked(pairs []InternalPair) {
	for _, p := range pairs {
		entry, ok := c.routes[p.InternalHostID]
		if !ok {
			continue
		}
		entry.DeleteByConnectionID(p.InternalConnectionID)
		if len(entry.allRoutes) == 0 {
			delete(c.routes, p.InternalHostID)
			continue
		}
		c.routes[p.InternalHostID] = entry
	}
}

// deleteByConnectionIDs removes all entries for the given connectionIDs across all hosts.
func (c *clientRouteCache) deleteByConnectionIDsLocked(connectionIDs []string) {
	for hostID, entry := range c.routes {
		for _, connID := range connectionIDs {
			entry.DeleteByConnectionID(connID)
		}
		if len(entry.allRoutes) == 0 {
			delete(c.routes, hostID)
			continue
		}
		c.routes[hostID] = entry
	}
}

func (c *clientRouteCache) upsertRecordsLocked(incoming []InternalClientRoute) {
	for _, inc := range incoming {
		entry := c.routes[inc.InternalHostID]
		entry.Upsert(inc)
		c.routes[inc.InternalHostID] = entry
	}
}

// preferredRoute returns the current route for hostID if one exists and is still valid,
// otherwise picks the first available route and records it as current.
func (c *clientRouteCache) preferredRouteLocked(hostID string) (InternalClientRoute, bool) {
	entry, ok := c.routes[hostID]
	if !ok {
		return InternalClientRoute{}, false
	}

	route, ok := entry.preferredRoute()
	if !ok {
		delete(c.routes, hostID)
		return InternalClientRoute{}, false
	}
	c.routes[hostID] = entry
	return route, true
}

func (c *clientRouteCache) snapshotCurrentConnectionIDsLocked() map[string]string {
	currentIDs := make(map[string]string, len(c.routes))
	for hostID, entry := range c.routes {
		if currentID := entry.CurrentConnectionID(); currentID != "" {
			currentIDs[hostID] = currentID
		}
	}
	return currentIDs
}

func (c *clientRouteCache) rebindCurrentConnectionIDsLocked(currentIDs map[string]string) {
	for hostID, currentID := range currentIDs {
		entry, ok := c.routes[hostID]
		if !ok {
			continue
		}
		entry.BindCurrent(currentID)
		if len(entry.allRoutes) == 0 {
			delete(c.routes, hostID)
			continue
		}
		c.routes[hostID] = entry
	}
}

func (c *clientRouteCache) PreferredRoute(hostID string) (InternalClientRoute, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.preferredRouteLocked(hostID)
}

func (c *clientRouteCache) ReplaceByPairs(pairs []InternalPair, incoming []InternalClientRoute) {
	c.mu.Lock()
	defer c.mu.Unlock()
	currentIDs := c.snapshotCurrentConnectionIDsLocked()
	c.deleteByPairsLocked(pairs)
	c.upsertRecordsLocked(incoming)
	c.rebindCurrentConnectionIDsLocked(currentIDs)
}

func (c *clientRouteCache) ReplaceByConnectionIDs(connectionIDs []string, incoming []InternalClientRoute) {
	c.mu.Lock()
	defer c.mu.Unlock()
	currentIDs := c.snapshotCurrentConnectionIDsLocked()
	c.deleteByConnectionIDsLocked(connectionIDs)
	c.upsertRecordsLocked(incoming)
	c.rebindCurrentConnectionIDsLocked(currentIDs)
}

type ClientRoutesHandler struct {
	privateStorage ClientRoutesHandlerStorage

	// connectionID → user-supplied ConnectionAddr

}

// Translate implements AddressTranslator.
// It resolves DNS on every call rather than caching resolved addresses, to
// pick the first route whose host resolves, and returns that route's host
// unresolved: a DNS name is then resolved by the dial, through the same
// per-dial lookup, and is the name a TLS connection sends and verifies.
// If the user provided a ConnectionAddr for the route's connectionID,
// that address is used instead of the one from the system.client_routes table.
func (p *ClientRoutesHandler) Translate(ctx context.Context, peer endpoint2.Peer, addr netip.AddrPort, _ endpoint2.PortKind) (endpoint2.Address, error) {
	if peer.HostID.IsZero() {
		return endpoint2.AddressOf(addr), nil
	}
	hostID := peer.HostID.String()

	var causes []error
	for _, route := range p.OrderedRoutes(hostID) {
		endpoints, name, err := p.resolveRoute(ctx, route)
		if err != nil {
			causes = append(causes, err)
			continue
		}
		if p.BindRoute(route) {
			if name != "" {
				return endpoint2.Address{Host: name, Port: route.InternalPort}, nil
			}
			return endpoint2.AddressOf(endpoints[0]), nil
		}
	}
	return endpoint2.Address{}, fmt.Errorf("no usable route for host %s: %w", hostID, errors.Join(causes...))
}

type InternalPair struct {
	InternalConnectionID string
	InternalHostID       string
}

type InternalUpdateTask struct {
	result          chan error
	InternalRelease func()
	// Exactly one of pairs or connectionIDs must be set.
	// pairs: scoped update — delete and re-query specific (connectionID, hostID) pairs.
	// connectionIDs: full refresh — delete all entries for these connections and re-query.
	// If both are nil, updateHostPortMapping returns an error.
	// If both are set, pairs takes precedence.
	InternalPairs         []InternalPair
	InternalConnectionIDs []string
}

func (p *ClientRoutesHandler) Initialize(s *Core) error {
	p.privateStorage.queueMu.Lock()
	if p.privateStorage.initialized.Load() {
		p.privateStorage.queueMu.Unlock()
		return errors.New("already initialized")
	}
	select {
	case <-p.privateStorage.InternalCloseChan:
		p.privateStorage.queueMu.Unlock()
		return cqlerr.ErrClosed
	default:
	}
	p.privateStorage.InternalSession = s
	p.privateStorage.c = s.privateStorage.InternalControl
	p.StartUpdateWorker()
	p.privateStorage.initialized.Store(true)
	p.privateStorage.queueMu.Unlock()
	err := clientRoutesHandlerUpdateHostPortMappingSync(p, InternalUpdateTask{InternalConnectionIDs: p.privateStorage.cfg.Endpoints.GetAllConnectionIDs()})
	if err != nil {
		p.logger().Warn("client routes: updating host ports failed", logging.Err(err))
	}
	return err
}

func (p *ClientRoutesHandler) Stop() {
	p.privateStorage.stopOnce.Do(func() {
		p.privateStorage.queueMu.Lock()
		if p.privateStorage.InternalCloseChan != nil {
			close(p.privateStorage.InternalCloseChan)
		}
		p.privateStorage.queueMu.Unlock()
		if p.privateStorage.sub != nil {
			p.privateStorage.sub.Stop()
		}
	})
	p.privateStorage.InternalWorkers.Wait()
}

func (p *ClientRoutesHandler) UpdateHostPortMappingAsync(task InternalUpdateTask) bool {
	p.InvalidateRouteTask(task)
	p.privateStorage.queueMu.Lock()
	defer p.privateStorage.queueMu.Unlock()
	select {
	case <-p.privateStorage.InternalCloseChan:
		return false
	default:
	}
	select {
	case p.privateStorage.InternalUpdateTasks <- task:
		return true
	default:
		p.privateStorage.needsResync.Store(true)
		return false
	}
}
func clientRoutesHandlerUpdateHostPortMappingSync(p *ClientRoutesHandler, task InternalUpdateTask) error {
	select {
	case <-p.privateStorage.InternalCloseChan:
		return cqlerr.ErrClosed
	default:
	}
	return p.updateHostPortMappingContext(metadata.InternalV2SchemaContext(p.privateStorage.InternalSession.NewSchemaSource()), task)
}

func clientRoutesHandlerStartReadingEvents(p *ClientRoutesHandler, connectionIDs []string) {
	p.privateStorage.InternalWorkers.Add(1)
	go func() {
		defer p.privateStorage.InternalWorkers.Done()
		for event := range p.privateStorage.sub.Events() {
			switch evt := event.(type) {
			case *events.ClientRoutesChangedEvent:
				if len(evt.HostIDs) == 0 {
					p.logger().Debug("CLIENT_ROUTES_CHANGE event has no host IDs")
				}
				filteredConnectionIDs := filterAllowedConnectionIDs(evt.ConnectionIDs, connectionIDs)
				if len(filteredConnectionIDs) == 0 {
					continue
				}
				if len(evt.HostIDs) == 0 {
					p.UpdateHostPortMappingAsync(InternalUpdateTask{InternalConnectionIDs: filteredConnectionIDs})
					continue
				}
				pairs := getPairsFromEvent(filteredConnectionIDs, evt.HostIDs)
				if len(pairs) > 0 {
					p.UpdateHostPortMappingAsync(InternalUpdateTask{InternalPairs: pairs})
				} else {
					p.UpdateHostPortMappingAsync(InternalUpdateTask{InternalConnectionIDs: filteredConnectionIDs})
				}
			case *events.ControlConnectionRecreatedEvent:
				p.UpdateHostPortMappingAsync(InternalUpdateTask{InternalConnectionIDs: connectionIDs})
			}
		}
	}()
}

func getPairsFromEvent(connectionIDs, hostIDs []string) (pairs []InternalPair) {
	if len(connectionIDs) == 0 || len(hostIDs) == 0 || len(connectionIDs) > 1024/len(hostIDs) {
		return nil
	}
	pairs = make([]InternalPair, 0, len(connectionIDs)*len(hostIDs))
	for _, connID := range connectionIDs {
		for _, hostID := range hostIDs {
			pairs = append(pairs, InternalPair{
				InternalConnectionID: connID,
				InternalHostID:       hostID,
			})
		}
	}
	return pairs
}

func filterAllowedConnectionIDs(connectionIDs, allowed []string) []string {
	canonical := make(map[string]string, len(allowed))
	for _, id := range allowed {
		canonical[id] = id
	}
	filtered := make([]string, 0, min(len(connectionIDs), len(allowed)))
	for _, id := range connectionIDs {
		if id != "" {
			if configured, ok := canonical[id]; ok {
				filtered = append(filtered, configured)
			}
		}
	}
	return filtered
}

func (p *ClientRoutesHandler) StartUpdateWorker() {
	p.privateStorage.InternalWorkers.Add(1)
	go func() {
		defer p.privateStorage.InternalWorkers.Done()
		defer func() {
			for {
				select {
				case task := <-p.privateStorage.InternalUpdateTasks:
					if task.InternalRelease != nil {
						task.InternalRelease()
					}
					if task.result != nil {
						task.result <- cqlerr.ErrClosed
					}
				default:
					return
				}
			}
		}()
		for {
			select {
			case task := <-p.privateStorage.InternalUpdateTasks:
				err := func() error {
					if task.InternalRelease != nil {
						defer task.InternalRelease()
					}
					return p.updateHostPortMapping(task)
				}()
				if err != nil {
					p.logger().Warn("client routes: updating host port mapping failed", logging.Err(err))
				}
				if p.privateStorage.needsResync.Swap(false) {
					_ = p.refreshContext(metadata.InternalV2SchemaContext(p.privateStorage.InternalSession.NewSchemaSource()))
				}
				if task.result != nil {
					task.result <- err
					close(task.result)
				}
			case <-p.privateStorage.InternalCloseChan:
				return
			}
		}
	}()
}

func (p *ClientRoutesHandler) updateHostPortMapping(task InternalUpdateTask) error {
	ctx := metadata.InternalV2SchemaContext(p.privateStorage.InternalSession.NewSchemaSource())
	return p.updateHostPortMappingContext(ctx, task)
}

func NewClientRoutesAddressTranslator(
	cfg ClientRoutesConfig,
	resolver endpoint2.Resolver,
	pickTLSPorts bool,
	log *slog.Logger,
) *ClientRoutesHandler {
	if resolver == nil {
		resolver = net.DefaultResolver
	}
	overrides := make(map[string]string, len(cfg.Endpoints))
	for _, ep := range cfg.Endpoints {
		if ep.ConnectionAddr != "" {
			overrides[ep.ConnectionID] = ep.ConnectionAddr
		}
	}
	return func() *ClientRoutesHandler {
		opaqueStorageValue := new(ClientRoutesHandler)
		opaqueStorageValue.privateStorage.cfg = cfg
		opaqueStorageValue.privateStorage.log = logging.Or(log)
		opaqueStorageValue.privateStorage.pickTLSPorts = pickTLSPorts
		opaqueStorageValue.privateStorage.InternalCloseChan = make(chan struct{})
		opaqueStorageValue.privateStorage.InternalUpdateTasks = make(chan InternalUpdateTask, 1024)
		opaqueStorageValue.privateStorage.resolver = resolver
		opaqueStorageValue.privateStorage.InternalRouteCache = newClientRouteCache()
		opaqueStorageValue.privateStorage.addrOverrides = overrides
		return opaqueStorageValue
	}()

}

func (p *ClientRoutesHandler) logger() *slog.Logger { return logging.Or(p.privateStorage.log) }

var _ endpoint2.Translator = func() *ClientRoutesHandler {
	opaqueStorageValuex := new(ClientRoutesHandler)
	return opaqueStorageValuex
}()

func InternalGetHostPortMappingForConnectionIDs(c InternalControlConnection, table string, ids []string, tls bool) ([]InternalClientRoute, error) {
	return getV2RoutesConnections(metadata.InternalV2SchemaContext(c.InternalGetSession().NewSchemaSource()), c, table, ids, tls)
}
func InternalGetHostPortMappingForPairs(c InternalControlConnection, table string, pairs []InternalPair, tls bool) ([]InternalClientRoute, error) {
	return getV2RoutesPairs(metadata.InternalV2SchemaContext(c.InternalGetSession().NewSchemaSource()), c, table, pairs, tls)
}
