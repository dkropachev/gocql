// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package metrics_test

import (
	"context"
	"log"
	"sync"

	gocql "github.com/scylladb/gocql/v2"
	"github.com/scylladb/gocql/v2/config"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/metrics"
)

// emit is how the collector below reports one sample. With the Prometheus
// client, the collector is a prometheus.Collector whose Collect sends
//
//	prometheus.MustNewConstMetric(desc[name], valueType, value, labels...)
//
// on its channel for each sample, a counter for the cumulative counters and
// a gauge for the rest, and whose Describe sends the descriptors.
type emit func(name string, counter bool, value float64, labels ...string)

// collector reads a session's counters each time it is collected, as a
// Prometheus collector does when the registry is scraped. The counters only
// grow, so they map onto Prometheus counters as they are; the fields that
// report the present, such as InFlight and Connections, are gauges.
//
// A registry may call Collect from several goroutines at once, so the
// slice Collect reuses between collections is guarded by mu.
type collector struct {
	session *gocql.Session
	mu      sync.Mutex
	hosts   []metrics.Host
}

func (c *collector) Collect(send emit) {
	m := c.session.Metrics()
	send("cql_requests_total", true, float64(m.Requests))
	send("cql_pages_total", true, float64(m.Pages))
	send("cql_attempts_total", true, float64(m.Attempts))
	send("cql_retries_total", true, float64(m.Retries))
	send("cql_speculations_total", true, float64(m.Speculations))
	// Every kind, so that each series exists from the first scrape.
	for kind := range cqlerr.Kinds() {
		send("cql_errors_total", true, float64(m.ErrorsOf(kind)), kind.String())
	}
	send("cql_in_flight", false, float64(m.InFlight))
	send("cql_connections", false, float64(m.Connections))
	// Reuse the slice between collections, one collection at a time.
	c.mu.Lock()
	defer c.mu.Unlock()
	c.hosts = c.session.HostMetrics(c.hosts[:0])
	for _, h := range c.hosts {
		send("cql_host_attempts_total", true, float64(h.Attempts), h.Address, h.Datacenter)
		send("cql_host_errors_total", true, float64(h.Errors), h.Address, h.Datacenter)
		send("cql_host_reprepares_total", true, float64(h.Reprepares), h.Address, h.Datacenter)
		send("cql_host_orphans_total", true, float64(h.Orphans), h.Address, h.Datacenter)
		send("cql_host_connections", false, float64(h.Connections), h.Address, h.Datacenter)
	}
}

// A collector that exports a session's counters, session-wide and per host,
// to a metrics system such as Prometheus, reading them when it is scraped.
// Latency belongs in a histogram that observe.Hooks fill per request
// instead, as observe's Example_prometheus does: Snapshot's percentiles are a
// sample of the last seconds, not a histogram.
func Example_prometheusCollector() {
	cfg, err := config.New(config.ScyllaV4, "localhost:9042").Build()
	if err != nil {
		log.Fatal(err)
	}
	session, err := gocql.Connect(context.Background(), cfg)
	if err != nil {
		log.Fatal(err)
	}
	defer session.Close()
	c := &collector{session: session}
	// prometheus.MustRegister(c), with c's Collect adapted as emit says.
	c.Collect(func(name string, counter bool, value float64, labels ...string) {
		log.Println(name, labels, value)
	})
}
