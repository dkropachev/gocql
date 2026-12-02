// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package metrics_test

import (
	"context"
	"log"
	"sync"

	gocql "github.com/scylladb/gocql/v2"
	"github.com/scylladb/gocql/v2/config"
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
// Prometheus collector does when the registry is scraped. It names no
// counter itself: Snapshot.All and Host.All yield each one with its
// Series, so the collector exports the counters a later release adds
// without a change. The counters only grow, so they map onto Prometheus
// counters as they are; the series that report the present, such as
// in_flight and connections, are gauges.
//
// A registry may call Collect from several goroutines at once, so the
// slice Collect reuses between collections is guarded by mu.
type collector struct {
	session *gocql.Session
	mu      sync.Mutex
	hosts   []metrics.Host
}

// name is the Prometheus name of series, prefixed with prefix.
func name(prefix string, series metrics.Series) string {
	if series.Counter {
		return prefix + series.Name + "_total"
	}
	return prefix + series.Name
}

func (c *collector) Collect(send emit) {
	for series, value := range c.session.Metrics().All() {
		// A labeled series, such as errors_by_kind, yields one value per
		// label value, every one from the first scrape; its descriptor is
		// keyed by Name and Label.
		if series.Label != "" {
			send(name("cql_", series), series.Counter, value, series.LabelValue)
			continue
		}
		send(name("cql_", series), series.Counter, value)
	}
	// Reuse the slice between collections, one collection at a time.
	c.mu.Lock()
	defer c.mu.Unlock()
	c.hosts = c.session.HostMetrics(c.hosts[:0])
	for _, h := range c.hosts {
		for series, value := range h.All() {
			if series.Label != "" {
				send(name("cql_host_", series), series.Counter, value, h.Address, h.Datacenter, series.LabelValue)
				continue
			}
			send(name("cql_host_", series), series.Counter, value, h.Address, h.Datacenter)
		}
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
