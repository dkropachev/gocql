// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package observe_test

import (
	"context"
	"log"
	"strings"
	"sync/atomic"

	"github.com/scylladb/gocql/v2/config"
	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/observe"
	"github.com/scylladb/gocql/v2/retry"
	"github.com/scylladb/gocql/v2/routing"
)

// Two sets of hooks, one counting failed requests and one logging retried
// and speculative attempts, installed together with Join. Attempts are
// numbered within their page, so the first attempt of every page is 1.
func ExampleJoin() {
	var failed atomic.Uint64
	failures := observe.Hooks{RequestEnd: func(_ context.Context, e observe.RequestEvent) {
		if e.Err != nil {
			failed.Add(1)
		}
	}}
	retries := observe.Hooks{AttemptEnd: func(_ context.Context, e routing.AttemptEvent) {
		if e.Attempt > 1 {
			log.Printf("request %d page %d attempt %d on %s: %v", e.RequestID, e.Page, e.Attempt, e.Address, e.Err)
		}
	}}
	cfg, err := config.New(config.ScyllaV4, "localhost:9042").
		WithHooks(observe.Join(failures, retries)).
		Build()
	if err != nil {
		log.Fatal(err)
	}
	_ = cfg
}

// observer is the method of a prometheus.Observer the hooks below use. With
// the Prometheus client, histogramFor is a HistogramVec's WithLabelValues:
//
//	latency := prometheus.NewHistogramVec(prometheus.HistogramOpts{
//		Name: "cql_request_duration_seconds",
//	}, []string{"outcome"})
//	histogramFor := func(outcome string) observer { return latency.WithLabelValues(outcome) }
type observer interface{ Observe(float64) }

// Hooks that record each request's latency in a histogram labeled with how
// it ended, count attempts by host and datacenter, and count retries by
// decision, for an exporter such as Prometheus. The driver imports no
// metrics library; the hooks only call one. A request that returns rows ends
// when its rows are closed, so Finished minus Started includes the time the
// application spent reading them; the hook charts Waited, the time the
// request waited for the cluster, which leaves it out.
//
// The events carry their start, so the hooks are end hooks alone, built
// once, with no closure per request: they add no allocation to a request.
func Example_prometheus() {
	var histogramFor func(outcome string) observer                  // latency.WithLabelValues
	var attemptsOn func(host, datacenter string) interface{ Inc() } // attempts.WithLabelValues
	var retriesOf func(action string) interface{ Inc() }            // retries.WithLabelValues
	hooks := observe.Hooks{
		RequestEnd: func(_ context.Context, e observe.RequestEvent) {
			outcome := "ok"
			if e.Err != nil {
				outcome = e.Kind.String()
			}
			histogramFor(outcome).Observe(e.Waited.Seconds())
		},
		AttemptEnd: func(_ context.Context, e routing.AttemptEvent) {
			attemptsOn(e.Address, e.Datacenter).Inc()
		},
		Retry: func(_ context.Context, _ retry.Attempt, _, applied retry.Decision) {
			retriesOf(applied.Action.String()).Inc()
		},
	}
	cfg, err := config.New(config.ScyllaV4, "localhost:9042").WithHooks(hooks).Build()
	if err != nil {
		log.Fatal(err)
	}
	_ = cfg
}

// A Request hook that logs each statement with its bound values, the column
// named password redacted. The values are borrowed from the request and
// valid until the request's RequestEnd hook returns, so a hook may format
// them in the Request hook, as here, or in RequestEnd, but must copy what it
// keeps longer, such as for a goroutine of its own.
func ExampleBoundValues_Format() {
	redact := func(column cql.ColumnSpec) bool { return column.Name == "password" }
	hooks := observe.Hooks{Request: func(ctx context.Context, start observe.RequestStart) context.Context {
		var values strings.Builder
		if err := start.Values.Format(&values, redact); err == nil {
			log.Printf("request %d: %s [%s]", start.RequestID, start.Statement, values.String())
		}
		return ctx
	}}
	cfg, err := config.New(config.ScyllaV4, "localhost:9042").WithHooks(hooks).Build()
	if err != nil {
		log.Fatal(err)
	}
	_ = cfg
}

// span and tracer are the methods of an OpenTelemetry trace.Span and
// trace.Tracer the hooks below use, and spanFromContext is
// trace.SpanFromContext. With the OpenTelemetry API, tracer.Start is
//
//	tracer.Start(ctx, name, trace.WithSpanKind(trace.SpanKindClient))
//
// and SetAttribute is span.SetAttributes with an attribute.String or
// attribute.Int64.
type span interface {
	SetAttribute(key string, value any)
	RecordError(err error)
	End()
}

type tracer interface {
	Start(ctx context.Context, name string) (context.Context, span)
}

// Hooks that trace each request in an OpenTelemetry span, and each attempt
// in a child span of it, so a retry or a speculative attempt shows as one
// more child. Request starts the request's span and returns the context that
// carries it, which the driver passes to Attempt, and RequestEnd reads the
// span back from the context it receives and ends it; Attempt and
// AttemptEnd do the same for the attempt's span. The hooks are built once
// and keep no state of their own per request: the span travels in the
// context.
func Example_openTelemetry() {
	var otel tracer                                // otel.Tracer("gocql")
	var spanFromContext func(context.Context) span // trace.SpanFromContext
	end := func(s span, err error) {
		if err != nil {
			s.RecordError(err)
		}
		s.End()
	}
	hooks := observe.Hooks{
		Request: func(ctx context.Context, start observe.RequestStart) context.Context {
			ctx, s := otel.Start(ctx, "cql.request")
			s.SetAttribute("db.system.name", "scylladb")
			s.SetAttribute("db.query.text", start.Statement)
			s.SetAttribute("db.namespace", start.Routing.Keyspace)
			return ctx
		},
		RequestEnd: func(ctx context.Context, e observe.RequestEvent) {
			s := spanFromContext(ctx)
			s.SetAttribute("gocql.pages", e.Pages)
			end(s, e.Err)
		},
		Attempt: func(ctx context.Context, start routing.AttemptStart) context.Context {
			ctx, s := otel.Start(ctx, "cql.attempt")
			s.SetAttribute("server.address", start.AddrPort.Addr().String())
			s.SetAttribute("server.port", start.AddrPort.Port())
			s.SetAttribute("gocql.speculative", start.Speculative)
			return ctx
		},
		AttemptEnd: func(ctx context.Context, e routing.AttemptEvent) {
			end(spanFromContext(ctx), e.Err)
		},
	}
	cfg, err := config.New(config.ScyllaV4, "localhost:9042").WithHooks(hooks).Build()
	if err != nil {
		log.Fatal(err)
	}
	_ = cfg
}
