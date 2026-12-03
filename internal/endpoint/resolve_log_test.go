// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package endpoint

import (
	"context"
	"errors"
	"log/slog"
	"net/netip"
	"testing"

	"github.com/scylladb/gocql/v2/internal/logging"
)

// TestUnresolvedContactPointsLogPerHost checks that the warning for each
// contact point that does not resolve names it under logging.KeyHost, so that
// the rate limiter, which keys on the host, keeps one record per contact point
// rather than collapsing them into one.
func TestUnresolvedContactPointsLogPerHost(t *testing.T) {
	resolver := resolverFunc(func(_ context.Context, _, host string) ([]netip.Addr, error) {
		if host == "good.test" {
			return []netip.Addr{netip.MustParseAddr("10.0.0.1")}, nil
		}
		return nil, errors.New("no such host")
	})
	capture, out := logging.NewCapture()
	logger := logging.Wrap(capture, logging.DefaultRateLimit)
	hosts, err := InternalResolveInitialEndpoints(resolver, []string{"a.test", "b.test", "c.test", "good.test"}, 9042, logger)
	if err != nil || len(hosts) != 1 {
		t.Fatalf("resolved %d hosts, err %v; want 1, nil", len(hosts), err)
	}
	named := map[string]bool{}
	for _, r := range out.Records() {
		r.Attrs(func(a slog.Attr) bool {
			if a.Key == logging.KeyHost {
				named[a.Value.String()] = true
			}
			return true
		})
	}
	if len(out.Records()) != 3 || !named["a.test"] || !named["b.test"] || !named["c.test"] {
		t.Fatalf("logged %d records naming %v; want one for each of a.test, b.test and c.test", len(out.Records()), named)
	}
}
