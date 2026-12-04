// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package config

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/auth"
	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/endpoint"
	"github.com/scylladb/gocql/v2/execopt"
	implSettings "github.com/scylladb/gocql/v2/internal/settings"
	"github.com/scylladb/gocql/v2/retry"
)

// wantField fails t unless err is a cql.ValidationError for field whose
// message contains text.
func wantField(t *testing.T, name string, err error, field, text string) {
	t.Helper()
	v, ok := errors.AsType[*cql.ValidationError](err)
	if !ok || v.Field != field || !strings.Contains(err.Error(), text) {
		t.Errorf("%s: Build = %v, want a %s ValidationError containing %q", name, err, field, text)
	}
}

// failingValidator is a plugged-in value of every kind whose Validate fails.
type failingValidator struct{ err error }

func (v failingValidator) Validate() error { return v.err }
func (failingValidator) Translate(context.Context, endpoint.Peer, netip.AddrPort, endpoint.PortKind) (endpoint.Address, error) {
	return endpoint.Address{}, nil
}
func (failingValidator) DialContext(context.Context, endpoint.DialTarget) (net.Conn, error) {
	return nil, errors.New("unused")
}
func (failingValidator) LookupNetIP(context.Context, string, string) ([]netip.Addr, error) {
	return nil, nil
}
func (failingValidator) Delay(endpoint.Reconnect) (time.Duration, bool) { return time.Second, true }
func (failingValidator) AddFailure(endpoint.ConvictionEvent) bool       { return true }
func (failingValidator) Reset(endpoint.ConvictionEvent)                 {}
func (failingValidator) TLSConfig() *tls.Config                         { return &tls.Config{} }

// TestBuildValidatesPlugins checks that Build calls Validate on every
// plugged-in cql.Validator and names the setter in the error's Field, unless
// the error is a ValidationError already.
func TestBuildValidatesPlugins(t *testing.T) {
	bad := failingValidator{err: errors.New("broken plugin")}
	for setter, b := range map[string]*Builder{
		"WithAddressTranslator": New(ScyllaV4, "h").WithAddressTranslator(bad),
		"WithDialer":            New(ScyllaV4, "h").WithDialer(bad),
		"WithResolver":          New(ScyllaV4, "h").WithResolver(bad),
		"WithReconnect":         New(ScyllaV4, "h").WithReconnect(bad),
		"WithConnectRetry":      New(ScyllaV4, "h").WithConnectRetry(bad),
		"WithConviction":        New(ScyllaV4, "h").WithConviction(bad),
		"WithTLS":               New(ScyllaV4, "h").WithTLS(TLS{Source: bad}),
	} {
		_, err := b.Build()
		wantField(t, setter, err, setter, "broken plugin")
	}
	own := failingValidator{err: &cql.ValidationError{Field: "Custom", Err: errors.New("own field")}}
	_, err := New(ScyllaV4, "h").WithDialer(own).Build()
	wantField(t, "own ValidationError", err, "Custom", "own field")
	ok := failingValidator{}
	mustBuildConfig(t, New(ScyllaV4, "h").WithAddressTranslator(ok).WithDialer(ok).WithResolver(ok).WithReconnect(ok).
		WithConnectRetry(ok).WithConviction(ok).WithTLS(TLS{Source: ok}))

	// The blank allowed class of an unset environment variable.
	_, err = New(ScyllaV4, "h").WithAuth(auth.Password("u", "p", "")).Build()
	wantField(t, "Password blank class", err, "WithAuth", "no server names")
}

// TestBuildValidatesMapTranslators checks that Build rejects map translator
// values that cannot be dialed: a host with a port, an empty host, and an
// Address with port 0.
func TestBuildValidatesMapTranslators(t *testing.T) {
	ip := netip.MustParseAddr("192.0.2.1")
	ap := netip.MustParseAddrPort("192.0.2.1:9042")
	for name, tr := range map[string]endpoint.Translator{
		"host with port":      endpoint.MapTranslator(map[netip.Addr]string{ip: "10.0.0.10:9043"}),
		"name with port":      endpoint.MapTranslator(map[netip.Addr]string{ip: "lb.example.com:9043"}),
		"IPv6 with port":      endpoint.MapTranslator(map[netip.Addr]string{ip: "[fd00::1]:9043"}),
		"empty host":          endpoint.MapTranslator(map[netip.Addr]string{ip: ""}),
		"not a host":          endpoint.MapTranslator(map[netip.Addr]string{ip: "a b"}),
		"Address port 0":      endpoint.MapAddrPortTranslator(map[netip.AddrPort]endpoint.Address{ap: {Host: "lb"}}),
		"Address empty host":  endpoint.MapAddrPortTranslator(map[netip.AddrPort]endpoint.Address{ap: {Port: 9042}}),
		"Address host w/port": endpoint.MapAddrPortTranslator(map[netip.AddrPort]endpoint.Address{ap: {Host: "lb:1", Port: 9042}}),
	} {
		_, err := New(ScyllaV4, "h").WithAddressTranslator(tr).Build()
		wantField(t, name, err, "WithAddressTranslator", "endpoint: Map")
	}
	for name, tr := range map[string]endpoint.Translator{
		"IP":            endpoint.MapTranslator(map[netip.Addr]string{ip: "10.0.0.10"}),
		"IPv6":          endpoint.MapTranslator(map[netip.Addr]string{ip: "fd00::1"}),
		"bracketed":     endpoint.MapTranslator(map[netip.Addr]string{ip: "[fd00::1]"}),
		"name":          endpoint.MapTranslator(map[netip.Addr]string{ip: "node1.db.example.com"}),
		"Address":       endpoint.MapAddrPortTranslator(map[netip.AddrPort]endpoint.Address{ap: {Host: "lb", Port: 19042}}),
		"Address IPv6":  endpoint.MapAddrPortTranslator(map[netip.AddrPort]endpoint.Address{ap: {Host: "fd00::1", Port: 19042}}),
		"empty mapping": endpoint.MapTranslator(nil),
	} {
		if _, err := New(ScyllaV4, "h").WithAddressTranslator(tr).Build(); err != nil {
			t.Errorf("%s: Build = %v", name, err)
		}
	}
}

// TestBuildChecksKeyspaceName checks that WithKeyspace takes the internal
// keyspace name, as Metadata.Keyspaces does.
func TestBuildChecksKeyspaceName(t *testing.T) {
	for _, name := range []string{"My App", `"MyApp"`, "ks.table", "ks-1"} {
		_, err := New(ScyllaV4, "h").WithKeyspace(name).Build()
		wantField(t, name, err, "WithKeyspace", "metadata.Name")
	}
	for _, name := range []string{"", "myapp", "MyApp", "ks_1"} {
		if c := mustBuildConfig(t, New(ScyllaV4, "h").WithKeyspace(name)).settings; c.Keyspace != name {
			t.Errorf("keyspace %q, want %q", c.Keyspace, name)
		}
	}
}

// TestSocketLingerAndResetOnClose checks that a positive Linger lingers, that
// ResetOnClose sets a zero linger, and that the two together, or a negative
// Linger, fail Build.
func TestSocketLingerAndResetOnClose(t *testing.T) {
	if c := mustBuildConfig(t, New(ScyllaV4, "h").WithSocket(Socket{})).settings; c.Linger.Set {
		t.Errorf("zero Socket set linger %v", c.Linger)
	}
	if c := mustBuildConfig(t, New(ScyllaV4, "h").WithSocket(Socket{Linger: 3 * time.Second})).settings; c.Linger != cql.Some(3*time.Second) {
		t.Errorf("Linger 3s = %v", c.Linger)
	}
	if c := mustBuildConfig(t, New(ScyllaV4, "h").WithSocket(Socket{ResetOnClose: true})).settings; c.Linger != cql.Some(time.Duration(0)) {
		t.Errorf("ResetOnClose = %v, want a set zero linger", c.Linger)
	}
	_, err := New(ScyllaV4, "h").WithSocket(Socket{Linger: time.Second, ResetOnClose: true}).Build()
	wantField(t, "both", err, "WithSocket", "set one")
	_, err = New(ScyllaV4, "h").WithSocket(Socket{Linger: -time.Second}).Build()
	wantField(t, "negative", err, "WithSocket", "Socket.Linger")
}

// TestClientRouteHostnameIsBare checks that Build rejects a ClientRoute
// Hostname with a port, a scheme, whitespace or a comma.
func TestClientRouteHostnameIsBare(t *testing.T) {
	for _, host := range []string{"lb:9042", "https://lb.example.com", "lb .example.com", "a,b", "[fd00::1]:9042"} {
		_, err := New(ScyllaV4, "h").WithClientRoutes(ClientRoute{ConnectionID: "c", Hostname: host}).Build()
		wantField(t, host, err, "WithClientRoutes", "the port comes from the route")
	}
	for _, host := range []string{"lb.example.com", "10.0.0.1", "fd00::1", "[fd00::1]"} {
		mustBuildConfig(t, New(ScyllaV4, "h").WithClientRoutes(ClientRoute{ConnectionID: "c", Hostname: host}))
	}
}

// TestConnectRetryProbedAtBuild checks that Build asks a connect-retry
// policy for its first delay once, rejects a negative one, and keeps the
// answer for Connect's first retry.
func TestConnectRetryProbedAtBuild(t *testing.T) {
	_, err := New(ScyllaV4, "h").WithConnectRetry(endpoint.Backoff{Min: -time.Second}).Build()
	wantField(t, "negative Min", err, "WithConnectRetry", "must not be negative")
	calls := 0
	c := mustBuildConfig(t, New(ScyllaV4, "h").WithConnectRetry(endpoint.ReconnectFunc(func(r endpoint.Reconnect) (time.Duration, bool) {
		attempt := r.Attempt
		calls++
		return time.Duration(attempt) * time.Second, true
	}))).settings
	if calls != 1 || c.ConnectRetryFirst != (implSettings.ReconnectProbe{Delay: time.Second, Again: true, Set: true}) {
		t.Errorf("after Build: %d calls, first %+v; want one call and 1s", calls, c.ConnectRetryFirst)
	}
}

// TestSocketKeepaliveValue checks that a positive Keepalive is chosen, zero
// is the best-effort default, and a negative one fails Build.
func TestSocketKeepaliveValue(t *testing.T) {
	if c := mustBuildConfig(t, New(ScyllaV4, "h").WithSocket(Socket{Keepalive: 5 * time.Second})).settings; c.SocketKeepalive != 5*time.Second || c.ChosenSocketOptions != implSettings.SocketKeepalive {
		t.Errorf("Keepalive 5s = %v, chosen %v", c.SocketKeepalive, c.ChosenSocketOptions)
	}
	if c := mustBuildConfig(t, New(ScyllaV4, "h").WithSocket(Socket{})).settings; c.SocketKeepalive != 0 || c.ChosenSocketOptions != 0 {
		t.Errorf("zero Socket = %v, chosen %v, want off and none chosen", c.SocketKeepalive, c.ChosenSocketOptions)
	}
	_, err := New(ScyllaV4, "h").WithSocket(Socket{Keepalive: -time.Second}).Build()
	wantField(t, "negative", err, "WithSocket", "Socket.Keepalive")
}

// TestDefaultsRetryPolicyValidation checks that Build rejects a retry.Backoff
// with a negative delay in the defaults, also behind a pointer or nested, and
// accepts a zero one and a nil pointer.
func TestDefaultsRetryPolicyValidation(t *testing.T) {
	for name, p := range map[string]retry.Policy{
		"Min":     retry.Backoff{Min: -time.Second},
		"Max":     &retry.Backoff{Max: -time.Second},
		"nested":  retry.Backoff{Policy: retry.Backoff{Min: -1}},
		"pointer": &retry.Backoff{Min: -1},
	} {
		_, err := New(ScyllaV4, "h").WithDefaults(execopt.Options{RetryPolicy: p}).Build()
		wantField(t, name, err, "WithDefaults.RetryPolicy", "negative")
	}
	var nilBackoff *retry.Backoff
	for name, p := range map[string]retry.Policy{
		"zero": retry.Backoff{}, "nil pointer": nilBackoff, "nested nil pointer": retry.Backoff{Policy: nilBackoff},
	} {
		if _, err := New(ScyllaV4, "h").WithDefaults(execopt.Options{RetryPolicy: p}).Build(); err != nil {
			t.Errorf("%s: Build = %v, want nil", name, err)
		}
	}
}
