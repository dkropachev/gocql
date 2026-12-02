// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package transport

import (
	"crypto/tls"
	"net"
	"testing"

	"github.com/scylladb/gocql/v2/auth"
	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/endpoint"
	implEndpoint "github.com/scylladb/gocql/v2/internal/endpoint"
)

// TestAuthStartInfo checks what a connection tells its auth.Provider: the
// start info its dialer recorded, or, from a dialer that records none, the
// host and the TLS state of the connection itself.
func TestAuthStartInfo(t *testing.T) {
	host := new(implEndpoint.HostInfo)
	implEndpoint.HostInfoData(host).InternalHostId = cql.UUID{15: 7}
	recorded := &auth.StartInfo{Target: endpoint.DialTarget{Kind: endpoint.PortTLS}, Downgraded: true}
	if got := (&Conn{authStart: recorded, InternalHost: host}).authStartInfo(); got.Target.Kind != endpoint.PortTLS || !got.Downgraded {
		t.Fatalf("recorded start info = %+v, want the dialer's", got)
	}
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	plain := &Conn{InternalHost: host, InternalR: &InternalConnReader{InternalConn: client}}
	if got := plain.authStartInfo(); got.Target.Host.HostID != (cql.UUID{15: 7}) || got.TLS != nil || got.Downgraded {
		t.Fatalf("legacy plaintext start info = %+v, want the host only", got)
	}
	secure := &Conn{InternalHost: host, InternalR: &InternalConnReader{InternalConn: tls.Client(client, &tls.Config{InsecureSkipVerify: true})}}
	if got := secure.authStartInfo(); got.TLS == nil {
		t.Fatalf("legacy TLS start info = %+v, want the TLS state", got)
	}
}
