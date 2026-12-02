// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package transport

import (
	"context"
	"crypto/tls"
	"sync"

	"github.com/scylladb/gocql/v2/auth"
	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/cqltype"
	implEndpoint "github.com/scylladb/gocql/v2/internal/endpoint"
)

// The bridge only adapts the handshake's state machine; no value marshaler is
// involved. One bridge is created for each connection and closed on every exit.
type v2Authenticator struct {
	ctx      context.Context
	provider auth.Provider
	exchange auth.Exchange
	info     auth.StartInfo
	once     sync.Once
	started  bool
}

// InternalNewV2Authenticator bridges provider for one connection; info is
// what Start receives, with Authenticator set from the server's request.
func InternalNewV2Authenticator(ctx context.Context, info auth.StartInfo, provider auth.Provider) *v2Authenticator {
	return &v2Authenticator{ctx: ctx, info: info, provider: provider}
}

// authStartInfo is what the connection's provider learns of it: the dial
// target and TLS state the dialer recorded, or, from a legacy dialer, the
// host and the TLS state of the connection itself.
func (c *Conn) authStartInfo() auth.StartInfo {
	if c.authStart != nil {
		return *c.authStart
	}
	var info auth.StartInfo
	info.Target.Host, _ = implEndpoint.SnapshotHost(c.InternalHost)
	if r, ok := c.InternalR.(*InternalConnReader); ok {
		if t, ok := r.InternalConn.(*tls.Conn); ok {
			state := t.ConnectionState()
			info.TLS = &state
		}
	}
	return info
}
func (a *v2Authenticator) Challenge(req []byte) ([]byte, Authenticator, error) {
	if err := a.ctx.Err(); err != nil {
		return nil, nil, err
	}
	var response cql.Nullable[[]byte]
	var err error
	if !a.started {
		a.started = true
		info := a.info
		info.Authenticator = string(req)
		a.exchange, response, err = a.provider.Start(a.ctx, info)
		if err == nil && a.exchange == nil {
			err = cqltype.TypeValidation("authentication", "provider returned a nil exchange")
		}
	} else {
		response, err = a.exchange.Challenge(a.ctx, nullableAuthBytes(req))
	}
	if err != nil {
		return nil, nil, err
	}
	if !response.Valid {
		return nil, a, nil
	}
	if response.Value == nil {
		return []byte{}, a, nil
	}
	return response.Value, a, nil
}
func (a *v2Authenticator) Success(data []byte) error {
	if err := a.ctx.Err(); err != nil {
		return err
	}
	if a.exchange == nil {
		return cqltype.TypeValidation("authentication", "success before exchange")
	}
	return a.exchange.Success(a.ctx, nullableAuthBytes(data))
}
func (a *v2Authenticator) Close() {
	a.once.Do(func() {
		if a.exchange != nil {
			a.exchange.Close()
		}
	})
}
func nullableAuthBytes(data []byte) cql.Nullable[[]byte] {
	if data == nil {
		return cql.Nullable[[]byte]{}
	}
	return cql.Nullable[[]byte]{Value: data, Valid: true}
}
