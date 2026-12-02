// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package auth

import (
	"context"
	"crypto/tls"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/endpoint"
)

// Authenticator classes that servers name when they ask a connection to
// authenticate: StartInfo.Authenticator, and the classes Password may
// allow.
const (
	// PasswordAuthenticator is Cassandra's and ScyllaDB's password
	// authenticator.
	PasswordAuthenticator = "org.apache.cassandra.auth.PasswordAuthenticator"
	// ScyllaTransitionalAuthenticator is ScyllaDB's authenticator for
	// turning authentication on in a running cluster: it checks the
	// credentials a connection sends, and lets in one without valid ones.
	ScyllaTransitionalAuthenticator = "com.scylladb.auth.TransitionalAuthenticator"
	// ScyllaSaslauthdAuthenticator is ScyllaDB's authenticator that checks
	// passwords through saslauthd, such as against LDAP.
	ScyllaSaslauthdAuthenticator = "com.scylladb.auth.SaslauthdAuthenticator"
)

// Provider authenticates connections, starting an Exchange for each.
// Connections open concurrently, so Start must be safe for concurrent use.
//
// A Provider that can tell its settings are wrong before any connection may
// implement cql.Validator, which config.ConfigBuilder.Build calls once; an
// error that is not a cql.ValidationError already is reported as one whose
// Field is "WithAuth".
type Provider interface {
	// Start begins the exchange for the connection info describes, and
	// returns the exchange and the initial response, null when there is
	// none.
	//
	// An error fails the connection. One that cqlerr.KindOf classifies as
	// cqlerr.KindUnauthorized, such as one that wraps ErrNotAllowed, also
	// ends config.ConfigBuilder.WithConnectRetry's retries at once, since
	// trying again cannot help, as does one it classifies as
	// cqlerr.KindInvalid, cqlerr.KindProtocol, cqlerr.KindClosed or
	// cqlerr.KindCanceled. A credential fetch that fails on its own deadline
	// with context.DeadlineExceeded is KindCanceled, so it ends the retries
	// too. Any other error is retried as a connection failure.
	Start(ctx context.Context, info StartInfo) (Exchange, cql.Nullable[[]byte], error)
}

// StartInfo describes the connection a Provider authenticates. The driver
// fills it for each connection; fields may be added to it.
//
// Its zero value names no authenticator class and no target, on a plaintext
// connection that did not fall back from TLS.
type StartInfo struct {
	// Target is the connection's dial target, as the session's dialer
	// received it: the host, the endpoint dialed, whose host is the DNS
	// name the address translator returned, such as a Kerberos provider
	// builds its service principal from, the port kind and the shard.
	Target endpoint.DialTarget
	// Authenticator is the authenticator class the server named, such as
	// PasswordAuthenticator.
	Authenticator string
	// TLS is the connection's TLS state after its handshake, or nil on a
	// plaintext connection. It is the driver's copy: do not change it.
	TLS *tls.ConnectionState
	// Downgraded is set when the session has TLS configured with
	// config.TLS.Fallback and this connection fell back to plaintext
	// because the node did not answer TLS, so TLS is nil. Credentials sent
	// on it travel in cleartext; Password and PasswordFunc refuse it.
	Downgraded bool
}

// ErrNotAllowed is wrapped by the error Password and PasswordFunc return when
// the server asks for an authenticator class they do not allow, or when the
// connection fell back from TLS to plaintext (StartInfo.Downgraded), so the
// credentials are not sent. cqlerr.KindOf classifies it as
// cqlerr.KindUnauthorized, so it ends config.ConfigBuilder.WithConnectRetry's
// retries. A Provider of its own may wrap it for the same effect.
var ErrNotAllowed error = notAllowedError{}

type notAllowedError struct{}

func (notAllowedError) Error() string { return "gocql: authenticator not allowed" }

// Kind returns cqlerr.KindUnauthorized.
func (notAllowedError) Kind() cqlerr.Kind { return cqlerr.KindUnauthorized }

// ErrNoProvider is wrapped by the error a connection fails with when the
// server asks it to authenticate and the session has no Provider, set with
// config.ConfigBuilder.WithAuth. cqlerr.KindOf classifies it as
// cqlerr.KindUnauthorized, so it ends config.ConfigBuilder.WithConnectRetry's
// retries at once.
var ErrNoProvider error = noProviderError{}

type noProviderError struct{}

func (noProviderError) Error() string {
	return "gocql: server requires authentication; set config.ConfigBuilder.WithAuth"
}

// Kind returns cqlerr.KindUnauthorized.
func (noProviderError) Kind() cqlerr.Kind { return cqlerr.KindUnauthorized }

// Exchange is one connection's authentication. The driver calls it from one
// goroutine at a time, in the order of the server's messages.
//
// Bytes cross it borrowed, both ways. A server message passed to Challenge
// or Success is valid only until the method returns: copy it to keep it. A
// response returned by Provider.Start or Challenge is sent before the driver
// calls the exchange again, and the driver neither changes it nor keeps it
// after that: an exchange may reuse one buffer for its responses, but must
// not change a response before its next method call.
type Exchange interface {
	// Challenge answers one server challenge, which may be null, and returns
	// the response to send.
	Challenge(ctx context.Context, challenge cql.Nullable[[]byte]) (cql.Nullable[[]byte], error)
	// Success receives the server's final message, which may be null. An
	// error fails the connection.
	Success(ctx context.Context, message cql.Nullable[[]byte]) error
	// Close releases the exchange. The driver calls it once, however the
	// exchange ended.
	Close()
}
