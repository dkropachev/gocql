// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package auth

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"

	"github.com/scylladb/gocql/v2/cql"
)

type passwordAuth struct {
	username, password string
	allowed            []string
}

// Password authenticates with a username and password, as
// PasswordAuthenticator, ScyllaTransitionalAuthenticator and
// ScyllaSaslauthdAuthenticator expect. When allowed names authenticator
// classes, such as PasswordAuthenticator, a connection whose
// server asks for any other class fails before the credentials are sent, so
// they reach only servers that are expected to check them; no allowed class
// sends them to any server that asks, as v1's PasswordAuthenticator did with
// no AllowedAuthenticators. Classes are compared exactly. An empty
// username, or credentials that contain NUL, cannot be sent, and an empty or
// blank allowed class, such as an unset environment variable, matches no
// server: config.ConfigBuilder.Build rejects them through Validate, a
// cql.Validator method. When allowed
// is not empty, a server that names a class outside it fails the connection
// with an error wrapping ErrNotAllowed.
//
// A connection that config.TLS.Fallback let fall back to plaintext
// (StartInfo.Downgraded) also fails with an error wrapping ErrNotAllowed,
// before the credentials are sent: they would travel in cleartext to a node
// the session expected to reach through TLS.
func Password(username, password string, allowed ...string) Provider {
	return passwordAuth{username: username, password: password, allowed: slices.Clone(allowed)}
}

// String names the username and leaves the password out, so that printing a
// configuration does not print the password.
func (p passwordAuth) String() string {
	return "auth.Password(" + strconv.Quote(p.username) + ", <redacted>)"
}

// GoString is String, for %#v.
func (p passwordAuth) GoString() string { return p.String() }

// LogValue is String, for log/slog.
func (p passwordAuth) LogValue() slog.Value { return slog.StringValue(p.String()) }

// Validate rejects an empty username, a username or password that contains
// NUL, which the PLAIN response cannot carry, and an empty or blank allowed
// class, which no server names, with a cql.ValidationError for "WithAuth".
func (p passwordAuth) Validate() error {
	if err := validAllowed(p.allowed, "auth.Password"); err != nil {
		return err
	}
	return validPlain(p.username, p.password, "auth.Password")
}

// Start sends the credentials, unless the server's authenticator class is
// not allowed or the connection fell back from TLS to plaintext.
func (p passwordAuth) Start(ctx context.Context, info StartInfo) (Exchange, cql.Nullable[[]byte], error) {
	return startPlain(ctx, info, p.allowed, "auth.Password", p.username, p.password)
}

type passwordFuncAuth struct {
	credentials func(ctx context.Context) (user, password string, err error)
	allowed     []string
}

// PasswordFunc authenticates as Password does, with the username and
// password get returns, so that credentials can rotate while the session
// runs. The driver calls get once for every connection it authenticates,
// after the server has named an authenticator class that allowed lets
// through, with the connection's setup context, from many goroutines at
// once: it must be safe for concurrent use and honour ctx. Connections
// already open keep the credentials they authenticated with. An error from
// get fails the connection, wrapped; an empty username, or credentials that
// contain NUL, fail it with a cql.ValidationError, which also ends
// config.ConfigBuilder.WithConnectRetry's retries. allowed, and a connection
// that fell back from TLS to plaintext, work as for Password, and get is not
// called for a connection they refuse. Build rejects a nil get, and an empty or blank allowed class.
//
// A session opens about one connection per shard of every node at once, at
// Connect and whenever many connections reconnect, so get should not fetch
// from a secret store on every call. Serve cached credentials and refresh
// them when they expire:
//
//	var (
//		mu         sync.Mutex
//		user, pass string
//		expires    time.Time
//	)
//	get := func(ctx context.Context) (string, string, error) {
//		mu.Lock()
//		defer mu.Unlock()
//		if time.Now().Before(expires) {
//			return user, pass, nil
//		}
//		u, p, ttl, err := fetchFromVault(ctx)
//		if err != nil {
//			return "", "", err
//		}
//		user, pass, expires = u, p, time.Now().Add(ttl)
//		return user, pass, nil
//	}
//	provider := auth.PasswordFunc(get, auth.PasswordAuthenticator)
func PasswordFunc(get func(ctx context.Context) (user, password string, err error), allowed ...string) Provider {
	return passwordFuncAuth{credentials: get, allowed: slices.Clone(allowed)}
}

// String names the provider without calling its function.
func (p passwordFuncAuth) String() string { return "auth.PasswordFunc(<func>)" }

// GoString is String, for %#v.
func (p passwordFuncAuth) GoString() string { return p.String() }

// LogValue is String, for log/slog.
func (p passwordFuncAuth) LogValue() slog.Value { return slog.StringValue(p.String()) }

// Validate rejects a nil function, and an empty or blank allowed class,
// which no server names, with a cql.ValidationError for "WithAuth".
func (p passwordFuncAuth) Validate() error {
	if p.credentials == nil {
		return &cql.ValidationError{Field: "WithAuth", Err: errors.New("auth.PasswordFunc has a nil function")}
	}
	return validAllowed(p.allowed, "auth.PasswordFunc")
}

// Start fetches the credentials and sends them, unless the server's
// authenticator class is not allowed or the connection fell back from TLS to
// plaintext.
func (p passwordFuncAuth) Start(ctx context.Context, info StartInfo) (Exchange, cql.Nullable[[]byte], error) {
	if err := ctx.Err(); err != nil {
		return nil, cql.Nullable[[]byte]{}, err
	}
	if err := checkAllowed(info, p.allowed, "auth.PasswordFunc"); err != nil {
		return nil, cql.Nullable[[]byte]{}, err
	}
	if err := p.Validate(); err != nil {
		return nil, cql.Nullable[[]byte]{}, err
	}
	username, password, err := p.credentials(ctx)
	if err != nil {
		return nil, cql.Nullable[[]byte]{}, fmt.Errorf("gocql: auth.PasswordFunc: %w", err)
	}
	return startPlain(ctx, info, nil, "auth.PasswordFunc", username, password)
}

// checkAllowed fails with an error wrapping ErrNotAllowed when the
// connection fell back from TLS to plaintext, or when allowed names classes
// and the server's authenticator is not one of them.
func checkAllowed(info StartInfo, allowed []string, provider string) error {
	if info.Downgraded {
		return fmt.Errorf("%w: %s does not send credentials on a connection that fell back from TLS to plaintext (config.TLS.Fallback)", ErrNotAllowed, provider)
	}
	if len(allowed) > 0 && !slices.Contains(allowed, info.Authenticator) {
		return fmt.Errorf("%w: the server's authenticator %q is not one %s allows, %q", ErrNotAllowed, info.Authenticator, provider, allowed)
	}
	return nil
}

// validAllowed rejects an empty or blank allowed class: no server names
// one, so every connection would fail with ErrNotAllowed. It is most often an
// unset environment variable passed as the class.
func validAllowed(allowed []string, provider string) error {
	for _, class := range allowed {
		if strings.TrimSpace(class) == "" {
			return &cql.ValidationError{Field: "WithAuth", Err: fmt.Errorf("%s allows the authenticator class %q, which no server names, so every connection would fail; pass no class to allow any, or the class name, such as auth.PasswordAuthenticator", provider, class)}
		}
	}
	return nil
}

// validPlain rejects credentials the PLAIN response cannot carry, and an
// empty username, which no server accepts and which
// ScyllaTransitionalAuthenticator would let in as anonymous.
func validPlain(username, password, provider string) error {
	if username == "" {
		return &cql.ValidationError{Field: "WithAuth", Err: errors.New(provider + " has an empty username")}
	}
	if strings.ContainsRune(username, 0) || strings.ContainsRune(password, 0) {
		return &cql.ValidationError{Field: "WithAuth", Err: errors.New(provider + " credentials contain NUL")}
	}
	return nil
}

// startPlain checks the authenticator class and the credentials, and starts
// a PLAIN exchange whose initial response carries them.
func startPlain(ctx context.Context, info StartInfo, allowed []string, provider, username, password string) (Exchange, cql.Nullable[[]byte], error) {
	if err := ctx.Err(); err != nil {
		return nil, cql.Nullable[[]byte]{}, err
	}
	if err := checkAllowed(info, allowed, provider); err != nil {
		return nil, cql.Nullable[[]byte]{}, err
	}
	if err := validPlain(username, password, provider); err != nil {
		return nil, cql.Nullable[[]byte]{}, err
	}
	response := make([]byte, len(username)+len(password)+2)
	copy(response[1:], username)
	copy(response[len(username)+2:], password)
	return &passwordExchange{}, cql.Nullable[[]byte]{Value: response, Valid: true}, nil
}

type passwordExchange struct{}

func (*passwordExchange) Challenge(ctx context.Context, _ cql.Nullable[[]byte]) (cql.Nullable[[]byte], error) {
	if err := ctx.Err(); err != nil {
		return cql.Nullable[[]byte]{}, err
	}
	return cql.Nullable[[]byte]{}, errors.New("gocql: password authenticator received an unexpected challenge")
}

func (*passwordExchange) Success(ctx context.Context, _ cql.Nullable[[]byte]) error {
	return ctx.Err()
}

func (*passwordExchange) Close() {}
