// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package auth

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"testing"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
)

// TestPasswordIsNotPrinted prints a Password provider every way a
// configuration might be printed or logged, alone and inside a struct.
func TestPasswordIsNotPrinted(t *testing.T) {
	const secret = "s3cr3t-P@ssw0rd-1188"
	p := Password("cassandra", secret)
	holder := struct{ Auth Provider }{p}
	var out bytes.Buffer
	for _, format := range []string{"%v", "%+v", "%#v", "%s", "%q"} {
		fmt.Fprintf(&out, format+"\n", p)
		fmt.Fprintf(&out, format+"\n", holder)
	}
	for _, h := range []slog.Handler{slog.NewTextHandler(&out, nil), slog.NewJSONHandler(&out, nil)} {
		slog.New(h).Info("config", "auth", p, "holder", holder)
	}
	if strings.Contains(out.String(), secret) {
		t.Fatalf("the password was printed:\n%s", out.String())
	}
	if !strings.Contains(out.String(), "cassandra") {
		t.Fatalf("the username was not printed:\n%s", out.String())
	}
}

// TestPasswordExchange runs a whole PasswordAuthenticator exchange: the
// initial response carries the credentials, a challenge fails, Success
// accepts the server's final message, and Close releases the exchange.
func TestPasswordExchange(t *testing.T) {
	ctx := context.Background()
	exchange, response, err := Password("user", "pass").Start(ctx, StartInfo{Authenticator: PasswordAuthenticator})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if want := []byte("\x00user\x00pass"); !response.Valid || !bytes.Equal(response.Value, want) {
		t.Fatalf("initial response = %q (valid %v), want %q", response.Value, response.Valid, want)
	}
	if got, err := exchange.Challenge(ctx, cql.Nullable[[]byte]{}); err == nil || got.Valid {
		t.Fatalf("Challenge = %v, %v; want an unexpected-challenge error", got, err)
	}
	if err := exchange.Success(ctx, cql.Nullable[[]byte]{}); err != nil {
		t.Fatalf("Success: %v", err)
	}
	exchange.Close()

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := exchange.Success(cancelled, cql.Nullable[[]byte]{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Success after cancel = %v, want context.Canceled", err)
	}
	if _, _, err := Password("us\x00er", "pass").Start(ctx, StartInfo{Authenticator: ""}); err == nil {
		t.Fatal("Start accepted credentials containing NUL")
	}
	validator, ok := Password("user", "pa\x00ss").(cql.Validator)
	if !ok {
		t.Fatal("Password has no Validate method")
	}
	if v, ok := errors.AsType[*cql.ValidationError](validator.Validate()); !ok || v.Field != "WithAuth" {
		t.Fatalf("Validate = %v, want a WithAuth ValidationError", validator.Validate())
	}
	if err := Password("user", "pass").(cql.Validator).Validate(); err != nil {
		t.Fatalf("Validate of valid credentials = %v", err)
	}
}

// TestPasswordAllowedAuthenticators sends the credentials only to an allowed
// authenticator class, and to any class when none is allowed.
func TestPasswordAllowedAuthenticators(t *testing.T) {
	ctx := context.Background()
	const allowed = PasswordAuthenticator
	classes := []string{allowed, ScyllaTransitionalAuthenticator}
	p := Password("user", "pass", classes...)
	classes[0] = "changed"
	if _, response, err := p.Start(ctx, StartInfo{Authenticator: allowed}); err != nil || !response.Valid {
		t.Fatalf("Start with an allowed class = %v, %v", response, err)
	}
	for _, class := range []string{"com.example.Other", "", "org.apache.cassandra.auth.passwordauthenticator"} {
		if exchange, response, err := p.Start(ctx, StartInfo{Authenticator: class}); err == nil || exchange != nil || response.Valid {
			t.Fatalf("Start with %q = %v, %v, %v; want an error and no credentials", class, exchange, response, err)
		} else if !strings.Contains(err.Error(), strconv.Quote(class)) {
			t.Fatalf("error %q does not name %q", err, class)
		}
	}
	if _, _, err := Password("user", "pass").Start(ctx, StartInfo{Authenticator: "com.example.Other"}); err != nil {
		t.Fatalf("Start without allowed classes = %v, want any class accepted", err)
	}
}

// TestNotAllowedEndsConnectRetry checks that an authenticator class the
// allowlist rejects fails with an error wrapping ErrNotAllowed, classified
// KindUnauthorized, also inside a ConnectError, so WithConnectRetry stops.
func TestNotAllowedEndsConnectRetry(t *testing.T) {
	ctx := context.Background()
	for name, p := range map[string]Provider{
		"Password":     Password("user", "pass", PasswordAuthenticator),
		"PasswordFunc": PasswordFunc(func(context.Context) (string, string, error) { return "user", "pass", nil }, PasswordAuthenticator),
	} {
		_, _, err := p.Start(ctx, StartInfo{Authenticator: "com.example.Other"})
		if !errors.Is(err, ErrNotAllowed) {
			t.Fatalf("%s: Start = %v, want an error wrapping ErrNotAllowed", name, err)
		}
		if k := cqlerr.KindOf(err); k != cqlerr.KindUnauthorized {
			t.Fatalf("%s: KindOf = %v, want KindUnauthorized", name, k)
		}
		connect := &cqlerr.ConnectError{Stage: "control", Hosts: []cqlerr.HostFailure{{Address: "h:9042", Err: err}}}
		if k := cqlerr.KindOf(connect); k != cqlerr.KindUnauthorized {
			t.Fatalf("%s: KindOf(ConnectError) = %v, want KindUnauthorized", name, k)
		}
	}
}

// TestNoProviderEndsConnectRetry checks that ErrNoProvider names WithAuth
// and is classified KindUnauthorized, also inside a ConnectError, so
// WithConnectRetry stops.
func TestNoProviderEndsConnectRetry(t *testing.T) {
	if msg := ErrNoProvider.Error(); !strings.Contains(msg, "WithAuth") {
		t.Fatalf("ErrNoProvider = %q, want it to name WithAuth", msg)
	}
	if k := cqlerr.KindOf(ErrNoProvider); k != cqlerr.KindUnauthorized {
		t.Fatalf("KindOf = %v, want KindUnauthorized", k)
	}
	connect := &cqlerr.ConnectError{Stage: "control", Hosts: []cqlerr.HostFailure{{Address: "h:9042", Err: fmt.Errorf("x: %w", ErrNoProvider)}}}
	if k := cqlerr.KindOf(connect); k != cqlerr.KindUnauthorized {
		t.Fatalf("KindOf(ConnectError) = %v, want KindUnauthorized", k)
	}
}

// TestPasswordEmptyUsername checks that an empty username fails Password's
// Validate and Start, and PasswordFunc's Start, with a WithAuth
// cql.ValidationError that ends connect retries, so unset credentials never
// reach a server that would let them in as anonymous.
func TestPasswordEmptyUsername(t *testing.T) {
	ctx := context.Background()
	if v, ok := errors.AsType[*cql.ValidationError](Password("", "pass").(cql.Validator).Validate()); !ok || v.Field != "WithAuth" {
		t.Fatalf("Validate of an empty username = %v, want a WithAuth ValidationError", v)
	}
	for name, p := range map[string]Provider{
		"Password":     Password("", ""),
		"PasswordFunc": PasswordFunc(func(context.Context) (string, string, error) { return "", "pass", nil }),
	} {
		_, response, err := p.Start(ctx, StartInfo{Authenticator: ScyllaTransitionalAuthenticator})
		if v, ok := errors.AsType[*cql.ValidationError](err); !ok || v.Field != "WithAuth" || response.Valid {
			t.Fatalf("%s: Start = %q, %v; want a WithAuth ValidationError", name, response.Value, err)
		}
		if k := cqlerr.KindOf(err); k != cqlerr.KindInvalid {
			t.Fatalf("%s: KindOf = %v, want KindInvalid", name, k)
		}
	}
	if err := PasswordFunc(func(context.Context) (string, string, error) { return "", "", nil }).(cql.Validator).Validate(); err != nil {
		t.Fatalf("PasswordFunc.Validate = %v, want nil: the username is known only per connection", err)
	}
}

// TestPasswordFunc asks for the credentials once per Start, sends them as
// Password does, and reports their errors.
func TestPasswordFunc(t *testing.T) {
	ctx := context.Background()
	calls := 0
	p := PasswordFunc(func(context.Context) (string, string, error) {
		calls++
		return "user", "pass" + strconv.Itoa(calls), nil
	})
	for i, want := range []string{"\x00user\x00pass1", "\x00user\x00pass2"} {
		_, response, err := p.Start(ctx, StartInfo{Authenticator: PasswordAuthenticator})
		if err != nil || !response.Valid || string(response.Value) != want {
			t.Fatalf("Start %d = %q, %v; want %q", i, response.Value, err, want)
		}
	}
	if s := fmt.Sprintf("%v %#v", p, p); strings.Contains(s, "pass") {
		t.Fatalf("PasswordFunc printed its credentials: %s", s)
	}
	// Not allowed: the function is not asked.
	if _, _, err := PasswordFunc(func(context.Context) (string, string, error) {
		t.Fatal("asked for credentials for a class not allowed")
		return "", "", nil
	}, PasswordAuthenticator).Start(ctx, StartInfo{Authenticator: "other"}); !errors.Is(err, ErrNotAllowed) {
		t.Fatalf("Start = %v, want ErrNotAllowed", err)
	}
	cause := errors.New("vault down")
	if _, _, err := PasswordFunc(func(context.Context) (string, string, error) { return "", "", cause }).Start(ctx, StartInfo{Authenticator: ""}); !errors.Is(err, cause) {
		t.Fatalf("Start = %v, want the function's error", err)
	}
	if _, _, err := PasswordFunc(func(context.Context) (string, string, error) { return "u\x00", "p", nil }).Start(ctx, StartInfo{Authenticator: ""}); err == nil {
		t.Fatal("Start accepted credentials containing NUL")
	}
	if v, ok := PasswordFunc(nil).(cql.Validator); !ok || v.Validate() == nil {
		t.Fatal("PasswordFunc(nil) passed validation")
	}
	if _, _, err := PasswordFunc(nil).Start(ctx, StartInfo{Authenticator: ""}); err == nil {
		t.Fatal("PasswordFunc(nil).Start succeeded")
	}
	if err := p.(cql.Validator).Validate(); err != nil {
		t.Fatalf("Validate = %v", err)
	}
}

func TestPasswordFuncPrinting(t *testing.T) {
	called := false
	p := PasswordFunc(func(context.Context) (string, string, error) {
		called = true
		return "cassandra", "secret", nil
	})
	want := "auth.PasswordFunc(<func>)"
	if got := fmt.Sprint(p); got != want {
		t.Fatalf("String: got %q, want %q", got, want)
	}
	if got := fmt.Sprintf("%#v", p); got != want {
		t.Fatalf("GoString: got %q, want %q", got, want)
	}
	var out bytes.Buffer
	slog.New(slog.NewTextHandler(&out, nil)).Info("auth", "provider", p)
	if !strings.Contains(out.String(), want) {
		t.Fatalf("LogValue was not used:\n%s", out.String())
	}
	if called {
		t.Fatal("printing called the credentials function")
	}
}

// TestPasswordRejectsBlankAllowedClass checks that Password and PasswordFunc
// reject an empty or blank allowed class, such as an unset environment
// variable, which no server names, in Validate with Field "WithAuth".
func TestPasswordRejectsBlankAllowedClass(t *testing.T) {
	get := func(context.Context) (string, string, error) { return "user", "pass", nil }
	for name, p := range map[string]Provider{
		"Password empty":     Password("user", "pass", ""),
		"Password blank":     Password("user", "pass", PasswordAuthenticator, "  "),
		"PasswordFunc empty": PasswordFunc(get, ""),
		"PasswordFunc blank": PasswordFunc(get, "\t"),
	} {
		err := p.(cql.Validator).Validate()
		if v, ok := errors.AsType[*cql.ValidationError](err); !ok || v.Field != "WithAuth" || !strings.Contains(err.Error(), "no server names") {
			t.Errorf("%s: Validate = %v, want a WithAuth ValidationError naming the blank class", name, err)
		}
	}
	for name, p := range map[string]Provider{
		"Password none":      Password("user", "pass"),
		"Password class":     Password("user", "pass", PasswordAuthenticator),
		"PasswordFunc class": PasswordFunc(get, ScyllaTransitionalAuthenticator),
	} {
		if err := p.(cql.Validator).Validate(); err != nil {
			t.Errorf("%s: Validate = %v, want nil", name, err)
		}
	}
}

// TestPasswordRefusesDowngraded checks that neither Password nor
// PasswordFunc sends credentials on a connection that fell back from TLS to
// plaintext, that PasswordFunc does not even fetch them, and that the
// refusal ends WithConnectRetry's retries.
func TestPasswordRefusesDowngraded(t *testing.T) {
	ctx := context.Background()
	info := StartInfo{Authenticator: PasswordAuthenticator, Downgraded: true}
	exchange, response, err := Password("user", "pass").Start(ctx, info)
	if !errors.Is(err, ErrNotAllowed) || exchange != nil || response.Valid {
		t.Fatalf("Password.Start = %v, %v; want ErrNotAllowed and no response", err, response)
	}
	if cqlerr.KindOf(fmt.Errorf("wrapped: %w", err)) != cqlerr.KindUnauthorized {
		t.Fatal("the refusal is not KindUnauthorized, so WithConnectRetry would retry it")
	}
	if _, _, err := PasswordFunc(func(context.Context) (string, string, error) {
		t.Fatal("asked for credentials for a downgraded connection")
		return "", "", nil
	}).Start(ctx, info); !errors.Is(err, ErrNotAllowed) {
		t.Fatalf("PasswordFunc.Start = %v, want ErrNotAllowed", err)
	}
	info.Downgraded = false
	if _, response, err := Password("user", "pass").Start(ctx, info); err != nil || !response.Valid {
		t.Fatalf("Password.Start on a connection that did not fall back = %v, want the credentials", err)
	}
}
