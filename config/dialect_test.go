// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package config

import (
	"errors"
	"flag"
	"strings"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	implSettings "github.com/scylladb/gocql/v2/internal/settings"
)

// Each dialect fixes the protocol version and the server the session expects.
func TestDialect(t *testing.T) {
	for d, want := range map[Dialect]struct {
		protocol int
		server   implSettings.Server
	}{
		ScyllaV4:    {4, implSettings.ServerScylla},
		CassandraV4: {4, implSettings.ServerCassandra},
		CassandraV5: {5, implSettings.ServerCassandra},
	} {
		t.Run(d.String(), func(t *testing.T) {
			c := mustBuildConfig(t, New(d, "127.0.0.1"))
			if s := c.settings; s.Protocol != want.protocol || s.Server != want.server {
				t.Fatalf("protocol %d server %v, want %d %v", s.Protocol, s.Server, want.protocol, want.server)
			}
			if got := c.Dialect(); got != d {
				t.Fatalf("Config.Dialect() = %v, want %v", got, d)
			}
		})
	}
	if got := (Config{}).Dialect(); got != 0 {
		t.Errorf("the zero Config's Dialect() = %v, want the zero Dialect", got)
	}
	for _, d := range []Dialect{0, 9} {
		if _, err := New(d, "127.0.0.1").Build(); err == nil {
			t.Errorf("%v: Build accepted it", d)
		} else if _, ok := errors.AsType[*cql.ValidationError](err); !ok {
			t.Errorf("%v: Build = %v, want a cql.ValidationError", d, err)
		}
	}
	// Snappy compresses frames, which protocol 5 does not have: the dialect
	// reveals the conflict, so Build reports it.
	_, err := New(CassandraV5, "127.0.0.1").WithCompression(SnappyCompression).Build()
	if _, ok := errors.AsType[*cqlerr.UnsupportedSettingError](err); !ok {
		t.Fatalf("snappy on protocol 5: %v", err)
	}
}

// String names every dialect, and DialectOf inverts DialectSpec.
func TestDialectString(t *testing.T) {
	for d, want := range map[Dialect]string{0: "Dialect(0)", ScyllaV4: "ScyllaV4", CassandraV4: "CassandraV4", CassandraV5: "CassandraV5", 9: "Dialect(9)"} {
		if got := d.String(); got != want {
			t.Errorf("%d: %q, want %q", uint8(d), got, want)
		}
		if server, protocol, ok := implSettings.DialectSpec(uint8(d)); ok {
			if got := Dialect(implSettings.DialectOf(server, protocol)); got != d {
				t.Errorf("DialectOf(%v) = %v", d, got)
			}
		}
	}
	if s := mustBuildConfig(t, New(CassandraV5, "127.0.0.1")).String(); !strings.Contains(s, "dialect=CassandraV5") {
		t.Errorf("Config.String() = %q, want the dialect", s)
	}
}

// A setting only ScyllaDB supports fails Build with a Cassandra dialect with
// an UnsupportedSettingError naming the setting and the dialect, and builds
// with ScyllaV4.
func TestScyllaOnlySettings(t *testing.T) {
	route := ClientRoute{ConnectionID: "c1", Hostname: "a.example"}
	for name, tc := range map[string]struct {
		setting string
		choose  func(*ConfigBuilder) *ConfigBuilder
	}{
		"ClientRoutes": {"WithClientRoutes", func(b *ConfigBuilder) *ConfigBuilder { return b.WithClientRoutes(route) }},
		"MetadataServerTimeout": {"WithMetadata", func(b *ConfigBuilder) *ConfigBuilder {
			return b.WithMetadata(Metadata{ServerTimeout: cql.Some(time.Second)})
		}},
		"ShardAwareSourcePorts": {"WithPool", func(b *ConfigBuilder) *ConfigBuilder {
			return b.WithPool(PerShard{SourcePorts: PortRange{First: 50000, Last: 60000}})
		}},
		"ShardAwarePort": {"WithPool", func(b *ConfigBuilder) *ConfigBuilder {
			return b.WithPool(PerShard{ShardAwarePort: cql.Some(true)})
		}},
	} {
		t.Run(name, func(t *testing.T) {
			for _, d := range []Dialect{CassandraV4, CassandraV5} {
				_, err := tc.choose(New(d, "127.0.0.1")).Build()
				unsupported, ok := errors.AsType[*cqlerr.UnsupportedSettingError](err)
				if !ok || unsupported.Setting != tc.setting || !strings.Contains(err.Error(), "ScyllaV4") || !strings.Contains(err.Error(), d.String()) {
					t.Fatalf("%v: Build = %v, want an UnsupportedSettingError for %q naming ScyllaV4 and %v", d, err, tc.setting, d)
				}
				if cqlerr.KindOf(err) != cqlerr.KindInvalid {
					t.Fatalf("%v: kind %v", d, cqlerr.KindOf(err))
				}
				// One errors.As for a ValidationError covers it, and it
				// matches errors.ErrUnsupported.
				if invalid, ok := errors.AsType[*cql.ValidationError](err); !ok || invalid.Field != tc.setting || !errors.Is(err, errors.ErrUnsupported) {
					t.Fatalf("%v: Build = %v, want a ValidationError for %q that is errors.ErrUnsupported", d, err, tc.setting)
				}
				// The text names the setting once.
				if want := "gocql: unsupported " + tc.setting + ": "; !strings.HasPrefix(err.Error(), want) || strings.Count(err.Error(), "gocql:") != 1 {
					t.Fatalf("%v: Build = %q, want it to start with %q and say gocql: once", d, err, want)
				}
			}
			if !errors.Is(&cqlerr.UnsupportedSettingError{}, errors.ErrUnsupported) || (&cqlerr.UnsupportedSettingError{}).Is(cqlerr.ErrClosed) {
				t.Fatal("UnsupportedSettingError.Is")
			}
			mustBuildConfig(t, tc.choose(New(ScyllaV4, "127.0.0.1")))
		})
	}
	// A zero server timeout sends none, and an unset or false shard-aware
	// port dials none, so Cassandra accepts them.
	mustBuildConfig(t, New(CassandraV4, "127.0.0.1").WithMetadata(Metadata{ServerTimeout: Off()}))
	mustBuildConfig(t, New(CassandraV4, "127.0.0.1").WithPool(PerShard{ShardAwarePort: cql.Some(false)}))
	mustBuildConfig(t, New(CassandraV4, "127.0.0.1").WithPool(PerShard{}))
}

// TestDialectText parses every dialect's name in any case, round-trips it
// through MarshalText and a flag, and rejects other names.
func TestDialectText(t *testing.T) {
	for _, d := range []Dialect{ScyllaV4, CassandraV4, CassandraV5} {
		text, err := d.MarshalText()
		if err != nil || string(text) != d.String() {
			t.Fatalf("%v.MarshalText() = %q, %v", d, text, err)
		}
		for _, s := range []string{d.String(), strings.ToLower(d.String()), strings.ToUpper(d.String())} {
			if got, err := ParseDialect(s); err != nil || got != d {
				t.Fatalf("ParseDialect(%q) = %v, %v; want %v", s, got, err, d)
			}
		}
		flags := flag.NewFlagSet("test", flag.ContinueOnError)
		var got Dialect
		flags.TextVar(&got, "dialect", ScyllaV4, "")
		if err := flags.Parse([]string{"-dialect", d.String()}); err != nil || got != d {
			t.Fatalf("flag -dialect %v = %v, %v", d, got, err)
		}
	}
	for _, s := range []string{"", "scylla", "ScyllaV5", "Dialect(0)"} {
		if d, err := ParseDialect(s); !isDialectError(err) {
			t.Fatalf("ParseDialect(%q) = %v, %v; want a ValidationError for dialect", s, d, err)
		}
	}
	if _, err := Dialect(0).MarshalText(); !isDialectError(err) {
		t.Fatalf("the zero Dialect marshaled with error %v, want a ValidationError for dialect", err)
	}
}

// isDialectError reports whether err is a cql.ValidationError whose Field is
// "dialect", with the driver's prefix.
func isDialectError(err error) bool {
	invalid, ok := errors.AsType[*cql.ValidationError](err)
	return ok && invalid.Field == "dialect" && strings.HasPrefix(err.Error(), "gocql: invalid dialect: ")
}
