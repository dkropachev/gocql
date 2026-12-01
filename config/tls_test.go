// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package config

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/endpoint"
)

type tlsTestFiles struct {
	t        *testing.T
	dir      string
	pairs    map[int64][2][]byte
	files    TLSFiles
	interval time.Duration
}

func newTLSTestFiles(t *testing.T) *tlsTestFiles {
	dir := t.TempDir()
	return &tlsTestFiles{t: t, dir: dir, pairs: map[int64][2][]byte{}, files: TLSFiles{CertFile: filepath.Join(dir, "client.crt"), KeyFile: filepath.Join(dir, "client.key"), CAFile: filepath.Join(dir, "ca.crt")}}
}

// pair returns a self-signed certificate with serial and its key.
func (f *tlsTestFiles) pair(serial int64) [2][]byte {
	f.t.Helper()
	if p, ok := f.pairs[serial]; ok {
		return p
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		f.t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(serial), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		f.t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		f.t.Fatal(err)
	}
	f.pairs[serial] = [2][]byte{pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})}
	return f.pairs[serial]
}

func (f *tlsTestFiles) write(path string, data []byte) {
	f.t.Helper()
	if err := os.WriteFile(path, data, 0o600); err != nil {
		f.t.Fatal(err)
	}
}

// set writes the client pair with serial and a CA file holding caSerial.
func (f *tlsTestFiles) set(serial, caSerial int64) {
	f.t.Helper()
	p := f.pair(serial)
	f.write(f.files.CertFile, p[0])
	f.write(f.files.KeyFile, p[1])
	f.write(f.files.CAFile, f.pair(caSerial)[0])
}

func (f *tlsTestFiles) source(base *tls.Config) *TLSFileSource {
	f.t.Helper()
	s, err := NewTLSFileSource(base, f.files, f.interval)
	if err != nil {
		f.t.Fatal(err)
	}
	return s
}

func (f *tlsTestFiles) serial(config *tls.Config) int64 {
	f.t.Helper()
	if len(config.Certificates) != 1 {
		f.t.Fatalf("certificates = %d, want 1", len(config.Certificates))
	}
	leaf, err := x509.ParseCertificate(config.Certificates[0].Certificate[0])
	if err != nil {
		f.t.Fatal(err)
	}
	return leaf.SerialNumber.Int64()
}

func (f *tlsTestFiles) trusts(config *tls.Config, serial int64) bool {
	f.t.Helper()
	block, _ := pem.Decode(f.pair(serial)[0])
	leaf, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		f.t.Fatal(err)
	}
	_, err = leaf.Verify(x509.VerifyOptions{Roots: config.RootCAs})
	return err == nil
}

func TestTLSSource(t *testing.T) {
	// A session logs the reload errors of a source that reports them.
	var source endpoint.TLSSource = (*TLSFileSource)(nil)
	if _, ok := source.(endpoint.ReportingTLSSource); !ok {
		t.Fatal("TLSFileSource is not an endpoint.ReportingTLSSource")
	}
	t.Run("Files/Arguments", func(t *testing.T) {
		pki := TLSFiles{CertFile: "../testdata/pki/gocql.crt", KeyFile: "../testdata/pki/gocql.key", CAFile: "../testdata/pki/ca.crt"}
		getCert := &tls.Config{GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return nil, nil }}
		for name, tc := range map[string]struct {
			base     *tls.Config
			files    TLSFiles
			interval time.Duration
			want     string
		}{
			"CertWithoutKey":       {nil, TLSFiles{CertFile: pki.CertFile}, 0, "set together"},
			"Empty":                {nil, TLSFiles{}, 0, "pair or a CA file is required"},
			"NegativeInterval":     {nil, TLSFiles{CAFile: pki.CAFile}, -time.Second, "must not be negative"},
			"GetClientCertificate": {getCert, pki, 0, "GetClientCertificate"},
			"MissingFile":          {nil, TLSFiles{CAFile: "../testdata/pki/missing.crt"}, 0, "missing.crt"},
			"MismatchedPair":       {nil, TLSFiles{CertFile: pki.CertFile, KeyFile: "../testdata/pki/cassandra.key"}, 0, "cert and key"},
			"NotPEM":               {nil, TLSFiles{CAFile: "../testdata/pki/ca.cnf"}, 0, "no PEM certificates"},
		} {
			t.Run(name, func(t *testing.T) {
				if _, err := NewTLSFileSource(tc.base, tc.files, tc.interval); err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("NewTLSFileSource = %v, want an error containing %q", err, tc.want)
				}
			})
		}
		base := &tls.Config{ServerName: "node", MinVersion: tls.VersionTLS13}
		s, err := NewTLSFileSource(base, pki, 0)
		if err != nil {
			t.Fatal(err)
		}
		if c := s.TLSConfig(); c.ServerName != "node" || c.MinVersion != tls.VersionTLS13 || len(c.Certificates) != 1 || c.RootCAs == nil {
			t.Fatal("files were not applied over the base")
		}
		if len(base.Certificates) != 0 || base.RootCAs != nil {
			t.Fatal("NewTLSFileSource modified the base")
		}
		s, err = NewTLSFileSource(nil, TLSFiles{CAFile: pki.CAFile}, 0)
		if err != nil {
			t.Fatal(err)
		}
		if c := s.TLSConfig(); c.MinVersion != tls.VersionTLS12 || c.RootCAs == nil || len(c.Certificates) != 0 {
			t.Fatal("CA-only files without a base did not build a TLS 1.2+ config")
		}
	})

	t.Run("Files/ReloadOnChange", func(t *testing.T) {
		f := newTLSTestFiles(t)
		f.set(1, 10)
		s := f.source(nil)
		before := s.TLSConfig()
		if err := s.Reload(); err != nil || s.TLSConfig() != before {
			t.Fatal("unchanged files replaced the config", err)
		}
		f.set(2, 10)
		if err := s.Reload(); err != nil || f.serial(s.TLSConfig()) != 2 {
			t.Fatal("new certificate not applied", err)
		}
		f.set(2, 20)
		if err := s.Reload(); err != nil || !f.trusts(s.TLSConfig(), 20) || f.trusts(s.TLSConfig(), 10) {
			t.Fatal("new CA not applied", err)
		}
	})

	t.Run("Files/IntervalGatesChecks", func(t *testing.T) {
		f := newTLSTestFiles(t)
		f.interval = time.Hour
		f.set(1, 10)
		s := f.source(nil)
		f.set(2, 10)
		if f.serial(s.TLSConfig()) != 1 {
			t.Fatal("TLSConfig checked the files before Interval passed")
		}
		s.next.Store(0) // the interval has passed
		if f.serial(s.TLSConfig()) != 2 {
			t.Fatal("TLSConfig did not check the files after Interval")
		}
	})

	t.Run("Files/BrokenFilesKeepConfig", func(t *testing.T) {
		f := newTLSTestFiles(t)
		f.set(1, 10)
		s := f.source(nil)
		before := s.TLSConfig()
		f.write(f.files.KeyFile, f.pair(2)[1]) // key of another certificate
		if err := s.Reload(); err == nil || s.Err() == nil || s.TLSConfig() != before {
			t.Fatal("mismatched pair replaced the config or reported no error")
		}
		// A failed reload names the source, not NewTLSFileSource.
		namesSource := func(err error) bool {
			verr, ok := errors.AsType[*cql.ValidationError](err)
			return ok && verr.Field == "TLSFileSource"
		}
		if err := s.Err(); !namesSource(err) {
			t.Fatalf("mismatched pair: Err = %v, want a cql.ValidationError naming TLSFileSource", err)
		}
		if err := os.Remove(f.files.CAFile); err != nil {
			t.Fatal(err)
		}
		if err := s.Reload(); err == nil || s.TLSConfig() != before {
			t.Fatal("missing CA file replaced the config")
		} else if !namesSource(err) {
			t.Fatalf("missing CA file: Reload = %v, want a cql.ValidationError naming TLSFileSource", err)
		}
		s.next.Store(0) // the interval has passed
		if s.TLSConfig() != before || !namesSource(s.Err()) {
			t.Fatalf("TLSConfig's check of a missing CA file: Err = %v, want a cql.ValidationError naming TLSFileSource", s.Err())
		}
		f.set(2, 10)
		if err := s.Reload(); err != nil || s.Err() != nil || f.serial(s.TLSConfig()) != 2 {
			t.Fatal("valid files after a failure were not applied", err)
		}
	})

	t.Run("Files/SymlinkSwap", func(t *testing.T) {
		// Kubernetes secret volumes publish a new version by renaming a
		// ..data symlink; the visible names are symlinks through it.
		f := newTLSTestFiles(t)
		publish := func(version string, serial int64) {
			t.Helper()
			dir := filepath.Join(f.dir, version)
			if err := os.Mkdir(dir, 0o700); err != nil {
				t.Fatal(err)
			}
			p := f.pair(serial)
			f.write(filepath.Join(dir, "client.crt"), p[0])
			f.write(filepath.Join(dir, "client.key"), p[1])
			f.write(filepath.Join(dir, "ca.crt"), f.pair(10)[0])
			tmp := filepath.Join(f.dir, "..data_tmp")
			if err := os.Symlink(version, tmp); err != nil {
				t.Fatal(err)
			}
			if err := os.Rename(tmp, filepath.Join(f.dir, "..data")); err != nil {
				t.Fatal(err)
			}
		}
		publish("v1", 1)
		for _, name := range []string{"client.crt", "client.key", "ca.crt"} {
			if err := os.Symlink(filepath.Join("..data", name), filepath.Join(f.dir, name)); err != nil {
				t.Fatal(err)
			}
		}
		s := f.source(nil)
		publish("v2", 2)
		if err := s.Reload(); err != nil || f.serial(s.TLSConfig()) != 2 {
			t.Fatal("symlink swap not detected", err)
		}
	})

	t.Run("Files/ChangeReplacesSessionCache", func(t *testing.T) {
		f := newTLSTestFiles(t)
		f.set(1, 10)
		cache := tls.NewLRUClientSessionCache(8)
		s := f.source(&tls.Config{ClientSessionCache: cache})
		reload := func() {
			t.Helper()
			if err := s.Reload(); err != nil {
				t.Fatal(err)
			}
		}
		if s.TLSConfig().ClientSessionCache != cache {
			t.Fatal("initial config lost the base's session cache")
		}
		reload()
		if s.TLSConfig().ClientSessionCache != cache {
			t.Fatal("unchanged files replaced the session cache")
		}
		f.set(1, 20)
		reload()
		afterCA := s.TLSConfig().ClientSessionCache
		if afterCA == nil || afterCA == cache {
			t.Fatal("CA change kept tickets verified under the old CA")
		}
		f.set(2, 20)
		reload()
		if replaced := s.TLSConfig().ClientSessionCache; replaced == nil || replaced == afterCA {
			t.Fatal("identity change kept tickets of the old identity")
		}
	})

	t.Run("Files/ChangeStopsResumption", func(t *testing.T) {
		serverKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		template := &x509.Certificate{SerialNumber: big.NewInt(100), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature, IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}}
		serverDER, err := x509.CreateCertificate(rand.Reader, template, template, &serverKey.PublicKey, serverKey)
		if err != nil {
			t.Fatal(err)
		}
		serverPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: serverDER})
		ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{{Certificate: [][]byte{serverDER}, PrivateKey: serverKey}},
			ClientAuth:   tls.RequireAnyClientCert,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { ln.Close() })
		peers := make(chan int64, 16)
		go func() {
			for {
				c, err := ln.Accept()
				if err != nil {
					return
				}
				go func() {
					defer c.Close()
					tc := c.(*tls.Conn)
					if tc.Handshake() != nil {
						return
					}
					peers <- tc.ConnectionState().PeerCertificates[0].SerialNumber.Int64()
					_, _ = tc.Write([]byte{1})
					_, _ = io.Copy(io.Discard, tc)
				}()
			}
		}()

		f := newTLSTestFiles(t)
		writeFiles := func(client int64, ca []byte) {
			t.Helper()
			p := f.pair(client)
			f.write(f.files.CertFile, p[0])
			f.write(f.files.KeyFile, p[1])
			f.write(f.files.CAFile, ca)
		}
		writeFiles(1, serverPEM)
		s := f.source(&tls.Config{MinVersion: tls.VersionTLS13, ClientSessionCache: tls.NewLRUClientSessionCache(8)})
		// dial reports whether the connection resumed a session and which
		// client certificate the server saw.
		dial := func() (bool, int64) {
			t.Helper()
			c, err := tls.Dial("tcp", ln.Addr().String(), s.TLSConfig())
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			// Reading processes the session ticket the server sent.
			if _, err := io.ReadFull(c, make([]byte, 1)); err != nil {
				t.Fatal(err)
			}
			return c.ConnectionState().DidResume, <-peers
		}
		reload := func() {
			t.Helper()
			if err := s.Reload(); err != nil {
				t.Fatal(err)
			}
		}

		if resumed, _ := dial(); resumed {
			t.Fatal("first dial resumed")
		}
		if resumed, _ := dial(); !resumed {
			t.Fatal("second dial did not resume; the test cannot observe tickets")
		}
		reload()
		if resumed, _ := dial(); !resumed {
			t.Fatal("unchanged files dropped tickets")
		}

		writeFiles(1, append(append([]byte{}, serverPEM...), f.pair(20)[0]...))
		reload()
		if resumed, _ := dial(); resumed {
			t.Fatal("CA change resumed a session verified under the old CA")
		}
		if resumed, _ := dial(); !resumed {
			t.Fatal("new cache does not collect tickets")
		}

		writeFiles(2, serverPEM)
		reload()
		if resumed, peer := dial(); resumed || peer != 2 {
			t.Fatalf("identity change: resumed=%v, server saw client %d, want a full handshake with client 2", resumed, peer)
		}
	})

	t.Run("Files/ConcurrentDials", func(t *testing.T) {
		f := newTLSTestFiles(t)
		f.interval = time.Nanosecond
		f.set(1, 10)
		s := f.source(nil)
		var wg sync.WaitGroup
		for range 16 {
			wg.Go(func() {
				for range 50 {
					if c := s.TLSConfig(); c == nil || len(c.Certificates) != 1 {
						t.Error("incomplete config")
					}
				}
			})
		}
		f.set(2, 10)
		wg.Wait()
	})
}

// TestLoadTLSFiles loads the files once over a base, which it leaves
// unchanged, and rejects what NewTLSFileSource rejects, naming itself.
func TestLoadTLSFiles(t *testing.T) {
	pki := TLSFiles{CertFile: "../testdata/pki/gocql.crt", KeyFile: "../testdata/pki/gocql.key", CAFile: "../testdata/pki/ca.crt"}
	base := &tls.Config{ServerName: "node", MinVersion: tls.VersionTLS13}
	c, err := LoadTLSFiles(base, pki)
	if err != nil {
		t.Fatal(err)
	}
	if c.ServerName != "node" || c.MinVersion != tls.VersionTLS13 || len(c.Certificates) != 1 || c.RootCAs == nil {
		t.Fatal("files were not applied over the base")
	}
	if len(base.Certificates) != 0 || base.RootCAs != nil {
		t.Fatal("LoadTLSFiles modified the base")
	}
	if c, err := LoadTLSFiles(nil, TLSFiles{CAFile: pki.CAFile}); err != nil || c.MinVersion != tls.VersionTLS12 || c.RootCAs == nil {
		t.Fatalf("CA-only files without a base = %v, %v; want a TLS 1.2+ config", c, err)
	}
	mustBuildConfig(t, New(ScyllaV4, "h").WithTLS(TLS{Config: c}))
	for name, files := range map[string]TLSFiles{
		"Empty":          {},
		"CertWithoutKey": {CertFile: pki.CertFile},
		"MissingFile":    {CAFile: "../testdata/pki/missing.crt"},
	} {
		_, err := LoadTLSFiles(nil, files)
		verr, ok := errors.AsType[*cql.ValidationError](err)
		if !ok {
			t.Fatalf("%s: LoadTLSFiles = %v, want a cql.ValidationError", name, err)
		}
		if verr.Field != "LoadTLSFiles" || !strings.Contains(err.Error(), "LoadTLSFiles") {
			t.Fatalf("%s: %v (field %q) does not name LoadTLSFiles", name, err, verr.Field)
		}
	}
	// A file that cannot be read fails the call that read it.
	missing := TLSFiles{CAFile: "../testdata/pki/missing.crt"}
	if _, err := NewTLSFileSource(nil, missing, 0); err == nil {
		t.Fatal("NewTLSFileSource accepted a missing file")
	} else if verr, ok := errors.AsType[*cql.ValidationError](err); !ok || verr.Field != "NewTLSFileSource" {
		t.Fatalf("NewTLSFileSource = %v, want a cql.ValidationError naming NewTLSFileSource", err)
	}
	// A CA file without PEM certificates fails the same way.
	if _, err := LoadTLSFiles(nil, TLSFiles{CAFile: pki.KeyFile}); err == nil {
		t.Fatal("LoadTLSFiles accepted a CA file without certificates")
	} else if verr, ok := errors.AsType[*cql.ValidationError](err); !ok || verr.Field != "LoadTLSFiles" {
		t.Fatalf("LoadTLSFiles with a bad CA file = %v, want a cql.ValidationError naming LoadTLSFiles", err)
	}
}
