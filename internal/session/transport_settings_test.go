/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements. See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership. The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package session

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"io"
	"math/big"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/internal/transport"

	"github.com/scylladb/gocql/v2/cql"
	publicEndpoint "github.com/scylladb/gocql/v2/endpoint"
	"github.com/scylladb/gocql/v2/internal/endpoint"
	implEndpoint "github.com/scylladb/gocql/v2/internal/endpoint"
	implPool "github.com/scylladb/gocql/v2/internal/pool"
)

func testTLS(t testing.TB) (tls.Certificate, *tls.Config) {
	t.Helper()
	key := codecTestMust(ecdsa.GenerateKey(elliptic.P256(), rand.Reader))
	template := &x509.Certificate{SerialNumber: big.NewInt(42), DNSNames: []string{"transport.test"}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der := codecTestMust(x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key))
	leaf := codecTestMust(x509.ParseCertificate(der))
	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	cert := tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf, OCSPStaple: []byte("ocsp"), SignedCertificateTimestamps: [][]byte{[]byte("sct")}}
	return cert, &tls.Config{RootCAs: pool, ServerName: "transport.test", MinVersion: tls.VersionTLS13}
}
func testHost(t *testing.T, address net.Addr) *endpoint.HostInfo {
	t.Helper()
	host, port := codecTestMust2(net.SplitHostPort(address.String()))
	_ = port
	addr := address.(*net.TCPAddr)
	h := func() *endpoint.HostInfo {
		opaqueStorageValue := new(endpoint.HostInfo)
		implEndpoint.HostInfoData(opaqueStorageValue).InternalConnectAddress = net.ParseIP(host)
		implEndpoint.HostInfoData(opaqueStorageValue).InternalPort = addr.Port
		implEndpoint.HostInfoData(opaqueStorageValue).InternalHostId = cql.UUID{15: 1}
		return opaqueStorageValue
	}()
	implEndpoint.InternalHostInfoSetTranslatedConnectionInfo(h, endpoint.InternalTranslatedAddresses{CQL: netip.AddrPortFrom(netip.MustParseAddr(host), uint16(addr.Port)), ShardAware: netip.AddrPortFrom(netip.MustParseAddr(host), uint16(addr.Port)), ShardAwareTLS: netip.AddrPortFrom(netip.MustParseAddr(host), uint16(addr.Port))})
	return h
}
func codecTestMust2(a, b string, err error) (string, string) {
	if err != nil {
		panic(err)
	}
	return a, b
}

type testDNS func(string) ([]net.IP, error)

func (f testDNS) LookupNetIP(_ context.Context, _, name string) ([]netip.Addr, error) {
	ips, err := f(name)
	return netIPAddrs(ips), err
}

type testReconnect struct {
	calls chan int
	again bool
	pool  *implPool.InternalHostConnPool
}

func (p *testReconnect) Delay(r publicEndpoint.Reconnect) (time.Duration, bool) {
	attempt := r.Attempt
	if p.pool != nil {
		p.pool.InternalTransportState()
	}
	if r.Source != publicEndpoint.ReconnectHost {
		attempt = -attempt // a pool repair asks as WithReconnect does
	}
	p.calls <- attempt
	return 5 * time.Millisecond, p.again
}

type longRepairPolicy struct {
	calls atomic.Int32
	again bool
}

func (p *longRepairPolicy) Delay(publicEndpoint.Reconnect) (time.Duration, bool) {
	p.calls.Add(1)
	return time.Hour, p.again
}

type countingHostDialer struct{ calls *atomic.Int32 }

func (d countingHostDialer) DialHost(context.Context, *endpoint.HostInfo) (*transport.DialedHost, error) {
	d.calls.Add(1)
	return nil, io.EOF
}
