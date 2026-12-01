// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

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

package connectivity

import (
	"crypto/tls"
	"crypto/x509"
	"path/filepath"
	"slices"
	"strings"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/cqlerr"
	"github.com/scylladb/gocql/v2/internal/cqltype"
)

type UnsupportedSettingError = cqlerr.UnsupportedSettingError

// UnsupportedSetting returns the error of a setter or option that the
// dialect or transport cannot honor: a *cql.ValidationError whose Field
// names it, wrapping a *cqlerr.UnsupportedSettingError that says why.
func UnsupportedSetting(setting, reason string) error {
	return &cql.ValidationError{Field: setting, Err: &UnsupportedSettingError{Setting: setting, Reason: reason}}
}

func typeValidation(field, message string, args ...any) error {
	return cqltype.TypeValidation(field, message, args...)
}

// CloneTLSConfig snapshots mutable certificate/trust containers and wire bytes.
// Parsed keys, callbacks, caches and providers retain their concurrency contracts.
func CloneTLSConfig(source *tls.Config) *tls.Config {
	if source == nil {
		return nil
	}
	c := source.Clone()
	if source.RootCAs != nil {
		c.RootCAs = source.RootCAs.Clone()
	}
	if source.ClientCAs != nil {
		c.ClientCAs = source.ClientCAs.Clone()
	}
	c.NextProtos = slices.Clone(source.NextProtos)
	c.CipherSuites = slices.Clone(source.CipherSuites)
	c.CurvePreferences = slices.Clone(source.CurvePreferences)
	cloneCert := func(v tls.Certificate) tls.Certificate {
		v.Certificate = slices.Clone(v.Certificate)
		for i, b := range v.Certificate {
			v.Certificate[i] = slices.Clone(b)
		}
		v.OCSPStaple = slices.Clone(v.OCSPStaple)
		v.SignedCertificateTimestamps = slices.Clone(v.SignedCertificateTimestamps)
		for i, b := range v.SignedCertificateTimestamps {
			v.SignedCertificateTimestamps[i] = slices.Clone(b)
		}
		v.SupportedSignatureAlgorithms = slices.Clone(v.SupportedSignatureAlgorithms)
		if v.Leaf != nil && len(v.Leaf.Raw) > 0 {
			if leaf, err := x509.ParseCertificate(slices.Clone(v.Leaf.Raw)); err == nil {
				v.Leaf = leaf
			}
		}
		return v
	}
	c.Certificates = slices.Clone(source.Certificates)
	for i, v := range c.Certificates {
		c.Certificates[i] = cloneCert(v)
	}
	if source.NameToCertificate != nil {
		c.NameToCertificate = make(map[string]*tls.Certificate, len(source.NameToCertificate))
		for n, v := range source.NameToCertificate {
			if v != nil {
				copy := cloneCert(*v)
				c.NameToCertificate[n] = &copy
			}
		}
	}
	return c
}

// UnixSocketPath returns the socket path when contactPoints name a Unix
// socket, without checking the settings a socket requires.
func UnixSocketPath(contactPoints []string) (string, error) {
	path := ""
	for _, point := range contactPoints {
		if strings.HasPrefix(point, "unix:") || filepath.IsAbs(point) {
			if len(contactPoints) != 1 {
				return "", typeValidation("contact points", "Unix and TCP contacts cannot be mixed")
			}
			path = strings.TrimPrefix(point, "unix:")
			if !filepath.IsAbs(path) {
				return "", typeValidation("Unix contact point", "socket path must be absolute")
			}
		}
	}
	return path, nil
}

func UnixContact(config Config) (string, error) {
	path, err := UnixSocketPath(config.ContactPoints)
	if err != nil {
		return "", err
	}
	if path != "" {
		if config.Metadata.InitialDiscovery {
			return "", UnsupportedSetting("WithDiscovery", "a Unix socket contact point reaches one node, so it discovers none")
		}
		if config.TLS != nil {
			return "", UnsupportedSetting("WithTLS", "a Unix maintenance socket carries plaintext native protocol, so WithTLS does not apply")
		}
		if config.LocalAddress.IsValid() {
			return "", UnsupportedSetting("WithSocket", "Socket.LocalAddress, a source address, requires TCP, not a Unix socket")
		}
	}
	return path, nil
}
