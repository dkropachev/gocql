// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package settings

import "github.com/scylladb/gocql/v2/internal/link"

// Package config defines the public Config and reads the execution defaults
// as execopt.Options, and package gocql consumes them. config cannot export
// the conversions without making them public API, so it registers them in
// internal/link from its init. The type parameters are the public types,
// which this package cannot import.

// InternalResolvePublic returns the settings of a public config.Config.
func InternalResolvePublic[C any](c C) (Config, error) {
	return link.Get[func(C) (Config, error)](link.ConfigResolve)(c)
}

// InternalDefaultsToPublic returns the execution defaults p as public
// execopt.Options, every setting p holds set.
func InternalDefaultsToPublic[O any](p *Profile) O {
	return link.Get[func(*Profile) O](link.DefaultsFromEngine)(p)
}
