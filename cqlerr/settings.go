// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cqlerr

import "errors"

// UnsupportedSettingError reports a setting that the request, the session or
// its server cannot honor. The driver returns it filled in; its zero value is
// an error without detail. A setter or option that the dialect rejects, at
// config.ConfigBuilder.Build, gocql.Session.CompileOptions, an execution or
// Prepare, fails with a *cql.ValidationError whose Field names it, wrapping
// this error, so one errors.As for *cql.ValidationError covers every
// configuration error. It matches errors.ErrUnsupported.
type UnsupportedSettingError struct {
	// Setting names what to change: the config.ConfigBuilder setter that
	// chose the setting, such as "WithCompression" ("New" for the
	// dialect), or the execopt.Options or execopt.PrepareOptions field,
	// such as "Keyspace".
	Setting string
	// Reason says why it cannot be honored.
	Reason string
}

// Error names the setting and the reason it cannot be honored.
func (e *UnsupportedSettingError) Error() string {
	return "gocql: unsupported " + e.Setting + ": " + e.Reason
}

// Is reports whether target is errors.ErrUnsupported, so errors.Is(err,
// errors.ErrUnsupported) finds a setting the driver cannot honor.
func (e *UnsupportedSettingError) Is(target error) bool { return target == errors.ErrUnsupported }

// Kind returns KindInvalid.
func (e *UnsupportedSettingError) Kind() Kind { return KindInvalid }
