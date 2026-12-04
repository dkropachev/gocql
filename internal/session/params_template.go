// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package session

import (
	model "github.com/scylladb/gocql/v2/internal/model"
	protocol "github.com/scylladb/gocql/v2/internal/protocol"
	"github.com/scylladb/gocql/v2/internal/settings"
)

// optionTemplates are the parameters blocks of resolved options, encoded
// once, indexed by request shape and by whether the request sends a default
// timestamp. The shapes are protocol 4; protocol 5 QUERY, in the keyspace the
// options name or else the session's; and protocol 5 EXECUTE, which sends no
// keyspace. A QUERY in another keyspace falls back to the template caches. A slot whose Protocol is zero holds none.
type optionTemplates [3][2]model.ParamsTemplate

// newOptionTemplates encodes the parameters blocks of options resolved to
// profile and values, for requests in keyspace. CompiledOptions with a timestamp
// encode only the templates that send one.
func newOptionTemplates(profile *settings.Profile, values *Options, keyspace string) *optionTemplates {
	t := new(optionTemplates)
	// One buffer holds every tail: a page size, a serial consistency, a
	// timestamp and now_in_seconds, and the keyspace in two of the shapes.
	buf := make([]byte, 0, len(t)*len(t[0])*18+2*len(t[0])*(2+len(keyspace)))
	for shape := range t {
		version := byte(5)
		if shape == 0 {
			version = 4
		}
		for ts := range t[shape] {
			w := model.AttemptRequest{PageSize: int(profile.PageSize), DefaultTimestamp: ts == 1}
			if shape == 1 {
				w.Keyspace = keyspace
			}
			if profile.SerialConsistency.Set {
				w.SerialConsistency = profile.SerialConsistency.Value
			}
			// The value is patched in per attempt, so the template only
			// reserves its slot.
			w.HasNowInSeconds = values.Now != nil
			// An error leaves the slot empty: the request encodes its
			// parameters field by field, which reports it.
			var err error
			if buf, err = protocol.AppendParamsTemplate(&t[shape][ts], buf, &w, version); err != nil {
				t[shape][ts] = model.ParamsTemplate{}
			}
		}
	}
	return t
}

// setTemplates encodes r's parameters blocks for requests in keyspace, and
// those One sends when its page size differs.
func (r *InternalResolvedOptions) setTemplates(keyspace string) {
	r.templates = newOptionTemplates(&r.InternalProfile, &r.InternalOptions, keyspace)
	r.oneTemplates = nil
	if size, ok := oneRequestPageSize(r); ok {
		one := r.InternalProfile
		one.PageSize = size
		r.oneTemplates = newOptionTemplates(&one, &r.InternalOptions, keyspace)
	}
}

// find returns the template for w on a connection of version, or nil.
func (t *optionTemplates) find(w *model.AttemptRequest, version byte) *model.ParamsTemplate {
	if t == nil || version < 4 || version > 5 {
		return nil
	}
	shape := 0
	if protocol.VersionFor(version).QueryKeyspace {
		shape = 1
		if len(w.PreparedID) > 0 {
			shape = 2
		}
	}
	ts := 0
	if w.DefaultTimestamp {
		ts = 1
	}
	// An empty slot's protocol is zero, so it matches no request.
	if p := &t[shape][ts]; p.Matches(w, version) {
		return p
	}
	return nil
}

// paramsTemplate returns resolved's parameters template for w on a
// connection of version, or nil to encode w field by field: for a batch,
// for a QUERY outside the options' keyspace, and for options
// resolved for one execution, which encode no templates.
func paramsTemplate(resolved *InternalResolvedOptions, w *model.AttemptRequest, version byte) *model.ParamsTemplate {
	if w.Batch != nil {
		return nil
	}
	return resolved.templates.find(w, version)
}
