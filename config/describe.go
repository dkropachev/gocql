// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package config

import (
	"fmt"
	"reflect"
	"strconv"
	"strings"

	"github.com/scylladb/gocql/v2/event"
	implSettings "github.com/scylladb/gocql/v2/internal/settings"
)

// describeOptions prints the settings Config.String lists only when they
// differ from the driver's defaults: the rest of Metadata, SchemaChange,
// Limits, Startup, the log rate limit, error statement text, the
// configuration report, the timestamp source and hooks. It returns "" when
// all are defaults; otherwise each part starts with a space.
func describeOptions(s *implSettings.Config) string {
	defaults := implSettings.DefaultConfig()
	var w strings.Builder
	part := func(name string, fields []string) {
		if len(fields) > 0 {
			fmt.Fprintf(&w, " %s{%s}", name, strings.Join(fields, " "))
		}
	}
	part("metadata options=Metadata", describeMetadata(s.Metadata, defaults.Metadata))
	part("schema change=SchemaChange", describeSchemaChange(s.Metadata, defaults.Metadata))
	part("limits=Limits", describeLimits(s, &defaults))
	part("startup=Startup", describeStartup(s, &defaults))
	if s.LogRateLimit != defaults.LogRateLimit {
		fmt.Fprintf(&w, " log rate limit=%s", durationOr(s.LogRateLimit, "off"))
	}
	if s.ErrorStatementBytes > 0 {
		fmt.Fprintf(&w, " error statement text=%d", s.ErrorStatementBytes)
	}
	if !s.ReportConfiguration {
		w.WriteString(" config report=false")
	}
	switch s.Timestamps.Mode() {
	case implSettings.DriverTimestampMode:
	case implSettings.ServerTimestampMode:
		w.WriteString(" timestamps=server")
	default:
		w.WriteString(" timestamps=custom")
	}
	if !reflect.ValueOf(s.Hooks).IsZero() {
		w.WriteString(" hooks=true")
	}
	return w.String()
}

// describeMetadata lists the Metadata fields that differ from the defaults
// and that String does not print elsewhere: Mode and Timeout it does.
func describeMetadata(m, defaults implSettings.MetadataOptions) []string {
	var fields []string
	if len(m.Keyspaces) > 0 {
		fields = append(fields, fmt.Sprintf("Keyspaces:%v", m.Keyspaces))
	}
	var ignored []string
	for _, e := range []struct {
		kind event.Kind
		on   bool
	}{{event.KindTopology, m.TopologyEvents}, {event.KindStatus, m.StatusEvents}, {event.KindSchema, m.SchemaEvents}, {event.KindClientRoute, m.ClientRouteEvents}} {
		if !e.on {
			ignored = append(ignored, e.kind.String())
		}
	}
	if len(ignored) > 0 {
		fields = append(fields, "IgnoreEvents:["+strings.Join(ignored, " ")+"]")
	}
	if m.PeriodicRefresh != defaults.PeriodicRefresh {
		fields = append(fields, "Refresh:"+durationOr(m.PeriodicRefresh, "off"))
	}
	if m.ServerTimeout.Set {
		fields = append(fields, "ServerTimeout:"+durationOr(m.ServerTimeout.Value, "off"))
	}
	return fields
}

// describeSchemaChange lists the SchemaChange fields that differ from the
// defaults.
func describeSchemaChange(m, defaults implSettings.MetadataOptions) []string {
	var fields []string
	switch {
	case !m.AutomaticAgreement:
		fields = append(fields, "Wait:"+SchemaChangeWaitNone.String())
	case !m.RefreshAfterAgreement:
		fields = append(fields, "Wait:"+SchemaChangeWaitAgreement.String())
	}
	if m.AgreementAllHosts {
		fields = append(fields, "Hosts:"+SchemaAgreementAllHosts.String())
	}
	if m.AgreementPoll != defaults.AgreementPoll {
		fields = append(fields, "Poll:"+m.AgreementPoll.String())
	}
	if m.AgreementTimeout != defaults.AgreementTimeout {
		fields = append(fields, "Timeout:"+m.AgreementTimeout.String())
	}
	return fields
}

// describeLimits lists the Limits fields that differ from the defaults.
func describeLimits(s, defaults *implSettings.Config) []string {
	var fields []string
	add := func(name string, value, def int64) {
		if value != def {
			fields = append(fields, name+":"+strconv.FormatInt(value, 10))
		}
	}
	l, d := s.Limits, defaults.Limits
	add("MaxFrameBytes", l.MaxFrameBytes, d.MaxFrameBytes)
	add("MaxDecompressedBytes", l.MaxDecompressedBytes, d.MaxDecompressedBytes)
	add("MaxPagingStateBytes", l.MaxPagingStateBytes, d.MaxPagingStateBytes)
	add("MaxMetadataDepth", int64(l.MaxMetadataDepth), int64(d.MaxMetadataDepth))
	add("MaxPagingStates", int64(l.MaxPagingStates), int64(d.MaxPagingStates))
	add("MaxRequestsPerConnection", int64(s.Pool.MaxRequestsPerConnection), int64(defaults.Pool.MaxRequestsPerConnection))
	add("MaxOrphanedStreams", int64(s.Pool.MaxOrphanedStreams), int64(defaults.Pool.MaxOrphanedStreams))
	return fields
}

// describeStartup lists the Startup fields that differ from the defaults.
// The client ID is reported as set, not printed.
func describeStartup(s, defaults *implSettings.Config) []string {
	var fields []string
	if id := s.Identity; id.ApplicationName != "" {
		fields = append(fields, "ApplicationName:"+strconv.Quote(id.ApplicationName))
		if id.ApplicationVersion != "" {
			fields = append(fields, "ApplicationVersion:"+strconv.Quote(id.ApplicationVersion))
		}
	}
	if s.Identity.ClientID != "" {
		fields = append(fields, "ClientID:set")
	}
	if s.CQLVersion != defaults.CQLVersion {
		fields = append(fields, "CQLVersion:"+strconv.Quote(s.CQLVersion))
	}
	return fields
}
