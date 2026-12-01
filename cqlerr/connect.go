// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package cqlerr

import (
	"fmt"
	"strings"
)

// HostFailure is the failure to connect to one host, as ConnectError.Hosts
// lists it. It is not an error: find the ConnectError with errors.As and read
// its Hosts, or match each Err, which ConnectError unwraps to.
//
// The driver returns it filled in; its zero value has no detail.
type HostFailure struct {
	// Err is the reason the connection failed.
	Err error
	// Address is the host:port that was dialed, as configured or resolved.
	// It is text, not a netip.AddrPort, because a contact point that failed
	// to resolve has no IP address and a Unix socket has a path.
	Address string
}

// ConnectStage names the step of connecting a session that a ConnectError
// reports. Later releases may add values, so a switch over them needs a
// default case.
type ConnectStage string

const (
	// StageControlConnection: no host accepted the control connection, so
	// the session could not discover the cluster. Hosts lists each
	// contact point tried.
	StageControlConnection ConnectStage = "control connection"
	// StageConnectionPools: the control connection opened, but no host's
	// connection pool opened a connection to run requests on. Hosts lists
	// each pool's last error; it is empty when no host was eligible for a
	// pool, such as when the host filter or the routing policy left none.
	StageConnectionPools ConnectStage = "connection pools"
)

// ConnectError reports that Connect reached no host at one stage of
// connecting a session. Find it with errors.As:
//
//	var connect *cqlerr.ConnectError
//	if errors.As(err, &connect) && connect.Stage == cqlerr.StageControlConnection {
//		for _, h := range connect.Hosts {
//			log.Printf("%s: %v", h.Address, h.Err)
//		}
//	}
//
// The driver returns it filled in; its zero value has no detail.
type ConnectError struct {
	// Stage names the step that failed.
	Stage ConnectStage
	// Hosts lists every host tried, in the order they were tried.
	Hosts []HostFailure
}

// Error names the failed stage and each host's error, listing at most the
// last three hosts tried.
func (e *ConnectError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "gocql: no host reachable during %s", e.Stage)
	hosts := e.Hosts
	if skipped := len(hosts) - maxRenderedAttempts; skipped > 0 {
		fmt.Fprintf(&b, " (%d of %d hosts shown)", maxRenderedAttempts, len(hosts))
		hosts = hosts[skipped:]
	}
	for i, h := range hosts {
		if i == 0 {
			b.WriteString(": ")
		} else {
			b.WriteString("; ")
		}
		b.WriteString(h.Address)
		b.WriteString(": ")
		writeNested(&b, h.Err)
	}
	return b.String()
}

// Kind returns the kind of the most important host error, as KindOf ranks
// them, such as KindUnauthorized for rejected credentials, and
// KindConnection when no host error is classified. KindOf reports the same.
func (e *ConnectError) Kind() Kind {
	if len(e.Hosts) == 0 {
		return KindConnection
	}
	return causesKind(e.Unwrap()...)
}

func (*ConnectError) wrapsCauses() {}

// Unwrap returns each host's error.
func (e *ConnectError) Unwrap() []error {
	out := make([]error, 0, len(e.Hosts))
	for _, h := range e.Hosts {
		out = append(out, h.Err)
	}
	return out
}
