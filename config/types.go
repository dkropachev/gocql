// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package config

import (
	"fmt"

	"github.com/scylladb/gocql/v2/internal/link"
)

// Limits caps what a session accepts from servers and keeps for paging, as
// ConfigBuilder.WithLimits sets. A zero field keeps the driver's default for
// that limit, so the zero Limits is the defaults.
type Limits struct {
	// MaxFrameBytes caps a received frame's size, at most 2 GiB - 1.
	// Default 256 MiB.
	MaxFrameBytes int64
	// MaxDecompressedBytes caps a frame's decompressed size, at most
	// 2 GiB - 1. Default 256 MiB.
	MaxDecompressedBytes int64
	// MaxPagingStateBytes caps the paging states one execution keeps to
	// detect a server that repeats a state, and the token a RunPage call may
	// resume from. Default 16 MiB.
	MaxPagingStateBytes int64
	// MaxMetadataDepth caps the nesting depth of result type metadata, at
	// most 128. Default 64.
	MaxMetadataDepth int
	// MaxPagingStates caps the paging states one execution keeps to detect a
	// server that repeats a state, as MaxPagingStateBytes caps their size.
	// Default 65536.
	MaxPagingStates int
	// MaxRequestsPerConnection caps the requests in flight on one
	// connection, at most 32768. Default 32768.
	MaxRequestsPerConnection int
	// MaxOrphanedStreams caps the streams of one connection that cancelled
	// requests abandoned before the connection is recycled. Default 1024.
	MaxOrphanedStreams int
}

// SchemaChangeWait is what a statement that changes the schema waits for
// before it returns, as SchemaChange.Wait chooses. The zero
// SchemaChangeWait is SchemaChangeWaitRefresh, the default. Later releases
// may add values, so a switch over them needs a default case.
type SchemaChangeWait uint8

const (
	// SchemaChangeWaitRefresh waits for agreement and then reloads the
	// changed keyspace's metadata, so Session.Metadata and routing see the
	// change when the statement returns. It is the default.
	SchemaChangeWaitRefresh SchemaChangeWait = iota
	// SchemaChangeWaitAgreement waits for the nodes to agree on the schema,
	// so a statement that uses the change on any node finds it.
	SchemaChangeWaitAgreement
	// SchemaChangeWaitNone returns as soon as the coordinator answers. Call
	// gocql.Session.AwaitSchemaAgreement where agreement matters; schema
	// events still reload metadata in the background.
	SchemaChangeWaitNone
)

// String returns "refresh", "agreement" or "none", or SchemaChangeWait(n)
// for a value it does not define.
func (w SchemaChangeWait) String() string {
	switch w {
	case SchemaChangeWaitRefresh:
		return "refresh"
	case SchemaChangeWaitAgreement:
		return "agreement"
	case SchemaChangeWaitNone:
		return "none"
	default:
		return fmt.Sprintf("SchemaChangeWait(%d)", uint8(w))
	}
}

// SchemaAgreementHosts is which hosts schema agreement waits for, as
// SchemaChange.Hosts chooses. The zero SchemaAgreementHosts is
// SchemaAgreementUpHosts, the default. Later releases may add values, so a
// switch over them needs a default case.
type SchemaAgreementHosts uint8

const (
	// SchemaAgreementUpHosts waits for the hosts the host filter accepts
	// and the driver considers up. A host that is down is skipped, so a
	// node outage, such as during a rolling restart, does not stall every
	// schema change until the agreement timeout. A down host that comes
	// back with an older schema pulls the newer one from its peers. The
	// coordinator of a schema change is always waited for.
	SchemaAgreementUpHosts SchemaAgreementHosts = iota
	// SchemaAgreementAllHosts waits for every host the host filter accepts,
	// up or down: a down host blocks agreement until it comes back or the
	// agreement timeout ends.
	SchemaAgreementAllHosts
)

// String returns "up" or "all", or SchemaAgreementHosts(n) for a value it
// does not define.
func (h SchemaAgreementHosts) String() string {
	switch h {
	case SchemaAgreementUpHosts:
		return "up"
	case SchemaAgreementAllHosts:
		return "all"
	default:
		return fmt.Sprintf("SchemaAgreementHosts(%d)", uint8(h))
	}
}

func init() {
	link.Set(link.ConfigResolve, Config.resolved)
	link.Set(link.DefaultsFromEngine, defaultsOf)
}
