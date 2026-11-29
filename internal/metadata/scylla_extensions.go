// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package metadata

import (
	"encoding/binary"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/metadata"
)

// The ScyllaDB schema extensions the loader reads into metadata.TableOptions
// and metadata.View. ScyllaDB keeps these options in the extensions column of
// system_schema.tables and system_schema.views, not in columns of their own,
// in its IDL serialization.
const (
	extTombstoneGC           = "tombstone_gc"              // map<text, text>
	extPerPartitionRateLimit = "per_partition_rate_limit"  // map<text, text>
	extPaxosGrace            = "paxos_grace_seconds"       // int32, seconds
	extEncryption            = "scylla_encryption_options" // map<text, text>
	extTags                  = "scylla_tags"               // map<text, text>
	// synchronousUpdatesTag is the scylla_tags key that holds a view's
	// synchronous_updates option, "true" or "false".
	synchronousUpdatesTag = "system:synchronous_view_updates"
)

// applyV2ScyllaExtensions fills the options ScyllaDB stores as schema
// extensions from extensions. An extension that does not decode is left
// only in the raw extensions, so a corrupt or unknown blob does not fail
// the schema load.
func applyV2ScyllaExtensions(opts *metadata.TableOptions, extensions map[string][]byte) {
	if raw, ok := extensions[extTombstoneGC]; ok {
		if m, err := decodeScyllaStringMap(raw); err == nil {
			opts.TombstoneGC = m
		}
	}
	if raw, ok := extensions[extPerPartitionRateLimit]; ok {
		if m, err := decodeScyllaStringMap(raw); err == nil {
			opts.PerPartitionRateLimit = m
		}
	}
	if raw, ok := extensions[extPaxosGrace]; ok && len(raw) == 4 {
		seconds := int32(binary.LittleEndian.Uint32(raw))
		opts.PaxosGrace = cql.Option[time.Duration]{Value: time.Duration(seconds) * time.Second, Set: true}
	}
	if raw, ok := extensions[extEncryption]; ok {
		if m, err := decodeScyllaStringMap(raw); err == nil {
			if opts.Other == nil {
				opts.Other = make(map[string]string, 1)
			}
			opts.Other[extEncryption] = encryptionOptionsToCQL(m)
		}
	}
}

// v2SynchronousUpdates reads a view's synchronous_updates option from its
// scylla_tags extension, unset when the tag is absent or unreadable.
func v2SynchronousUpdates(extensions map[string][]byte) cql.Option[bool] {
	raw, ok := extensions[extTags]
	if !ok {
		return cql.Option[bool]{}
	}
	tags, err := decodeScyllaStringMap(raw)
	if err != nil {
		return cql.Option[bool]{}
	}
	v, err := strconv.ParseBool(tags[synchronousUpdatesTag])
	if err != nil {
		return cql.Option[bool]{}
	}
	return cql.Option[bool]{Value: v, Set: true}
}

// encryptionOptionsToCQL renders decoded encryption options as a CQL map
// literal, its keys sorted. Values are CQL strings, quotes doubled, except
// secret_key_strength, which stays a bare number when it is one.
func encryptionOptionsToCQL(m map[string]string) string {
	pairs := make([]string, 0, len(m))
	for _, k := range slices.Sorted(maps.Keys(m)) {
		v := cqlString(m[k])
		if k == "secret_key_strength" {
			if _, err := strconv.Atoi(m[k]); err == nil {
				v = m[k]
			}
		}
		pairs = append(pairs, cqlString(k)+": "+v)
	}
	return "{" + strings.Join(pairs, ", ") + "}"
}

// cqlString renders a CQL string literal, doubling the quotes inside it.
func cqlString(v string) string { return "'" + strings.ReplaceAll(v, "'", "''") + "'" }

// decodeScyllaStringMap decodes a map<text, text> in ScyllaDB's IDL
// serialization, which its schema extensions use:
//
//   - 4 bytes, little endian: the number of entries
//   - per entry: the key and then the value, each a 4-byte little-endian
//     length followed by that many bytes
//
// Every read is bounds-checked, since the blob is whatever the server
// stored, and the entry count is checked before sizing the map so a corrupt
// one cannot ask for an enormous allocation.
func decodeScyllaStringMap(data []byte) (map[string]string, error) {
	off := 0
	take := func(n int) ([]byte, error) {
		// n is derived from a length field, so on a 32-bit build a length
		// past MaxInt32 arrives here negative.
		if n < 0 || len(data)-off < n {
			return nil, fmt.Errorf("gocql: truncated schema extension: want %d bytes at offset %d, have %d", n, off, len(data)-off)
		}
		b := data[off : off+n]
		off += n
		return b, nil
	}
	takeString := func() (string, error) {
		b, err := take(4)
		if err != nil {
			return "", err
		}
		b, err = take(int(binary.LittleEndian.Uint32(b)))
		return string(b), err
	}
	b, err := take(4)
	if err != nil {
		return nil, err
	}
	size := binary.LittleEndian.Uint32(b)
	// An entry is two length fields plus their payloads, so it cannot be
	// shorter than 8 bytes.
	if maxEntries := uint64(len(data)-off) / 8; uint64(size) > maxEntries {
		return nil, fmt.Errorf("gocql: corrupt schema extension: claims %d entries, only %d fit in the remaining %d bytes", size, maxEntries, len(data)-off)
	}
	m := make(map[string]string, size)
	for range size {
		key, err := takeString()
		if err != nil {
			return nil, err
		}
		value, err := takeString()
		if err != nil {
			return nil, err
		}
		m[key] = value
	}
	return m, nil
}
