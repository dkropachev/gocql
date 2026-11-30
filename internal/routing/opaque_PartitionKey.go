// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package routing

import (
	"github.com/scylladb/gocql/v2/internal/cqltype"
	"github.com/scylladb/gocql/v2/internal/link"
	"github.com/scylladb/gocql/v2/internal/wire"
	"github.com/scylladb/gocql/v2/routing"
)

// PartitionKeyState mirrors the bytes of a routing.PartitionKey.
type PartitionKeyState struct {
	chain wire.Chain
}

// EncodePartitionKey returns the partition key of components, encoded as
// InternalNewPartitionKey encodes a request's: a single component as its
// bytes, a composite one as each component's 16-bit length, bytes and a
// zero byte. The key holds a copy of the components. It fails when a component of a composite key exceeds 65535
// bytes.
func EncodePartitionKey(components ...[]byte) (routing.PartitionKey, error) {
	if len(components) == 1 {
		chain, err := wire.NewChain(wire.Borrow(append([]byte(nil), components[0]...)))
		return *NewPartitionKey(PartitionKeyState{chain: chain}), err
	}
	var b []byte
	for _, c := range components {
		if len(c) > 65535 {
			return routing.PartitionKey{}, cqltype.TypeValidation("partition key", "composite component exceeds 65535 bytes")
		}
		b = append(b, byte(len(c)>>8), byte(len(c)))
		b = append(b, c...)
		b = append(b, 0)
	}
	chain, err := wire.NewChain(wire.Borrow(b))
	return *NewPartitionKey(PartitionKeyState{chain: chain}), err
}

// partitionKeyRep mirrors routing.PartitionKey.
type partitionKeyRep struct{ state PartitionKeyState }

// PartitionKeyData returns the bytes of v.
func PartitionKeyData(v *routing.PartitionKey) *PartitionKeyState {
	return &link.Mirror[partitionKeyRep](v).state
}

// NewPartitionKey returns a partition key of v's bytes.
func NewPartitionKey(v PartitionKeyState) *routing.PartitionKey {
	k := new(routing.PartitionKey)
	link.Mirror[partitionKeyRep](k).state = v
	return k
}
