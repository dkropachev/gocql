// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package routing

import (
	"errors"
	"io"
	"math"

	"github.com/scylladb/gocql/v2/cql"
	"github.com/scylladb/gocql/v2/internal/link"
	"github.com/scylladb/gocql/v2/internal/murmur"
	"github.com/scylladb/gocql/v2/internal/wire"
)

// PartitionKey is a request's encoded partition key: the bytes a
// TokenPartitioner hashes. For a composite key it is the components, each
// with its length and a terminator, as the server encodes it.
//
// The zero PartitionKey has no components.
type PartitionKey struct{ state partitionKeyState }

// partitionKeyState is the key's bytes. The engine builds it through the
// mirror in internal/routing.
type partitionKeyState struct {
	chain wire.Chain
}

// NewPartitionKey returns the partition key of components, the encoded
// values of a table's partition key columns in order, as a session builds it
// for a request: a single component as its bytes, a composite key as each
// component's 16-bit length, bytes and a zero byte. The key holds a copy of
// the components. Hand it to a TokenPartitioner, such as
// Murmur3Partitioner(), to compute a token from raw key bytes without a
// snapshot; metadata.Snapshot.Token computes it from typed values and the
// table's loaded schema. It fails with a cql.ValidationError whose Field is
// "NewPartitionKey" when a component of a composite key exceeds 65535
// bytes, which no request can bind.
func NewPartitionKey(components ...[]byte) (PartitionKey, error) {
	var b []byte
	if len(components) == 1 {
		b = append([]byte(nil), components[0]...)
	} else {
		for _, c := range components {
			if len(c) > 65535 {
				return PartitionKey{}, &cql.ValidationError{Field: "NewPartitionKey", Err: errors.New("composite component exceeds 65535 bytes")}
			}
			b = append(b, byte(len(c)>>8), byte(len(c)))
			b = append(b, c...)
			b = append(b, 0)
		}
	}
	chain, err := wire.NewChain(wire.Borrow(b))
	if err != nil {
		return PartitionKey{}, err
	}
	return PartitionKey{state: partitionKeyState{chain: chain}}, nil
}

// Len returns the key's length in bytes.
func (k PartitionKey) Len() int { return int(k.state.chain.Len()) }

// ForEach calls fn with the key's bytes, in order, in one or more pieces.
func (k PartitionKey) ForEach(fn func(cql.Bytes) error) error {
	if fn == nil {
		return &cql.ValidationError{Field: "PartitionKey.ForEach", Err: errors.New("nil visitor")}
	}
	return k.state.chain.Each(func(s wire.Span) error { return fn(cql.BorrowBytes(s.Bytes())) })
}

// WriteTo writes the key's bytes to w, as io.WriterTo does, so that a
// TokenPartitioner can hash the key with a hash.Hash in one call. It returns
// the bytes written and the first error of w.
func (k PartitionKey) WriteTo(w io.Writer) (int64, error) {
	if w == nil {
		return 0, &cql.ValidationError{Field: "PartitionKey.WriteTo", Err: errors.New("nil writer")}
	}
	var n int64
	err := k.state.chain.Each(func(s wire.Span) error {
		m, err := w.Write(s.Bytes())
		n += int64(m)
		return err
	})
	return n, err
}

var _ io.WriterTo = PartitionKey{}

// TokenPartitioner computes the token of a partition key.
type TokenPartitioner interface {
	// Token returns the token of the key.
	Token(PartitionKey) (int64, error)
}

// TokenPartitionerFunc adapts a function to TokenPartitioner.
type TokenPartitionerFunc func(PartitionKey) (int64, error)

// Token calls f.
func (f TokenPartitionerFunc) Token(key PartitionKey) (int64, error) { return f(key) }

// Murmur3Partitioner returns the partitioner of Murmur3Partitioner tables,
// the default. Every call returns the same comparable value; the driver hashes
// keys of this partitioner without building a PartitionKey.
func Murmur3Partitioner() TokenPartitioner { return murmur3Partitioner{} }

// CDCPartitioner returns the partitioner of ScyllaDB's CDC log tables. The
// driver picks it for a table whose partitioner class names it, so on
// Cassandra, which has no such tables, it is never used.
func CDCPartitioner() TokenPartitioner { return cdcPartitioner{} }

type murmur3Partitioner struct{}

// The engine hashes keys of the built-in Murmur3 partitioner itself, without
// building a PartitionKey; it asks through internal/link whether a
// partitioner is that one.
func init() {
	link.Set(link.IsMurmur3Partitioner, func(p TokenPartitioner) bool {
		_, ok := p.(murmur3Partitioner)
		return ok
	})
}

func (murmur3Partitioner) Token(k PartitionKey) (int64, error) {
	var hash murmur.Stream
	err := k.state.chain.Each(func(s wire.Span) error { _, err := hash.Write(s.Bytes()); return err })
	token := hash.Sum64()
	if token == math.MinInt64 {
		token = math.MaxInt64
	}
	return token, err
}

type cdcPartitioner struct{}

func (cdcPartitioner) Token(k PartitionKey) (int64, error) {
	if k.Len() < 8 {
		return math.MinInt64, nil
	}
	var n uint64
	remaining := 8
	e := k.state.chain.Each(func(s wire.Span) error {
		for _, b := range s.Bytes() {
			if remaining == 0 {
				break
			}
			n = n<<8 | uint64(b)
			remaining--
		}
		return nil
	})
	v := int64(n)
	if v == math.MinInt64 {
		v = math.MaxInt64
	}
	return v, e
}
