// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package metadata

import (
	"github.com/scylladb/gocql/v2/internal/link"
	"github.com/scylladb/gocql/v2/metadata"
)

// ColumnMetadataStorage is the state the schema loader keeps on a
// metadata.Column: its position in the partition key or among the
// clustering columns, which orders Table.PartitionKey and
// Table.ClusteringColumns.
type ColumnMetadataStorage struct {
	InternalPosition int
}

// columnRep mirrors metadata.Column.
type columnRep struct {
	Keyspace        string
	Table           string
	Name            string
	Type            string
	privateStorage  ColumnMetadataStorage
	Kind            metadata.ColumnKind
	ClusteringOrder metadata.ColumnOrder
}

// ColumnMetadataData returns the loader's state on v.
func ColumnMetadataData(v *metadata.Column) *ColumnMetadataStorage {
	return &link.Mirror[columnRep](v).privateStorage
}
