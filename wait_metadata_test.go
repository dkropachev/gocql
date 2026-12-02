// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

package gocql

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/scylladb/gocql/v2/cqlerr"
	implCluster "github.com/scylladb/gocql/v2/internal/cluster"
	implSession "github.com/scylladb/gocql/v2/internal/session"
	"github.com/scylladb/gocql/v2/metadata"
)

// TestWaitMetadataWakesOnPublication checks that WaitMetadata sees a
// snapshot published without any event, as a refresh or a learned tablet
// publishes one, and returns cqlerr.ErrClosed once the session closes.
func TestWaitMetadataWakesOnPublication(t *testing.T) {
	core := new(implCluster.Core)
	s := (*Session)(implSession.InternalWrapSession(core))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if !core.PublishV2Metadata() {
		t.Fatal("first publication failed")
	}
	first := s.Metadata().Generation()
	checked := make(chan struct{}, 1)
	result := make(chan *metadata.Snapshot, 1)
	go func() {
		m, err := s.WaitMetadata(ctx, func(m *metadata.Snapshot) bool {
			select {
			case checked <- struct{}{}:
			default:
			}
			return m.Generation() > first
		})
		if err != nil {
			t.Error(err)
		}
		result <- m
	}()
	<-checked
	if !core.PublishV2Metadata() {
		t.Fatal("second publication failed")
	}
	if m := <-result; m.Generation() <= first {
		t.Fatalf("WaitMetadata returned generation %d, want above %d", m.Generation(), first)
	}

	closed := make(chan error, 1)
	go func() {
		_, err := s.WaitMetadata(ctx, func(*metadata.Snapshot) bool { return false })
		closed <- err
	}()
	core.CloseV2Peripheral()
	if err := <-closed; !errors.Is(err, cqlerr.ErrClosed) {
		t.Fatalf("WaitMetadata on a closing session = %v, want cqlerr.ErrClosed", err)
	}
}
