// Copyright 2026 The Gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

// Package event holds the cluster events a session delivers through
// gocql.Session.Subscribe.
package event

import (
	"context"
	"iter"

	"github.com/scylladb/gocql/v2/internal/link"
)

// Subscription owns a bounded queue of events. An event that finds the queue
// full discards the queued events, and one KindOverflow event, whose
// Generation is the highest discarded one, takes their place: with
// ChangeResync, or with the change of the session's own Overflow event when
// that is what found the queue full. The subscription stays open and keeps
// delivering. An Overflow event the session raises while the queue has room,
// such as ChangeControlResync, queues behind the events before it. Read
// Session.Metadata again after an Overflow event to catch up.
// gocql.Session.Subscribe makes one; a nil or zero Subscription is closed:
// its Events queue is closed and empty.
//
// The subscription closes on its own Close and when its session shuts
// down; Err tells which.
type Subscription struct {
	events <-chan Event
	close  func()
	err    func() error
}

// The session creates subscriptions through internal/link.
func init() {
	link.Set(link.NewSubscription, func(events <-chan Event, close func(), err func() error) *Subscription {
		return &Subscription{events: events, close: close, err: err}
	})
}

// Events returns the subscription's queue. It is closed when the
// subscription closes: by Close, or when the session shuts down.
func (s *Subscription) Events() <-chan Event {
	if s == nil || s.events == nil {
		return closedEvents
	}
	return s.events
}

// closedEvents is the queue of a nil or zero Subscription.
var closedEvents = func() <-chan Event {
	c := make(chan Event)
	close(c)
	return c
}()

// Close stops the subscription and closes its queue. It is idempotent.
func (s *Subscription) Close() {
	if s != nil && s.close != nil {
		s.close()
	}
}

// Err returns why the subscription closed: cqlerr.ErrClosed when its session
// shut down, and nil after its own Close, or while it is open. Read it once
// the Events queue is closed, to tell a session shutdown from a Close.
func (s *Subscription) Err() error {
	if s == nil || s.err == nil {
		return nil
	}
	return s.err()
}

// All returns the subscription's events, in order, for a range loop. The
// sequence ends when ctx ends or the subscription closes; Err tells whether
// the session shut down. A nil ctx is context.Background: the sequence ends
// only when the subscription closes. Breaking out of the loop does not close
// the subscription.
func (s *Subscription) All(ctx context.Context) iter.Seq[Event] {
	if ctx == nil {
		ctx = context.Background()
	}
	return func(yield func(Event) bool) {
		events := s.Events()
		done := ctx.Done()
		for {
			if ctx.Err() != nil {
				return
			}
			select {
			case <-done:
				return
			case e, ok := <-events:
				if !ok || !yield(e) {
					return
				}
			}
		}
	}
}
