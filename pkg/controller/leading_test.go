// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"testing"
	"time"

	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

// fakeLock is a resourcelock.Interface whose writes succeed unless fail
// is set.
type fakeLock struct {
	resourcelock.Interface
	fail error
}

func (f *fakeLock) Identity() string { return "me" }
func (f *fakeLock) Create(context.Context, resourcelock.LeaderElectionRecord) error {
	return f.fail
}
func (f *fakeLock) Update(context.Context, resourcelock.LeaderElectionRecord) error {
	return f.fail
}

// TestLeadingNeedsARecentRenewal (re-review I1): the process leads only
// while its last successful renewal of the Lease as holder began less than
// the renew deadline ago, so a process paused past it refuses verbs on
// waking, before its leader election noticed.
func TestLeadingNeedsARecentRenewal(t *testing.T) {
	now := time.Unix(1000, 0)
	inner := &fakeLock{}
	l := &renewLock{Interface: inner, renewDeadline: 10 * time.Second, now: func() time.Time { return now }, wall: func() time.Time { return now }}
	if l.leading() == nil {
		t.Fatal("leading before the Lease was ever taken")
	}
	ctx := context.Background()
	if err := l.Create(ctx, resourcelock.LeaderElectionRecord{HolderIdentity: "me"}); err != nil {
		t.Fatal(err)
	}
	now = now.Add(9 * time.Second)
	if err := l.leading(); err != nil {
		t.Fatalf("9 s after taking the Lease: %v", err)
	}
	now = now.Add(2 * time.Second)
	if l.leading() == nil {
		t.Fatal("leading 11 s after the last renewal (a pause)")
	}
	if err := l.Update(ctx, resourcelock.LeaderElectionRecord{HolderIdentity: "me"}); err != nil {
		t.Fatal(err)
	}
	if err := l.leading(); err != nil {
		t.Fatalf("after a renewal: %v", err)
	}
	inner.fail = errors.New("timeout")
	now = now.Add(5 * time.Second)
	_ = l.Update(ctx, resourcelock.LeaderElectionRecord{HolderIdentity: "me"})
	if err := l.leading(); err != nil {
		t.Fatalf("a failed renewal 5 s after the last: %v", err)
	}
	now = now.Add(6 * time.Second)
	if l.leading() == nil {
		t.Fatal("leading 11 s after the last successful renewal")
	}
	inner.fail = nil
	_ = l.Update(ctx, resourcelock.LeaderElectionRecord{HolderIdentity: "me"})
	_ = l.Update(ctx, resourcelock.LeaderElectionRecord{HolderIdentity: ""}) // released
	if l.leading() == nil {
		t.Fatal("leading after the Lease was released")
	}
}

// TestLeadingNoticesASuspend: a VM suspended past the renew deadline
// wakes with its monotonic clock where it stopped (CLOCK_MONOTONIC stands
// still while suspended) but its wall clock past it: the process does not
// lead. A wall clock set back does not make it lead longer than its
// monotonic clock allows.
func TestLeadingNoticesASuspend(t *testing.T) {
	mono, wall := time.Unix(1000, 0), time.Unix(5000, 0)
	l := &renewLock{Interface: &fakeLock{}, renewDeadline: 10 * time.Second,
		now: func() time.Time { return mono }, wall: func() time.Time { return wall }}
	ctx := context.Background()
	if err := l.Create(ctx, resourcelock.LeaderElectionRecord{HolderIdentity: "me"}); err != nil {
		t.Fatal(err)
	}
	mono, wall = mono.Add(time.Second), wall.Add(time.Second)
	if err := l.leading(); err != nil {
		t.Fatalf("1 s after taking the Lease: %v", err)
	}
	wall = wall.Add(time.Minute) // suspended for a minute
	if l.leading() == nil {
		t.Fatal("leading after a minute's suspend that the monotonic clock did not see")
	}
	if err := l.Update(ctx, resourcelock.LeaderElectionRecord{HolderIdentity: "me"}); err != nil {
		t.Fatal(err)
	}
	if err := l.leading(); err != nil {
		t.Fatalf("after a renewal: %v", err)
	}
	wall = wall.Add(-time.Hour) // set back
	mono = mono.Add(9 * time.Second)
	if err := l.leading(); err != nil {
		t.Fatalf("9 s after the renewal, the wall clock set back: %v", err)
	}
	mono = mono.Add(2 * time.Second)
	if l.leading() == nil {
		t.Fatal("leading 11 s after the renewal by the monotonic clock, the wall clock set back")
	}
}
