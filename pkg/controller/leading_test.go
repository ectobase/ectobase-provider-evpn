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
	l := &renewLock{Interface: inner, renewDeadline: 10 * time.Second, now: func() time.Time { return now }}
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
