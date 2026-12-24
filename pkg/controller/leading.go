// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

// LeaseDuration is the default of Options.LeaseDuration. The renew deadline and
// the retry period follow from it (10 s and 2 s): these are controller-runtime's
// defaults.
const LeaseDuration = 15 * time.Second

func renewDeadline(lease time.Duration) time.Duration { return lease * 2 / 3 }
func retryPeriod(lease time.Duration) time.Duration   { return lease * 2 / 15 }

// renewLock is the elector's lock, which notes when the last successful
// write of the Lease with this process as holder began. Another candidate
// takes the Lease over only the lease duration after it observed that write,
// which it cannot observe before the write began: so while less than
// the renew deadline (< the lease duration) has passed since then, no one else
// leads, whatever happened meanwhile (a pause included).
//
// "Passed" is measured on two clocks, and both must be under the
// deadline. The monotonic clock is immune to the wall clock being set,
// but on Linux (CLOCK_MONOTONIC) it stands still while the machine is
// suspended, as a suspended or live-snapshotted VM is: the other
// candidates' clocks run on. The wall clock runs on through a suspend
// (once the guest's clock is synced again on resume). A wall clock set
// back only shortens its delta, which the monotonic clock still bounds;
// one set forward makes the process refuse verbs until its next renewal,
// which is safe.
type renewLock struct {
	resourcelock.Interface
	renewDeadline time.Duration
	// now reads the monotonic clock and wall the wall clock: time.Now,
	// and time.Now without its monotonic reading (tests replace them).
	now  func() time.Time
	wall func() time.Time

	mu            sync.Mutex
	lastRenew     time.Time
	lastRenewWall time.Time
	// other is the holder the Lease was last read with, if not this process.
	other string
}

func newRenewLock(inner resourcelock.Interface, deadline time.Duration) *renewLock {
	return &renewLock{Interface: inner, renewDeadline: deadline, now: time.Now, wall: func() time.Time { return time.Now().Round(0) }}
}

func (l *renewLock) Get(ctx context.Context) (*resourcelock.LeaderElectionRecord, []byte, error) {
	r, raw, err := l.Interface.Get(ctx)
	if err == nil {
		l.mu.Lock()
		defer l.mu.Unlock()
		if l.other = r.HolderIdentity; l.other == l.Identity() {
			l.other = ""
		}
	}
	return r, raw, err
}

// holder is who took the Lease after this process, "" if nobody is known to have.
func (l *renewLock) holder() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.other
}

func (l *renewLock) Create(ctx context.Context, ler resourcelock.LeaderElectionRecord) error {
	return l.note(ler, func() error { return l.Interface.Create(ctx, ler) })
}

func (l *renewLock) Update(ctx context.Context, ler resourcelock.LeaderElectionRecord) error {
	return l.note(ler, func() error { return l.Interface.Update(ctx, ler) })
}

func (l *renewLock) note(ler resourcelock.LeaderElectionRecord, write func() error) error {
	began, beganWall := l.now(), l.wall()
	err := write()
	if err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if ler.HolderIdentity == l.Identity() {
		l.lastRenew, l.lastRenewWall, l.other = began, beganWall, ""
	} else {
		l.lastRenew, l.lastRenewWall = time.Time{}, time.Time{} // released
	}
	return nil
}

// leading fails unless the process's last renewal of the Lease began less
// than the renew deadline ago, by the monotonic and by the wall clock.
func (l *renewLock) leading() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.lastRenew.IsZero() {
		return errors.New("the leader-election Lease is not this process's")
	}
	if since := l.now().Sub(l.lastRenew); since >= l.renewDeadline {
		return fmt.Errorf("the leader-election Lease was last renewed %s ago, past the renew deadline %s", since.Round(time.Millisecond), l.renewDeadline)
	}
	if since := l.wall().Sub(l.lastRenewWall); since >= l.renewDeadline {
		return fmt.Errorf("the leader-election Lease was last renewed %s ago by the wall clock (the machine was suspended, or its clock set forward), past the renew deadline %s", since.Round(time.Millisecond), l.renewDeadline)
	}
	return nil
}
