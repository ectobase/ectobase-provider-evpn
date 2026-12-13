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

// Leader-election timings, as controller-runtime's defaults, set
// explicitly: leading compares with RenewDeadline.
const (
	LeaseDuration = 15 * time.Second
	RenewDeadline = 10 * time.Second
	RetryPeriod   = 2 * time.Second
)

// renewLock is the elector's lock, which notes when the last successful
// write of the Lease with this process as holder began. Another candidate
// takes the Lease over only LeaseDuration after it observed that write,
// which it cannot observe before the write began: so while less than
// RenewDeadline (< LeaseDuration) has passed on this process's monotonic
// clock since then, no one else leads, whatever happened meanwhile (a
// pause included).
type renewLock struct {
	resourcelock.Interface
	renewDeadline time.Duration
	// now is time.Now (tests replace it).
	now func() time.Time

	mu        sync.Mutex
	lastRenew time.Time
}

func newRenewLock(inner resourcelock.Interface) *renewLock {
	return &renewLock{Interface: inner, renewDeadline: RenewDeadline, now: time.Now}
}

func (l *renewLock) Create(ctx context.Context, ler resourcelock.LeaderElectionRecord) error {
	return l.note(ler, func() error { return l.Interface.Create(ctx, ler) })
}

func (l *renewLock) Update(ctx context.Context, ler resourcelock.LeaderElectionRecord) error {
	return l.note(ler, func() error { return l.Interface.Update(ctx, ler) })
}

func (l *renewLock) note(ler resourcelock.LeaderElectionRecord, write func() error) error {
	began := l.now()
	err := write()
	if err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if ler.HolderIdentity == l.Identity() {
		l.lastRenew = began
	} else {
		l.lastRenew = time.Time{} // released
	}
	return nil
}

// leading fails unless the process's last renewal of the Lease began less
// than the renew deadline ago.
func (l *renewLock) leading() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.lastRenew.IsZero() {
		return errors.New("the leader-election Lease is not this process's")
	}
	if since := l.now().Sub(l.lastRenew); since >= l.renewDeadline {
		return fmt.Errorf("the leader-election Lease was last renewed %s ago, past the renew deadline %s", since.Round(time.Millisecond), l.renewDeadline)
	}
	return nil
}
