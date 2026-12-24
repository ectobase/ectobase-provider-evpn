// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package node

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/netip"
	"slices"
	"sync"
	"time"

	"github.com/ectobase/ectobase-provider-evpn/pkg/dataplane"
	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
)

// Receiver is the agent's view of the fabric: a receive-only speaker.
type Receiver interface {
	// View returns the fabric's routes and whether that is all of them. A route
	// is missing from a synced view only if the fabric does not have it: a
	// receiver that cannot tell returns an error.
	View(ctx context.Context) (rs []routes.Route, synced bool, err error)
	Synced(ctx context.Context) (bool, error)
	Watch(ctx context.Context, fn func()) error
}

// syncPoll is how often an unsynced agent asks whether the fabric is
// synced: becoming synced (a reflector's End-of-RIB) is no event of the
// fabric's.
const syncPoll = 250 * time.Millisecond

// Agent keeps the kernel's FDB as the fabric's routes call for.
type Agent struct {
	Node      *Node
	Fabric    Receiver
	Dataplane dataplane.Dataplane
	VTEP      netip.Addr
	// Interval is how often it reconciles whatever happened, and repairs
	// the Node (Node.Repair). Default 10 s.
	Interval time.Duration
	Log      *slog.Logger

	once sync.Once
	kick chan struct{}
}

func (a *Agent) init() { a.once.Do(func() { a.kick = make(chan struct{}, 1) }) }

// Run reconciles on every route or session change, every local attachment
// change, as soon as the fabric is synced, and every Interval, until ctx
// is done. The Node may serve before Run starts: Run reconciles first.
func (a *Agent) Run(ctx context.Context) error {
	a.init()
	interval := a.Interval
	if interval <= 0 {
		interval = 10 * time.Second
	}
	a.Node.OnChange(a.Kick)
	if err := a.Fabric.Watch(ctx, a.Kick); err != nil {
		return err
	}
	tick := time.NewTicker(interval)
	defer tick.Stop()
	poll := time.NewTicker(syncPoll)
	defer poll.Stop()
	for {
		synced, err := a.reconcile(ctx)
		if err != nil {
			a.log().Warn("reconciling the FDB", "error", err)
		}
	wait:
		for {
			select {
			case <-ctx.Done():
				return nil
			case <-a.kick:
				break wait
			case <-tick.C:
				if err := a.Node.Repair(); err != nil {
					a.log().Error("repairing attachments", "error", err)
				}
				break wait
			case <-poll.C:
				if synced {
					continue
				}
				if now, err := a.Fabric.Synced(ctx); err == nil && now {
					break wait
				}
			}
		}
	}
}

// Kick asks for a reconcile soon. It may be called before Run.
func (a *Agent) Kick() {
	a.init()
	select {
	case a.kick <- struct{}{}:
	default:
	}
}

// Reconcile writes every local VNI's FDB the routes call for. While the
// fabric is not synced (no session with a reflector that sent its
// End-of-RIB: a reflector outage, a restart of the agent) it changes
// nothing: the kernel keeps forwarding as it was programmed. Each VNI is
// reconciled on its own: one that fails stops no other, and the failures
// are returned together.
func (a *Agent) Reconcile(ctx context.Context) error {
	_, err := a.reconcile(ctx)
	return err
}

func (a *Agent) reconcile(ctx context.Context) (synced bool, err error) {
	rs, synced, err := a.Fabric.View(ctx)
	if err != nil || !synced {
		return false, err
	}
	want := dataplane.Desired(a.VTEP, a.Node.Locals(), rs)
	var errs []error
	for _, vni := range slices.Sorted(maps.Keys(want)) {
		if err := a.write(vni, want[vni]); err != nil {
			errs = append(errs, fmt.Errorf("VNI %d: %w", vni, err))
		}
	}
	return true, errors.Join(errs...)
}

func (a *Agent) write(vni uint32, want dataplane.FDB) error {
	have, err := a.Dataplane.ReadFDB(vni)
	if err != nil {
		return err
	}
	if have.Equal(want) {
		return nil
	}
	if err := a.Dataplane.WriteFDB(vni, have, want); err != nil {
		if want.Checked && !have.Checked {
			return fmt.Errorf("its senders stay unchecked until every entry is written, so any host of the fabric may send into it under any MAC: %w", err)
		}
		return err
	}
	a.log().Debug("programmed the FDB", "vni", vni, "flood", want.Flood, "unicast", want.Unicast, "ports", want.Ports)
	return nil
}

func (a *Agent) log() *slog.Logger {
	if a.Log == nil {
		return slog.New(slog.DiscardHandler)
	}
	return a.Log
}
