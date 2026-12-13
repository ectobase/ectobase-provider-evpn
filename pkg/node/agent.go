// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package node

import (
	"context"
	"log/slog"
	"maps"
	"net/netip"
	"slices"
	"time"

	"github.com/ectobase/ectobase-provider-evpn/pkg/dataplane"
	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
)

// Receiver is the agent's view of the fabric: a receive-only speaker.
type Receiver interface {
	Routes(ctx context.Context) ([]routes.Route, error)
	Synced(ctx context.Context) (bool, error)
	Watch(ctx context.Context, fn func()) error
}

// Agent keeps the kernel's FDB as the fabric's routes call for.
type Agent struct {
	Node      *Node
	Fabric    Receiver
	Dataplane dataplane.Dataplane
	VTEP      netip.Addr
	// Interval is how often it reconciles whatever happened. Default 10 s.
	Interval time.Duration
	Log      *slog.Logger

	kick chan struct{}
}

// Run reconciles on every route or session change, every local attachment
// change and every Interval, until ctx is done.
func (a *Agent) Run(ctx context.Context) error {
	if a.Interval <= 0 {
		a.Interval = 10 * time.Second
	}
	a.kick = make(chan struct{}, 1)
	a.Node.OnChange(a.Kick)
	if err := a.Fabric.Watch(ctx, a.Kick); err != nil {
		return err
	}
	t := time.NewTicker(a.Interval)
	defer t.Stop()
	for {
		if err := a.Reconcile(ctx); err != nil {
			a.log().Warn("reconciling the FDB", "error", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-a.kick:
		case <-t.C:
		}
	}
}

// Kick asks for a reconcile soon.
func (a *Agent) Kick() {
	select {
	case a.kick <- struct{}{}:
	default:
	}
}

// Reconcile writes every local VNI's FDB the routes call for. While the
// fabric is not synced (no session with a reflector that sent its
// End-of-RIB: a reflector outage, a restart of the agent) it changes
// nothing: the kernel keeps forwarding as it was programmed.
func (a *Agent) Reconcile(ctx context.Context) error {
	synced, err := a.Fabric.Synced(ctx)
	if err != nil || !synced {
		return err
	}
	rs, err := a.Fabric.Routes(ctx)
	if err != nil {
		return err
	}
	want := dataplane.Desired(a.VTEP, a.Node.Locals(), rs)
	for _, vni := range slices.Sorted(maps.Keys(want)) {
		have, err := a.Dataplane.ReadFDB(vni)
		if err != nil {
			return err
		}
		if have.Equal(want[vni]) {
			continue
		}
		if err := a.Dataplane.WriteFDB(vni, have, want[vni]); err != nil {
			return err
		}
		a.log().Debug("programmed the FDB", "vni", vni, "flood", want[vni].Flood, "unicast", want[vni].Unicast)
	}
	return nil
}

func (a *Agent) log() *slog.Logger {
	if a.Log == nil {
		return slog.New(slog.DiscardHandler)
	}
	return a.Log
}
