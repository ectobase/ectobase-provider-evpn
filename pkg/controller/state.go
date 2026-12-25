// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/ectobase/ectobase/pkg/providercell"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
)

// retryInterval is how long what waits for an API server waits between two
// attempts.
const retryInterval = 2 * time.Second

// errStateElsewhere refuses to lead a fabric whose state is in central.
var errStateElsewhere = errors.New("controller: the state API is empty, and central holds this fabric's state")

// epochIn reads the FabricEpoch in namespace through c. An API server without
// the CRD has none.
func epochIn(ctx context.Context, c client.Client, namespace string) (*evpnv1alpha1.FabricEpoch, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	e := &evpnv1alpha1.FabricEpoch{}
	err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: evpnv1alpha1.FabricEpochName}, e)
	switch {
	case err == nil:
		return e, nil
	case apierrors.IsNotFound(err), meta.IsNoMatchError(err):
		return nil, nil
	}
	return nil, err
}

// checkState lets a state API without a FabricEpoch, which no leader ever
// used, pass for a new fabric only once central said that it has no
// FabricEpoch either. A state API that is empty by mistake would lose every
// fence and delegation: each subject would look like one nobody ever held.
// Central's answer is needed for this once in the life of a fabric; until it
// comes, nobody serves.
func (l *leader) checkState(ctx context.Context) error {
	for {
		e, err := epochIn(ctx, l.state, l.o.Namespace)
		if err != nil {
			return fmt.Errorf("controller: reading the FabricEpoch in the state API: %w", err)
		}
		if e != nil {
			return nil
		}
		old, err := epochIn(ctx, l.central, l.o.Namespace)
		switch name := l.o.Namespace + "/" + evpnv1alpha1.FabricEpochName; {
		case err != nil:
			l.o.Log.Error("not serving yet: the state API has no FabricEpoch, and whether central has the state of this fabric is not known", "fabricEpoch", name, "error", err)
		case old != nil:
			return fmt.Errorf("%w: FabricEpoch %s exists in central (epoch %d) and not in the API server of --state-kubeconfig: move every FabricSubject and the FabricEpoch of namespace %s there, or, if the fabric really starts anew, delete the FabricEpoch in central",
				errStateElsewhere, name, old.Spec.Epoch, l.o.Namespace)
		default:
			l.o.Log.Info("neither the state API nor central has a FabricEpoch: a new fabric", "fabricEpoch", name)
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(retryInterval):
		}
	}
}

// keep runs what serves central until ctx is done: again when it ended, and only
// then, as central being away ends nothing else of the leader's part.
func (l *leader) keep(ctx context.Context, what string, run func(context.Context) error) {
	for {
		err := run(ctx)
		if ctx.Err() != nil {
			return
		}
		l.o.Log.Error(what+" ended; starting it again", "error", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(retryInterval):
		}
	}
}

// settled is how long a networkprovider that ended before must run to count as
// ready: longer than controller-runtime waits for an informer (2 minutes), as that
// is when one that may not list something ends.
const settled = 3 * time.Minute

// service tells whether the networkprovider serves: not from when it ended with an
// error until its next run has settled.
type service struct {
	mu sync.Mutex
	// err is why it ended last, nil if it never did; since is when it was
	// started after that, zero while it is not running.
	err   error
	since time.Time
}

func (s *service) begins() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.since = time.Now()
}

// ended notes the end of a run that ctx was for: none if ctx is done.
func (s *service) ended(ctx context.Context, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.since = time.Time{}
	if ctx.Err() != nil {
		s.err = nil
	} else if s.err = err; err == nil {
		s.err = errors.New("it ended without an error")
	}
}

// ready is the readiness probe's check. A standby and a frozen leader are ready.
func (s *service) ready(*http.Request) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err == nil || (!s.since.IsZero() && time.Since(s.since) >= settled) {
		return nil
	}
	return fmt.Errorf("the networkprovider does not serve, or not for long enough to tell: it ended with: %w", s.err)
}

// runNetworks runs the Network controller, on central, with a manager of its own.
func (l *leader) runNetworks(ctx context.Context) error {
	mgr, err := ctrl.NewManager(l.o.Config, ctrl.Options{
		Scheme:     Scheme(),
		Metrics:    metricsserver.Options{BindAddress: "0"},
		Controller: config.Controller{SkipNameValidation: ptr.To(true)},
	})
	if err != nil {
		return err
	}
	if err := (&NetworkReconciler{Client: mgr.GetClient(), Reader: l.central, VNIs: l.o.VNIs, FabricMTU: l.o.FabricMTU,
		Hooks: l.hooks, CollectInterval: l.o.CollectInterval}).SetupWithManager(mgr); err != nil {
		return err
	}
	return mgr.Start(ctx)
}

// cellsID tells one set of cells from another (FabricEpochSpec.Cells): a hash of
// their names and UIDs, in any order; empty for none.
func cellsID(cells []providercell.Cell) string {
	if len(cells) == 0 {
		return ""
	}
	var ids []string
	for _, c := range cells {
		ids = append(ids, c.Name+"/"+string(c.UID))
	}
	slices.Sort(ids)
	sum := sha256.Sum256([]byte(strings.Join(ids, "\n")))
	return hex.EncodeToString(sum[:8])
}

// standbyInterval is how often a replica that does not lead compares its cells
// with the leader's.
const standbyInterval = time.Minute

// standby says, on a replica that does not lead, when the leader serves other
// cells than it would: one election covers the process, so a second one with
// other cells never serves them. It only says so, as during a change of the
// configuration the replicas differ for a while.
type standby struct{ l *leader }

func (standby) NeedLeaderElection() bool { return false }

func (s standby) Start(ctx context.Context) error {
	t := time.NewTicker(standbyInterval)
	defer t.Stop()
	for {
		if s.l.leading() != nil {
			s.compare(ctx)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

// compare reports whether the leader serves this replica's cells, or cannot
// tell.
func (s standby) compare(ctx context.Context) bool {
	own := cellsID(s.l.o.Cells)
	e, err := epochIn(ctx, s.l.state, s.l.o.Namespace)
	if err != nil || e == nil || e.Spec.Cells == own {
		return true
	}
	s.l.o.Log.Error("the leader serves other cells than this process has in its --cells-config, and nobody serves this one's while it leads: every replica needs the same file, and one process per cell is not supported",
		"leaders", e.Spec.Cells, "own", own)
	return false
}
