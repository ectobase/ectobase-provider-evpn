// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/providercell"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/internal/bgptest"
	"github.com/ectobase/ectobase-provider-evpn/internal/centraltest"
	"github.com/ectobase/ectobase-provider-evpn/pkg/controller"
	"github.com/ectobase/ectobase-provider-evpn/pkg/evpncontext"
	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
	"github.com/ectobase/ectobase-provider-evpn/pkg/speaker"
)

const plugin = "evpn.ectobase.dev"

// replica starts one controller with the options every replica has, and
// returns what stops it and what it returned.
func replica(t *testing.T, o controller.Options) (stop func(), failed func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	var err error
	go func() {
		defer close(stopped)
		err = controller.Run(ctx, o)
	}()
	stop = func() {
		cancel()
		<-stopped
	}
	t.Cleanup(stop)
	return stop, func() error {
		select {
		case <-stopped:
			return fmt.Errorf("the controller stopped: %w", err)
		default:
			return nil
		}
	}
}

// machineReads counts a controller's lists and watches of Machines in central. A cached
// client would watch them.
type machineReads struct {
	mu             sync.Mutex
	lists, watches int
}

func (r *machineReads) seen() (lists, watches int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lists, r.watches
}

func (r *machineReads) count(next http.RoundTripper) http.RoundTripper {
	return roundTripper(func(req *http.Request) (*http.Response, error) {
		if strings.HasSuffix(req.URL.Path, "/machines") {
			r.mu.Lock()
			if req.URL.Query().Has("watch") {
				r.watches++
			} else {
				r.lists++
			}
			r.mu.Unlock()
		}
		return next.RoundTrip(req)
	})
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

// theCell is for a controller that knows cell from its start, as Kubernetes mounts the
// ConfigMap that an earlier one wrote. No ConfigMap is written here
// (TestACellRecoversWithoutCentral has that).
func theCell(t *testing.T) providercell.Config {
	t.Helper()
	c := cellsConfig(t, cell, "none")
	content, err := providercell.Encode([]providercell.Cell{cell.Known()})
	must(t, err)
	must(t, os.WriteFile(filepath.Join(c.KnownCells, providercell.KnownCellsKey), []byte(content), 0o600))
	return c
}

// cellsConfig is what the chart gives the controller to serve the cells: the certificate,
// here for s, the ConfigMap for the known ones, which it may update by its name, and what is mounted
// of that, still empty. It has the default rate of --cell-api-qps and --cell-api-burst.
func cellsConfig(t *testing.T, s *centraltest.Site, configMap string) providercell.Config {
	t.Helper()
	c := providercell.Config{CertificateDir: s.Provider, KnownCells: t.TempDir(), ConfigMap: types.NamespacedName{Namespace: runtimev1alpha1.ProviderNamespace, Name: configMap}}
	c.API.QPS, c.API.Burst = 50, 100
	return c
}

// TestACellRecoversWithoutCentral: central, with an API server of its own,
// delegates a Machine's interface to cell A, which it finds there while it runs. Then central goes, and stays away
// for the rest:
//   - the leader goes on, and serves the cell;
//   - a second replica with the same configuration, started while central is
//     away, takes over when the first stops;
//   - the cell loses the Machine's host, fences it, and runs the next epoch on
//     another host: its route is the only one.
//
// The provider's state is in the state API alone. Central back, the same
// process serves it again, and the Machine's subject goes with it and its delegation.
func TestACellRecoversWithoutCentral(t *testing.T) {
	ctx := context.Background()
	// Addresses that no other test has: central takes no cell with one at which another
	// cell's Fence cuts a host off.
	s, err := central.StartSite(ctx, "198.51.100.0/24")
	must(t, err)
	t.Cleanup(func() {
		if err := s.Stop(); err != nil {
			t.Errorf("stopping the cell: %v", err)
		}
	})
	ns := newNamespace(t, &metav1.ObjectMeta{GenerateName: "evpn-"})
	must(t, s.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}))

	link := centraltest.NewLink(t, provider)
	one, two := bgptest.Loopback(t), bgptest.Loopback(t)
	_, rrAddr := bgptest.RR(t, one, two)
	toCentral, machines := link.Config(provider), &machineReads{}
	toCentral.Wrap(machines.count)
	defer func() {
		if lists, watches := machines.seen(); lists == 0 || watches != 0 {
			t.Errorf("central's Machines were listed %d times and watched %d times: whether one exists has to be read live, not from a cache", lists, watches)
		}
	}()
	recv := bgptest.Loopback(t)
	fabricHost := bgptest.Speaker(t, speaker.Config{RouterID: recv, LocalAddress: recv, RRs: []string{rrAddr}, HoldTime: 9, KeepaliveInterval: 3})
	known := cellsConfig(t, s, "ectobase-evpn-known-cells")
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: known.ConfigMap.Namespace, Name: known.ConfigMap.Name}}
	must(t, central.Client.Create(ctx, cm))
	options := func(local string) controller.Options {
		return controller.Options{
			Config: rest.CopyConfig(toCentral), StateConfig: rest.CopyConfig(s.Config),
			Cells: known,
			VNIs:  controller.VNIRange{First: 1000, Last: 1099}, Namespace: ns, RuntimeEndpoint: "unix://" + t.TempDir() + "/rt.sock",
			Speaker:        speaker.Config{RouterID: local, LocalAddress: local, RRs: []string{rrAddr}},
			ResyncInterval: time.Second, CollectInterval: time.Second,
			Log: slog.New(slog.NewTextHandler(t.Output(), &slog.HandlerOptions{Level: slog.LevelWarn})),
		}
	}
	stopOne, oneFailed := replica(t, options(one))

	// The cell comes while the controller runs: its broker says where it is.
	must(t, s.Publish(ctx))
	network := func(name string) {
		t.Helper()
		must(t, central.Client.Create(ctx, &evpnv1alpha1.Network{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}, Spec: evpnv1alpha1.NetworkSpec{CIDR: "10.10.0.0/24"}}))
		eventually(t, name+" Ready", func() bool {
			n := &evpnv1alpha1.Network{}
			return central.Client.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, n) == nil && meta.IsStatusConditionTrue(n.Status.Conditions, evpnv1alpha1.ConditionReady)
		})
	}
	network("blue")

	// Central delegates web's interface.
	web := machineOn(t, ns, "web", "blue")
	grant := delegate(t, s, web, base)
	guest, err := evpncontext.Decode(grant.Status.Context)
	must(t, err)
	route := func(node string, epoch uint32) []routes.Route {
		return routes.Fabric([]routes.Route{{Kind: routes.MACIP, VNI: guest.VNI, Node: node, MAC: guest.MAC, IP: guest.IP, LocalPref: routes.PrefActive, Epoch: epoch}})
	}

	// run begins epoch on host at address, and returns its grant once it is committed there.
	run := func(epoch int64, host, address string) *runtimev1alpha1.NetworkAttachment {
		t.Helper()
		na, err := s.Run(ctx, grant, epoch, runtimev1alpha1.GrantModeActive)
		must(t, err)
		defer func() {
			if t.Failed() {
				t.Logf("%s: %+v", na.Name, na.Status)
			}
		}()
		eventually(t, na.Name+" Ready in the cell", func() bool {
			return s.Get(ctx, client.ObjectKeyFromObject(na), na) == nil && na.Status.Phase == runtimev1alpha1.GrantPhaseReady
		})
		must(t, s.Bind(ctx, na, host, evpncontext.Binding{VTEP: netip.MustParseAddr(address), MAC: guest.MAC}.Encode()))
		eventually(t, na.Name+" committed", func() bool {
			return s.Get(ctx, client.ObjectKeyFromObject(na), na) == nil && na.Status.CommittedEpoch == epoch
		})
		return na
	}

	// The leader kept the cell for the other replica, and Kubernetes shows it that.
	eventually(t, "the cell is among the known ones", func() bool {
		must(t, central.Client.Get(ctx, known.ConfigMap, cm))
		content := cm.Data[providercell.KnownCellsKey]
		must(t, os.WriteFile(filepath.Join(known.KnownCells, providercell.KnownCellsKey), []byte(content), 0o600))
		return strings.Contains(content, string(s.Cell.UID))
	})
	link.Cut(true)
	for host, address := range map[string]string{"h1": "198.51.100.1", "h2": "198.51.100.2"} {
		_, err := central.Report(ctx, s, s.Cell, host, address)
		must(t, err)
	}
	lost := run(first, "h1", "198.51.100.1")
	if !reflect.DeepEqual(lost.Status.Context, grant.Status.Context) {
		t.Fatalf("the cell's context %q, want the delegated %q", lost.Status.Context, grant.Status.Context)
	}
	waitRoutes(t, fabricHost, route("198.51.100.1", first))

	// The other replica never saw central.
	_, twoFailed := replica(t, options(two))
	must(t, oneFailed())
	stopOne()
	f, err := s.Fence(ctx, grant, first, "198.51.100.1")
	must(t, err)
	defer func() {
		if t.Failed() {
			t.Logf("the Fence's entries: %+v", f.Status.Enforcers)
		}
	}()
	eventually(t, f.Name+" enforced in the cell", func() bool {
		return s.Get(ctx, client.ObjectKeyFromObject(f), f) == nil && runtimev1alpha1.Enforced(f, plugin)
	})
	next := run(second, "h2", "198.51.100.2")
	waitRoutes(t, fabricHost, route("198.51.100.2", second))
	must(t, twoFailed())

	// All of the state is in the state API.
	var inCentral, inState evpnv1alpha1.FabricSubjectList
	must(t, central.Client.List(ctx, &inCentral, client.InNamespace(ns)))
	must(t, s.List(ctx, &inState, client.InNamespace(ns)))
	if len(inCentral.Items) != 0 || len(inState.Items) != 1 {
		t.Fatalf("%d FabricSubjects in central and %d in the state API, want 0 and 1", len(inCentral.Items), len(inState.Items))
	}

	// The Machine goes, and the cell lets go of it. Only the delegation keeps the subject
	// then: with its end the subject is collected.
	link.Cut(false)
	must(t, central.Client.Delete(ctx, web))
	eventually(t, "web is gone", func() bool {
		return apierrors.IsNotFound(central.Client.Get(ctx, client.ObjectKeyFromObject(web), &computev1alpha1.Machine{}))
	})
	for _, na := range []*runtimev1alpha1.NetworkAttachment{lost, next} {
		must(t, s.Delete(ctx, na))
		eventually(t, na.Name+" is withdrawn", func() bool {
			return apierrors.IsNotFound(s.Get(ctx, client.ObjectKeyFromObject(na), na))
		})
	}
	waitRoutes(t, fabricHost, nil)
	network("green")
	must(t, twoFailed())
	must(t, s.List(ctx, &inState, client.InNamespace(ns)))
	if len(inState.Items) != 1 {
		t.Fatal("the delegated subject was collected")
	}
	must(t, central.Client.Delete(ctx, grant))
	eventually(t, "the subject is collected", func() bool {
		return s.List(ctx, &inState, client.InNamespace(ns)) == nil && len(inState.Items) == 0
	})
	must(t, twoFailed())
}
