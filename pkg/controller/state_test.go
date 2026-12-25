// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/ectobase/ectobase/pkg/providercell"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/internal/kubetest"
	"github.com/ectobase/ectobase-provider-evpn/pkg/fabric"
)

// lockedBuffer is a log that is read while it is written.
type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) has(s string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Contains(l.b.String(), s)
}

// TestAnEmptyStateAPI: a state API without a FabricEpoch is a new fabric only
// if central has none either; as long as central does not say, nobody serves.
func TestAnEmptyStateAPI(t *testing.T) {
	ctx := context.Background()
	c, cfg := kubetest.Start(t)
	bare := &envtest.Environment{}
	bareCfg, err := bare.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bare.Stop() })
	as := func(cfg *rest.Config) client.Client {
		c, err := client.New(cfg, client.Options{Scheme: Scheme()})
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	forbidden := rest.CopyConfig(cfg)
	forbidden.Impersonate = rest.ImpersonationConfig{UserName: "nobody"}
	gone := rest.CopyConfig(cfg)
	gone.Host = "https://127.0.0.1:1"
	const never = "not serving yet"

	// leads runs checkState in a namespace of its own, whose FabricEpoch
	// state or central (one API server here, two namespaces) may have.
	leads := func(t *testing.T, state, central client.Client, ns string) (chan error, *lockedBuffer) {
		log := &lockedBuffer{}
		l := &leader{o: Options{Namespace: ns, Log: slog.New(slog.NewTextHandler(log, nil))}, state: state, central: central}
		ctx, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- l.checkState(ctx) }()
		t.Cleanup(cancel)
		return done, log
	}
	epoch := func(t *testing.T, ns string) {
		if err := c.Create(ctx, &evpnv1alpha1.FabricEpoch{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: evpnv1alpha1.FabricEpochName}, Spec: evpnv1alpha1.FabricEpochSpec{Epoch: 7}}); err != nil {
			t.Fatal(err)
		}
	}
	result := func(t *testing.T, done chan error) error {
		select {
		case err := <-done:
			return err
		case <-time.After(time.Minute):
			t.Fatal("checkState still waits")
			return nil
		}
	}

	t.Run("central has the state", func(t *testing.T) {
		ns := kubetest.Namespace(t, c)
		epoch(t, ns)
		done, _ := leads(t, as(bareCfg), c, ns)
		err := result(t, done)
		if !errors.Is(err, errStateElsewhere) || !strings.Contains(err.Error(), ns+"/leader") {
			t.Fatalf("%v, want a refusal that names the FabricEpoch", err)
		}
	})
	t.Run("the state API has it", func(t *testing.T) {
		ns := kubetest.Namespace(t, c)
		epoch(t, ns)
		// Central is not even asked.
		done, _ := leads(t, c, as(gone), ns)
		if err := result(t, done); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("neither has it", func(t *testing.T) {
		done, _ := leads(t, c, c, kubetest.Namespace(t, c))
		if err := result(t, done); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("central has not even the CRD", func(t *testing.T) {
		done, _ := leads(t, c, as(bareCfg), kubetest.Namespace(t, c))
		if err := result(t, done); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("central does not say", func(t *testing.T) {
		for name, cfg := range map[string]*rest.Config{"forbidden": forbidden, "away": gone} {
			done, log := leads(t, c, as(cfg), kubetest.Namespace(t, c))
			for deadline := time.Now().Add(time.Minute); !log.has(never); time.Sleep(10 * time.Millisecond) {
				select {
				case err := <-done:
					t.Fatalf("%s: checkState returned %v without central's answer", name, err)
				default:
				}
				if time.Now().After(deadline) {
					t.Fatalf("%s: nothing logged", name)
				}
			}
			select {
			case err := <-done:
				t.Fatalf("%s: checkState returned %v", name, err)
			default:
			}
		}
	})
	t.Run("the state API does not say", func(t *testing.T) {
		done, _ := leads(t, as(forbidden), c, kubetest.Namespace(t, c))
		if err := result(t, done); err == nil {
			t.Fatal("led without reading the state API")
		}
	})
}

// TestAStandbyWithOtherCellsSaysSo: one election covers the process, so cells
// only a standby has are served by nobody.
func TestAStandbyWithOtherCellsSaysSo(t *testing.T) {
	ctx := context.Background()
	c, _ := kubetest.Start(t)
	ns := kubetest.Namespace(t, c)
	a, b := providercell.Cell{Name: "a", UID: "uid-a"}, providercell.Cell{Name: "b", UID: "uid-b"}
	of := func(cells ...providercell.Cell) (standby, *lockedBuffer) {
		log := &lockedBuffer{}
		return standby{&leader{o: Options{Namespace: ns, Cells: cells, Log: slog.New(slog.NewTextHandler(log, nil))}, state: c}}, log
	}
	if s, _ := of(a); !s.compare(ctx) {
		t.Fatal("an error without a leader")
	}
	if _, err := fabric.NextLeaderToken(ctx, c, ns, cellsID([]providercell.Cell{a, b})); err != nil {
		t.Fatal(err)
	}
	if s, _ := of(b, a); !s.compare(ctx) {
		t.Fatal("the same cells in another order are others")
	}
	for _, cells := range [][]providercell.Cell{{a}, nil, {a, {Name: "b", UID: "uid-b2"}}} {
		if s, log := of(cells...); s.compare(ctx) || !log.has("the leader serves other cells") {
			t.Fatalf("no error for %v", cells)
		}
	}
	// The next leader's are the ones that count.
	if _, err := fabric.NextLeaderToken(ctx, c, ns, ""); err != nil {
		t.Fatal(err)
	}
	if s, _ := of(); !s.compare(ctx) {
		t.Fatal("no cells differ from no cells")
	}
}

// TestKeep: what serves central runs again after every end, each logged, never
// twice at once, and not once more when the leader's part is over: neither when that
// ends the run nor when it ends the wait for the next.
func TestKeep(t *testing.T) {
	for _, during := range []string{"a run", "the wait"} {
		t.Run(during, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				log := &lockedBuffer{}
				l := &leader{o: Options{Log: slog.New(slog.NewTextHandler(log, nil))}}
				ctx, cancel := context.WithCancelCause(t.Context())
				runs, running := 0, false
				done := make(chan struct{})
				go func() {
					defer close(done)
					l.keep(ctx, "it", func(ctx context.Context) error {
						if running {
							t.Error("two runs at once")
						}
						running = true
						defer func() { running = false }()
						runs++
						if runs == 3 && during == "a run" {
							<-ctx.Done()
							return ctx.Err()
						}
						return fmt.Errorf("end %d", runs)
					})
				}()
				time.Sleep(2*retryInterval + retryInterval/2)
				cancel(errFrozen)
				<-done
				time.Sleep(10 * retryInterval)
				if runs != 3 {
					t.Errorf("%d runs, want 3: at once and after each wait, and none after the end", runs)
				}
				for i := 1; i <= 2; i++ {
					if want := fmt.Sprintf(`msg="it ended; starting it again" error="end %d"`, i); !log.has(want) {
						t.Errorf("the log lacks %q", want)
					}
				}
			})
		})
	}
}

// TestServiceReady: a networkprovider that ends again and again is never ready,
// also not during the 2 minutes it takes to end when it may not list something.
func TestServiceReady(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var s service
		is := func(when string, want bool) {
			t.Helper()
			if err := s.ready(nil); (err == nil) != want {
				t.Errorf("%s: %v, want ready %v", when, err, want)
			}
		}
		is("a standby", true)
		s.begins()
		is("the first run", true)
		for range 3 {
			s.ended(t.Context(), errors.New("forbidden"))
			is("ended", false)
			time.Sleep(retryInterval)
			s.begins()
			time.Sleep(2 * time.Minute)
			is("a run that waits for an informer", false)
		}
		time.Sleep(time.Minute)
		is("a run that has settled", true)
		s.ended(t.Context(), nil)
		is("ended without an error", false)
		s.begins()
		over, cancel := context.WithCancel(t.Context())
		cancel()
		s.ended(over, over.Err())
		is("the end of the leader's part", true)
	})
}
