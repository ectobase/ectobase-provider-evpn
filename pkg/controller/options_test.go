// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"testing"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/providercell"

	"github.com/ectobase/ectobase-provider-evpn/pkg/speaker"
)

func validOptions() Options {
	o := Options{
		Config: &rest.Config{}, VNIs: VNIRange{First: 100, Last: 199},
		Speaker: speaker.Config{RouterID: "10.255.0.2", LocalAddress: "10.0.0.21", RRs: []string{"10.0.0.1"}},
		Cells:   providercell.Config{CertificateDir: "/certs", KnownCells: "/known", ConfigMap: types.NamespacedName{Namespace: "ns", Name: "known"}},
	}
	o.Cells.API.QPS, o.Cells.API.Burst = 50, 100
	return o
}

// TestOptionsSpeaker: the backend's speaker restarts (its reflectors keep
// the previous leader's routes until its End-of-RIB) and imports nothing,
// so GoBGP never refuses its routes for another originator's.
func TestOptionsSpeaker(t *testing.T) {
	o := validOptions()
	if err := o.complete(); err != nil {
		t.Fatal(err)
	}
	if !o.Speaker.Restarting || !o.Speaker.OriginateOnly {
		t.Fatalf("speaker %+v: want Restarting and OriginateOnly", o.Speaker)
	}
}

// TestOptionsSpeakerTimers: the backend's speaker has short timers by
// default, so a lost leader's routes go soon (hold 9 s, then the
// graceful-restart time, 30 s: about a lease duration and a start); set
// ones stay.
func TestOptionsSpeakerTimers(t *testing.T) {
	o := validOptions()
	if err := o.complete(); err != nil {
		t.Fatal(err)
	}
	if o.Speaker.GracefulRestartTime != DefaultGracefulRestartTime || o.Speaker.HoldTime != DefaultHoldTime || o.Speaker.KeepaliveInterval != DefaultKeepalive {
		t.Fatalf("speaker timers %+v", o.Speaker)
	}
	if DefaultGracefulRestartTime != 30 || DefaultHoldTime != 9 || DefaultKeepalive != 3 {
		t.Fatalf("defaults %d, %d, %d; want 30, 9, 3", DefaultGracefulRestartTime, DefaultHoldTime, DefaultKeepalive)
	}
	o = validOptions()
	o.Speaker.GracefulRestartTime, o.Speaker.HoldTime, o.Speaker.KeepaliveInterval = 60, 30, 10
	if err := o.complete(); err != nil {
		t.Fatal(err)
	}
	if o.Speaker.GracefulRestartTime != 60 || o.Speaker.HoldTime != 30 || o.Speaker.KeepaliveInterval != 10 {
		t.Fatalf("set timers changed: %+v", o.Speaker)
	}
}

// TestOptionsRequire: the speaker's local address is required: it is the
// reflectors' --originator.
func TestOptionsRequire(t *testing.T) {
	for name, edit := range map[string]func(*Options){
		"no config":        func(o *Options) { o.Config = nil },
		"no router id":     func(o *Options) { o.Speaker.RouterID = "" },
		"no reflector":     func(o *Options) { o.Speaker.RRs = nil },
		"no local address": func(o *Options) { o.Speaker.LocalAddress = "" },
		"no VNIs":          func(o *Options) { o.VNIs = VNIRange{} },
		"no certificate":   func(o *Options) { o.Cells.CertificateDir = "" },
	} {
		o := validOptions()
		edit(&o)
		if err := o.complete(); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// TestOptionsPlugin: the controller serves plugin evpn.ectobase.dev, the
// provider name its agents advertise, and renews its provider Lease where
// core's controller manager looks (ectobase-system) unless told otherwise.
func TestOptionsPlugin(t *testing.T) {
	o := validOptions()
	if err := o.complete(); err != nil {
		t.Fatal(err)
	}
	if DefaultPlugin != "evpn.ectobase.dev" || o.Plugin != DefaultPlugin || o.ProviderLeaseNamespace != runtimev1alpha1.DefaultProviderLeaseNamespace {
		t.Fatalf("plugin %q, provider Lease namespace %q", o.Plugin, o.ProviderLeaseNamespace)
	}
	o = validOptions()
	o.ProviderLeaseNamespace = "central-system"
	if err := o.complete(); err != nil || o.ProviderLeaseNamespace != "central-system" {
		t.Fatalf("a set namespace: %q, %v", o.ProviderLeaseNamespace, err)
	}
}
