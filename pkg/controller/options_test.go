// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"testing"

	"k8s.io/client-go/rest"

	"github.com/ectobase/ectobase-provider-evpn/pkg/speaker"
)

func validOptions() Options {
	return Options{
		Config: &rest.Config{}, VNIs: VNIRange{First: 100, Last: 199},
		Speaker: speaker.Config{RouterID: "10.255.0.2", LocalAddress: "10.0.0.21", RRs: []string{"10.0.0.1"}},
	}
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
