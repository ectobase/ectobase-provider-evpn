// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"testing"

	"github.com/ectobase/ectobase-provider-evpn/internal/charttest"
)

// The chart renders the binary's flags at their defaults (the required
// ones aside, and those the template fills in), and has a value for each
// of them.
func TestChartFlags(t *testing.T) {
	objs := charttest.Render(t, charttest.Chart, append(charttest.Required, "--set", "bgpPasswords.insecure=true",
		"--set", "controller.flags.router-id=10.0.0.1,controller.flags.bgp-local-address=10.0.0.1")...)
	d := charttest.Find(t, objs, "Deployment", charttest.Release+"-controller")
	charttest.FlagsAreTheDefaults(t, charttest.ContainerArgs(t, d, "controller"), parseFlags,
		"rr", "router-id", "bgp-local-address", "health-probe-bind-address",
		"cell-certificate-dir", "known-cells", "known-cells-configmap")
	fs, _ := newFlagSet()
	// --register is the chart's Job's (register.yaml).
	charttest.EveryFlagIsAValue(t, fs, charttest.Flags(t, charttest.Chart+"/values.yaml", "controller"),
		"register", "state-kubeconfig", "cell-certificate-dir", "known-cells", "known-cells-configmap")
}
