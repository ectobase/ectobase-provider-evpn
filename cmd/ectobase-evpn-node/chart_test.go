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
		"--set", "node.flags.vtep-address=10.0.0.3")...)
	ds := charttest.Find(t, objs, "DaemonSet", charttest.Release+"-node")
	charttest.FlagsAreTheDefaults(t, charttest.ContainerArgs(t, ds, "node"), parseFlags, "rr", "vtep-address", "sysctl-dir")
	fs, _ := newFlagSet()
	charttest.EveryFlagIsAValue(t, fs, charttest.Flags(t, charttest.Chart+"/values.yaml", "node"), "sysctl-dir")
}
