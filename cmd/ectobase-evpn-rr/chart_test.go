// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"log/slog"
	"testing"

	"github.com/ectobase/ectobase-provider-evpn/internal/charttest"
	"github.com/ectobase/ectobase-provider-evpn/pkg/rr"
)

// parsed is what parseFlags gives, as one value.
type parsed struct {
	config rr.Config
	level  slog.Level
}

// The chart renders the binary's flags at their defaults (the required
// ones aside, and those the template fills in), and has a value for each
// of them.
func TestChartFlags(t *testing.T) {
	objs := charttest.Render(t, charttest.Chart, append(charttest.Required, "--set", "bgpPasswords.insecure=true",
		"--set", "rr.flags.router-id=10.0.0.4")...)
	d := charttest.Find(t, objs, "Deployment", charttest.Release+"-rr")
	charttest.FlagsAreTheDefaults(t, charttest.ContainerArgs(t, d, "rr"), func(args []string) (parsed, error) {
		c, l, err := parseFlags(args)
		return parsed{c, l}, err
	}, "clients", "originator", "router-id")
	fs, _ := newFlagSet()
	charttest.EveryFlagIsAValue(t, fs, charttest.Flags(t, charttest.Chart+"/values.yaml", "rr"))
}
