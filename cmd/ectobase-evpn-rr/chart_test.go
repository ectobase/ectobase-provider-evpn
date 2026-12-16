// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"reflect"
	"testing"

	"github.com/ectobase/ectobase-provider-evpn/internal/charttest"
)

// The chart's rr.flags are this binary's flags, at its defaults (the
// required ones aside): passing them changes nothing.
func TestChartFlagsAreTheDefaults(t *testing.T) {
	required := []string{"--router-id=10.0.0.1", "--clients=10.0.0.0/24", "--originator=10.0.0.2"}
	args := charttest.Args(t, "../../deploy/helm/ectobase-provider-evpn/values.yaml", "rr")
	if len(args) == 0 {
		t.Fatal("the chart has no rr.flags")
	}
	want, wantLevel, err := parseFlags(required)
	if err != nil {
		t.Fatal(err)
	}
	got, gotLevel, err := parseFlags(append(args, required...))
	if err != nil {
		t.Fatalf("the chart's flags %v: %v", args, err)
	}
	if !reflect.DeepEqual(got, want) || gotLevel != wantLevel {
		t.Fatalf("the chart's flags %v give\n%+v %v\nwant the defaults\n%+v %v", args, got, gotLevel, want, wantLevel)
	}
}
