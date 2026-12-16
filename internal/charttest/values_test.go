// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package charttest_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/ectobase/ectobase-provider-evpn/internal/charttest"
)

const chart = charttest.Chart

// without returns Required without the --set of value.
func without(value string) []string {
	var out []string
	for i := 0; i < len(charttest.Required); i += 2 {
		if !strings.HasPrefix(charttest.Required[i+1], value+"=") {
			out = append(out, charttest.Required[i:i+2]...)
		}
	}
	return out
}

// A render without a value its binary requires fails, naming the value,
// instead of rendering a pod that crashloops.
func TestRequiredValues(t *testing.T) {
	for _, value := range []string{"controller.flags.rr", "node.flags.rr", "rr.flags.clients", "rr.flags.originator"} {
		out := charttest.RenderError(t, chart, without(value)...)
		if !strings.Contains(out, value+" is required") {
			t.Errorf("without %s: render error %q does not name it", value, out)
		}
	}
	// A disabled component needs none of its values.
	charttest.Render(t, chart, append(without("rr.flags.clients"), "--set", "rr.enabled=false")...)
	if !slices.Equal(without("none"), charttest.Required) {
		t.Fatal("without drops a value it was not asked to")
	}
}
