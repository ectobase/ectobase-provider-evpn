// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package charttest_test

import (
	"fmt"
	"reflect"
	"slices"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/ectobase/ectobase-provider-evpn/internal/charttest"
)

// components are the chart's workloads, by component, with their
// containers.
var components = map[string]string{"controller": "controller", "rr": "rr", "node": "node"}

// Every pod runs with the runtime's default seccomp profile, and every
// container has resource requests and a memory limit.
func TestPodsHaveSeccompAndResources(t *testing.T) {
	objs := charttest.Render(t, chart, charttest.Required...)
	for component, container := range components {
		w := workload(t, objs, component)
		if p, _, _ := unstructured.NestedString(w.Object, "spec", "template", "spec", "securityContext", "seccompProfile", "type"); p != "RuntimeDefault" {
			t.Errorf("%s: seccompProfile %q, want RuntimeDefault", component, p)
		}
		names := []string{container}
		if component == "node" {
			names = append(names, "modules")
		}
		for _, name := range names {
			c := charttest.Container(t, w, name)
			for _, path := range [][]string{{"requests", "cpu"}, {"requests", "memory"}, {"limits", "memory"}} {
				if v, _, _ := unstructured.NestedString(c, append([]string{"resources"}, path...)...); v == "" {
					t.Errorf("%s container %s: no resources.%s.%s", component, name, path[0], path[1])
				}
			}
		}
	}
}

// The agent runs with NET_ADMIN and NET_RAW only, and cannot gain more.
func TestNodeCapabilities(t *testing.T) {
	c := charttest.Container(t, nodeDaemonSet(t), "node")
	sc, _, _ := unstructured.NestedMap(c, "securityContext")
	want := map[string]any{
		"runAsUser":                0,
		"allowPrivilegeEscalation": false,
		"capabilities":             map[string]any{"drop": []any{"ALL"}, "add": []any{"NET_ADMIN", "NET_RAW"}},
	}
	if fmt.Sprint(sc) != fmt.Sprint(want) { // the numbers as YAML decodes them
		t.Errorf("securityContext %v, want %v", sc, want)
	}
}

// The controller's liveness (/healthz) and readiness (/readyz) probes are
// on the port of its --health-probe-bind-address.
func TestControllerProbes(t *testing.T) {
	d := charttest.Find(t, charttest.Render(t, chart, append(charttest.Required,
		"--set", "controller.flags.health-probe-bind-address=:9440")...), "Deployment", charttest.Release+"-controller")
	c := charttest.Container(t, d, "controller")
	if !slices.Contains(charttest.ContainerArgs(t, d, "controller"), "--health-probe-bind-address=:9440") {
		t.Error("no --health-probe-bind-address=:9440")
	}
	ports, _, _ := unstructured.NestedSlice(c, "ports")
	if fmt.Sprint(ports) != fmt.Sprint([]any{map[string]any{"name": "probes", "containerPort": 9440}}) {
		t.Errorf("ports %v, want probes 9440", ports)
	}
	for probe, path := range map[string]string{"livenessProbe": "/healthz", "readinessProbe": "/readyz"} {
		got, _, _ := unstructured.NestedMap(c, probe, "httpGet")
		if !reflect.DeepEqual(got, map[string]any{"path": path, "port": "probes"}) {
			t.Errorf("%s %v, want GET %s on probes", probe, got, path)
		}
	}
}

// By default the controller's probes listen on its node's IP only (with
// hostNetwork, ":8091" would be every address of the node), or on every
// address of its own pod without hostNetwork.
func TestControllerProbesListenOnTheNodeIP(t *testing.T) {
	for _, tc := range []struct {
		set  []string
		want string
	}{
		{nil, "--health-probe-bind-address=$(HOST_IP):8091"},
		{[]string{"--set", "controller.hostNetwork=false"}, "--health-probe-bind-address=:8091"},
		{[]string{"--set", "controller.flags.health-probe-bind-address=127.0.0.1:9440"}, "--health-probe-bind-address=127.0.0.1:9440"},
	} {
		d := charttest.Find(t, charttest.Render(t, chart, append(charttest.Required, tc.set...)...), "Deployment", charttest.Release+"-controller")
		if args := charttest.ContainerArgs(t, d, "controller"); !slices.Contains(args, tc.want) {
			t.Errorf("%v: args %q, want %s", tc.set, args, tc.want)
		}
		ports, _, _ := unstructured.NestedSlice(charttest.Container(t, d, "controller"), "ports")
		if len(ports) != 1 {
			t.Errorf("%v: ports %v, want the probes port", tc.set, ports)
		}
	}
}

// No update starts a second pod of a component on a node beside the first: with
// hostNetwork both bind the same port, and the new one would stay Pending.
func TestUpdatesStartNoSecondPodOnANode(t *testing.T) {
	objs := charttest.Render(t, chart, charttest.Required...)
	for component, field := range map[string]string{"controller": "strategy", "rr": "strategy", "node": "updateStrategy"} {
		got, _, _ := unstructured.NestedMap(workload(t, objs, component).Object, "spec", field)
		want := map[string]any{"type": "RollingUpdate", "rollingUpdate": map[string]any{"maxSurge": 0, "maxUnavailable": 1}}
		if component == "rr" {
			want = map[string]any{"type": "Recreate"}
		}
		if fmt.Sprint(got) != fmt.Sprint(want) { // the numbers as YAML decodes them
			t.Errorf("%s: %s %v, want %v", component, field, got, want)
		}
	}
}

// The reflector and the agent do not use the Kubernetes API, so their pods get
// no token for it. The controller does.
func TestOnlyTheControllerHasAToken(t *testing.T) {
	objs := charttest.Render(t, chart, charttest.Required...)
	for component := range components {
		mount, set, _ := unstructured.NestedBool(workload(t, objs, component).Object, "spec", "template", "spec", "automountServiceAccountToken")
		if token := mount || !set; token != (component == "controller") {
			t.Errorf("%s: gets a ServiceAccount token: %v", component, token)
		}
	}
}
