// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package charttest_test

import (
	"fmt"
	"os/exec"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/yaml"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/internal/charttest"
)

// uidA and uidB are the ComputeCells' UIDs in the cells below.
const uidA, uidB = "6e6a4a1c-3f0d-4a7e-9d0c-0d6f3a3b1a01", "6e6a4a1c-3f0d-4a7e-9d0c-0d6f3a3b1a02"

// twoCells is a list of two cells, as JSON.
const twoCells = `[{"name":"cell-a","uid":"` + uidA + `","hostRanges":["10.1.0.0/24","fd00:1::/64"],"kubeconfigSecret":"s-a","api":{"cidr":"172.18.0.2/32","port":30443}},` +
	`{"name":"cell-b","uid":"` + uidB + `","hostRanges":["10.2.0.0/24"],"kubeconfigSecret":"s-b","api":{"cidr":"172.18.0.3/32","port":30443}}]`

// pod returns a Deployment's pod annotations, its volumes by name and the
// container's mount paths by volume.
func pod(t *testing.T, d *unstructured.Unstructured, container string) (annotations map[string]string, volumes map[string]map[string]any, paths map[string]string) {
	t.Helper()
	annotations, _, _ = unstructured.NestedStringMap(d.Object, "spec", "template", "metadata", "annotations")
	volumes, paths = map[string]map[string]any{}, map[string]string{}
	vs, _, _ := unstructured.NestedSlice(d.Object, "spec", "template", "spec", "volumes")
	for _, v := range vs {
		volumes[v.(map[string]any)["name"].(string)] = v.(map[string]any)
	}
	ms, _, _ := unstructured.NestedSlice(charttest.Container(t, d, container), "volumeMounts")
	for _, m := range ms {
		m := m.(map[string]any)
		if m["subPath"] == nil { // a subPath mount never sees a renewed Secret
			paths[m["name"].(string)] = m["mountPath"].(string)
		}
	}
	return annotations, volumes, paths
}

// requireCells requires that the Deployment reads the ConfigMap's cells, and
// that every cell's kubeconfig is in the mounted directory of its own Secret.
func requireCells(t *testing.T, objs []*unstructured.Unstructured, d *unstructured.Unstructured, container, configMap string, secrets map[string]string) {
	t.Helper()
	_, volumes, paths := pod(t, d, container)
	if !slices.Contains(charttest.ContainerArgs(t, d, container), "--cells-config="+paths["cells-config"]+"/cells.yaml") {
		t.Errorf("args %q do not name the cells' file in %q", charttest.ContainerArgs(t, d, container), paths["cells-config"])
	}
	if name, _, _ := unstructured.NestedString(volumes["cells-config"], "configMap", "name"); name != configMap {
		t.Errorf("the cells' file is from ConfigMap %q, want %s", name, configMap)
	}
	cm := charttest.Find(t, objs, "ConfigMap", configMap)
	if cm.GetNamespace() != d.GetNamespace() {
		t.Errorf("the ConfigMap is in %s, the pod in %s", cm.GetNamespace(), d.GetNamespace())
	}
	data, _, _ := unstructured.NestedString(cm.Object, "data", "cells.yaml")
	// What core's providercell.Load reads, strictly.
	var file struct {
		Cells []struct {
			Name       string   `json:"name"`
			UID        string   `json:"uid"`
			Kubeconfig string   `json:"kubeconfig"`
			HostRanges []string `json:"hostRanges"`
		} `json:"cells"`
	}
	if err := yaml.UnmarshalStrict([]byte(data), &file); err != nil {
		t.Fatalf("%v:\n%s", err, data)
	}
	if len(file.Cells) != len(secrets) {
		t.Fatalf("%d cells, want %d", len(file.Cells), len(secrets))
	}
	uids := map[string]string{"cell-a": uidA, "cell-b": uidB}
	ranges := map[string][]string{"cell-a": {"10.1.0.0/24", "fd00:1::/64"}, "cell-b": {"10.2.0.0/24"}}
	for _, c := range file.Cells {
		if c.UID != uids[c.Name] || !slices.Equal(c.HostRanges, ranges[c.Name]) {
			t.Errorf("cell %+v", c)
		}
		v := "cell-" + c.Name
		if secret, _, _ := unstructured.NestedString(volumes[v], "secret", "secretName"); secret != secrets[c.Name] || c.Kubeconfig != paths[v]+"/kubeconfig" {
			t.Errorf("cell %s: kubeconfig %s, Secret %q mounted at %q", c.Name, c.Kubeconfig, secret, paths[v])
		}
		// Another cell, and central, are served without it.
		if optional, _, _ := unstructured.NestedBool(volumes[v], "secret", "optional"); !optional {
			t.Errorf("the pod does not start without the Secret of cell %s", c.Name)
		}
	}
}

// refusals are lists of cells that core's providercell.Validate refuses, or
// that lack their Secret, and what the render says.
var refusals = map[string]struct{ cells, want string }{
	"no name":        {`[{"uid":"u","hostRanges":["10.1.0.0/24"],"kubeconfigSecret":"s"}]`, "[0].name is required"},
	"a bad name":     {`[{"name":"../a","uid":"u","hostRanges":["10.1.0.0/24"],"kubeconfigSecret":"s"}]`, "is no ComputeCell's name"},
	"no UID":         {`[{"name":"a","hostRanges":["10.1.0.0/24"],"kubeconfigSecret":"s"}]`, "[0] (a): uid is required"},
	"no ranges":      {`[{"name":"a","uid":"u","kubeconfigSecret":"s"}]`, "[0] (a): hostRanges is required"},
	"empty ranges":   {`[{"name":"a","uid":"u","hostRanges":[],"kubeconfigSecret":"s"}]`, "[0] (a): hostRanges is required"},
	"ranges as text": {`[{"name":"a","uid":"u","hostRanges":"10.1.0.0/24","kubeconfigSecret":"s"}]`, "hostRanges must be a list"},
	"an address":     {`[{"name":"a","uid":"u","hostRanges":["10.1.0.1"],"kubeconfigSecret":"s"}]`, `"10.1.0.1" is no prefix`},
	"no Secret":      {`[{"name":"a","uid":"u","hostRanges":["10.1.0.0/24"]}]`, "[0] (a): kubeconfigSecret is required"},
	"one name twice": {`[{"name":"a","uid":"u","hostRanges":["10.1.0.0/24"],"kubeconfigSecret":"s"},{"name":"a","uid":"v","hostRanges":["10.2.0.0/24"],"kubeconfigSecret":"s"}]`, "[0] (a) and "},
	"one UID twice":  {`[{"name":"a","uid":"u","hostRanges":["10.1.0.0/24"],"kubeconfigSecret":"s"},{"name":"b","uid":"u","hostRanges":["10.2.0.0/24"],"kubeconfigSecret":"s"}]`, "have the same uid u"},
	"one range twice": {`[{"name":"a","uid":"u","hostRanges":["10.1.0.0/24"],"kubeconfigSecret":"s"},{"name":"b","uid":"v","hostRanges":["10.1.0.0/24"],"kubeconfigSecret":"s"}]`,
		"have the same host range 10.1.0.0/24"},
}

// egress returns the egress rules of the one NetworkPolicy, as text.
func egress(t *testing.T, objs []*unstructured.Unstructured, name string) string {
	t.Helper()
	np := charttest.Find(t, objs, "NetworkPolicy", name)
	if types, _, _ := unstructured.NestedStringSlice(np.Object, "spec", "policyTypes"); !slices.Equal(types, []string{"Egress"}) {
		t.Errorf("policyTypes %v", types)
	}
	rules, _, _ := unstructured.NestedSlice(np.Object, "spec", "egress")
	return fmt.Sprint(rules)
}

// rule is an egress rule to one API, as egress prints it.
func rule(cidr string, port int) string {
	return fmt.Sprint(map[string]any{"to": []any{map[string]any{"ipBlock": map[string]any{"cidr": cidr}}}, "ports": []any{map[string]any{"port": port}}})
}

const deployment = charttest.Release + "-controller"

// controller renders the chart with args and returns it with the controller.
func controller(t *testing.T, args ...string) ([]*unstructured.Unstructured, *unstructured.Unstructured) {
	t.Helper()
	objs := charttest.Render(t, chart, append(slices.Clone(charttest.Required), args...)...)
	return objs, charttest.Find(t, objs, "Deployment", deployment)
}

// By default the controller serves central alone, keeps its state there, does
// not advertise delegation, and no policy limits what it connects to.
func TestNoCellsByDefault(t *testing.T) {
	objs, d := controller(t)
	for _, a := range charttest.ContainerArgs(t, d, "controller") {
		if strings.HasPrefix(a, "--cells-config") || strings.HasPrefix(a, "--enable-delegation") || strings.HasPrefix(a, "--state-kubeconfig") {
			t.Errorf("args have %s", a)
		}
	}
	for _, o := range objs {
		if o.GetKind() == "NetworkPolicy" || o.GetKind() == "ConfigMap" {
			t.Errorf("the render has %s %s", o.GetKind(), o.GetName())
		}
	}
	charttest.Find(t, objs, "Role", deployment)
}

// The cells' file and its Secrets reach the controller, and a change of the
// file restarts it.
func TestCells(t *testing.T) {
	objs, d := controller(t, "--set-json", "controller.cells="+twoCells)
	requireCells(t, objs, d, "controller", deployment+"-cells", map[string]string{"cell-a": "s-a", "cell-b": "s-b"})

	sum := func(cells string) string {
		_, d := controller(t, "--set-json", "controller.cells="+cells)
		a, _, _ := pod(t, d, "controller")
		return a["checksum/cells-config"]
	}
	before := sum(twoCells)
	if before == "" || before != sum(twoCells) {
		t.Errorf("checksum %q, then %q, of the same cells", before, sum(twoCells))
	}
	if before == sum(strings.Replace(twoCells, "10.2.0.0", "10.3.0.0", 1)) {
		t.Error("another host range does not restart the controller")
	}
}

func TestDelegationIsEnabledByABool(t *testing.T) {
	_, d := controller(t, "--set", "controller.enableDelegation=true")
	if args := charttest.ContainerArgs(t, d, "controller"); !slices.Contains(args, "--enable-delegation=true") {
		t.Errorf("args %q", args)
	}
	if out := charttest.RenderError(t, chart, append(slices.Clone(charttest.Required), "--set-string", "controller.enableDelegation=false")...); !strings.Contains(out, "controller.enableDelegation must be true or false") {
		t.Errorf("the string false: %s", out)
	}
}

func TestIncompleteCellsAreRefused(t *testing.T) {
	for name, tc := range refusals {
		t.Run(name, func(t *testing.T) {
			out := charttest.RenderError(t, chart, append(slices.Clone(charttest.Required), "--set-json", "controller.cells="+tc.cells)...)
			if !strings.Contains(out, tc.want) || !strings.Contains(out, "controller.cells") {
				t.Errorf("the render says %s, want %q", out, tc.want)
			}
		})
	}
}

// With a kubeconfig for the state, the controller reads it from its Secret and
// may in central only read the FabricEpoch, which tells it that the state is
// still there. The chart gives the operator what the other API server needs: the namespace, the state's two CRDs, and
// the same Role, bound to a ServiceAccount there.
func TestStateInAnotherAPIServer(t *testing.T) {
	central, _ := controller(t)
	objs, d := controller(t, "--set", "controller.state.kubeconfigSecret=evpn-state")
	_, volumes, paths := pod(t, d, "controller")
	if !slices.Contains(charttest.ContainerArgs(t, d, "controller"), "--state-kubeconfig="+paths["state"]+"/kubeconfig") || paths["state"] == "" {
		t.Errorf("args %q, the Secret at %q", charttest.ContainerArgs(t, d, "controller"), paths["state"])
	}
	if s, _, _ := unstructured.NestedString(volumes["state"], "secret", "secretName"); s != "evpn-state" {
		t.Errorf("the state's kubeconfig is from Secret %q", s)
	}
	left := []any{map[string]any{"apiGroups": []any{"evpn.ectobase.dev"}, "resources": []any{"fabricepochs"}, "resourceNames": []any{evpnv1alpha1.FabricEpochName}, "verbs": []any{"get"}}}
	for _, o := range objs {
		rules, _, _ := unstructured.NestedSlice(o.Object, "rules")
		if o.GetKind() == "Role" && o.GetName() == deployment {
			if fmt.Sprint(rules) != fmt.Sprint(left) {
				t.Errorf("central grants %v on the state, want %v", rules, left)
			}
		} else if s := fmt.Sprint(rules); strings.Contains(s, "fabricsubjects") || strings.Contains(s, "fabricepochs") {
			t.Errorf("central still grants the state: %s %s", o.GetKind(), o.GetName())
		}
	}
	if s := fmt.Sprint(charttest.Find(t, objs, "RoleBinding", deployment).Object["subjects"]); s != fmt.Sprint([]any{map[string]any{"kind": "ServiceAccount", "name": deployment, "namespace": "ectobase-providers"}}) {
		t.Errorf("in central the Role is bound to %s", s)
	}
	cm := charttest.Find(t, objs, "ConfigMap", deployment+"-state")
	data, _, _ := unstructured.NestedString(cm.Object, "data", "state.yaml")
	there := map[string]*unstructured.Unstructured{}
	for _, doc := range strings.Split(data, "\n---\n") {
		o := &unstructured.Unstructured{}
		if err := yaml.Unmarshal([]byte(doc), &o.Object); err != nil {
			t.Fatalf("%v:\n%s", err, doc)
		}
		there[o.GetKind()+" "+o.GetNamespace()+"/"+o.GetName()] = o
	}
	const ns = "ectobase-evpn-system"
	for _, want := range []string{"Namespace /" + ns, "CustomResourceDefinition /fabricsubjects.evpn.ectobase.dev", "CustomResourceDefinition /fabricepochs.evpn.ectobase.dev",
		"ServiceAccount " + ns + "/" + deployment, "Role " + ns + "/" + deployment, "RoleBinding " + ns + "/" + deployment} {
		if there[want] == nil {
			t.Fatalf("the state's manifest has no %s", want)
		}
	}
	if len(there) != 6 {
		t.Errorf("the state's manifest has %d objects, want 6", len(there))
	}
	if got, want := there["Role "+ns+"/"+deployment].Object["rules"], charttest.Find(t, central, "Role", deployment).Object["rules"]; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("rules there %v, in central %v", got, want)
	}
	if s := fmt.Sprint(there["RoleBinding "+ns+"/"+deployment].Object["subjects"]); s != fmt.Sprint([]any{map[string]any{"kind": "ServiceAccount", "name": deployment, "namespace": ns}}) {
		t.Errorf("bound to %s", s)
	}
}

// The egress policy lists each cell's API, the state's and the operator's own
// rules. It is refused where it would cut the controller off, and with
// hostNetwork, where it would do nothing.
func TestEgressPolicy(t *testing.T) {
	cells, on := []string{"--set-json", "controller.cells=" + twoCells}, []string{"--set", "egressPolicy.enabled=true,controller.hostNetwork=false"}
	others := []string{"--set-json", `egressPolicy.others=[{"to":[{"ipBlock":{"cidr":"172.20.0.0/16"}}]}]`}
	state := []string{"--set", "controller.state.kubeconfigSecret=s,controller.state.api.cidr=172.18.0.9/32"}
	objs, d := controller(t, slices.Concat(cells, on, others, state)...)
	want := "[" + rule("172.18.0.9/32", 6443) + " " + rule("172.18.0.2/32", 30443) + " " + rule("172.18.0.3/32", 30443) + " map[to:[map[ipBlock:map[cidr:172.20.0.0/16]]]]]"
	if got := egress(t, objs, deployment); got != want {
		t.Errorf("egress\n%s, want\n%s", got, want)
	}
	selector, _, _ := unstructured.NestedStringMap(charttest.Find(t, objs, "NetworkPolicy", deployment).Object, "spec", "podSelector", "matchLabels")
	labels, _, _ := unstructured.NestedStringMap(d.Object, "spec", "selector", "matchLabels")
	if fmt.Sprint(selector) != fmt.Sprint(labels) || len(labels) == 0 {
		t.Errorf("the policy selects %v, the Deployment %v", selector, labels)
	}
	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"no others":       {slices.Concat(cells, on), "egressPolicy.others is required"},
		"a cell's api":    {slices.Concat(cells, on, others, []string{"--set-json", "controller.cells[1].api=null"}), "[1]: api.cidr and api.port are required"},
		"the state's api": {slices.Concat(cells, on, others, state, []string{"--set", "controller.state.api.cidr="}), "controller.state.api.cidr"},
		"hostNetwork":     {slices.Concat(cells, on, others, []string{"--set", "controller.hostNetwork=true"}), "controller.hostNetwork: false"},
	} {
		if out := charttest.RenderError(t, chart, slices.Concat(charttest.Required, tc.args)...); !strings.Contains(out, tc.want) {
			t.Errorf("%s: %s", name, out)
		}
	}
}

// NOTES warn that cells whose controller keeps its state in central depend on
// central for a recovery, and say what to apply where it does not.
func TestNotesOnTheState(t *testing.T) {
	const warning, apply = "no cell\nrecovers a Machine", "-controller-state"
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"no cells", nil, ""},
		{"cells", []string{"--set-json", "controller.cells=" + twoCells}, warning},
		{"cells and a state", []string{"--set-json", "controller.cells=" + twoCells, "--set", "controller.state.kubeconfigSecret=s"}, apply},
	} {
		out, err := exec.Command("helm", slices.Concat([]string{"install", charttest.Release, chart, "--dry-run=client", "--namespace", charttest.Namespace}, charttest.Required, tc.args)...).CombinedOutput()
		if err != nil {
			t.Fatalf("%s: %v\n%s", tc.name, err, out)
		}
		_, notes, _ := strings.Cut(string(out), "\nNOTES:\n")
		for _, s := range []string{warning, apply} {
			if strings.Contains(notes, s) != (s == tc.want) {
				t.Errorf("%s: the notes say %q", tc.name, notes)
			}
		}
	}
}
