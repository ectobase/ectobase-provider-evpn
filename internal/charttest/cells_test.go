// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package charttest_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/yaml"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/internal/charttest"
)

// pod returns a Deployment's volumes by name, and the container's mount paths by volume.
func pod(t *testing.T, d *unstructured.Unstructured, container string) (volumes map[string]map[string]any, paths map[string]string) {
	t.Helper()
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
	return volumes, paths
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

// By default the controller keeps its state in the Kubernetes cluster under central, no
// policy limits what it connects to, and another PKI than cert-manager makes its
// certificate.
func TestDefaults(t *testing.T) {
	objs, d := controller(t)
	for _, a := range charttest.ContainerArgs(t, d, "controller") {
		if strings.HasPrefix(a, "--state-kubeconfig") {
			t.Errorf("args have %s", a)
		}
	}
	for _, o := range objs {
		if o.GetKind() == "NetworkPolicy" || o.GetKind() == "Certificate" {
			t.Errorf("the render has %s %s", o.GetKind(), o.GetName())
		}
	}
	charttest.Find(t, objs, "Role", deployment)
}

// The controller has the ConfigMap of the cells it knows, may read and update that one and
// no other, and has the Secret with its certificate, without which it starts too, to say so.
func TestCells(t *testing.T) {
	objs, d := controller(t)
	volumes, paths := pod(t, d, "controller")
	args := charttest.ContainerArgs(t, d, "controller")
	const known = charttest.Release + "-known-cells"
	for _, want := range []string{"--known-cells=" + paths["known-cells"], "--known-cells-configmap=ectobase-providers/" + known, "--cell-certificate-dir=" + paths["cell-certificate"]} {
		if !slices.Contains(args, want) || strings.HasSuffix(want, "=") {
			t.Errorf("args %q, want %s", args, want)
		}
	}
	if name, _, _ := unstructured.NestedString(volumes["known-cells"], "configMap", "name"); name != known {
		t.Errorf("the known cells are mounted from ConfigMap %q", name)
	}
	cm := charttest.Find(t, objs, "ConfigMap", known)
	if _, ok := cm.Object["data"]; ok || cm.GetNamespace() != d.GetNamespace() {
		t.Errorf("the chart fills the ConfigMap, or puts it into %s: %v", cm.GetNamespace(), cm.Object["data"])
	}
	may := []any{map[string]any{"apiGroups": []any{""}, "resources": []any{"configmaps"}, "resourceNames": []any{known}, "verbs": []any{"get", "update"}}}
	if rules := charttest.Find(t, objs, "Role", known).Object["rules"]; fmt.Sprint(rules) != fmt.Sprint(may) {
		t.Errorf("rules %v, want %v", rules, may)
	}
	if s := fmt.Sprint(charttest.Find(t, objs, "RoleBinding", known).Object["subjects"]); s != fmt.Sprint([]any{map[string]any{"kind": "ServiceAccount", "name": deployment, "namespace": "ectobase-providers"}}) {
		t.Errorf("the Role is bound to %s", s)
	}
	const secret = deployment + "-cells"
	if name, _, _ := unstructured.NestedString(volumes["cell-certificate"], "secret", "secretName"); name != secret {
		t.Errorf("the certificate is from Secret %q", name)
	}
	if optional, _, _ := unstructured.NestedBool(volumes["cell-certificate"], "secret", "optional"); !optional {
		t.Error("without the Secret of its certificate the pod waits, and the controller cannot say what is missing")
	}

	objs, _ = controller(t, "--set", "certManager.enabled=true")
	c := charttest.Find(t, objs, "Certificate", secret)
	spec := c.Object["spec"].(map[string]any)
	if spec["secretName"] != secret || c.GetNamespace() != "ectobase-providers" || spec["commonName"] != "system:provider:evpn.ectobase.dev" ||
		fmt.Sprint(spec["subject"]) != "map[organizations:[ectobase:cell-providers]]" || fmt.Sprint(spec["usages"]) != "[digital signature client auth]" ||
		fmt.Sprint(spec["issuerRef"]) != "map[kind:Issuer name:ectobase-provider-ca]" {
		t.Errorf("the Certificate %s/%s: %v", c.GetNamespace(), c.GetName(), spec)
	}
}

// In a cluster that lacks what the certificate comes from, the chart fails and names it; a
// pod that never gets ready would not.
func TestTheCertificateIsRequired(t *testing.T) {
	const secret = deployment + "-cells"
	issued := []string{"--set", "certManager.enabled=true"}
	known, _ := controller(t, issued...)
	for name, tc := range map[string]struct {
		args, has []string
		want      string // "": it renders
	}{
		"no Secret":            {nil, []string{"Issuer/ectobase-provider-ca"}, "the Secret " + secret + " is not in ectobase-providers"},
		"the Secret":           {nil, []string{"Secret/" + secret}, ""},
		"no Issuer":            {issued, nil, "certManager.enabled needs the Issuer ectobase-provider-ca"},
		"the Issuer":           {issued, []string{"Issuer/ectobase-provider-ca"}, ""},
		"certManager a string": {[]string{"--set-string", "certManager.enabled=false"}, nil, "certManager.enabled must be true or false"},
	} {
		args := slices.Concat(charttest.Required, tc.args, charttest.Cluster(t, known, "ectobase-providers", tc.has...))
		if tc.want == "" {
			charttest.Render(t, chart, args...)
		} else if out := charttest.RenderError(t, chart, args...); !strings.Contains(out, tc.want) {
			t.Errorf("%s: %s", name, out)
		}
	}
}

// With a kubeconfig for the state, the controller reads it from its Secret and
// may in central only read the FabricEpoch, which tells it that the state is
// still there. The chart gives the operator what the other API server needs: the namespace, the state's two CRDs, and
// the same Role, bound to a ServiceAccount there.
func TestStateInAnotherAPIServer(t *testing.T) {
	central, _ := controller(t)
	objs, d := controller(t, "--set", "controller.state.kubeconfigSecret=evpn-state")
	volumes, paths := pod(t, d, "controller")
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

// The egress policy lists the API with the state and the operator's own
// rules. It is refused where it would cut the controller off, and with
// hostNetwork, where it would do nothing.
func TestEgressPolicy(t *testing.T) {
	on := []string{"--set", "egressPolicy.enabled=true,controller.hostNetwork=false"}
	others := []string{"--set-json", `egressPolicy.others=[{"to":[{"ipBlock":{"cidr":"172.20.0.0/16"}}]}]`}
	state := []string{"--set", "controller.state.kubeconfigSecret=s,controller.state.api.cidr=172.18.0.9/32"}
	objs, d := controller(t, slices.Concat(on, others, state)...)
	want := "[" + rule("172.18.0.9/32", 6443) + " map[to:[map[ipBlock:map[cidr:172.20.0.0/16]]]]]"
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
		"no others":       {on, "egressPolicy.others is required"},
		"the state's api": {slices.Concat(on, others, state, []string{"--set", "controller.state.api.cidr="}), "controller.state.api.cidr"},
		"hostNetwork":     {slices.Concat(on, others, []string{"--set", "controller.hostNetwork=true"}), "controller.hostNetwork: false"},
	} {
		if out := charttest.RenderError(t, chart, slices.Concat(charttest.Required, tc.args)...); !strings.Contains(out, tc.want) {
			t.Errorf("%s: %s", name, out)
		}
	}
}

// NOTES ask to decide where the records live, say where they are now, and what to apply to
// an API server of their own.
func TestNotesOnTheState(t *testing.T) {
	const decide = "DECIDE BEFORE THE FIRST VM where the fabric's records live"
	under, own := "in the Kubernetes cluster under central", "get configmap "+deployment+"-state"
	for want, args := range map[string][]string{under: nil, own: {"--set", "controller.state.kubeconfigSecret=s"}} {
		notes := charttest.Notes(t, chart, slices.Concat(charttest.Required, args)...)
		if !strings.Contains(notes, decide) || strings.Contains(notes, under) != (want == under) || strings.Contains(notes, own) != (want == own) {
			t.Errorf("%v: the notes say %q", args, notes)
		}
	}
	if notes := charttest.Notes(t, chart, slices.Concat(charttest.Required, []string{"--set", "controller.enabled=false"})...); strings.Contains(notes, decide) {
		t.Errorf("without a controller: %q", notes)
	}
}
