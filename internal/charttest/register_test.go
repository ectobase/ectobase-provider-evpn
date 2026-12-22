// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package charttest_test

import (
	"os/exec"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"

	"github.com/ectobase/ectobase-provider-evpn/internal/charttest"
	"github.com/ectobase/ectobase-provider-evpn/internal/version"
)

// The chart registers the plugin by a Job after every install and upgrade,
// as an identity outside the providers' namespace, which may write only
// this plugin's NetworkPlugin and never delete it. The NetworkPlugin is no
// object of the release, so no upgrade or uninstall replaces it: its UID,
// which every grant names, stays.
func TestTheChartRegistersThePlugin(t *testing.T) {
	objs := charttest.Render(t, chart, charttest.Required...)
	for _, o := range objs {
		if o.GetKind() == "NetworkPlugin" {
			t.Errorf("the release owns NetworkPlugin %s: an uninstall deletes it", o.GetName())
		}
	}
	name := charttest.Release + "-register"
	job := charttest.Find(t, objs, "Job", name)
	if job.GetNamespace() != charttest.Namespace || charttest.Find(t, objs, "ServiceAccount", name).GetNamespace() != charttest.Namespace {
		t.Errorf("the Job is in namespace %s, want the release's", job.GetNamespace())
	}
	if h := job.GetAnnotations()["helm.sh/hook"]; h != "post-install,post-upgrade" {
		t.Errorf("hook %q", h)
	}
	if sa, _, _ := unstructured.NestedString(job.Object, "spec", "template", "spec", "serviceAccountName"); sa != name {
		t.Errorf("the Job runs as %q, want %s", sa, name)
	}
	if args := charttest.ContainerArgs(t, job, "register"); !slices.Equal(args, []string{"--register=" + charttest.Release + "-controller"}) {
		t.Errorf("args %v", args)
	}
	rules, _, _ := unstructured.NestedSlice(charttest.Find(t, objs, "ClusterRole", name).Object, "rules")
	for _, r := range rules {
		m := r.(map[string]any)
		verbs, _, _ := unstructured.NestedStringSlice(m, "verbs")
		names, _, _ := unstructured.NestedStringSlice(m, "resourceNames")
		if slices.Equal(verbs, []string{"create"}) || slices.Equal(verbs, []string{"get", "update"}) && slices.Equal(names, []string{version.Provider}) {
			continue
		}
		t.Errorf("rule %v: want create, and get and update of %s only", m, version.Provider)
	}
	if objs := charttest.Render(t, chart, append(charttest.Required, "--set", "controller.enabled=false")...); slices.ContainsFunc(objs, func(o *unstructured.Unstructured) bool { return o.GetName() == name }) {
		t.Error("without a controller the chart registers one")
	}
}

// Central lets no identity of the providers' namespace register a
// provider: a release there fails to render rather than in its Job.
func TestNoReleaseInTheProvidersNamespace(t *testing.T) {
	args := append([]string{"template", charttest.Release, chart, "--namespace", runtimev1alpha1.ProviderNamespace}, charttest.Required...)
	if out, err := exec.Command("helm", args...).CombinedOutput(); err == nil || !strings.Contains(string(out), "another namespace than ectobase-providers") {
		t.Errorf("a release in the providers' namespace: %v, %s", err, out)
	}
}

// The controller is bound to core's ClusterRole for network providers, and
// may touch only this plugin's provider Lease.
func TestControllerPermissions(t *testing.T) {
	objs := charttest.Render(t, chart, charttest.Required...)
	b := charttest.Find(t, objs, "ClusterRoleBinding", charttest.Release+"-network-provider")
	if role, _, _ := unstructured.NestedString(b.Object, "roleRef", "name"); role != "ectobase-network-provider" {
		t.Errorf("bound to %q", role)
	}
	rules, _, _ := unstructured.NestedSlice(charttest.Find(t, objs, "Role", charttest.Release+"-controller-provider-lease").Object, "rules")
	want := []string{runtimev1alpha1.ProviderLeaseName(version.Provider)}
	for _, r := range rules {
		m := r.(map[string]any)
		verbs, _, _ := unstructured.NestedStringSlice(m, "verbs")
		if names, _, _ := unstructured.NestedStringSlice(m, "resourceNames"); !slices.Equal(verbs, []string{"create"}) && !slices.Equal(names, want) {
			t.Errorf("rule %v: want only Lease %v", m, want)
		}
	}
}

// The agent's socket is in the host's plugin directory, all of
// /run/ectobase it mounts; the controller's runtime socket is not there.
func TestSocketDirectories(t *testing.T) {
	const dir = "/run/ectobase/plugins"
	objs := charttest.Render(t, chart, charttest.Required...)
	ds := workload(t, objs, "node")
	if args := charttest.ContainerArgs(t, ds, "node"); !slices.Contains(args, "--endpoint=unix://"+dir+"/evpn-node.sock") {
		t.Errorf("args %v: the socket is not in %s", args, dir)
	}
	paths := hostPaths(ds)
	for name, path := range mounts(charttest.Container(t, ds, "node")) {
		if strings.HasPrefix(path, "/run") && (path != dir || paths[name] != dir) {
			t.Errorf("the agent mounts %s from %q, want %s only", path, paths[name], dir)
		}
	}
	if paths["plugins"] != dir {
		t.Errorf("hostPaths %v lack %s", paths, dir)
	}
	for _, a := range charttest.ContainerArgs(t, workload(t, objs, "controller"), "controller") {
		if strings.HasPrefix(a, "--runtime-endpoint=") && strings.Contains(a, dir) {
			t.Errorf("%s: a NetworkRuntime in the plugin directory", a)
		}
	}
}
