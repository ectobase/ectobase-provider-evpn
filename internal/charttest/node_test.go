// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package charttest_test

import (
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/ectobase/ectobase-provider-evpn/internal/charttest"
)

// hostPaths returns a workload's hostPath volumes: path by volume name.
func hostPaths(obj *unstructured.Unstructured) map[string]string {
	vols, _, _ := unstructured.NestedSlice(obj.Object, "spec", "template", "spec", "volumes")
	out := map[string]string{}
	for _, v := range vols {
		m := v.(map[string]any)
		if h, ok := m["hostPath"].(map[string]any); ok {
			out[m["name"].(string)] = h["path"].(string)
		}
	}
	return out
}

// mounts returns a container's volume mounts: mount path by volume name.
func mounts(c map[string]any) map[string]string {
	out := map[string]string{}
	ms, _ := c["volumeMounts"].([]any)
	for _, m := range ms {
		mm := m.(map[string]any)
		out[mm["name"].(string)] = mm["mountPath"].(string)
	}
	return out
}

func nodeDaemonSet(t *testing.T, set ...string) *unstructured.Unstructured {
	t.Helper()
	return charttest.Find(t, charttest.Render(t, chart, append(charttest.Required, set...)...), "DaemonSet", charttest.Release+"-node")
}

// The init container loads the modules that are not loaded yet, from the
// host's /lib/modules, with the image's /opt/ectobase/bin (outside
// /nix/store, which node.mountNixStore hides).
func TestNodeLoadsModules(t *testing.T) {
	ds := nodeDaemonSet(t)
	c := charttest.Container(t, ds, "modules")
	cmd, _, _ := unstructured.NestedStringSlice(c, "command")
	want := []string{"/opt/ectobase/bin/ectobase-evpn-load-modules", "vxlan", "bridge", "tun", "sch_ingress", "cls_bpf", "act_gact", "nf_tables", "nft_ct", "nft_meta_bridge"}
	if !slices.Equal(cmd, want) {
		t.Errorf("command %q, want %q", cmd, want)
	}
	if got := mounts(c); got["modules"] != "/lib/modules" || len(got) != 1 {
		t.Errorf("mounts %v, want modules at /lib/modules only", got)
	}
	if p := hostPaths(ds); p["modules"] != "/lib/modules" || p["nix-store"] != "" {
		t.Errorf("hostPaths %v, want modules /lib/modules and no nix-store", p)
	}
}

// On NixOS the modules are under /run/booted-system, linked into the
// store, which the init container then mounts too.
func TestNodeLoadsModulesOnNixOS(t *testing.T) {
	ds := nodeDaemonSet(t, "--set", "node.modulesPath=/run/booted-system/kernel-modules/lib/modules", "--set", "node.mountNixStore=true")
	c := charttest.Container(t, ds, "modules")
	if got := mounts(c); got["modules"] != "/lib/modules" || got["nix-store"] != "/nix/store" {
		t.Errorf("mounts %v, want modules at /lib/modules and nix-store at /nix/store", got)
	}
	if p := hostPaths(ds); p["modules"] != "/run/booted-system/kernel-modules/lib/modules" || p["nix-store"] != "/nix/store" {
		t.Errorf("hostPaths %v", p)
	}
}

// No init container, and none of its volumes, when the host loads the
// modules or there are none.
func TestNodeWithoutModuleLoading(t *testing.T) {
	for _, set := range [][]string{
		{"--set", "node.loadModules=false"},
		{"--set", "node.loadModules=false", "--set", "node.mountNixStore=true"},
		{"--set-json", "node.modules=[]"},
	} {
		ds := nodeDaemonSet(t, set...)
		if ics, ok, _ := unstructured.NestedSlice(ds.Object, "spec", "template", "spec", "initContainers"); ok {
			t.Errorf("%v: init containers %v", set, ics)
		}
		p := hostPaths(ds)
		if _, ok := p["modules"]; ok {
			t.Errorf("%v: a modules volume", set)
		}
		if _, ok := p["nix-store"]; ok {
			t.Errorf("%v: a nix-store volume", set)
		}
	}
}

// The agent writes its devices' sysctls through the host's /proc/sys/net,
// mounted outside /proc: runc refuses any mount inside /proc ("cannot be
// mounted because it is inside /proc"), so the pod would not start.
func TestNodeSysctlsOutsideProc(t *testing.T) {
	ds := nodeDaemonSet(t)
	for _, name := range []string{"node", "modules"} {
		for vol, path := range mounts(charttest.Container(t, ds, name)) {
			if path == "/proc" || strings.HasPrefix(path, "/proc/") {
				t.Errorf("container %s mounts %s at %s", name, vol, path)
			}
		}
	}
	if got := mounts(charttest.Container(t, ds, "node"))["proc-sys-net"]; got != "/host/proc/sys/net" {
		t.Errorf("proc-sys-net at %q, want /host/proc/sys/net", got)
	}
	if p := hostPaths(ds)["proc-sys-net"]; p != "/proc/sys/net" {
		t.Errorf("proc-sys-net is %q, want the host's /proc/sys/net", p)
	}
	if args := charttest.ContainerArgs(t, ds, "node"); !slices.Contains(args, "--sysctl-dir=/host/proc/sys/net") {
		t.Errorf("args %v lack --sysctl-dir=/host/proc/sys/net", args)
	}
}
