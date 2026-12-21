// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package charttest_test

import (
	"encoding/base64"
	"maps"
	"regexp"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/ectobase/ectobase-provider-evpn/internal/charttest"
)

// The password file of each component, by the Secret it comes from:
// the agents get the clients' only, the controller the originators' only,
// the reflectors both.
var passwordFiles = map[string]map[string]string{
	"controller": {"originators": "--bgp-password-file=/etc/ectobase/evpn/originators/password"},
	"node":       {"clients": "--bgp-password-file=/etc/ectobase/evpn/clients/password"},
	"rr": {
		"clients":     "--bgp-password-file=/etc/ectobase/evpn/clients/password",
		"originators": "--originator-password-file=/etc/ectobase/evpn/originators/password",
	},
}

// workload returns a component's Deployment or DaemonSet.
func workload(t *testing.T, objs []*unstructured.Unstructured, component string) *unstructured.Unstructured {
	t.Helper()
	kind := "Deployment"
	if component == "node" {
		kind = "DaemonSet"
	}
	return charttest.Find(t, objs, kind, charttest.Release+"-"+component)
}

// secretVolumes returns a workload's Secret volumes: secret name by volume
// name.
func secretVolumes(t *testing.T, obj *unstructured.Unstructured) map[string]string {
	t.Helper()
	vols, _, _ := unstructured.NestedSlice(obj.Object, "spec", "template", "spec", "volumes")
	out := map[string]string{}
	for _, v := range vols {
		m := v.(map[string]any)
		if s, ok := m["secret"].(map[string]any); ok {
			out[m["name"].(string)] = s["secretName"].(string)
		}
	}
	return out
}

// checkPasswords requires that every component reads exactly its
// passwords, from the Secrets secrets names (by "clients" and
// "originators"); with no secrets, none.
func checkPasswords(t *testing.T, objs []*unstructured.Unstructured, secrets map[string]string) {
	t.Helper()
	for component, files := range passwordFiles {
		w := workload(t, objs, component)
		args := charttest.ContainerArgs(t, w, component)
		vols := secretVolumes(t, w)
		var want []string
		for which, flag := range files {
			if secrets == nil {
				continue
			}
			want = append(want, which)
			if !slices.Contains(args, flag) {
				t.Errorf("%s: args %v lack %s", component, args, flag)
			}
			if vols[which] != secrets[which] {
				t.Errorf("%s: volume %s is Secret %q, want %q", component, which, vols[which], secrets[which])
			}
		}
		for _, a := range args {
			if strings.Contains(a, "password-file") && secrets == nil {
				t.Errorf("%s: %s without passwords", component, a)
			}
		}
		if got := slices.Sorted(maps.Keys(vols)); !slices.Equal(got, slices.Sorted(slices.Values(want))) {
			t.Errorf("%s: Secret volumes %v, want %v", component, got, want)
		}
	}
}

// secrets returns the rendered Secrets by name.
func secrets(objs []*unstructured.Unstructured) map[string]*unstructured.Unstructured {
	out := map[string]*unstructured.Unstructured{}
	for _, o := range objs {
		if o.GetKind() == "Secret" {
			out[o.GetName()] = o
		}
	}
	return out
}

var alnum32 = regexp.MustCompile(`^[A-Za-z0-9]{32}$`)

// By default the chart generates both passwords: two Secrets, each with
// another random password of 32 letters and digits.
func TestPasswordsAreGenerated(t *testing.T) {
	objs := charttest.Render(t, chart, charttest.Required...)
	names := map[string]string{"clients": charttest.Release + "-bgp-clients", "originators": charttest.Release + "-bgp-originators"}
	checkPasswords(t, objs, names)
	got := secrets(objs)
	var pws []string
	for _, name := range names {
		s, ok := got[name]
		if !ok {
			t.Fatalf("no Secret %s", name)
		}
		b64, _, _ := unstructured.NestedString(s.Object, "data", "password")
		pw, err := base64.StdEncoding.DecodeString(b64)
		if err != nil || !alnum32.Match(pw) {
			t.Errorf("Secret %s: password %q (%v), want 32 letters and digits", name, pw, err)
		}
		pws = append(pws, string(pw))
	}
	if len(got) != 2 || pws[0] == pws[1] {
		t.Errorf("Secrets %v with passwords %q: want two, each its own", slices.Collect(maps.Keys(got)), pws)
	}
	// Each render generates others (an upgrade keeps them: lookup).
	again := secrets(charttest.Render(t, chart, charttest.Required...))
	a, _, _ := unstructured.NestedString(again[names["clients"]].Object, "data", "password")
	b, _, _ := unstructured.NestedString(got[names["clients"]].Object, "data", "password")
	if a == b {
		t.Error("two renders generated the same password")
	}
}

// Supplied Secrets: the chart makes none and mounts them.
func TestPasswordsFromExistingSecrets(t *testing.T) {
	objs := charttest.Render(t, chart, append(charttest.Required,
		"--set", "bgpPasswords.existingSecrets.clients=my-clients,bgpPasswords.existingSecrets.originators=my-originators")...)
	checkPasswords(t, objs, map[string]string{"clients": "my-clients", "originators": "my-originators"})
	if s := secrets(objs); len(s) != 0 {
		t.Errorf("the chart made Secrets %v next to supplied ones", s)
	}
	for _, set := range []string{"bgpPasswords.existingSecrets.clients=my-clients", "bgpPasswords.existingSecrets.originators=my-originators"} {
		out := charttest.RenderError(t, chart, append(charttest.Required, "--set", set)...)
		if !strings.Contains(out, "bgpPasswords.existingSecrets: set both clients and originators, or neither") {
			t.Errorf("--set %s: render error %q", set, out)
		}
	}
}

// Unauthenticated sessions only on request: no Secrets, no password
// files, and never with supplied Secrets.
func TestPasswordsInsecure(t *testing.T) {
	objs := charttest.Render(t, chart, append(charttest.Required, "--set", "bgpPasswords.insecure=true")...)
	checkPasswords(t, objs, nil)
	if s := secrets(objs); len(s) != 0 {
		t.Errorf("insecure: the chart made Secrets %v", s)
	}
	out := charttest.RenderError(t, chart, append(charttest.Required, "--set", "bgpPasswords.insecure=true",
		"--set", "bgpPasswords.existingSecrets.clients=c,bgpPasswords.existingSecrets.originators=o")...)
	if !strings.Contains(out, "bgpPasswords.insecure and bgpPasswords.existingSecrets") {
		t.Errorf("insecure with Secrets: render error %q", out)
	}
}

// insecure must be a bool: a string such as "false" (--set-string) is
// truthy in a template, so it would turn the passwords off. The render
// fails instead, for "true" too.
func TestPasswordsInsecureMustBeABool(t *testing.T) {
	for _, s := range []string{"false", "true", ""} {
		out := charttest.RenderError(t, chart, append(charttest.Required, "--set-string", "bgpPasswords.insecure="+s)...)
		if !strings.Contains(out, "bgpPasswords.insecure must be true or false") {
			t.Errorf("--set-string bgpPasswords.insecure=%q: render error %q", s, out)
		}
	}
	out := charttest.RenderError(t, chart, append(charttest.Required, "--set", "bgpPasswords.insecure=0")...)
	if !strings.Contains(out, "bgpPasswords.insecure must be true or false") {
		t.Errorf("--set bgpPasswords.insecure=0: render error %q", out)
	}
}

// insecure=false (a bool) is the default: the chart generates the
// passwords.
func TestPasswordsInsecureFalse(t *testing.T) {
	objs := charttest.Render(t, chart, append(charttest.Required, "--set", "bgpPasswords.insecure=false")...)
	names := map[string]string{"clients": charttest.Release + "-bgp-clients", "originators": charttest.Release + "-bgp-originators"}
	checkPasswords(t, objs, names)
	if s := secrets(objs); len(s) != 2 {
		t.Errorf("insecure=false: Secrets %v, want the two generated ones", slices.Collect(maps.Keys(s)))
	}
}

// The release notes warn about unauthenticated sessions, and only then.
func TestNotesWarnWhenInsecure(t *testing.T) {
	const warning = "WARNING: bgpPasswords.insecure"
	if notes := charttest.Notes(t, chart, append(charttest.Required, "--set", "bgpPasswords.insecure=true")...); !strings.Contains(notes, warning) {
		t.Errorf("insecure: notes %q, want %q", notes, warning)
	}
	if notes := charttest.Notes(t, chart, charttest.Required...); strings.Contains(notes, warning) {
		t.Errorf("with passwords: notes %q warn", notes)
	}
}

// The controller runs as its ServiceAccount in controller.namespace
// (central's providers' namespace, ectobase-providers, by default): its
// Deployment, its ServiceAccount and the generated originators' password
// are there, the latter the same as the reflectors' in the release's
// namespace; the bindings name that ServiceAccount. In the release's
// namespace itself there is one Secret only.
func TestControllerInTheProvidersNamespace(t *testing.T) {
	const providers = "ectobase-providers"
	objs := charttest.Render(t, chart, charttest.Required...)
	name := charttest.Release + "-controller"
	for _, kind := range []string{"Deployment", "ServiceAccount"} {
		if ns := charttest.Find(t, objs, kind, name).GetNamespace(); ns != providers {
			t.Errorf("%s %s in namespace %q, want %q", kind, name, ns, providers)
		}
	}
	for _, o := range objs {
		if k := o.GetKind(); k != "ClusterRoleBinding" && k != "RoleBinding" {
			continue
		}
		subjects, _, _ := unstructured.NestedSlice(o.Object, "subjects")
		for _, s := range subjects {
			if m := s.(map[string]any); m["name"] != name || m["namespace"] != providers {
				t.Errorf("%s %s binds %v, want ServiceAccount %s/%s", o.GetKind(), o.GetName(), m, providers, name)
			}
		}
	}
	originators := charttest.Release + "-bgp-originators"
	byNS := map[string]string{}
	for _, o := range objs {
		if o.GetKind() == "Secret" && o.GetName() == originators {
			byNS[o.GetNamespace()], _, _ = unstructured.NestedString(o.Object, "data", "password")
		}
	}
	if len(byNS) != 2 || byNS[providers] == "" || byNS[providers] != byNS[charttest.Namespace] {
		t.Errorf("Secret %s by namespace %v: want the same password in %s and %s", originators, byNS, providers, charttest.Namespace)
	}

	same := charttest.Render(t, chart, append(charttest.Required, "--set", "controller.namespace="+charttest.Namespace)...)
	n := 0
	for _, o := range same {
		if o.GetKind() == "Secret" && o.GetName() == originators {
			n++
		}
	}
	if n != 1 {
		t.Errorf("controller.namespace = the release's: %d Secrets %s, want 1", n, originators)
	}
}
