{{/* "true" when bgpPasswords.insecure is true, else "". It must be a bool:
a string such as "false" (--set-string) is truthy in a template. */}}
{{- define "evpn.insecure" -}}
{{- $i := .Values.bgpPasswords.insecure -}}
{{- if not (kindIs "bool" $i) -}}
{{- fail (printf "bgpPasswords.insecure must be true or false (a bool), not the %s %q" (kindOf $i) (toString $i)) -}}
{{- end -}}
{{- if eq $i true }}true{{ end -}}
{{- end -}}

{{/* The Secret of a BGP password: (list $ "clients"|"originators"). A
supplied one (bgpPasswords.existingSecrets), else the chart's
(<release>-bgp-<which>); "" with bgpPasswords.insecure. */}}
{{- define "evpn.bgpSecret" -}}
{{- $root := index . 0 -}}
{{- $p := $root.Values.bgpPasswords -}}
{{- if ne (include "evpn.insecure" $root) "true" -}}
{{- get $p.existingSecrets (index . 1) | default (printf "%s-bgp-%s" $root.Release.Name (index . 1)) -}}
{{- end -}}
{{- end -}}

{{/* A controller's probes port and its liveness (/healthz) and readiness
(/readyz) probes, from its --health-probe-bind-address ("[host]:port"), as
core's chart has them: (list "ports"|"probes" $flags). Nothing when the
address has no port. */}}
{{- define "evpn.probes" -}}
{{- $addr := toString (get (index . 1) "health-probe-bind-address") -}}
{{- if contains ":" $addr -}}
{{- $port := splitList ":" $addr | last | int -}}
{{- if eq (index . 0) "ports" -}}
ports:
  - name: probes
    containerPort: {{ $port }}
{{- else -}}
livenessProbe:
  httpGet:
    path: /healthz
    port: probes
readinessProbe:
  httpGet:
    path: /readyz
    port: probes
{{- end -}}
{{- end -}}
{{- end -}}

{{/* The controller's rights on its state, in --namespace, for its
ServiceAccount in <namespace>: (list $ "<namespace>" <moved>). With <moved>
the state is in another API server and this is the Kubernetes cluster under
central, where the controller only looks whether a FabricEpoch says that the state is still here. */}}
{{- define "evpn.stateRole" -}}
{{- $root := index . 0 -}}
{{- $ns := $root.Values.controller.flags.namespace -}}
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: {{ $root.Release.Name }}-controller
  namespace: {{ $ns }}
rules:
{{- if index . 2 }}
  - apiGroups: ["evpn.ectobase.dev"]
    resources: ["fabricepochs"]
    resourceNames: ["leader"]
    verbs: ["get"]
{{- else }}
  - apiGroups: ["evpn.ectobase.dev"]
    resources: ["fabricsubjects"]
    verbs: ["get", "list", "watch", "create", "update", "delete"]
  - apiGroups: ["evpn.ectobase.dev"]
    resources: ["fabricepochs"]
    verbs: ["get", "create", "update"]
  - apiGroups: ["coordination.k8s.io"]
    resources: ["leases"]
    verbs: ["get", "create", "update"]
{{- end }}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: {{ $root.Release.Name }}-controller
  namespace: {{ $ns }}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: {{ $root.Release.Name }}-controller
subjects:
  - kind: ServiceAccount
    name: {{ $root.Release.Name }}-controller
    namespace: {{ index . 1 }}
{{- end -}}
