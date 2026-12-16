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
