{{/* The Secret of a BGP password: (list $ "clients"|"originators"). A
supplied one (bgpPasswords.existingSecrets), else the chart's
(<release>-bgp-<which>); "" with bgpPasswords.insecure. */}}
{{- define "evpn.bgpSecret" -}}
{{- $root := index . 0 -}}
{{- $p := $root.Values.bgpPasswords -}}
{{- if not $p.insecure -}}
{{- get $p.existingSecrets (index . 1) | default (printf "%s-bgp-%s" $root.Release.Name (index . 1)) -}}
{{- end -}}
{{- end -}}
