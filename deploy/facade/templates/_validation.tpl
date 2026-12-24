{{- define "okai.validatePeers" -}}
{{- range . -}}
  {{- if not . -}}
    {{- fail "network policy peers must be scoped" -}}
  {{- end -}}
  {{- if .ipBlock -}}
    {{- $cidr := required "network policy IP peers require a CIDR" .ipBlock.cidr -}}
    {{- $prefix := int (last (splitList "/" $cidr)) -}}
    {{- $minimum := ternary 64 24 (contains ":" $cidr) -}}
    {{- if lt $prefix $minimum -}}
      {{- fail "network policy IP peers must use at least /24 (IPv4) or /64 (IPv6)" -}}
    {{- end -}}
  {{- else if and (not (get (default dict .podSelector) "matchLabels")) (not (get (default dict .namespaceSelector) "matchLabels")) -}}
    {{- fail "network policy selectors must identify allowed workloads or namespaces" -}}
  {{- end -}}
{{- end -}}
{{- end -}}
