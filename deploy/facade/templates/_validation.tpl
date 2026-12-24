{{- define "okai.validatePeers" -}}
{{- range . -}}
  {{- if not . -}}
    {{- fail "network policy peers must be scoped" -}}
  {{- end -}}
  {{- if .ipBlock -}}
    {{- if or (not .ipBlock.cidr) (hasSuffix "/0" .ipBlock.cidr) -}}
      {{- fail "network policy IP peers must use a bounded CIDR" -}}
    {{- end -}}
  {{- else if and (not (get (default dict .podSelector) "matchLabels")) (not (get (default dict .podSelector) "matchExpressions")) (not (get (default dict .namespaceSelector) "matchLabels")) (not (get (default dict .namespaceSelector) "matchExpressions")) -}}
    {{- fail "network policy selectors must identify allowed workloads or namespaces" -}}
  {{- end -}}
{{- end -}}
{{- end -}}
