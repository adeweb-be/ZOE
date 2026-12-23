{{/* The labels of the pods. The name of the release is in them, so two
releases in one namespace do not select the pods of each other. */}}
{{- define "zoe.labels" -}}
app.kubernetes.io/name: {{ .Release.Name }}
app.kubernetes.io/component: server
{{- end }}

{{/* The configuration file of one server. `peer` is the name of the pod of
the other server, and Tier 1 has none. The render fails when the file is not
valid TOML, for example when `config` sets a key of the chart again. */}}
{{- define "zoe.config" -}}
{{- $file := include "zoe.options" . -}}
{{- with (fromToml $file).Error -}}
{{- fail (printf "the value config: %s" .) -}}
{{- end -}}
{{- $file -}}
{{- end }}

{{/* The text of the configuration file. `config` can hold tables, so it comes
last. */}}
{{- define "zoe.options" -}}
{{- $values := .root.Values -}}
admin-listen = "0.0.0.0:8101"
shutdown-timeout = "{{ int $values.shutdownTimeout }}s"
{{- if .peer }}
replication-listen = "0.0.0.0:8103"
peer = "{{ .peer }}.{{ .root.Release.Name }}:8103"
election = "kubernetes"
{{- end }}
{{- if $values.tls.secretName }}
tls-cert = "/etc/zoe-tls/tls.crt"
tls-key = "/etc/zoe-tls/tls.key"
tls-client-ca = "/etc/zoe-tls/ca.crt"
{{- if .peer }}
peer-tls-ca = "/etc/zoe-tls/ca.crt"
{{- end }}
{{- end }}
{{ trimSuffix "\n" $values.config }}
{{- end }}

{{/* The volume of the certificate. It is here, because a test lets no YAML file
of deploy/ hold its key. */}}
{{- define "zoe.tls" -}}
- name: tls
  secret:
    secretName: {{ .Values.tls.secretName | quote }}
{{- end }}
