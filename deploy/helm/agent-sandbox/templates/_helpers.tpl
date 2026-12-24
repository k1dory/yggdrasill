{{- define "agent-sandbox.name" -}}agent-sandbox{{- end -}}
{{- define "agent-sandbox.fullname" -}}{{ .Release.Name }}-sandboxd{{- end -}}
{{- define "agent-sandbox.agentNamespace" -}}{{ default .Release.Namespace .Values.agent.namespace }}{{- end -}}
{{- define "agent-sandbox.labels" -}}
app.kubernetes.io/name: {{ include "agent-sandbox.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version }}
{{- end -}}
{{- define "agent-sandbox.selector" -}}
app.kubernetes.io/name: {{ include "agent-sandbox.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}
{{- define "agent-sandbox.dockerImage" -}}{{ .Values.agent.docker.image.repository }}:{{ .Values.agent.docker.image.tag }}{{- end -}}
{{- define "agent-sandbox.dockerPolicy" -}}{{ .Release.Namespace }}-{{ include "agent-sandbox.fullname" . }}-pods{{- end -}}
{{- /* Named by content: an upgrade adds the new profile next to the one running pods use. */}}
{{- define "agent-sandbox.dockerSeccomp" -}}agent-sandbox/docker-{{ .Files.Get "files/seccomp-docker.json" | sha256sum | trunc 12 }}.json{{- end -}}
